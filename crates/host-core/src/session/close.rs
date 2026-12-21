//! Close admission and completion; persistent record commits remain in metadata.
use super::*;

impl SessionController {
    pub(in crate::session) fn apply_close_locked(
        &self,
        state: &mut SessionState,
    ) -> Option<CancellationToken> {
        if state.lifecycle.lifecycle == SessionLifecycle::Closed {
            return None;
        }
        if state.lifecycle.lifecycle == SessionLifecycle::Open {
            state.lifecycle.end_reason = Some("explicit close".into());
        }
        state.lifecycle.lifecycle = SessionLifecycle::Closing;
        Self::cancel_compaction_locked(state);
        clear_inbox(state);
        let handle = state
            .runner
            .active
            .as_mut()
            .and_then(|a| a.claim_cancel().or_else(|| Some(a.cancellation.clone())));
        Self::finish_memory_close(state);
        self.publish(state);
        handle
    }

    pub(in crate::session) fn idle_for_reclaim_locked(state: &SessionState) -> bool {
        state.runner.active.is_none()
            && !state.runner.preparing
            && !state.runner.driver_running
            && state.compactor.active.is_none()
            && !state.inbox.has_any_input()
            && state.team.active_child.is_none()
            && !state.team.handoff_pending
    }

    #[cfg(test)]
    pub(in crate::session) fn close_owned(
        &self,
        operation: OperationId,
    ) -> Result<(SessionCloseReceipt, Option<CancellationToken>, Vec<Record>), Fault> {
        self.close_owned_inner(operation, false, BindingExpectation::Current {}, None)
    }

    fn has_root_team_scope_locked(state: &SessionState) -> bool {
        state.team.is_root_scope
            || state.team.root_close_hook.is_some()
            || state.team.root_seal_token.is_some()
    }

    fn close_owned_inner(
        &self,
        operation: OperationId,
        idle_only: bool,
        binding: BindingExpectation,
        policy: Option<&AutomationPolicy>,
    ) -> Result<(SessionCloseReceipt, Option<CancellationToken>, Vec<Record>), Fault> {
        let mut state = self.lock();
        if let Some(policy) = policy {
            Self::check_automation_control_locked(&state, policy)?;
            if Self::has_root_team_scope_locked(&state) {
                return Err(forbidden(
                    "automation cannot close a session with an attached team scope",
                ));
            }
        }
        Self::check_binding(&state, binding)?;
        Self::available(&state)?;
        if (idle_only || policy.is_some()) && !Self::idle_for_reclaim_locked(&state) {
            return Err(err(
                FaultKind::SessionBusy,
                "Session has active execution or queued input and cannot be evicted",
            ));
        }
        state.team.seal_root();
        let previous = state.lifecycle.lifecycle;
        let cancellable = state
            .runner
            .active
            .as_ref()
            .is_some_and(runner::ActiveTurn::is_cancellable);
        let handle = self.apply_close_locked(&mut state);
        let records = self.close_records(
            &state,
            previous,
            cancellable,
            "close",
            Some(operation.clone()),
        );
        let receipt = SessionCloseReceipt {
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            operation_id: operation,
            agent_id: state.binding.agent_id.clone(),
            session_id: self.id.clone(),
            result: SessionCloseResult {
                lifecycle: match state.lifecycle.lifecycle {
                    SessionLifecycle::Closed => SessionCloseLifecycle::Closed,
                    _ => SessionCloseLifecycle::Closing,
                },
                controller_revision: state.controller_revision,
            },
        };
        Ok((receipt, handle, records))
    }

    pub(crate) fn close_external_session_owned(&self) {
        if let Ok(resolver) = self.resources_owned() {
            resolver.close_external_session(&self.id);
        }
    }

    pub(crate) async fn join_close_owned(&self) -> Result<(), Fault> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = self.lock();
                if let Some(fault) = &state.lifecycle.close_fault {
                    return Err(fault.clone());
                }
                if state.lifecycle.released || state.lifecycle.reclaimed {
                    return Ok(());
                }
                if state.lifecycle.lifecycle == SessionLifecycle::Closed
                    && !state.runner.driver_running
                    && !state.team.handoff_pending
                    && !state.metadata.activity_saving
                    && state.metadata.update_saving == 0
                {
                    return Ok(());
                }
            }
            changed.await;
        }
    }

    pub(in crate::session) fn finish_memory_close(state: &mut SessionState) {
        if state.lifecycle.lifecycle == SessionLifecycle::Closing
            && state.info.mode == StorageMode::Memory
            && state.runner.active.is_none()
            && state.compactor.active.is_none()
            && !state.runner.preparing
            && !state.team.handoff_pending
            && state.lifecycle.close_fault.is_none()
            && state.team.active_child.is_none()
        {
            state.lifecycle.lifecycle = SessionLifecycle::Closed;
            state.lifecycle.residency = Residency::Unloaded;
            state.lifecycle.load_id = None;
        }
    }

    // The Agent hands off after admission: notifying a parent re-enters the Host gate.
    pub(crate) fn begin_close_owned(
        &self,
        operation: OperationId,
        binding: BindingExpectation,
        policy: Option<&AutomationPolicy>,
    ) -> Result<(SessionCloseReceipt, Vec<Record>), Fault> {
        let (receipt, handle, records) =
            self.close_owned_inner(operation, false, binding, policy)?;
        if let Some(handle) = handle {
            handle.cancel();
        }
        Ok((receipt, records))
    }

    pub(crate) fn begin_close_if_idle_owned(
        &self,
        operation: OperationId,
    ) -> Result<Option<(SessionCloseReceipt, Vec<Record>)>, Fault> {
        match self.close_owned_inner(operation, true, BindingExpectation::Current {}, None) {
            Ok((receipt, handle, records)) => {
                if let Some(handle) = handle {
                    handle.cancel();
                }
                Ok(Some((receipt, records)))
            }
            Err(f) if f.kind() == Some(FaultKind::SessionBusy) => Ok(None),
            Err(f) => Err(f),
        }
    }

    pub(crate) fn set_close_fault(&self, fault: Fault) {
        let mut state = self.lock();
        state.lifecycle.close_fault = Some(fault);
        self.publish(&mut state);
    }

    pub(in crate::session) fn scope_root_closed_owned(&self) {
        let hook = {
            let mut state = self.lock();
            if state.lifecycle.lifecycle == SessionLifecycle::Closed
                || state.lifecycle.released
                || state.lifecycle.reclaimed
            {
                let hook = state.team.root_close_hook.take();
                if hook.is_some() {
                    self.publish(&mut state);
                }
                hook
            } else {
                None
            }
        };
        if let Some(on_root_close) = hook {
            let _ = std::panic::catch_unwind(AssertUnwindSafe(|| on_root_close()));
        }
    }
}
