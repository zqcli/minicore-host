//! Close admission and completion; persistent record commits remain in metadata.
use super::*;
use crate::collaboration::DroppedDelegation;
type CloseClaim = (
    SessionCloseReceipt,
    Option<CancellationToken>,
    Vec<Record>,
    Vec<DroppedDelegation>,
);

impl SessionController {
    pub(in crate::session) fn apply_close_locked(
        &self,
        state: &mut SessionState,
    ) -> (Option<CancellationToken>, Vec<DroppedDelegation>) {
        if state.lifecycle.lifecycle == SessionLifecycle::Closed {
            return (None, Vec::new());
        }
        if state.lifecycle.lifecycle == SessionLifecycle::Open {
            state.lifecycle.end_reason = Some("explicit close".into());
        }
        state.lifecycle.lifecycle = SessionLifecycle::Closing;
        Self::cancel_compaction_locked(state);
        let dropped = clear_inbox(state).dropped;
        let handle = state
            .runner
            .active
            .as_mut()
            .and_then(|a| a.claim_cancel().or_else(|| Some(a.cancellation.clone())));
        Self::finish_memory_close(state);
        self.publish(state);
        (handle, dropped)
    }

    pub(in crate::session) fn idle_for_reclaim_locked(state: &SessionState) -> bool {
        !state.initial_delivery_pending
            && state.runner.active.is_none()
            && !state.runner.preparing
            && !state.runner.driver_running
            && state.compactor.active.is_none()
            && !state.inbox.has_any_input()
            && state.pending_settlements == 0
    }

    #[cfg(test)]
    pub(in crate::session) fn close_owned(
        &self,
        operation: OperationId,
    ) -> Result<(SessionCloseReceipt, Option<CancellationToken>, Vec<Record>), Fault> {
        let (receipt, handle, records, dropped) =
            self.close_owned_inner(operation, false, BindingExpectation::Current {}, None)?;
        self.settle_dropped_owned(dropped);
        Ok((receipt, handle, records))
    }

    fn close_owned_inner(
        &self,
        operation: OperationId,
        idle_only: bool,
        binding: BindingExpectation,
        policy: Option<&AutomationPolicy>,
    ) -> Result<CloseClaim, Fault> {
        let mut state = self.lock();
        if let Some(policy) = policy {
            Self::check_automation_control_locked(&state, policy)?;
        }
        Self::check_binding(&state, binding)?;
        Self::available(&state)?;
        if (idle_only || policy.is_some()) && !Self::idle_for_reclaim_locked(&state) {
            return Err(err(
                FaultKind::SessionBusy,
                "Session has active execution or queued input and cannot be evicted",
            ));
        }
        let previous = state.lifecycle.lifecycle;
        let cancellable = state
            .runner
            .active
            .as_ref()
            .is_some_and(runner::ActiveTurn::is_cancellable);
        let (handle, dropped) = self.apply_close_locked(&mut state);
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
        Ok((receipt, handle, records, dropped))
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
                    && state.pending_settlements == 0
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
            && state.pending_settlements == 0
            && state.lifecycle.close_fault.is_none()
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
    ) -> Result<(SessionCloseReceipt, Vec<Record>, Vec<DroppedDelegation>), Fault> {
        let (receipt, handle, records, dropped) =
            self.close_owned_inner(operation, false, binding, policy)?;
        if let Some(handle) = handle {
            handle.cancel();
        }
        Ok((receipt, records, dropped))
    }

    pub(crate) fn begin_close_if_idle_owned(
        &self,
        operation: OperationId,
        revision: BindingRevision,
    ) -> Result<Option<(SessionCloseReceipt, Vec<Record>)>, Fault> {
        match self.close_owned_inner(
            operation,
            true,
            BindingExpectation::Revision {
                binding_revision: revision,
            },
            None,
        ) {
            Ok((receipt, handle, records, dropped)) => {
                debug_assert!(dropped.is_empty());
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
}
