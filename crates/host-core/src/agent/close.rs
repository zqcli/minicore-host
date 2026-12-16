//! Agent-owned Session close orchestration and default-metadata barrier.
use super::*;

impl AgentOwner {
    pub(super) async fn finish_close_and_retire(
        self: &Arc<Self>,
        child: &Arc<SessionController>,
        operation: &OperationId,
        report_default_err: bool,
    ) -> Result<(), (Fault, bool)> {
        if self.store().is_some() {
            self.clear_default_before_close(&child.id, operation)
                .await
                .map_err(|fault| (fault, report_default_err))?;
        } else {
            self.clear_default_if(&child.id);
        }
        child
            .finish_close_owned(Some(operation))
            .await
            .map_err(|fault| {
                let logged = self.store().is_some()
                    && fault.kind() == Some(FaultKind::HostStorageUnavailable);
                (fault, logged)
            })?;
        child.join_close_owned().await.map_err(|f| (f, false))?;
        if child.storage_mode() == StorageMode::Memory {
            self.retire_closed_memory_owned(child, Some(operation))
                .await
                .map_err(|f| (f, false))?;
        }
        Ok(())
    }

    pub(crate) fn close_session(
        self: &Arc<Self>,
        caller: &CallerContext,
        id: &SessionId,
        request: SessionCloseRequest,
    ) -> Result<SessionCloseReceipt, Fault> {
        let operation = request.operation_id.clone();
        let persistent = self.store().is_some();
        let durable_usage = self.access.host_owned().is_ok_and(|h| h.usage_is_durable());
        let runtime = if persistent || durable_usage {
            Some(tokio::runtime::Handle::try_current().map_err(|_| {
                Fault::new(
                    FaultKind::AgentLifecycleUnavailable,
                    "close requires a live Tokio runtime",
                )
            })?)
        } else {
            None
        };
        let mut diagnostics = Vec::new();
        let accepted = self.access.accept_execution(caller, || {
            let (child, first) = {
                let mut state = self.lock_state();
                if state.deleting {
                    return Err(Fault::new(
                        FaultKind::AgentLifecycleUnavailable,
                        "Agent deletion has fenced new external close requests",
                    ));
                }
                if state.deleting_sessions.contains(id) {
                    return Err(Fault::new(
                        FaultKind::SessionBusy,
                        "Session deletion already owns its cleanup",
                    ));
                }
                if let Some(fault) = state.load_failures.get(id) {
                    return Err(fault.clone());
                }
                let child = state.sessions.get(id).cloned().ok_or_else(|| {
                    Fault::new(
                        FaultKind::AgentSessionNotFound,
                        "Session does not belong to this Agent",
                    )
                })?;
                (child, state.close_running.insert(id.clone()))
            };
            let receipt = match child.begin_close_owned(request.operation_id) {
                Ok((receipt, records)) => {
                    diagnostics.extend(records);
                    receipt
                }
                Err(error) => {
                    if first {
                        self.lock_state().close_running.remove(id);
                    }
                    return Err(error);
                }
            };
            self.lock_state().closing.insert(id.clone());
            Ok((child, first, receipt))
        });
        crate::diagnostics::emit(diagnostics);
        let (child, first, receipt) = accepted?;
        child.close_external_session_owned();
        child.handoff_delegation_owned();
        if !first {
            return Ok(receipt);
        }
        if let Some(runtime) = runtime {
            let (owner, id, task_id) = (Arc::clone(self), id.clone(), id.clone());
            let task = runtime.spawn(
                async move {
                    if let Err((fault, logged)) = owner
                        .finish_close_and_retire(&child, &operation, true)
                        .await
                    {
                        if !logged {
                            owner
                                .session_close_failed_record(&id, Some(&operation), &fault)
                                .emit();
                        }
                        child.set_close_fault(fault);
                    }
                    {
                        let mut state = owner.lock_state();
                        state.close_tasks.remove(&id);
                        state.close_running.remove(&id);
                    }
                    owner.changed.notify_waiters();
                    if !persistent {
                        owner.try_retire_empty_owned(Some(&operation));
                        if let Ok(host) = owner.access.host_owned() {
                            host.ensure_retirement_watch();
                        }
                    }
                }
                .with_current_subscriber(),
            );
            self.lock_state().close_tasks.insert(task_id, task);
            return Ok(receipt);
        }
        self.clear_default_if(id);
        if child.release_closed_immediately_owned() == Ok(true) {
            if let Ok(host) = self.access.host_owned() {
                host.record_ephemeral_usage_in_memory(&child);
            }
            match child.reclaim_released_memory_owned() {
                Ok(()) => self.remove_retired_session_owned(&child, Some(&operation)),
                Err(fault) => {
                    self.session_close_failed_record(id, Some(&operation), &fault)
                        .emit();
                    child.set_close_fault(fault);
                }
            }
        }
        self.lock_state().close_running.remove(id);
        self.changed.notify_waiters();
        self.try_retire_empty_owned(Some(&operation));
        Ok(receipt)
    }
}
