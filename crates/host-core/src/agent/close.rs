//! Agent-owned Session close orchestration and default-metadata barrier.
use super::*;

impl AgentOwner {
    pub(crate) fn close_session(
        self: &Arc<Self>,
        caller: &CallerContext,
        id: &SessionId,
        request: SessionCloseRequest,
    ) -> Result<SessionCloseReceipt, Fault> {
        let operation = request.operation_id.clone();
        let persistent = self.store().is_some();
        let durable_usage = self
            .access
            .host_owned()
            .is_ok_and(|host| host.usage_is_durable());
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
                let mut state = self.state.lock().expect("Agent mutex poisoned");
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
                let first = state.close_running.insert(id.clone());
                (child, first)
            };
            // Registration precedes the child call; no Agent state lock spans it.
            let receipt = match child.begin_close_owned(request.operation_id) {
                Ok((receipt, records)) => {
                    diagnostics.extend(records);
                    receipt
                }
                Err(error) => {
                    if first {
                        self.state
                            .lock()
                            .expect("Agent mutex poisoned")
                            .close_running
                            .remove(id);
                    }
                    return Err(error);
                }
            };
            self.state
                .lock()
                .expect("Agent mutex poisoned")
                .closing
                .insert(id.clone());
            Ok((child, first, receipt))
        });
        crate::diagnostics::emit(diagnostics);
        let (child, first, receipt) = accepted?;
        child.handoff_delegation_owned();
        if !first {
            return Ok(receipt);
        }
        if runtime.is_none() {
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
            self.state
                .lock()
                .expect("Agent mutex poisoned")
                .close_running
                .remove(id);
            self.changed.notify_waiters();
            self.try_retire_empty_owned(Some(&operation));
            return Ok(receipt);
        }
        let owner = Arc::clone(self);
        let id = id.clone();
        let task_id = id.clone();
        let mut state = self.state.lock().expect("Agent mutex poisoned");
        let task = runtime.expect("persistent close runtime").spawn(
            async move {
                let mut already_logged = false;
                let result = async {
                    if persistent {
                        if let Err(fault) = owner.clear_default_before_close(&id, &operation).await
                        {
                            already_logged = true;
                            return Err(fault);
                        }
                    } else {
                        owner.clear_default_if(&id);
                    }
                    if let Err(fault) = child.finish_close_owned(Some(&operation)).await {
                        if persistent && fault.kind() == Some(FaultKind::HostStorageUnavailable) {
                            already_logged = true;
                        }
                        return Err(fault);
                    }
                    child.join_close_owned().await?;
                    if child.storage_mode() == StorageMode::Memory {
                        owner
                            .retire_closed_memory_owned(&child, Some(&operation))
                            .await?;
                    }
                    Ok::<_, Fault>(())
                }
                .await;
                {
                    let mut state = owner.state.lock().expect("Agent mutex poisoned");
                    state.close_tasks.remove(&id);
                    state.close_running.remove(&id);
                }
                if let Err(fault) = result {
                    if !already_logged {
                        owner
                            .session_close_failed_record(&id, Some(&operation), &fault)
                            .emit();
                    }
                    child.set_close_fault(fault);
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
        state.close_tasks.insert(task_id, task);
        Ok(receipt)
    }
}
