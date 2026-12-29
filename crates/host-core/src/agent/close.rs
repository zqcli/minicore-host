//! Agent-owned Session close orchestration.
use super::*;

impl AgentOwner {
    pub(super) async fn finish_close_and_retire(
        self: &Arc<Self>,
        child: &Arc<SessionController>,
        operation: &OperationId,
    ) -> Result<(), (Fault, bool)> {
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
        } else if let Ok(host) = self.access.host_owned() {
            host.collaboration.remove_session_state(&child.id);
        }
        Ok(())
    }

    pub(crate) fn close_session(
        self: &Arc<Self>,
        caller: &CallerContext,
        id: &SessionId,
        request: SessionCloseRequest,
    ) -> Result<SessionCloseReceipt, Fault> {
        let policy = caller.automation_policy().map(AsRef::as_ref);
        let checked = if let Some(policy) = policy {
            if !matches!(request.binding, BindingExpectation::Revision { .. })
                || !policy.allows_agent(&self.id)
            {
                return Err(forbidden("automation cannot close this session"));
            }
            let child = self
                .session(id)
                .map_err(|_| forbidden("automation cannot close this session"))?;
            if !child.is_automation_visible_for(policy) {
                return Err(forbidden("automation cannot close this session"));
            }
            Some(child)
        } else {
            None
        };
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
        let accepted =
            self.access
                .accept_execution_allowed(caller, AutomationMethod::SessionClose, || {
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
                        let child = match checked {
                            Some(child) => child,
                            None => self.session(id)?,
                        };
                        (child, state.close_running.insert(id.clone()))
                    };
                    let (receipt, dropped) = match child.begin_close_owned(
                        request.operation_id,
                        request.binding,
                        policy,
                    ) {
                        Ok((receipt, records, dropped)) => {
                            diagnostics.extend(records);
                            (receipt, dropped)
                        }
                        Err(error) => {
                            if first {
                                self.lock_state().close_running.remove(id);
                            }
                            return Err(error);
                        }
                    };
                    self.lock_state().closing.insert(id.clone());
                    Ok((child, first, receipt, dropped))
                });
        crate::diagnostics::emit(diagnostics);
        let (child, first, receipt, dropped) = accepted?;
        child.close_external_session_owned();
        child.settle_dropped_owned(dropped);
        if !first {
            return Ok(receipt);
        }
        if let Some(runtime) = runtime {
            let (owner, id, task_id) = (Arc::clone(self), id.clone(), id.clone());
            #[cfg(test)]
            let (cleanup_gate, before_insert) = tests::NEXT_CLOSE.take().unzip();
            // A fast close must not release its claim before its handle is published.
            let mut state = self.lock_state();
            let task = runtime.spawn(
                async move {
                    if let Err((fault, logged)) =
                        owner.finish_close_and_retire(&child, &operation).await
                    {
                        if !logged {
                            owner
                                .session_close_failed_record(&id, Some(&operation), &fault)
                                .emit();
                        }
                        child.set_close_fault(fault);
                    }
                    #[cfg(test)]
                    if let Some(gate) = cleanup_gate {
                        gate.arrive(&owner).await;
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
            #[cfg(test)]
            if let Some(ready) = before_insert {
                assert_eq!(ready.recv_timeout(tests::TIMEOUT), Ok(true));
            }
            state.close_tasks.insert(task_id, task);
            return Ok(receipt);
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Host, HostSettings, UnusedResources};
    use std::{cell::Cell, sync::mpsc, time::Duration};
    use tokio::sync::oneshot;

    pub(super) const TIMEOUT: Duration = Duration::from_secs(5);
    pub(super) struct CleanupGate {
        ready: mpsc::Sender<bool>,
        release: oneshot::Receiver<()>,
    }
    impl CleanupGate {
        pub(super) async fn arrive(self, owner: &AgentOwner) {
            // Probe from the worker while the caller is still between spawn and insert.
            self.ready.send(owner.state.try_lock().is_err()).unwrap();
            self.release.await.unwrap();
        }
    }
    thread_local! {
        pub(super) static NEXT_CLOSE: Cell<Option<(CleanupGate, mpsc::Receiver<bool>)>> = const { Cell::new(None) };
    }

    async fn drained(owner: &AgentOwner, id: &SessionId) {
        tokio::time::timeout(TIMEOUT, async {
            loop {
                let changed = owner.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                {
                    let state = owner.lock_state();
                    if !state.close_running.contains(id) {
                        assert!(!state.close_tasks.contains_key(id));
                        return;
                    }
                }
                changed.await;
            }
        })
        .await
        .expect("close worker did not drain");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fast_close_cannot_leave_a_stale_handle_or_replace_the_next_close() {
        let root = tempfile::tempdir().unwrap();
        let host = Host::open_persistent(
            root.path(),
            HostSettings {
                name: "close".into(),
            },
            Arc::new(UnusedResources("close must not execute a model")),
        )
        .await
        .unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let created = host
            .create_agent_async(
                &caller,
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: "close fixture".into(),
                    mode: StorageMode::Persistent,
                    config: AgentConfig::default(),
                    initial_message: None,
                },
            )
            .await
            .unwrap();
        let owner = host.agent_for_test(&caller, &created.agent_id.unwrap());
        let id = created.session_id.unwrap();
        let close = || {
            host.session_close(
                &caller,
                SessionCloseRequest {
                    target: id.clone().into(),
                    binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                },
            )
            .unwrap()
            .result
            .lifecycle
        };
        assert_eq!(close(), SessionCloseLifecycle::Closing);
        drained(&owner, &id).await;

        // Re-closing an already persisted Session needs no disk I/O. Hold each
        // worker at cleanup so a duplicate close must retain its registration.
        for _ in 0..2 {
            let (ready, wait) = mpsc::channel();
            let (release, resume) = oneshot::channel();
            NEXT_CLOSE.set(Some((
                CleanupGate {
                    ready,
                    release: resume,
                },
                wait,
            )));
            assert_eq!(close(), SessionCloseLifecycle::Closed);
            let task = owner.lock_state().close_tasks[&id].id();
            assert_eq!(close(), SessionCloseLifecycle::Closed);
            assert_eq!(owner.lock_state().close_tasks[&id].id(), task);
            release.send(()).unwrap();
            drained(&owner, &id).await;
        }
    }
}
