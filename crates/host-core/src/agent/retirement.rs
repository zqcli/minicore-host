use super::*;
use futures_util::FutureExt;

impl AgentOwner {
    /// Session closure owns its cleanup. Only this direct Agent may remove the
    /// registered child, after its real work and resources have retired.
    pub(crate) async fn reap_closed_sessions_owned(&self) {
        let children = {
            let state = self.state.lock().expect("Agent mutex poisoned");
            if state.deleting {
                return;
            }
            state
                .closing
                .iter()
                .filter(|id| {
                    !state.close_running.contains(*id) && !state.deleting_sessions.contains(*id)
                })
                .filter_map(|id| state.sessions.get(id))
                .cloned()
                .collect::<Vec<_>>()
        };
        for child in children {
            if !child.ready_for_memory_retirement_owned() {
                continue;
            }
            let claimed = {
                let mut state = self.state.lock().expect("Agent mutex poisoned");
                !state.deleting
                    && !state.deleting_sessions.contains(&child.id)
                    && state.closing.contains(&child.id)
                    && state.close_running.insert(child.id.clone())
            };
            if !claimed {
                continue;
            }
            // Only a settled closed Session can reach this release path; use
            // the same direct-owner reservation as explicit/internal close.
            let _ = self.retire_closed_memory_owned(&child, None).await;
            self.state
                .lock()
                .expect("Agent mutex poisoned")
                .close_running
                .remove(&child.id);
            self.changed.notify_waiters();
        }
        self.join_empty_owner_tasks().await;
        self.try_retire_empty_owned(None);
    }
    pub(super) async fn retire_closed_memory_owned(
        &self,
        child: &Arc<SessionController>,
        operation: Option<&OperationId>,
    ) -> Result<(), Fault> {
        child.release_closed_resources_owned().await?;
        self.reclaim_released_memory_owned(child, operation).await
    }

    pub(super) async fn reclaim_released_memory_owned(
        &self,
        child: &Arc<SessionController>,
        operation: Option<&OperationId>,
    ) -> Result<(), Fault> {
        if let Ok(host) = self.access.host_owned() {
            host.record_ephemeral_session_usage(child).await;
        }
        child.reclaim_released_memory_owned()?;
        self.remove_retired_session_owned(child, operation);
        Ok(())
    }

    async fn join_empty_owner_tasks(&self) {
        let tasks = {
            let mut state = self.state.lock().expect("Agent mutex poisoned");
            if state.deleting
                || !state.deleting_sessions.is_empty()
                || state.info.mode != StorageMode::Memory
                || !state.creation_committed
                || !state.sessions.is_empty()
                || state.creating != 0
                || state.record_work.is_some()
                || !state.close_running.is_empty()
                || state.retirement_joining
            {
                return;
            }
            let mut tasks = std::mem::take(&mut state.create_tasks)
                .into_values()
                .collect::<Vec<_>>();
            tasks.extend(std::mem::take(&mut state.close_tasks).into_values());
            tasks.extend(state.stop_task.take());
            tasks.extend(state.record_task.take());
            if tasks.is_empty() {
                return;
            }
            state.retirement_joining = true;
            tasks
        };
        let mut fault = None;
        for task in tasks {
            if task.await.is_err() {
                fault = Some(Fault::new(
                    FaultKind::AgentInternalUnexpected,
                    "Agent retirement task did not join cleanly",
                ));
            }
        }
        let mut state = self.state.lock().expect("Agent mutex poisoned");
        state.retirement_joining = false;
        let diagnostic = fault.as_ref().map(|fault| {
            self.resource_release_failure_record("retirement_join", state.info.mode, None, fault)
        });
        if fault.is_some() {
            state.info.metadata_fault = fault;
        }
        self.changed.notify_waiters();
        drop(state);
        crate::diagnostics::emit(diagnostic);
    }
    pub(super) fn remove_retired_session_owned(
        &self,
        child: &Arc<SessionController>,
        operation: Option<&OperationId>,
    ) {
        let removed = {
            let mut state = self.state.lock().expect("Agent mutex poisoned");
            if !state
                .sessions
                .get(&child.id)
                .is_some_and(|current| Arc::ptr_eq(current, child))
            {
                return;
            }
            if state.info.default_session_id.as_ref() == Some(&child.id) {
                state.info.default_session_id = None;
            }
            state.closing.remove(&child.id);
            state.sessions.remove(&child.id)
        };
        drop(removed);
        if let Ok(host) = self.access.host_owned() {
            host.discard_live_usage(&self.id, &child.id);
        }
        self.changed.notify_waiters();
        self.session_removed_record(&child.id, child.storage_mode(), operation)
            .emit();
    }
    /// Creation admission and this final retiring claim share AgentState. No
    /// request routed before the claim can publish into a retired owner later.
    pub(crate) fn try_retire_empty_owned(&self, operation: Option<&OperationId>) {
        let tasks = {
            let mut state = self.state.lock().expect("Agent mutex poisoned");
            if state.deleting
                || !state.deleting_sessions.is_empty()
                || state.info.mode != StorageMode::Memory
                || !state.creation_committed
                || !state.sessions.is_empty()
                || state.creating != 0
                || state.record_work.is_some()
                || state.info.metadata_fault.is_some()
                || !state.close_running.is_empty()
                || state.retirement_joining
                || state
                    .stop_task
                    .as_ref()
                    .is_some_and(|task| !task.is_finished())
                || state
                    .record_task
                    .as_ref()
                    .is_some_and(|task| !task.is_finished())
                || state.create_tasks.values().any(|task| !task.is_finished())
                || state.close_tasks.values().any(|task| !task.is_finished())
                || matches!(
                    state.info.lifecycle,
                    AgentLifecycle::Creating | AgentLifecycle::Retiring | AgentLifecycle::Retired
                )
            {
                return;
            } else {
                state.info.lifecycle = AgentLifecycle::Retiring;
                self.enabled.store(false, Ordering::SeqCst);
                let mut tasks = std::mem::take(&mut state.create_tasks)
                    .into_values()
                    .collect::<Vec<_>>();
                tasks.extend(std::mem::take(&mut state.close_tasks).into_values());
                tasks.extend(state.stop_task.take());
                tasks.extend(state.record_task.take());
                tasks
            }
        };
        self.lifecycle_record(
            "agent.retiring",
            "retiring",
            StorageMode::Memory,
            operation.cloned(),
        )
        .emit();
        for task in tasks {
            if !matches!(task.now_or_never(), Some(Ok(()))) {
                let fault = Fault::new(
                    FaultKind::AgentInternalUnexpected,
                    "Agent retirement task did not join cleanly",
                );
                self.state
                    .lock()
                    .expect("Agent mutex poisoned")
                    .info
                    .metadata_fault = Some(fault.clone());
                self.changed.notify_waiters();
                self.resource_release_failure_record(
                    "retirement_join",
                    StorageMode::Memory,
                    operation,
                    &fault,
                )
                .emit();
                return;
            }
        }
        drop(
            self.store
                .lock()
                .expect("Agent store mutex poisoned")
                .take(),
        );
        drop(
            self.root_lease
                .lock()
                .expect("Agent lease mutex poisoned")
                .take(),
        );
        drop(
            self.resources
                .lock()
                .expect("Agent resources mutex poisoned")
                .take(),
        );
        {
            let mut state = self.state.lock().expect("Agent mutex poisoned");
            state.creations.clear();
            state.public_creations.clear();
            state.controls.clear();
            state.info.default_session_id = None;
            state.resources_released = true;
            state.info.lifecycle = AgentLifecycle::Retired;
        }
        self.changed.notify_waiters();
        self.lifecycle_record(
            "agent.retired",
            "retired",
            StorageMode::Memory,
            operation.cloned(),
        )
        .emit();
    }
    pub(crate) fn memory_retirement_pending_owned(&self) -> bool {
        let (children, empty_pending) = {
            let state = self.state.lock().expect("Agent mutex poisoned");
            (
                state
                    .closing
                    .iter()
                    .filter_map(|id| state.sessions.get(id))
                    .cloned()
                    .collect::<Vec<_>>(),
                state.info.mode == StorageMode::Memory
                    && state.creation_committed
                    && state.sessions.is_empty()
                    && (state.creating != 0
                        || state.retirement_joining
                        || state.info.lifecycle == AgentLifecycle::Stopping),
            )
        };
        empty_pending
            || children
                .iter()
                .any(|child| child.storage_mode() == StorageMode::Memory)
    }
    pub(crate) fn retired_mode_owned(&self) -> Option<StorageMode> {
        let state = self.state.lock().expect("Agent mutex poisoned");
        (state.info.lifecycle == AgentLifecycle::Retired).then_some(state.info.mode)
    }
}
