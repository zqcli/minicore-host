use super::*;
use futures_util::FutureExt;

impl AgentOwner {
    fn empty_retire_ready(&self, s: &AgentState) -> bool {
        !s.deleting
            && s.deleting_sessions.is_empty()
            && s.info.mode == StorageMode::Memory
            && s.creation_committed
            && self.session_handles().is_empty()
            && s.creating == 0
            && s.metadata_saving == 0
            && s.close_running.is_empty()
            && !s.retirement_joining
    }
    pub(crate) async fn reap_closed_sessions_owned(&self) {
        let children: Vec<_> = {
            let s = self.lock_state();
            if s.deleting {
                return;
            }
            s.closing
                .iter()
                .filter(|id| !s.close_running.contains(*id) && !s.deleting_sessions.contains(*id))
                .filter_map(|id| self.session(id).ok())
                .collect()
        };
        for child in children {
            if !child.ready_for_memory_retirement_owned() {
                continue;
            }
            let claimed = {
                let mut s = self.lock_state();
                !s.deleting
                    && !s.deleting_sessions.contains(&child.id)
                    && s.closing.contains(&child.id)
                    && s.close_running.insert(child.id.clone())
            };
            if !claimed {
                continue;
            }
            let _ = self.retire_closed_memory_owned(&child, None).await;
            self.lock_state().close_running.remove(&child.id);
            self.changed.notify_waiters();
        }
        self.join_empty_owner_tasks().await;
        self.try_retire_empty_owned(None);
    }
    pub(super) async fn retire_closed_memory_owned(
        &self,
        child: &Arc<SessionController>,
        op: Option<&OperationId>,
    ) -> Result<(), Fault> {
        child.release_closed_resources_owned().await?;
        self.reclaim_released_memory_owned(child, op).await
    }
    pub(super) async fn reclaim_released_memory_owned(
        &self,
        child: &Arc<SessionController>,
        op: Option<&OperationId>,
    ) -> Result<(), Fault> {
        if let Ok(host) = self.access.host_owned() {
            host.record_ephemeral_session_usage(child).await;
        }
        child.reclaim_released_memory_owned()?;
        self.remove_retired_session_owned(child, op);
        Ok(())
    }
    async fn join_empty_owner_tasks(&self) {
        let tasks = {
            let Ok(host) = self.access.host_owned() else {
                return;
            };
            let gate = host.coordinate();
            if gate.ensure_removable(&self.id).is_err() {
                return;
            }
            let mut s = self.lock_state();
            if !self.empty_retire_ready(&s) {
                return;
            }
            let tasks = AgentOwner::take_background_tasks(&mut s);
            if tasks.is_empty() {
                return;
            }
            s.retirement_joining = true;
            tasks
        };
        let mut fault = None;
        for t in tasks {
            if t.await.is_err() {
                fault = Some(Fault::new(
                    FaultKind::AgentInternalUnexpected,
                    "retirement task panicked",
                ));
            }
        }
        let mut s = self.lock_state();
        s.retirement_joining = false;
        let diag = fault
            .as_ref()
            .map(|f| self.resource_release_failure_record("retirement_join", s.info.mode, None, f));
        self.changed.notify_waiters();
        drop(s);
        crate::diagnostics::emit(diag);
    }
    pub(super) fn remove_retired_session_owned(
        &self,
        child: &Arc<SessionController>,
        op: Option<&OperationId>,
    ) {
        {
            let mut s = self.lock_state();
            if !self
                .access
                .host_owned()
                .is_ok_and(|h| h.remove_session(child))
            {
                return;
            }
            s.closing.remove(&child.id);
            s.creations.remove(&child.id);
        }
        self.changed.notify_waiters();
        if let Ok(host) = self.access.host_owned() {
            host.collaboration.remove_session_state(&child.id);
        }
        self.session_removed_record(&child.id, child.storage_mode(), op)
            .emit();
    }
    pub(crate) fn try_retire_empty_owned(&self, op: Option<&OperationId>) {
        let tasks = {
            let Ok(host) = self.access.host_owned() else {
                return;
            };
            let gate = host.coordinate();
            if gate.ensure_removable(&self.id).is_err() {
                return;
            }
            let mut s = self.lock_state();
            if !self.empty_retire_ready(&s)
                || s.stop_task.as_ref().is_some_and(|t| !t.is_finished())
                || s.create_tasks.values().any(|t| !t.is_finished())
                || s.close_tasks.values().any(|t| !t.is_finished())
                || matches!(
                    s.info.lifecycle,
                    AgentLifecycle::Creating | AgentLifecycle::Retiring | AgentLifecycle::Retired
                )
            {
                return;
            }
            s.info.lifecycle = AgentLifecycle::Retiring;
            self.enabled.store(false, Ordering::SeqCst);
            AgentOwner::take_background_tasks(&mut s)
        };
        self.lifecycle_record(
            "agent.retiring",
            "retiring",
            StorageMode::Memory,
            op.cloned(),
        )
        .emit();
        for t in tasks {
            if !matches!(t.now_or_never(), Some(Ok(()))) {
                let f = Fault::new(
                    FaultKind::AgentInternalUnexpected,
                    "retirement task panicked",
                );
                self.changed.notify_waiters();
                self.resource_release_failure_record(
                    "retirement_join",
                    StorageMode::Memory,
                    op,
                    &f,
                )
                .emit();
                return;
            }
        }
        self.release_owner_handles();
        {
            let mut s = self.lock_state();
            s.creations.clear();
            s.resources_released = true;
            s.info.lifecycle = AgentLifecycle::Retired;
        }
        self.changed.notify_waiters();
        self.lifecycle_record("agent.retired", "retired", StorageMode::Memory, op.cloned())
            .emit();
    }
    pub(crate) fn memory_retirement_pending_owned(&self) -> bool {
        let (children, empty_pending) = {
            let s = self.lock_state();
            let children: Vec<_> = s
                .closing
                .iter()
                .filter_map(|id| self.session(id).ok())
                .collect();
            let empty = s.info.mode == StorageMode::Memory
                && s.creation_committed
                && self.session_handles().is_empty()
                && (s.creating != 0
                    || s.retirement_joining
                    || s.info.lifecycle == AgentLifecycle::Stopping);
            (children, empty)
        };
        empty_pending
            || children
                .iter()
                .any(|c| c.storage_mode() == StorageMode::Memory)
    }
    pub(crate) fn retired_mode_owned(&self) -> Option<StorageMode> {
        let s = self.lock_state();
        (s.info.lifecycle == AgentLifecycle::Retired).then_some(s.info.mode)
    }
}
