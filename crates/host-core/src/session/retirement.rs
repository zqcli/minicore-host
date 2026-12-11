//! Session host shutdown, resource retirement, quiescence waits, and memory reclamation.
use super::*;
use crate::MemoryHistory;

pub(crate) struct SessionShutdownStatus {
    pub(crate) drained: bool,
    pub(crate) quiescent: bool,
    pub(crate) fault: Option<Fault>,
}

impl SessionController {
    pub(in crate::session) fn resources_owned(&self) -> Result<Arc<dyn ResourceResolver>, Fault> {
        self.resources
            .lock()
            .expect("Session resources mutex poisoned")
            .clone()
            .ok_or_else(|| {
                err(
                    FaultKind::HostLifecycleUnavailable,
                    "Session resources have been retired",
                )
            })
    }
    pub(in crate::session) fn store_owned(&self) -> Option<SessionStore> {
        self.store
            .lock()
            .expect("Session store mutex poisoned")
            .clone()
    }
    pub(in crate::session) fn ensure_visible(&self) -> Result<(), Fault> {
        if self
            .state
            .lock()
            .expect("Session mutex poisoned")
            .lifecycle
            .reclaimed
        {
            Err(err(
                FaultKind::AgentSessionNotFound,
                "memory Session has been reclaimed",
            ))
        } else {
            Ok(())
        }
    }

    pub(crate) fn begin_host_shutdown_owned(&self, force: bool) {
        let (handle, record) = {
            let mut state = self.lock();
            if state.lifecycle.host_draining && (!force || state.lifecycle.host_stopping) {
                return;
            }
            let claimed = force
                && state
                    .runner
                    .active
                    .as_ref()
                    .is_some_and(runner::ActiveTurn::is_cancellable);
            state.lifecycle.host_draining = true;
            state.lifecycle.host_stopping |= force;
            if force {
                Self::cancel_compaction_locked(&mut state);
                state.team.seal_root();
            }
            let handle = if state.lifecycle.host_stopping {
                clear_inbox(&mut state);
                state.runner.active.as_mut().and_then(|active| {
                    active
                        .claim_cancel()
                        .or_else(|| Some(active.cancellation.clone()))
                })
            } else {
                None
            };
            self.publish(&mut state);
            let record = self.cancel_claim_record(&state, claimed, "host_force", None, true);
            (handle, record)
        };
        diagnostic::emit(record);
        if let Some(h) = handle {
            h.cancel();
        }
        self.handoff_delegation_owned();
    }

    pub(crate) fn shutdown_status_owned(&self) -> SessionShutdownStatus {
        let s = self.lock();
        let settled = Self::work_settled(&s);
        let save_fault = settled
            .then(|| Self::ensure_history_saved(&s).err())
            .flatten();
        let quiescent = settled && save_fault.is_none();
        let drained = quiescent && !s.inbox.has_any_input();
        let fault = s
            .lifecycle
            .close_fault
            .clone()
            .or_else(|| {
                s.runner
                    .active
                    .as_ref()
                    .and_then(|a| a.tool_cleanup.fault.clone())
            })
            .or(save_fault)
            .or_else(|| {
                (!drained)
                    .then(|| s.lifecycle.block_reason.clone())
                    .flatten()
            });
        SessionShutdownStatus {
            drained,
            quiescent,
            fault,
        }
    }

    pub(in crate::session) fn ensure_history_saved(s: &SessionState) -> Result<(), Fault> {
        if let Some(fault) = s.lifecycle.block_reason.as_ref()
            && fault.kind() == Some(FaultKind::SessionHistoryWriteFailed)
        {
            return Err(fault.clone());
        }
        if s.transcript.flushed_position != s.transcript.position {
            return Err(err(
                FaultKind::SessionBusy,
                "Session still owns unconfirmed history",
            ));
        }
        Ok(())
    }

    pub(in crate::session) fn work_settled(s: &SessionState) -> bool {
        s.runner.active.is_none()
            && s.compactor.active.is_none()
            && !s.runner.preparing
            && !s.runner.driver_running
            && !s.metadata.activity_saving
            && s.metadata.update_saving == 0
            && s.lifecycle.close_fault.is_none()
            && !s.team.handoff_pending
            && s.team.active_child.is_none()
    }

    pub(crate) async fn release_host_resources_owned(self: &Arc<Self>) -> Result<(), Fault> {
        if let Ok(resolver) = self.resources_owned() {
            resolver.close_external_session(&self.id);
        }
        self.release_resources(false).await?;
        drop(
            self.store
                .lock()
                .expect("Session store mutex poisoned")
                .take(),
        );
        self.scope_root_closed_owned();
        Ok(())
    }

    pub(crate) fn release_closed_immediately_owned(self: &Arc<Self>) -> Result<bool, Fault> {
        if (self.backend.as_ref() as &dyn std::any::Any)
            .downcast_ref::<MemoryHistory>()
            .is_none()
        {
            return Ok(false);
        }
        let tasks = {
            let mut s = self.lock();
            if s.lifecycle.reclaimed {
                return Ok(true);
            }
            if s.info.mode != StorageMode::Memory
                || s.lifecycle.lifecycle != SessionLifecycle::Closed
                || s.lifecycle.releasing
                || !Self::work_settled(&s)
                || [
                    &s.runner.driver_task,
                    &s.runner.load_task,
                    &s.runner.append_task,
                    &s.metadata.activity_task,
                    &s.metadata.update_task,
                    &s.compactor.task,
                ]
                .into_iter()
                .any(|t| t.as_ref().is_some_and(|h| !h.is_finished()))
            {
                return Ok(false);
            }
            s.transcript.cold_cache = None;
            s.lifecycle.releasing = true;
            take_worker_tasks(&mut s)
        };
        for task in tasks.into_iter().flatten() {
            if !matches!(task.now_or_never(), Some(Ok(()))) {
                return Err(self.fail_release(err(
                    FaultKind::SessionInternalUnexpected,
                    "memory Session worker did not retire normally",
                )));
            }
        }
        self.drop_handles_and_mark_released(false);
        self.scope_root_closed_owned();
        Ok(true)
    }

    pub(crate) fn reclaim_released_memory_owned(&self) -> Result<(), Fault> {
        {
            let s = self.lock();
            if s.info.mode != StorageMode::Memory || !s.lifecycle.released || s.lifecycle.releasing
            {
                return Err(err(
                    FaultKind::SessionBusy,
                    "memory reclamation requires completed resource retirement",
                ));
            }
        }
        self.reclaim_bodies();
        Ok(())
    }

    pub(crate) async fn release_closed_resources_owned(self: &Arc<Self>) -> Result<(), Fault> {
        self.release_resources(true).await?;
        self.scope_root_closed_owned();
        Ok(())
    }

    pub(crate) fn ready_for_memory_retirement_owned(&self) -> bool {
        let s = self.lock();
        s.info.mode == StorageMode::Memory
            && s.lifecycle.lifecycle == SessionLifecycle::Closed
            && Self::work_settled(&s)
    }

    pub(in crate::session) fn reclaim_bodies(&self) {
        let retired = {
            let mut s = self.lock();
            s.lifecycle.reclaimed = true;
            s.compactor.finished_manual.clear();
            let retired = (
                std::mem::take(&mut s.live_output.turns),
                std::mem::replace(
                    &mut s.live_output.edits,
                    crate::workspace::EditJournal::new(self.id.clone()),
                ),
                std::mem::take(&mut s.inbox.messages),
                std::mem::take(&mut s.runner.completed),
                std::mem::take(&mut s.runner.completion_order),
            );
            s.transcript.release_cold_ram();
            s.compactor.last = None;
            s.runner.last_visible_result = None;
            self.publish(&mut s);
            retired
        };
        drop(retired);
    }

    pub(in crate::session) async fn release_resources(
        self: &Arc<Self>,
        closed_memory: bool,
    ) -> Result<(), Fault> {
        let tasks = {
            let mut s = self.lock();
            if closed_memory {
                if (s.info.mode != StorageMode::Memory && !s.lifecycle.deleting)
                    || s.lifecycle.lifecycle != SessionLifecycle::Closed
                {
                    return Err(err(
                        FaultKind::SessionBusy,
                        "release requires closed memory or explicitly deleted persistent ownership",
                    ));
                }
            } else if !s.lifecycle.host_draining
                || (!s.lifecycle.host_stopping && s.inbox.has_any_input())
            {
                return Err(err(
                    FaultKind::SessionBusy,
                    "Session retirement has no accepted shutdown fence",
                ));
            }
            if s.lifecycle.released {
                return Ok(());
            }
            if s.lifecycle.releasing || !Self::work_settled(&s) {
                return Err(s
                    .runner
                    .active
                    .as_ref()
                    .and_then(|a| a.tool_cleanup.fault.clone())
                    .unwrap_or_else(|| {
                        err(
                            FaultKind::SessionBusy,
                            "Session still owns execution, saving, or retirement work",
                        )
                    }));
            }
            Self::ensure_history_saved(&s)?;
            s.transcript.cold_cache = None;
            s.lifecycle.releasing = true;
            take_worker_tasks(&mut s)
        };
        for task in tasks.into_iter().flatten() {
            if task.await.is_err() {
                return Err(self.fail_release(err(
                    FaultKind::SessionInternalUnexpected,
                    "Session worker did not retire normally",
                )));
            }
        }
        let released = AssertUnwindSafe(self.backend.release())
            .catch_unwind()
            .await
            .unwrap_or_else(|_| {
                Err(err(
                    FaultKind::SessionInternalUnexpected,
                    "history resource retirement panicked",
                ))
            });
        if let Err(fault) = released {
            return Err(self.fail_release(fault));
        }
        self.drop_handles_and_mark_released(true);
        Ok(())
    }

    fn fail_release(&self, fault: Fault) -> Fault {
        let mut s = self.lock();
        s.lifecycle.releasing = false;
        s.lifecycle.close_fault = Some(fault.clone());
        self.publish(&mut s);
        fault
    }

    fn drop_handles_and_mark_released(&self, publish: bool) {
        let store = self
            .store
            .lock()
            .expect("Session store mutex poisoned")
            .take();
        let lease = self
            .root_lease
            .lock()
            .expect("Session lease mutex poisoned")
            .take();
        let resources = self
            .resources
            .lock()
            .expect("Session resources mutex poisoned")
            .take();
        drop((store, lease, resources));
        let mut s = self.lock();
        s.lifecycle.releasing = false;
        s.lifecycle.released = true;
        s.lifecycle.residency = Residency::Unloaded;
        s.lifecycle.load_id = None;
        if publish {
            self.publish(&mut s);
        }
    }

    pub(crate) fn is_quiescent_owned(&self) -> bool {
        let s = self.lock();
        s.runner.active.is_none()
            && !s.runner.preparing
            && !s.runner.driver_running
            && s.compactor.active.is_none()
            && !s.metadata.activity_saving
            && s.metadata.update_saving == 0
            && !s.team.handoff_pending
    }

    pub(crate) async fn wait_quiescent_owned(&self) {
        let mut snapshots = self.snapshots.subscribe();
        loop {
            if self.is_quiescent_owned() {
                return;
            }
            if snapshots.changed().await.is_err() {
                return;
            }
        }
    }
}

fn take_worker_tasks(s: &mut SessionState) -> [Option<tokio::task::JoinHandle<()>>; 6] {
    [
        s.runner.driver_task.take(),
        s.runner.load_task.take(),
        s.runner.append_task.take(),
        s.metadata.activity_task.take(),
        s.metadata.update_task.take(),
        s.compactor.task.take(),
    ]
}
