use super::*;

pub(crate) struct AgentShutdownStatus {
    pub(crate) drained: bool,
    pub(crate) quiescent: bool,
    pub(crate) fault: Option<Fault>,
}

pub(crate) fn creation_save_fault(step: &CreateStep) -> Option<Fault> {
    match step {
        CreateStep::Failed { error }
            if matches!(
                error.kind(),
                Some(FaultKind::HostStorageUnavailable | FaultKind::SessionHistoryWriteFailed)
            ) =>
        {
            Some(error.clone())
        }
        _ => None,
    }
}

impl AgentOwner {
    pub(crate) fn begin_host_shutdown_owned(&self, force: bool, op: Option<&OperationId>) {
        let (children, diag) = {
            let mut s = self.lock_state();
            let strategy = if force {
                HostShutdownStrategy::Force
            } else {
                HostShutdownStrategy::Graceful
            };
            if matches!(s.host_shutdown_strategy, Some(HostShutdownStrategy::Force))
                || s.host_shutdown_strategy == Some(strategy)
            {
                return;
            }
            s.host_shutdown_strategy = Some(strategy);
            if force {
                self.enabled.store(false, Ordering::SeqCst);
                if !s.deleting
                    && !matches!(
                        s.info.lifecycle,
                        AgentLifecycle::Retiring | AgentLifecycle::Retired
                    )
                {
                    s.info.lifecycle = AgentLifecycle::Stopping;
                }
            }
            let children: Vec<_> = s.sessions.values().cloned().collect();
            let diag = self.lifecycle_record(
                "agent.host_shutdown_started",
                if force { "stopping" } else { "draining" },
                s.info.mode,
                op.cloned(),
            );
            (children, diag)
        };
        for c in children {
            c.begin_host_shutdown_owned(force);
        }
        self.changed.notify_waiters();
        diag.emit();
    }

    pub(crate) fn shutdown_status_owned(&self) -> AgentShutdownStatus {
        let meta_busy = self.metadata_io.try_lock().is_err();
        let (children, settled, fault) = {
            let s = self.lock_state();
            let fault = s
                .creations
                .values()
                .find_map(|r| creation_save_fault(&r.result.steps.session));
            let settled = !meta_busy
                && s.metadata_saving == 0
                && s.creating == 0
                && !s.retirement_joining
                && s.creation_committed
                && s.close_running.is_empty()
                && !s.deleting
                && s.deleting_sessions.is_empty();
            (
                s.sessions.values().cloned().collect::<Vec<_>>(),
                settled,
                fault,
            )
        };
        let mut res = AgentShutdownStatus {
            drained: settled,
            quiescent: settled,
            fault,
        };
        for c in children {
            let st = c.shutdown_status_owned();
            res.drained &= st.drained;
            res.quiescent &= st.quiescent;
            if res.fault.is_none() {
                res.fault = st.fault;
            }
        }
        res.drained &= res.fault.is_none();
        res.quiescent &= res.fault.is_none();
        res
    }

    pub(crate) async fn release_host_resources_owned(
        self: &Arc<Self>,
        op: &OperationId,
    ) -> Result<(), Fault> {
        let status = self.shutdown_status_owned();
        if !status.quiescent {
            return Err(status.fault.unwrap_or_else(|| {
                Fault::new(FaultKind::SessionBusy, "Agent owns shutdown work")
            }));
        }
        let (children, mode) = {
            let s = self.lock_state();
            if s.resources_released {
                return Ok(());
            }
            (
                s.sessions.values().cloned().collect::<Vec<_>>(),
                s.info.mode,
            )
        };
        for c in children {
            c.release_host_resources_owned().await?;
            if c.storage_mode() == StorageMode::Memory {
                self.reclaim_released_memory_owned(&c, Some(op)).await?;
            }
        }
        let tasks = AgentOwner::take_background_tasks(&mut self.lock_state());
        for t in tasks {
            t.await
                .map_err(|_| {
                    Fault::new(FaultKind::AgentInternalUnexpected, "shutdown task panicked")
                })
                .inspect_err(|f| {
                    self.resource_release_failure_record("shutdown_join", mode, Some(op), f)
                        .emit()
                })?;
        }
        self.release_owner_handles();
        let mut s = self.lock_state();
        s.resources_released = true;
        if s.info.mode == StorageMode::Memory {
            s.creations.clear();
            s.info.default_session_id = None;
            s.info.lifecycle = AgentLifecycle::Retired;
        } else if !matches!(
            s.info.lifecycle,
            AgentLifecycle::Retiring | AgentLifecycle::Retired
        ) {
            s.info.lifecycle = AgentLifecycle::Stopped;
        }
        self.changed.notify_waiters();
        let phase = match s.info.lifecycle {
            AgentLifecycle::Creating => "creating",
            AgentLifecycle::Active => "active",
            AgentLifecycle::Stopping => "stopping",
            AgentLifecycle::Stopped => "stopped",
            AgentLifecycle::Retiring => "retiring",
            AgentLifecycle::Retired => "retired",
        };
        let event = if s.info.mode == StorageMode::Memory {
            "agent.retired"
        } else {
            "agent.resources_released"
        };
        let diag = self.lifecycle_record(event, phase, s.info.mode, Some(op.clone()));
        drop(s);
        diag.emit();
        Ok(())
    }
}
