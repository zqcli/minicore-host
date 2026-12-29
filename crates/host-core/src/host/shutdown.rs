use super::*;
use crate::agent::shutdown::creation_save_fault;
use futures_util::FutureExt;
use minicore_host_runtime::diagnostics::Context;
use std::panic::AssertUnwindSafe;
use tracing::{Instrument, instrument::WithSubscriber};

impl Host {
    fn notify_process(&self) {
        self.publish_host_state_owned();
        self.changed.notify_waiters();
        self.process_changed.notify_waiters();
    }

    pub fn shutdown(
        self: &Arc<Self>,
        c: &CallerContext,
        req: HostShutdownRequest,
    ) -> Result<HostShutdownReceipt, Fault> {
        self.shutdown_owned(Some(c), req)
    }

    pub(super) fn shutdown_owned(
        self: &Arc<Self>,
        caller: Option<&CallerContext>,
        req: HostShutdownRequest,
    ) -> Result<HostShutdownReceipt, Fault> {
        let exec = tokio::runtime::Handle::try_current().ok();
        let mode = self.mode;
        let ctx = Context {
            operation_id: Some(req.operation_id.clone()),
            ..self.diagnostic_context()
        };
        let mut span = Some(ctx.span());
        let accept = || {
            let mut s = self.lock_state();
            if s.lifecycle == HostLifecycle::Starting {
                return Err(Fault::new(
                    FaultKind::HostLifecycleUnavailable,
                    "Host init still running",
                ));
            }
            let (prev, first) = (
                (s.lifecycle, s.shutdown_strategy),
                s.shutdown_strategy.is_none(),
            );
            let escalate_failed = s.lifecycle == HostLifecycle::Stopping
                && s.shutdown_fault.is_some()
                && s.shutdown_task.is_none()
                && s.shutdown_strategy == Some(HostShutdownStrategy::Graceful)
                && req.strategy == HostShutdownStrategy::Force;
            let spawn_worker = first || escalate_failed;
            if spawn_worker && exec.is_none() {
                return Err(Fault::new(
                    FaultKind::HostLifecycleUnavailable,
                    "shutdown requires live Tokio runtime",
                ));
            }
            let force = s.shutdown_strategy == Some(HostShutdownStrategy::Force)
                || req.strategy == HostShutdownStrategy::Force;
            let strategy = if force {
                HostShutdownStrategy::Force
            } else {
                HostShutdownStrategy::Graceful
            };
            s.shutdown_strategy = Some(strategy);
            if s.lifecycle != HostLifecycle::Stopped {
                s.lifecycle = if force || s.lifecycle == HostLifecycle::Stopping {
                    HostLifecycle::Stopping
                } else {
                    HostLifecycle::Draining
                };
                self.access.set_host_lifecycle_owned(s.lifecycle);
            }
            let receipt = HostShutdownReceipt {
                host_id: self.id.clone(),
                host_incarnation: self.incarnation.clone(),
                operation_id: req.operation_id,
                result: HostShutdownResult {
                    strategy,
                    lifecycle: s.lifecycle,
                },
            };
            let diag = (prev.0 != HostLifecycle::Stopped
                && prev != (s.lifecycle, s.shutdown_strategy))
                .then(|| {
                    let phase = match s.lifecycle {
                        HostLifecycle::Draining => "draining",
                        HostLifecycle::Stopping => "stopping",
                        _ => "stopped",
                    };
                    self.lifecycle_record(
                        "host.shutdown_accepted",
                        phase,
                        mode,
                        Some(receipt.operation_id.clone()),
                    )
                });
            Ok((
                (s.lifecycle, s.agents.values().cloned().collect::<Vec<_>>()),
                receipt,
                diag,
                spawn_worker,
            ))
        };
        let (children, receipt, diag, spawn_worker) = match caller {
            Some(c) => self.access.accept(c, accept)?,
            None => self.access.accept_internal_owned(accept)?,
        };
        crate::diagnostics::emit(diag);
        if children.0 != HostLifecycle::Stopped {
            // No shutdown worker or child may start draining before revocation.
            self.access.revoke_all_automation();
            if let Some(extensions) = &self.configuration.snapshot().extensions {
                extensions.deactivate_all_automation();
            }
            if spawn_worker {
                let (owner, op) = (Arc::clone(self), receipt.operation_id.clone());
                // A fast failure must clear its own registered handle before a Force retry.
                let (start_tx, start_rx) = tokio::sync::oneshot::channel();
                let task = exec.expect("executor").spawn(
                    async move {
                        let _ = start_rx.await;
                        owner.run_shutdown(mode, op).await;
                    }
                    .instrument(span.take().expect("span"))
                    .with_current_subscriber(),
                );
                self.lock_state().shutdown_task = Some(task);
                let _ = start_tx.send(());
            }
            if receipt.result.strategy == HostShutdownStrategy::Force {
                self.configuration.supervisor.begin_force_shutdown();
            }
            let stopping = matches!(children.0, HostLifecycle::Stopping | HostLifecycle::Stopped);
            for c in children.1 {
                c.begin_host_shutdown_owned(stopping, Some(&receipt.operation_id));
            }
        }
        self.notify_process();
        Ok(receipt)
    }

    async fn run_shutdown(self: &Arc<Self>, mode: StorageMode, op: OperationId) {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let collaboration_changed = self.collaboration.changed.notified();
            tokio::pin!(collaboration_changed);
            collaboration_changed.as_mut().enable();
            let epoch_before = self.collaboration.handoff_epoch();
            let inflight_before = self.collaboration.inflight_work();
            let (lifecycle, force, children, creating, c_fault) = {
                let s = self.lock_state();
                let cf = s.creations.values().find_map(|r| {
                    creation_save_fault(&r.result.steps.agent)
                        .or_else(|| creation_save_fault(&r.result.steps.session))
                });
                (
                    s.lifecycle,
                    s.shutdown_strategy == Some(HostShutdownStrategy::Force),
                    s.agents.values().cloned().collect::<Vec<_>>(),
                    s.creating + s.deleting + s.directory_writes,
                    cf,
                )
            };
            let stopping = lifecycle == HostLifecycle::Stopping;
            if force {
                self.configuration.supervisor.begin_force_shutdown();
            }
            let (cfg_saving, cfg_fault) = self.configuration.status();
            let idle =
                creating == 0 && !cfg_saving && self.coordinate().rebind_reservations.is_empty();
            let (mut drained, mut quiescent, mut fault) = (idle, idle, c_fault.or(cfg_fault));
            for c in &children {
                c.begin_host_shutdown_owned(stopping, Some(&op));
                let st = c.shutdown_status_owned();
                (drained, quiescent, fault) = (
                    drained & st.drained,
                    quiescent & st.quiescent,
                    fault.or(st.fault),
                );
            }
            // Serialize the final lifecycle transition with admission. Only atomic
            // counters are read here: the collaboration mutex is never nested.
            let transitioned = self
                .access
                .accept_internal_owned(|| {
                    let mut s = self.lock_state();
                    if s.shutdown_fault != fault {
                        s.shutdown_fault = fault.clone();
                        self.process_changed.notify_waiters();
                    }
                    if lifecycle == HostLifecycle::Draining
                        && drained
                        && fault.is_none()
                        && s.lifecycle == HostLifecycle::Draining
                        && s.creating == 0
                        && s.directory_writes == 0
                        && s.deleting == 0
                        && inflight_before == 0
                        && self.collaboration.inflight_work() == 0
                        && self.collaboration.handoff_epoch() == epoch_before
                    {
                        s.lifecycle = HostLifecycle::Stopping;
                        self.access
                            .set_host_lifecycle_owned(HostLifecycle::Stopping);
                        return Ok(true);
                    }
                    Ok(false)
                })
                .expect("infallible lifecycle check");
            if transitioned {
                self.lifecycle_record("host.stopping", "stopping", mode, Some(op.clone()))
                    .emit();
                self.notify_process();
                continue;
            }
            if self.collaboration.handoff_epoch() != epoch_before {
                continue;
            }
            if stopping
                && self.collaboration.inflight_work() == 0
                && quiescent
                && fault.is_none()
                && self.complete_stopping(mode, &op, children).await
            {
                return;
            }
            self.publish_host_state_owned();
            tokio::select! {_ = notified=>{}, _=collaboration_changed=>{}}
        }
    }

    async fn complete_stopping(
        &self,
        mode: StorageMode,
        op: &OperationId,
        children: Vec<Arc<AgentOwner>>,
    ) -> bool {
        let watcher = self.lock_state().retirement_watch.take();
        if let Some(w) = watcher
            && w.await.is_err()
        {
            let fault = Fault::new(
                FaultKind::HostInternalUnexpected,
                "memory retirement owner panicked",
            )
            .ensure_diagnostic_id();
            self.lock_state().shutdown_fault = Some(fault.clone());
            self.shutdown_failure_record("retirement_join", mode, op, &fault)
                .emit();
            self.notify_process();
            return true;
        }
        for c in children {
            if let Err(err) = c.release_host_resources_owned(op).await {
                self.lock_state().shutdown_fault = Some(err.ensure_diagnostic_id());
                self.process_changed.notify_waiters();
                return false;
            }
        }
        self.remove_retired_agents_owned();
        self.finish_usage_on_shutdown().await;
        if let Ok(r) = self.resources_owned()
            && let Err(fault) = AssertUnwindSafe(async { r.shutdown().await })
                .catch_unwind()
                .await
                .unwrap_or_else(|_| {
                    Err(Fault::new(
                        FaultKind::HostInternalUnexpected,
                        "Host resource shutdown panicked",
                    ))
                })
        {
            let fault = fault.ensure_diagnostic_id();
            {
                let mut s = self.lock_state();
                s.shutdown_fault = Some(fault.clone());
                s.shutdown_task.take();
            }
            self.shutdown_failure_record("resources", mode, op, &fault)
                .emit();
            self.notify_process();
            return true;
        }
        self.resources_released.store(true, Ordering::Release);
        self.configuration.retire();
        drop(self.store.lock().expect("Host store mutex poisoned").take());
        {
            let mut s = self.lock_state();
            (s.lifecycle, s.shutdown_fault) = (HostLifecycle::Stopped, None);
            self.access.set_host_lifecycle_owned(HostLifecycle::Stopped);
            s.shutdown_task.take();
        }
        self.lifecycle_record("host.stopped", "stopped", mode, Some(op.clone()))
            .emit();
        self.notify_process();
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::future::BoxFuture;
    use std::time::Duration;

    struct FailFirstShutdown(AtomicBool);
    impl ResourceResolver for FailFirstShutdown {
        fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
            unreachable!()
        }
        fn resolve<'a>(&'a self, _: &'a SessionConfig) -> crate::ResourceFuture<'a> {
            unreachable!()
        }
        fn shutdown(&self) -> BoxFuture<'_, Result<(), Fault>> {
            Box::pin(async {
                if self.0.swap(false, Ordering::SeqCst) {
                    return Err(Fault::new(
                        FaultKind::HostLifecycleUnavailable,
                        "first shutdown failed",
                    ));
                }
                Ok(())
            })
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn force_restarts_worker_after_immediate_graceful_resource_failure() {
        let host = Host::memory(Arc::new(FailFirstShutdown(AtomicBool::new(true)))).unwrap();
        let control = host.process_control();
        let shutdown = |strategy| {
            control
                .shutdown(HostShutdownRequest {
                    operation_id: OperationId::new().unwrap(),
                    strategy,
                })
                .unwrap();
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            shutdown(HostShutdownStrategy::Graceful);
            let mut state = control.snapshot().unwrap();
            while state.shutdown_fault.is_none() {
                state = control.changed(&state).await.unwrap();
            }
            assert_eq!(state.lifecycle, HostLifecycle::Stopping);
            assert_eq!(
                state.shutdown_fault.as_ref().unwrap().message(),
                "first shutdown failed"
            );
            assert!(host.lock_state().shutdown_task.is_none());
            shutdown(HostShutdownStrategy::Force);
            while state.lifecycle != HostLifecycle::Stopped {
                state = control.changed(&state).await.unwrap();
            }
            assert_eq!(state.shutdown_strategy, Some(HostShutdownStrategy::Force));
            assert!(state.shutdown_fault.is_none());
        })
        .await
        .unwrap();
    }
}
