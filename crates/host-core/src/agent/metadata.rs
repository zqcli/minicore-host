use super::*;
use crate::persistence::disk;
use crate::storage::{AgentConfiguration, AgentData};
use minicore_host_runtime::diagnostics::Context;

#[cfg(test)]
pub(crate) struct AgentMetadataSaveGate {
    pub(crate) entered: tokio::sync::Semaphore,
    pub(crate) release: tokio::sync::Semaphore,
}

struct AgentMetadataGuard(Arc<AgentOwner>);
impl Drop for AgentMetadataGuard {
    fn drop(&mut self) {
        let mut s = self.0.lock_state();
        s.metadata_saving = s.metadata_saving.saturating_sub(1);
        drop(s);
        self.0.changed.notify_waiters();
    }
}

enum MetadataPlan {
    Immediate(Box<(AgentInfo, crate::diagnostics::Record)>),
    Pending(tokio::sync::oneshot::Receiver<Result<AgentInfo, Fault>>),
}

pub(super) struct IoGuard<'a>(
    Option<tokio::sync::MutexGuard<'a, ()>>,
    &'a tokio::sync::Notify,
);
impl Drop for IoGuard<'_> {
    fn drop(&mut self) {
        self.0.take();
        self.1.notify_waiters();
    }
}

fn err(kind: FaultKind, msg: impl Into<String>) -> Fault {
    Fault::new(kind, msg)
}
fn next_rev(rev: ConfigRevision) -> Result<ConfigRevision, Fault> {
    rev.checked_add(1)
        .ok_or_else(|| err(FaultKind::AgentInternalUnexpected, "revision exhausted"))
}

impl AgentOwner {
    pub(super) fn writable(s: &AgentState) -> Result<(), Fault> {
        if !matches!(
            s.info.lifecycle,
            AgentLifecycle::Active | AgentLifecycle::Stopped
        ) {
            return Err(err(
                FaultKind::AgentLifecycleUnavailable,
                "metadata cannot change during creation or stop",
            ));
        }
        Ok(())
    }
    pub(super) async fn lock_metadata_io(&self) -> IoGuard<'_> {
        IoGuard(Some(self.metadata_io.lock().await), &self.changed)
    }
    fn commit_mem(&self, s: &mut AgentState, next: AgentInfo) -> AgentInfo {
        // Lifecycle and deletion may advance while the metadata save is in flight.
        s.info.name = next.name;
        s.info.config = next.config;
        s.info.configuration_source = next.configuration_source;
        s.info.config_revision = next.config_revision;
        *self.agent_prompts.lock().expect("prompts poisoned") = (
            s.info.config.role.clone(),
            s.info.config.instructions.clone(),
        );
        self.changed.notify_waiters();
        s.info.clone()
    }
    fn record_for(&self, info: &AgentInfo) -> Result<AgentRecord, Fault> {
        let cfg = AgentConfiguration::from_values(
            info.name.clone(),
            info.config.clone(),
            info.configuration_source.clone(),
        )
        .map_err(|e| err(FaultKind::AgentConfigInvalid, e.to_string()))?;
        let d = AgentData {
            configuration: cfg,
            mode: info.mode,
            config_revision: info.config_revision,
        };
        Ok(AgentRecord::new(self.id.clone(), self.host_id.clone(), d))
    }
    pub(super) async fn commit_change(
        &self,
        expected: ConfigRevision,
        next: AgentInfo,
        op: Option<&OperationId>,
    ) -> Result<AgentInfo, Fault> {
        let ctx = Context {
            operation_id: op.cloned(),
            ..self.diagnostic_context()
        };
        if let Some(store) = self.store() {
            let saved = self.record_for(&next)?;
            #[cfg(test)]
            let gate = self.lock_state().metadata_save_gate.clone();
            #[cfg(test)]
            if let Some(gate) = gate {
                gate.entered.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
            }
            if let Err(e) = disk(FaultKind::HostStorageUnavailable, move || {
                store.save(&saved)
            })
            .await
            {
                self.metadata_result_record(ctx, &self.configuration_info_owned(), Some(&e))
                    .emit();
                return Err(e);
            }
        }
        let (c, d) = {
            let mut s = self.lock_state();
            if s.info.config_revision != expected {
                return Err(err(
                    FaultKind::AgentConfigConflict,
                    "revision changed while saving",
                ));
            }
            let c = self.commit_mem(&mut s, next);
            (c.clone(), self.metadata_result_record(ctx, &c, None))
        };
        d.emit();
        Ok(c)
    }
    fn metadata_executor(&self, state: &AgentState) -> Result<tokio::runtime::Handle, Fault> {
        state
            .executor
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
            .ok_or_else(|| {
                err(
                    FaultKind::AgentLifecycleUnavailable,
                    "missing Tokio runtime",
                )
            })
    }
    fn stage_cfg_inner(
        &self,
        s: &AgentState,
        expected: ConfigRevision,
        name: String,
        cfg: AgentConfig,
    ) -> Result<AgentInfo, Fault> {
        Self::writable(s)?;
        if s.info.configuration_source.is_some() {
            return Err(err(
                FaultKind::AgentConfigConflict,
                "managed by config file; edit and reload",
            ));
        }
        if s.info.config_revision != expected {
            return Err(err(FaultKind::AgentConfigConflict, "configuration changed"));
        }
        Ok(AgentInfo {
            name,
            config: cfg,
            config_revision: next_rev(expected)?,
            ..s.info.clone()
        })
    }
    #[cfg(test)]
    fn stage_cfg(
        &self,
        caller: &CallerContext,
        expected: ConfigRevision,
        name: String,
        cfg: AgentConfig,
    ) -> Result<AgentInfo, Fault> {
        self.access.accept_business(caller, || {
            self.stage_cfg_inner(&self.lock_state(), expected, name, cfg)
        })
    }
    fn patch_cfg(
        &self,
        caller: &CallerContext,
        expected: ConfigRevision,
        patch: &AgentConfigPatch,
    ) -> Result<(AgentInfo, AgentConfig), Fault> {
        let orig = self.info(caller)?;
        if orig.config_revision != expected {
            return Err(err(
                FaultKind::AgentConfigConflict,
                "Agent configuration revision changed",
            ));
        }
        let cfg = orig
            .config
            .apply_patch(patch)
            .map_err(|e| err(FaultKind::AgentConfigInvalid, e.to_string()))?;
        Ok((orig, cfg))
    }
    pub(crate) async fn update_control(
        self: &Arc<Self>,
        caller: &CallerContext,
        req: AgentUpdateRequest,
    ) -> Result<AgentUpdateReceipt, Fault> {
        req.changes
            .validate()
            .map_err(|e| err(FaultKind::AgentConfigInvalid, e.to_string()))?;
        let expected = req.expected_config_revision;
        let (orig, mut cand) = self.patch_cfg(caller, expected, &req.changes.config)?;
        let name = req.changes.name.unwrap_or(orig.name);
        if name.trim().is_empty() || name.contains('\0') {
            return Err(err(
                FaultKind::AgentConfigInvalid,
                "Agent name must not be blank",
            ));
        }
        let validation =
            crate::runtime_resources::external_agent_config::ConfigValidation::acquire(
                self.resources_owned()?,
            )?;
        let rt = tokio::runtime::Handle::try_current().map_err(|_| {
            err(
                FaultKind::AgentLifecycleUnavailable,
                "missing Tokio runtime",
            )
        })?;
        let cfg = async {
            crate::runtime_resources::external_agent_config::normalize(
                validation.extensions.as_deref(),
                &cand.source,
                &mut cand.external_agent,
            )
            .await?;
            let resolver = validation.resolver.clone();
            rt.spawn_blocking(move || resolver.prepare_agent_config(cand))
                .await
                .map_err(|_| {
                    err(
                        FaultKind::AgentInternalUnexpected,
                        "validation task panicked",
                    )
                })?
        }
        .await
        .inspect_err(|f| {
            self.metadata_refusal_record(Some(req.operation_id.clone()), f)
                .emit()
        })?;
        let op = req.operation_id;
        let plan = self.access.accept_business(caller, || {
            let host = self.access.host_owned()?;
            let gate = host.coordinate();
            gate.ensure_unpinned(&self.id)?;
            validation.check_current(FaultKind::AgentConfigConflict)?;
            let mut s = self.lock_state();
            let next = self.stage_cfg_inner(&s, expected, name.clone(), cfg.clone())?;
            if self.store().is_none() {
                let ctx = Context {
                    operation_id: Some(op.clone()),
                    ..self.diagnostic_context()
                };
                let c = self.commit_mem(&mut s, next);
                let d = self.metadata_result_record(ctx, &c, None);
                return Ok(MetadataPlan::Immediate(Box::new((c, d))));
            }
            let rt = self.metadata_executor(&s)?;
            s.metadata_saving += 1;
            let prev = s.metadata_task.take();
            let (tx, rx) = tokio::sync::oneshot::channel();
            let (owner, op_owned) = (Arc::clone(self), op.clone());
            s.metadata_task = Some(
                rt.spawn(
                    async move {
                        let _guard = AgentMetadataGuard(Arc::clone(&owner));
                        if let Some(p) = prev {
                            let _ = p.await;
                        }
                        let _io = owner.lock_metadata_io().await;
                        let res = async {
                            validation.check_current(FaultKind::AgentConfigConflict)?;
                            let next = {
                                let s = owner.lock_state();
                                owner.stage_cfg_inner(&s, expected, name, cfg)?
                            };
                            owner.commit_change(expected, next, Some(&op_owned)).await
                        }
                        .await;
                        let _ = tx.send(res);
                    }
                    .with_current_subscriber(),
                ),
            );
            Ok(MetadataPlan::Pending(rx))
        })?;
        let committed = match plan {
            MetadataPlan::Immediate(boxed) => {
                let (info, diag) = *boxed;
                diag.emit();
                info
            }
            MetadataPlan::Pending(rx) => rx.await.map_err(|_| {
                err(
                    FaultKind::AgentInternalUnexpected,
                    "metadata owner ended without a result",
                )
            })??,
        };
        let result = MetadataUpdateResult::Committed {
            config_revision: committed.config_revision,
        };
        Ok(AgentUpdateReceipt {
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            agent_id: self.id.clone(),
            operation_id: op,
            result,
        })
    }
    #[cfg(test)]
    pub(crate) fn set_metadata_save_gate_for_test(&self, gate: Option<Arc<AgentMetadataSaveGate>>) {
        self.lock_state().metadata_save_gate = gate;
    }
    #[cfg(test)]
    pub(crate) fn update(
        self: &Arc<Self>,
        caller: &CallerContext,
        expected: u64,
        patch: &AgentConfigPatch,
    ) -> Result<AgentInfo, Fault> {
        if self.store().is_some() {
            return Err(err(
                FaultKind::HostMethodUnavailable,
                "persistent requires async",
            ));
        }
        let (orig, cand) = self.patch_cfg(caller, expected, patch)?;
        let cfg = self
            .resources_owned()?
            .current()?
            .prepare_agent_config(cand)
            .inspect_err(|f| self.metadata_refusal_record(None, f).emit())?;
        let next = self.stage_cfg(caller, expected, orig.name, cfg)?;
        let mut s = self.lock_state();
        Ok(self.commit_mem(&mut s, next))
    }
}
