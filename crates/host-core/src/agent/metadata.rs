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
    pub(super) fn persisted_default(
        &self,
        id: &Option<SessionId>,
    ) -> Result<Option<SessionId>, Fault> {
        let Some(id) = id.as_ref() else {
            return Ok(None);
        };
        match self.session(id) {
            Ok(c) if c.storage_mode() == StorageMode::Memory => Ok(None),
            Ok(_) => Ok(Some(id.clone())),
            Err(_) => Err(err(
                FaultKind::AgentDefaultSessionUnavailable,
                "unavailable default must change before saving metadata",
            )),
        }
    }
    fn commit_mem(&self, s: &mut AgentState, next: AgentInfo) -> AgentInfo {
        // Lifecycle and deletion may advance while the metadata save is in flight.
        s.info.name = next.name;
        s.info.config = next.config;
        s.info.configuration_source = next.configuration_source;
        s.info.config_revision = next.config_revision;
        s.info.default_session_id = next.default_session_id;
        *self.agent_prompts.lock().expect("prompts poisoned") = (
            s.info.config.role.clone(),
            s.info.config.instructions.clone(),
        );
        self.changed.notify_waiters();
        s.info.clone()
    }
    pub(super) async fn save_default_on_create(
        &self,
        pdef: Option<SessionId>,
    ) -> Result<(), Fault> {
        let Some(store) = self.store() else {
            return Ok(());
        };
        let _io = self.metadata_io.lock().await;
        let rec = self.record_for(&self.configuration_info_owned(), pdef)?;
        let saved = rec.clone();
        disk(FaultKind::HostStorageUnavailable, move || {
            store.save(&saved)
        })
        .await?;
        self.lock_state().record_base = Some(rec);
        Ok(())
    }
    fn record_for(&self, info: &AgentInfo, pdef: Option<SessionId>) -> Result<AgentRecord, Fault> {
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
            default_session_id: pdef,
        };
        Ok(AgentRecord::new(self.id.clone(), self.host_id.clone(), d))
    }
    pub(super) async fn commit_change(
        &self,
        expected: ConfigRevision,
        next: AgentInfo,
        pdef: Option<SessionId>,
        op: Option<&OperationId>,
        sid: Option<&SessionId>,
    ) -> Result<AgentInfo, Fault> {
        let ctx = Context {
            operation_id: op.cloned(),
            session_id: sid.cloned(),
            ..self.diagnostic_context()
        };
        let rec = if let Some(store) = self.store() {
            let rec = self.record_for(&next, pdef)?;
            let saved = rec.clone();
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
            Some(rec)
        } else {
            None
        };
        let (c, d) = {
            let mut s = self.lock_state();
            if rec.is_some() && s.info.config_revision != expected {
                return Err(err(
                    FaultKind::AgentConfigConflict,
                    "revision changed while saving",
                ));
            }
            if let Some(r) = rec {
                s.record_base = Some(r);
            }
            let c = self.commit_mem(&mut s, next);
            (c.clone(), self.metadata_result_record(ctx, &c, None))
        };
        d.emit();
        Ok(c)
    }
    fn prep_default_inner(
        &self,
        s: &AgentState,
        target: Option<SessionId>,
        pdef: Option<SessionId>,
    ) -> Result<(ConfigRevision, AgentInfo, Option<SessionId>), Fault> {
        Self::writable(s)?;
        if target
            .as_ref()
            .is_some_and(|id| !s.sessions.contains_key(id))
        {
            return Err(err(
                FaultKind::AgentSessionNotFound,
                "Session does not belong to Agent",
            ));
        }
        if target.as_ref().is_some_and(|id| s.closing.contains(id)) {
            return Err(err(
                FaultKind::AgentDefaultSessionUnavailable,
                "default Session is closing",
            ));
        }
        Ok((
            s.info.config_revision,
            AgentInfo {
                default_session_id: target,
                ..s.info.clone()
            },
            pdef,
        ))
    }
    fn validate_default_child(
        &self,
        target: &Option<SessionId>,
    ) -> Result<Option<SessionId>, Fault> {
        let child = target.as_ref().map(|id| self.session(id)).transpose()?;
        if child.as_ref().is_some_and(|c| !c.is_open_owned()) {
            return Err(err(
                FaultKind::AgentDefaultSessionUnavailable,
                "default Session must be open",
            ));
        }
        Ok(child
            .filter(|c| c.storage_mode() == StorageMode::Persistent)
            .map(|c| c.id.clone()))
    }
    #[cfg(test)]
    fn prep_default(
        &self,
        caller: &CallerContext,
        target: Option<SessionId>,
    ) -> Result<(ConfigRevision, AgentInfo, Option<SessionId>), Fault> {
        let pdef = self.validate_default_child(&target)?;
        self.access.accept_business(caller, || {
            self.prep_default_inner(&self.lock_state(), target, pdef)
        })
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
    pub(crate) async fn set_default_control(
        self: &Arc<Self>,
        caller: &CallerContext,
        req: AgentSetDefaultSessionRequest,
    ) -> Result<AgentSetDefaultSessionReceipt, Fault> {
        let pdef = self.validate_default_child(&req.session_id)?;
        let op = req.operation_id;
        let target = req.session_id;
        let plan = self.access.accept_business(caller, || {
            let mut s = self.lock_state();
            let (_, next, _) = self.prep_default_inner(&s, target.clone(), pdef.clone())?;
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
                            let pdef = owner.validate_default_child(&target)?;
                            let (rev, next, pdef) = {
                                let s = owner.lock_state();
                                owner.prep_default_inner(&s, target, pdef)?
                            };
                            owner
                                .commit_change(rev, next, pdef, Some(&op_owned), None)
                                .await
                        }
                        .await;
                        let _ = tx.send(res);
                    }
                    .with_current_subscriber(),
                ),
            );
            Ok(MetadataPlan::Pending(rx))
        })?;
        let info = match plan {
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
        let result = AgentSetDefaultSessionResult::Committed {
            default_session_id: info.default_session_id,
        };
        Ok(AgentSetDefaultSessionReceipt {
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            agent_id: self.id.clone(),
            operation_id: op,
            result,
        })
    }
    pub(super) async fn clear_default_before_close(
        self: &Arc<Self>,
        id: &SessionId,
        op: &OperationId,
    ) -> Result<(), Fault> {
        let _io = self.lock_metadata_io().await;
        let (rev, next) = {
            let mut s = self.lock_state();
            if s.info.default_session_id.as_ref() != Some(id) {
                return Ok(());
            }
            if s.info.mode == StorageMode::Memory {
                s.info.default_session_id = None;
                self.changed.notify_waiters();
                return Ok(());
            }
            (
                s.info.config_revision,
                AgentInfo {
                    default_session_id: None,
                    ..s.info.clone()
                },
            )
        };
        self.commit_change(rev, next, None, Some(op), Some(id))
            .await
            .map(|_| ())
    }
    fn stage_cfg_inner(
        &self,
        s: &AgentState,
        expected: ConfigRevision,
        name: String,
        cfg: AgentConfig,
        orig_def: &Option<SessionId>,
    ) -> Result<AgentInfo, Fault> {
        Self::writable(s)?;
        if s.info.configuration_source.is_some() {
            return Err(err(
                FaultKind::AgentConfigConflict,
                "managed by config file; edit and reload",
            ));
        }
        if s.info.config_revision != expected || &s.info.default_session_id != orig_def {
            return Err(err(
                FaultKind::AgentConfigConflict,
                "configuration or default changed",
            ));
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
        orig_def: &Option<SessionId>,
    ) -> Result<AgentInfo, Fault> {
        self.access.accept_business(caller, || {
            self.stage_cfg_inner(&self.lock_state(), expected, name, cfg, orig_def)
        })
    }
    fn patch_cfg(
        &self,
        caller: &CallerContext,
        expected: ConfigRevision,
        patch: &AgentConfigPatch,
    ) -> Result<(AgentInfo, AgentConfig, SessionConfig), Fault> {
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
        let cand = SessionConfig::from_agent(&cfg, &SessionOverrides::default())
            .map_err(|e| err(FaultKind::AgentConfigInvalid, e.to_string()))?;
        Ok((orig, cfg, cand))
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
        let (orig, cfg, cand) = self.patch_cfg(caller, expected, &req.changes.config)?;
        let name = req.changes.name.unwrap_or(orig.name);
        if name.trim().is_empty() || name.contains('\0') {
            return Err(err(
                FaultKind::AgentConfigInvalid,
                "Agent name must not be blank",
            ));
        }
        let res = self.resources_owned()?;
        let rt = tokio::runtime::Handle::try_current().map_err(|_| {
            err(
                FaultKind::AgentLifecycleUnavailable,
                "missing Tokio runtime",
            )
        })?;
        rt.spawn_blocking(move || res.validate(&cand))
            .await
            .map_err(|_| {
                err(
                    FaultKind::AgentInternalUnexpected,
                    "validation task panicked",
                )
            })
            .and_then(|r| r)
            .inspect_err(|f| {
                self.metadata_refusal_record(Some(req.operation_id.clone()), f)
                    .emit()
            })?;
        let op = req.operation_id;
        let orig_def = orig.default_session_id;
        let plan = self.access.accept_business(caller, || {
            let mut s = self.lock_state();
            let next = self.stage_cfg_inner(&s, expected, name.clone(), cfg.clone(), &orig_def)?;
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
                            let pdef = owner.persisted_default(&orig_def)?;
                            let next = {
                                let s = owner.lock_state();
                                owner.stage_cfg_inner(&s, expected, name, cfg, &orig_def)?
                            };
                            owner
                                .commit_change(expected, next, pdef, Some(&op_owned), None)
                                .await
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
    pub(crate) fn set_default(
        self: &Arc<Self>,
        caller: &CallerContext,
        target: Option<SessionId>,
    ) -> Result<(), Fault> {
        if self.store().is_some() {
            return Err(err(
                FaultKind::HostMethodUnavailable,
                "persistent requires async",
            ));
        }
        let (_, next, _) = self.prep_default(caller, target)?;
        self.lock_state().info.default_session_id = next.default_session_id;
        self.changed.notify_waiters();
        Ok(())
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
        let (orig, cfg, cand) = self.patch_cfg(caller, expected, patch)?;
        self.resources_owned()?
            .validate(&cand)
            .inspect_err(|f| self.metadata_refusal_record(None, f).emit())?;
        let next = self.stage_cfg(caller, expected, orig.name, cfg, &orig.default_session_id)?;
        let mut s = self.lock_state();
        Ok(self.commit_mem(&mut s, next))
    }
}
