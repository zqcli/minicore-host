//! Direct atomic Session metadata saves and coalesced activity checkpoints.
use super::*;
use crate::configuration::ConfigurationOwner;
use crate::persistence::disk;
use crate::storage::{SessionClosure, SessionData};
use tracing::instrument::WithSubscriber;

#[cfg(test)]
pub(in crate::session) struct MetadataSaveGate {
    pub(in crate::session) entered: tokio::sync::Semaphore,
    pub(in crate::session) release: tokio::sync::Semaphore,
}

#[derive(Default)]
pub(in crate::session) struct MetadataState {
    pub(in crate::session) record_base: Option<SessionRecord>,
    pub(in crate::session) activity_saving: bool,
    pub(in crate::session) activity_dirty: bool,
    pub(in crate::session) activity_task: Option<tokio::task::JoinHandle<()>>,
    pub(in crate::session) update_saving: usize,
    pub(in crate::session) update_task: Option<tokio::task::JoinHandle<()>>,
    #[cfg(test)]
    pub(in crate::session) save_gate: Option<Arc<MetadataSaveGate>>,
}

struct SessionUpdateGuard(Arc<SessionController>);
impl Drop for SessionUpdateGuard {
    fn drop(&mut self) {
        let mut s = self.0.lock();
        s.metadata.update_saving = s.metadata.update_saving.saturating_sub(1);
        self.0.publish(&mut s);
    }
}

struct PreparedUpdate {
    host: Option<(Arc<ConfigurationOwner>, ConfigRevision)>,
    config: SessionConfig,
    title: Option<String>,
    invalidate_remote: bool,
}

impl PreparedUpdate {
    fn check_host(&self) -> Result<(), Fault> {
        if let Some((owner, revision)) = &self.host
            && owner.snapshot().revision != *revision
        {
            return Err(err(
                FaultKind::SessionConfigConflict,
                "Host configuration changed",
            ));
        }
        Ok(())
    }
}

enum SessionUpdatePlan {
    Committed(
        Box<(
            Option<crate::usage::SessionUsageLabels>,
            Record,
            ConfigRevision,
        )>,
    ),
    Pending(tokio::sync::oneshot::Receiver<Result<SessionUpdateReceipt, Fault>>),
}

impl SessionController {
    pub(in crate::session) async fn save_external_session_reference(
        self: &Arc<Self>,
    ) -> Result<(), Fault> {
        let _io = self.metadata_lock.lock().await;
        let candidate = {
            let state = self.lock();
            if state.info.mode == StorageMode::Memory
                || state
                    .metadata
                    .record_base
                    .as_ref()
                    .is_some_and(|saved| saved.data.external_session == state.external.session)
            {
                return Ok(());
            }
            self.record(&state)
        };
        self.save_record(Some(candidate.clone())).await?;
        self.lock().metadata.record_base = Some(candidate);
        Ok(())
    }

    pub(in crate::session) fn checkpoint_activity(self: &Arc<Self>) {
        self.checkpoint_activity_locked(&mut self.lock());
    }

    pub(in crate::session) fn checkpoint_activity_locked(
        self: &Arc<Self>,
        state: &mut SessionState,
    ) {
        if state.info.mode != StorageMode::Persistent
            || state.lifecycle.releasing
            || state.lifecycle.released
            || state.lifecycle.reclaimed
            || state.lifecycle.deleting
            || state.lifecycle.lifecycle == SessionLifecycle::Closed
            || !self.activity_dirty(state)
        {
            return;
        }
        let Some(executor) = state.runner.executor.clone() else {
            return;
        };
        state.metadata.activity_dirty = true;
        if state.metadata.activity_saving {
            return;
        }
        state.metadata.activity_saving = true;
        let (owner, prev) = (Arc::clone(self), state.metadata.activity_task.take());
        state.metadata.activity_task = Some(executor.spawn(async move {
            if let Some(p) = prev {
                let _ = p.await;
            }
            loop {
                let _io = owner.metadata_lock.lock().await;
                let candidate = {
                    let mut s = owner.lock();
                    s.metadata.activity_dirty = false;
                    if !owner.activity_dirty(&s)
                        || s.lifecycle.lifecycle == SessionLifecycle::Closed
                        || s.lifecycle.reclaimed
                    {
                        s.metadata.activity_saving = false;
                        owner.publish(&mut s);
                        return;
                    }
                    owner.record(&s)
                };
                if owner.save_record(Some(candidate.clone())).await.is_ok() {
                    owner.lock().metadata.record_base = Some(candidate);
                }
                let mut s = owner.lock();
                if !s.metadata.activity_dirty {
                    s.metadata.activity_saving = false;
                    owner.publish(&mut s);
                    return;
                }
            }
        }));
    }

    fn sync_record_data(state: &SessionState, d: &mut SessionData) {
        d.created_at = state.info.created_at;
        d.last_activity_at = state.info.last_activity_at;
        d.title = state.info.title.clone();
        d.first_user_preview = state.info.first_user_preview.clone();
        d.last_outcome = state.runner.last_outcome;
        d.parent = state.info.delegated_by.clone();
        d.delegation_root = state.info.delegation_root.clone();
        d.external_session = state.external.session.clone();
        d.external_context = state.external.context.clone();
        d.config_revision = state.info.config_revision;
        d.effective_config = state.info.config.clone();
        d.prompt_inheritance = state.compactor.prompt_inheritance;
    }

    fn activity_dirty(&self, state: &SessionState) -> bool {
        state.metadata.record_base.as_ref().is_some_and(|b| {
            let mut next = b.data.clone();
            Self::sync_record_data(state, &mut next);
            next != b.data
        })
    }

    pub(in crate::session) fn record(&self, state: &SessionState) -> SessionRecord {
        let mut r = state
            .metadata
            .record_base
            .clone()
            .expect("persistent Session has confirmed record");
        Self::sync_record_data(state, &mut r.data);
        r
    }

    pub(in crate::session) async fn save_record(
        &self,
        candidate: Option<SessionRecord>,
    ) -> Result<(), Fault> {
        if let Some(saved) = candidate {
            let store = self.store_owned().ok_or_else(|| {
                err(
                    FaultKind::SessionHistoryWriteFailed,
                    "Session metadata store is unavailable",
                )
            })?;
            #[cfg(test)]
            let gate = self.lock().metadata.save_gate.clone();
            #[cfg(test)]
            if let Some(gate) = gate {
                gate.entered.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
            }
            disk(FaultKind::SessionHistoryWriteFailed, move || {
                store.save(&saved)
            })
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn reconcile_missing_model_owned(
        self: &Arc<Self>,
        host_config: &crate::HostConfig,
        agent_defaults: &SessionDefaults,
    ) -> Result<(), Fault> {
        let Some(fallback) = host_config.resolve_fallback_model() else {
            return Ok(());
        };
        let _io = self.metadata_lock.lock().await;
        let (candidate, from_model, to_model, next_reasoning, next_rev, config) = {
            let s = self.lock();
            if s.lifecycle.lifecycle != SessionLifecycle::Open
                || s.info.config.source.is_external()
                || s.lifecycle.deleting
                || s.lifecycle.releasing
                || s.lifecycle.released
                || s.lifecycle.reclaimed
                || host_config
                    .models
                    .iter()
                    .any(|m| m.model == s.info.config.model)
            {
                return Ok(());
            }
            let nr = fallback
                .default_reasoning
                .or_else(|| {
                    fallback
                        .supported_reasoning
                        .contains(&s.info.config.reasoning)
                        .then_some(s.info.config.reasoning)
                })
                .or_else(|| {
                    fallback
                        .supported_reasoning
                        .contains(&agent_defaults.reasoning)
                        .then_some(agent_defaults.reasoning)
                })
                .unwrap_or_else(|| fallback.effective_default_reasoning());
            let rev = next_cfg_rev(s.info.config_revision)?;
            let mut cfg = s.info.config.clone();
            let (from, to) = (
                cfg.model.as_str().to_owned(),
                fallback.model.as_str().to_owned(),
            );
            cfg.model = fallback.model.clone();
            cfg.reasoning = nr;
            if !host_config.model_supports_web_search(fallback) {
                cfg.web_search = None;
            }
            let cand = self.persistent_candidate(&s, &cfg, s.info.title.clone(), rev);
            (cand, from, to, nr, rev, cfg)
        };
        self.save_record(candidate.clone()).await?;
        let labels = {
            let mut s = self.lock();
            s.binding_epoch += 1;
            s.external.context = None;
            s.info.config = config;
            s.info.config_revision = next_rev;
            if let Some(rec) = candidate {
                s.metadata.record_base = Some(rec);
                s.metadata.activity_dirty = false;
            }
            if s.lifecycle
                .block_reason
                .as_ref()
                .is_some_and(|f| f.kind() == Some(FaultKind::SessionResourceMissing))
            {
                s.lifecycle.block_reason = None;
            }
            self.publish(&mut s);
            Self::labels_from_state(&s, None)
        };
        self.push_usage_labels(labels);
        diagnostics::session_model_migrated(
            &self.identity(),
            &from_model,
            &to_model,
            next_reasoning,
            next_rev,
        )
        .emit();
        Ok(())
    }

    pub(crate) async fn finish_close_owned(
        self: &Arc<Self>,
        _operation: Option<&OperationId>,
    ) -> Result<(), Fault> {
        self.wait_quiescent_owned().await;
        Self::ensure_history_saved(&self.lock())?;
        if self.store_owned().is_none() {
            return Ok(());
        }
        let _io = self.metadata_lock.lock().await;
        let candidate = {
            let s = self.lock();
            if s.lifecycle.lifecycle == SessionLifecycle::Closed {
                return Ok(());
            }
            let mut c = self.record(&s);
            c.data.closed = Some(SessionClosure {
                reason: s
                    .lifecycle
                    .end_reason
                    .clone()
                    .expect("accepted close reason"),
            });
            c
        };
        self.save_record(Some(candidate.clone())).await?;
        let closed = {
            let mut s = self.lock();
            let prev = s.lifecycle.lifecycle;
            s.metadata.record_base = Some(candidate);
            s.metadata.activity_dirty = false;
            s.lifecycle.close_fault = None;
            s.lifecycle.lifecycle = SessionLifecycle::Closed;
            s.lifecycle.residency = Residency::Unloaded;
            s.lifecycle.load_id = None;
            self.publish(&mut s);
            self.closed_record(&s, prev)
        };
        diagnostic::emit(closed);
        self.scope_root_closed_owned();
        Ok(())
    }

    pub(crate) async fn update_control(
        self: &Arc<Self>,
        caller: &CallerContext,
        request: SessionUpdateRequest,
    ) -> Result<SessionUpdateReceipt, Fault> {
        request
            .changes
            .validate()
            .map_err(|e| err(FaultKind::SessionConfigInvalid, e.to_string()))?;
        let orig = self.info(caller)?;
        check_revision(orig.config_revision, &request)?;
        let config = orig
            .config
            .apply_patch(&request.changes.config)
            .map_err(|e| err(FaultKind::SessionConfigInvalid, e.to_string()))?;
        let title = match &request.changes.title {
            NullablePatch::Unchanged => orig.title,
            NullablePatch::Set(t) => Some(t.clone()),
            NullablePatch::Clear => None,
        };
        if title
            .as_ref()
            .is_some_and(|t| t.trim().is_empty() || t.contains('\0'))
        {
            return Err(err(
                FaultKind::SessionConfigInvalid,
                "Session title must not be blank",
            ));
        }
        config
            .validate()
            .map_err(|e| err(FaultKind::SessionConfigInvalid, e.to_string()))?;
        self.ensure_executor()?;
        let resources = self.resources_owned()?;
        let (resolver, host) = match &resources {
            OwnerResources::Direct(r) => (Arc::clone(r), None),
            OwnerResources::Published(owner) => {
                let snapshot = owner.snapshot();
                (
                    ConfigurationOwner::resources(&snapshot)?,
                    Some((owner.clone(), snapshot.revision)),
                )
            }
        };
        let update = self
            .executor()
            .expect("checked runtime")
            .spawn_blocking(move || {
                let config = resolver.prepare_session_config(config)?;
                let invalidate_remote = orig.config.source != config.source
                    || resolver.classify_config_change(&orig.config, &config)
                        == crate::extensions::ExternalConfigChangeEffect::InvalidateRemote;
                Ok::<_, Fault>(PreparedUpdate {
                    host,
                    config,
                    title,
                    invalidate_remote,
                })
            })
            .await
            .map_err(|_| {
                err(
                    FaultKind::SessionInternalUnexpected,
                    "configuration validation task ended unexpectedly",
                )
            })??;
        let invalidate_remote = update.invalidate_remote;
        let operation_id = request.operation_id.clone();
        let plan = self.access.accept_execution(caller, || {
            update.check_host()?;
            let mut s = self.lock();
            Self::open(&s)?;
            check_revision(s.info.config_revision, &request)?;
            let rev = next_cfg_rev(s.info.config_revision)?;
            if s.info.mode == StorageMode::Memory {
                let (labels, diag) = self.commit_update_locked(&mut s, &request, update, rev, None);
                return Ok(SessionUpdatePlan::Committed(Box::new((labels, diag, rev))));
            }
            let executor = s.runner.executor.clone().expect("checked runtime");
            s.metadata.update_saving += 1;
            let prev = s.metadata.update_task.take();
            let (tx, rx) = tokio::sync::oneshot::channel();
            let owner = Arc::clone(self);
            s.metadata.update_task = Some(
                executor.spawn(
                    async move {
                        let _guard = SessionUpdateGuard(Arc::clone(&owner));
                        if let Some(p) = prev {
                            let _ = p.await;
                        }
                        let res = owner.commit_persistent_update(request, update).await;
                        let _ = tx.send(res);
                    }
                    .with_current_subscriber(),
                ),
            );
            self.publish(&mut s);
            Ok(SessionUpdatePlan::Pending(rx))
        })?;
        match plan {
            SessionUpdatePlan::Committed(boxed) => {
                if invalidate_remote {
                    resources.close_external_session(&self.id);
                }
                let (labels, updated_diag, rev) = *boxed;
                updated_diag.emit();
                self.push_usage_labels(labels);
                self.wake();
                Ok(SessionUpdateReceipt {
                    host_id: self.host_id.clone(),
                    host_incarnation: self.incarnation.clone(),
                    agent_id: self.agent_id.clone(),
                    session_id: self.id.clone(),
                    operation_id,
                    result: MetadataUpdateResult::Committed {
                        config_revision: rev,
                    },
                })
            }
            SessionUpdatePlan::Pending(rx) => rx.await.map_err(|_| {
                err(
                    FaultKind::SessionInternalUnexpected,
                    "metadata owner ended without a result",
                )
            })?,
        }
    }

    async fn commit_persistent_update(
        self: &Arc<Self>,
        request: SessionUpdateRequest,
        update: PreparedUpdate,
    ) -> Result<SessionUpdateReceipt, Fault> {
        let io = self.metadata_lock.lock().await;
        update.check_host()?;
        let (candidate, rev) = {
            let s = self.lock();
            Self::open(&s)?;
            check_revision(s.info.config_revision, &request)?;
            let rev = next_cfg_rev(s.info.config_revision)?;
            let mut cand = self.persistent_candidate(&s, &update.config, update.title.clone(), rev);
            if let Some(rec) = &mut cand {
                rec.data.prompt_inheritance.apply(&request.changes.config);
                if update.invalidate_remote {
                    rec.data.external_session = None;
                    rec.data.external_context = None;
                }
            }
            (cand, rev)
        };
        self.save_record(candidate.clone()).await?;
        let invalidate_remote = update.invalidate_remote;
        let (labels, updated_diag) = {
            let mut s = self.lock();
            self.commit_update_locked(&mut s, &request, update, rev, candidate)
        };
        drop(io);
        if invalidate_remote {
            self.close_external_session_owned();
        }
        updated_diag.emit();
        self.push_usage_labels(labels);
        self.wake();
        Ok(SessionUpdateReceipt {
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            agent_id: self.agent_id.clone(),
            session_id: self.id.clone(),
            operation_id: request.operation_id,
            result: MetadataUpdateResult::Committed {
                config_revision: rev,
            },
        })
    }

    fn commit_update_locked(
        &self,
        s: &mut SessionState,
        request: &SessionUpdateRequest,
        update: PreparedUpdate,
        rev: ConfigRevision,
        candidate: Option<SessionRecord>,
    ) -> (Option<crate::usage::SessionUsageLabels>, Record) {
        s.compactor
            .prompt_inheritance
            .apply(&request.changes.config);
        let PreparedUpdate {
            config,
            title,
            invalidate_remote,
            ..
        } = update;
        let title_changed = s.info.title != title;
        if invalidate_remote {
            s.external.session = None;
        }
        if invalidate_remote || s.info.config.model != config.model {
            s.binding_epoch += 1;
            s.external.context = None;
        }
        s.info.config = config;
        s.info.title = title;
        s.info.config_revision = rev;
        if let Some(rec) = candidate {
            s.metadata.record_base = Some(rec);
            s.metadata.activity_dirty = false;
        }
        if s.lifecycle.block_reason.as_ref().is_some_and(|f| {
            matches!(
                f.kind(),
                Some(
                    FaultKind::SessionResourceMissing
                        | FaultKind::SessionConfigInvalid
                        | FaultKind::SessionConfigConflict
                )
            )
        }) {
            s.lifecycle.block_reason = None;
        }
        self.publish(s);
        let diag = diagnostics::session_updated(
            &self.identity(),
            Some(&request.operation_id),
            s.info.mode,
            &s.info,
            title_changed,
        )
        .published(s.controller_revision, s.runner_revision);
        (Self::labels_from_state(s, None), diag)
    }

    fn persistent_candidate(
        &self,
        state: &SessionState,
        config: &SessionConfig,
        title: Option<String>,
        rev: u64,
    ) -> Option<SessionRecord> {
        (state.info.mode == StorageMode::Persistent).then(|| {
            let mut rec = self.record(state);
            if state.info.config.model != config.model {
                rec.data.external_context = None;
            }
            rec.data.effective_config = config.clone();
            rec.data.title = title;
            rec.data.config_revision = rev;
            rec
        })
    }
}

fn check_revision(rev: ConfigRevision, request: &SessionUpdateRequest) -> Result<(), Fault> {
    if rev != request.expected_config_revision {
        return Err(err(
            FaultKind::SessionConfigConflict,
            "Session configuration revision changed",
        ));
    }
    Ok(())
}

fn next_cfg_rev(rev: u64) -> Result<u64, Fault> {
    rev.checked_add(1).ok_or_else(|| {
        err(
            FaultKind::SessionInternalUnexpected,
            "configuration revision exhausted",
        )
    })
}
