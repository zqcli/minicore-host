//! Direct atomic Session metadata saves and coalesced activity checkpoints.
use super::*;
use crate::configuration::ConfigurationOwner;
use crate::persistence::{DiskWriteError, disk_write};
use crate::storage::{SessionClosure, SessionData};
use tracing::instrument::WithSubscriber;

#[cfg(test)]
pub(in crate::session) struct MetadataSaveGate {
    pub(in crate::session) entered: tokio::sync::Semaphore,
    pub(in crate::session) release: tokio::sync::Semaphore,
}

#[derive(Default)]
pub(in crate::session) struct MetadataState {
    pub(in crate::session) rebind_candidate: Option<SessionRecord>,
    pub(in crate::session) record_base: Option<SessionRecord>,
    pub(in crate::session) recovery_needs_sync: bool,
    pub(in crate::session) activity_saving: bool,
    pub(in crate::session) activity_dirty: bool,
    pub(in crate::session) activity_task: Option<tokio::task::JoinHandle<()>>,
    pub(in crate::session) update_saving: usize,
    pub(in crate::session) invalidating_prefix: u64,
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

impl SessionController {
    // The resolver is supplied by the embedding application. Call only outside
    // the Session lock: cache maintenance cannot roll back a committed change.
    pub(super) fn invalidate_prefix(&self) {
        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
            if let Ok(resolver) = self.resources_owned().and_then(|r| r.current()) {
                resolver.invalidate_session_prefix(&self.id);
            }
        }));
    }

    // Keep scheduling fenced until the last overlapping callback returns.
    pub(super) fn finish_prefix_invalidation(self: &Arc<Self>) {
        self.invalidate_prefix();
        let ready = {
            let mut state = self.lock();
            state.metadata.invalidating_prefix -= 1;
            state.metadata.invalidating_prefix == 0 && state.inbox.has_any_input()
        };
        if ready {
            self.wake();
        }
    }

    pub(crate) fn close_external_generation_owned(&self, generation: u64) {
        if let Ok(resources) = self.resources_owned() {
            resources.close_external_session_generation(&self.id, generation);
        }
    }

    pub(super) async fn reset_remote_for_tree(
        &self,
        binding_revision: BindingRevision,
    ) -> Result<(), Fault> {
        let io = self.metadata_lock.lock().await;
        self.protect_remote(Some(FaultKind::SessionTreeUnsupported))
            .await?;
        let candidate = {
            let s = self.lock();
            Self::check_binding(&s, BindingExpectation::Revision { binding_revision })?;
            (s.info.mode == StorageMode::Persistent).then(|| {
                let mut r = self.record(&s);
                r.data.external_continuity = ExternalContinuity::None {};
                r.data.external_context = None;
                r
            })
        };
        self.save_record(candidate.clone()).await?;
        let old = {
            let mut s = self.lock();
            s.metadata.record_base = candidate;
            let old = s.external.retire_generation();
            s.binding_epoch += 1;
            self.publish(&mut s);
            old
        };
        drop(io);
        self.close_external_generation_owned(old);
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
            || state.rebind_barrier.is_some()
            || state.pending_reconcile_op.is_some()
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
        d.external_continuity = state.external.continuity.clone();
        d.external_context =
            if matches!(d.external_continuity, ExternalContinuity::Confirmed { .. }) {
                state.external.context.clone()
            } else {
                None
            };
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
        self.save_record_classified(candidate)
            .await
            .map_err(|error| match error {
                DiskWriteError::NotPublished(fault) | DiskWriteError::UncertainSync(fault) => fault,
            })
    }

    pub(in crate::session) async fn save_record_classified(
        &self,
        candidate: Option<SessionRecord>,
    ) -> Result<(), DiskWriteError> {
        if let Some(saved) = candidate {
            if self.lock().pending_reconcile_op.is_some() {
                return Err(DiskWriteError::NotPublished(err(
                    FaultKind::SessionReconcileRequired,
                    "reconcile Session metadata before writing",
                )));
            }
            let store = self.store_owned().ok_or_else(|| {
                DiskWriteError::NotPublished(err(
                    FaultKind::SessionHistoryWriteFailed,
                    "Session metadata store is unavailable",
                ))
            })?;
            #[cfg(test)]
            let gate = self.lock().metadata.save_gate.clone();
            #[cfg(test)]
            if let Some(gate) = gate {
                gate.entered.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
            }
            disk_write(FaultKind::SessionHistoryWriteFailed, move || {
                store.save_classified(&saved)
            })
            .await?;
        }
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
        let orig = self.read_state(caller, |s| {
            Self::check_binding(s, request.binding)?;
            Self::check_team_admission(s)?;
            Ok(s.info.clone())
        })?;
        let binding_revision = orig.binding_revision;
        let reset_remote = request.changes.reset_remote;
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
                let invalidate_remote = reset_remote
                    || orig.config.source != config.source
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
        // Serialize both storage modes through the same owned update task.
        // The previous task includes post-commit prefix invalidation.
        let rx = self.access.accept_execution(caller, || {
            update.check_host()?;
            let mut s = self.lock();
            Self::check_binding(&s, BindingExpectation::Revision { binding_revision })?;
            Self::check_team_admission(&s)?;
            Self::open(&s)?;
            check_revision(s.info.config_revision, &request)?;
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
                        let res = owner.commit_update(request, update).await;
                        let _ = tx.send(res);
                    }
                    .with_current_subscriber(),
                ),
            );
            self.publish(&mut s);
            Ok(rx)
        })?;
        rx.await.map_err(|_| {
            err(
                FaultKind::SessionInternalUnexpected,
                "metadata owner ended without a result",
            )
        })?
    }

    async fn commit_update(
        self: &Arc<Self>,
        request: SessionUpdateRequest,
        update: PreparedUpdate,
    ) -> Result<SessionUpdateReceipt, Fault> {
        let io = self.metadata_lock.lock().await;
        update.check_host()?;
        let protect = {
            let state = self.lock();
            Self::open(&state)?;
            check_revision(state.info.config_revision, &request)?;
            update.invalidate_remote
                || state.info.config.external_agent != update.config.external_agent
        };
        if protect {
            self.protect_remote(
                request
                    .changes
                    .reset_remote
                    .then_some(FaultKind::SessionConfigInvalid),
            )
            .await?;
            update.check_host()?;
        }
        let (candidate, rev) = {
            let s = self.lock();
            Self::open(&s)?;
            let rev = next_cfg_rev(s.info.config_revision)?;
            let mut cand = self.persistent_candidate(&s, &update.config, update.title.clone(), rev);
            if let Some(rec) = &mut cand {
                rec.data.prompt_inheritance.apply(&request.changes.config);
                if update.invalidate_remote {
                    rec.data.external_continuity = ExternalContinuity::None {};
                    rec.data.external_context = None;
                }
            }
            (cand, rev)
        };
        self.save_record(candidate.clone()).await?;
        let ((labels, updated_diag), old, invalidate) = {
            let mut s = self.lock();
            let old = update
                .invalidate_remote
                .then_some(s.external.next_remote_generation);
            let invalidate = s.info.config != update.config;
            if invalidate {
                s.metadata.invalidating_prefix += 1;
            }
            (
                self.commit_update_locked(&mut s, &request, update, rev, candidate),
                old,
                invalidate,
            )
        };
        drop(io);
        if invalidate {
            self.finish_prefix_invalidation();
        }
        if let Some(old) = old {
            self.close_external_generation_owned(old);
        }
        updated_diag.emit();
        self.push_usage_labels(labels);
        self.wake();
        Ok(SessionUpdateReceipt {
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            agent_id: self.agent_id(),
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
            s.external.retire_generation();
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
        (Self::labels_from_state(s), diag)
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
