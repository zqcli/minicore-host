//! A binding change fences execution and metadata writes before the first disk read.
use super::*;
use crate::persistence::{DiskWriteError, disk, disk_write};
use history_projection::{ProjectionScope, select_history};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RebindBarrier {
    Probing(u64),
    Executing(u64),
}

pub(super) struct SessionBinding {
    pub(super) agent_id: AgentId,
    pub(super) binding_revision: BindingRevision,
    pub(super) last_applied_agent_lifecycle_epoch: u64,
}

pub(crate) struct RebindSessionSnapshot {
    pub agent_id: AgentId,
    pub binding_revision: BindingRevision,
    pub config_revision: ConfigRevision,
    pub mode: StorageMode,
    pub config: SessionConfig,
    pub cold_history_loaded: bool,
    pub route_generation: Option<u64>,
    pub history_position: Option<u64>,
}

pub(crate) struct RebindPreviewSource {
    pub blockers: Vec<RebindBlockerKind>,
    pub agent_id: AgentId,
    pub binding_revision: BindingRevision,
    pub config_revision: ConfigRevision,
    pub mode: StorageMode,
    pub config: SessionConfig,
    pub cold_loaded: bool,
    pub route_generation: Option<u64>,
    pub history_position: Option<u64>,
    pub coverage: ExternalHistoryCoverage,
    pub approx_bytes: Option<u64>,
}

pub(crate) struct RebindCommitPlan {
    pub record: Option<SessionRecord>,
    pub binding_revision: BindingRevision,
    pub config_revision: ConfigRevision,
}

pub(crate) struct SessionRebindCommitOutput {
    pub binding_revision: BindingRevision,
    pub config_revision: ConfigRevision,
    pub old_remote_generation: u64,
    pub labels: Option<crate::usage::SessionUsageLabels>,
    pub state_data: SessionStateData,
}

fn conflict() -> Fault {
    err(FaultKind::SessionBindingConflict, "Session binding changed")
}

fn require_barrier(s: &SessionState, id: u64) -> Result<(), Fault> {
    (s.rebind_barrier == Some(RebindBarrier::Executing(id)))
        .then_some(())
        .ok_or_else(conflict)
}

fn history_facts(
    records: &[HistoryRecord],
    tree: &crate::storage::HistoryTree,
) -> Result<(ExternalHistoryCoverage, Option<u64>), Fault> {
    let selection = select_history(
        records,
        tree,
        ProjectionScope::Preview {
            end_record_exclusive: records.len(),
        },
        HistoryScope::EffectiveContext,
    )
    .map_err(|_| err(FaultKind::SessionHistoryLoadFailed, "invalid Session route"))?;
    let bytes = history_projection::portable_bytes(&selection).map_err(|_| {
        err(
            FaultKind::SessionHistoryLoadFailed,
            "invalid Session projection",
        )
    })?;
    Ok((selection.coverage, bytes))
}

impl SessionController {
    pub(crate) fn agent_id(&self) -> AgentId {
        self.lock().binding.agent_id.clone()
    }
    pub(crate) fn published_agent_id(&self) -> AgentId {
        self.snapshots.borrow().agent_id.clone()
    }
    pub(crate) fn binding_revision(&self) -> BindingRevision {
        self.lock().binding.binding_revision
    }
    pub(crate) fn published_binding_revision(&self) -> BindingRevision {
        self.snapshots.borrow().data.binding_revision
    }
    pub(crate) fn published_binding(&self) -> (SessionRef, BindingRevision) {
        let snap = self.snapshots.borrow();
        (
            SessionRef {
                agent_id: snap.agent_id.clone(),
                session_id: self.id.clone(),
            },
            snap.data.binding_revision,
        )
    }
    pub(crate) fn remote_generation(&self) -> u64 {
        self.lock().external.next_remote_generation
    }
    pub(crate) fn check_binding_owned(
        &self,
        binding: BindingExpectation,
    ) -> Result<BindingRevision, Fault> {
        Self::check_binding(&self.lock(), binding)
    }

    pub(super) fn check_binding(
        s: &SessionState,
        expected: BindingExpectation,
    ) -> Result<BindingRevision, Fault> {
        if s.pending_reconcile_op.is_some() {
            return Err(err(
                FaultKind::SessionReconcileRequired,
                "reconcile Session metadata before continuing",
            ));
        }
        if s.rebind_barrier.is_some() {
            return Err(err(FaultKind::SessionBusy, "Session rebind is in progress"));
        }
        if let BindingExpectation::Revision { binding_revision } = expected
            && binding_revision != s.binding.binding_revision
        {
            return Err(conflict());
        }
        Ok(s.binding.binding_revision)
    }

    fn ensure_rebind_idle(s: &SessionState) -> Result<(), Fault> {
        Self::open(s)?;
        Self::ensure_history_saved(s)?;
        if !Self::idle_for_reclaim_locked(s)
            || s.lifecycle.residency == Residency::Loading
            || s.lifecycle.host_stopping
            || s.lifecycle.host_draining
            || s.lifecycle.block_reason.is_some()
            || s.metadata.update_saving != 0
            || s.metadata.activity_saving
            || s.metadata.activity_dirty
        {
            return Err(err(
                FaultKind::SessionBusy,
                "Session must be idle with confirmed history and metadata",
            ));
        }
        Ok(())
    }

    pub(crate) fn try_acquire_rebind_barrier(
        &self,
        barrier_id: u64,
        expected_binding: BindingExpectation,
    ) -> Result<RebindSessionSnapshot, Fault> {
        let mut s = self.lock();
        let binding_revision = Self::check_binding(&s, expected_binding)?;
        Self::ensure_rebind_idle(&s)?;
        s.rebind_barrier = Some(RebindBarrier::Probing(barrier_id));
        Ok(RebindSessionSnapshot {
            agent_id: s.binding.agent_id.clone(),
            binding_revision,
            config_revision: s.info.config_revision,
            mode: s.info.mode,
            config: s.info.config.clone(),
            cold_history_loaded: s.transcript.loaded,
            route_generation: s.transcript.loaded.then(|| s.transcript.tree.generation()),
            history_position: s.transcript.loaded.then_some(s.transcript.position),
        })
    }

    pub(crate) fn promote_rebind_barrier(&self, barrier_id: u64) -> Result<(), Fault> {
        let mut s = self.lock();
        if s.rebind_barrier != Some(RebindBarrier::Probing(barrier_id)) {
            return Err(conflict());
        }
        Self::ensure_rebind_idle(&s)?;
        s.rebind_barrier = Some(RebindBarrier::Executing(barrier_id));
        Ok(())
    }

    pub(crate) fn release_rebind_barrier(self: &Arc<Self>, barrier_id: u64) {
        let mut s = self.lock();
        if matches!(s.rebind_barrier, Some(RebindBarrier::Probing(id) | RebindBarrier::Executing(id)) if id == barrier_id)
        {
            s.rebind_barrier = None;
            s.metadata.rebind_candidate = None;
            self.changed.notify_waiters();
            if s.inbox.has_any_input() {
                drop(s);
                // An accepted handoff could not start while admission was fenced.
                self.wake();
            }
        }
    }

    fn rebind_blockers(s: &SessionState) -> Vec<RebindBlockerKind> {
        use RebindBlockerKind as B;
        let mut blockers = Vec::new();
        if let Some(active) = &s.runner.active {
            blockers.push(B::ActiveTurn);
            if active.pending_interaction.is_some() {
                blockers.push(B::PendingInteractions);
            }
        }
        if s.runner.preparing
            || s.initial_delivery_pending
            || s.lifecycle.residency == Residency::Loading
        {
            blockers.push(B::Preparing);
        }
        if s.compactor.active.is_some() {
            blockers.push(B::Compacting);
        }
        if s.inbox.has_any_input() {
            blockers.push(B::PendingInputs);
        }
        if s.pending_settlements > 0 {
            blockers.push(B::DelegationActive);
        }
        if s.pending_reconcile_op.is_some() {
            blockers.push(B::ReconcileRequired);
        }
        if s.lifecycle.lifecycle != SessionLifecycle::Open
            || s.lifecycle.host_stopping
            || s.lifecycle.host_draining
        {
            blockers.push(B::Closing);
        }
        if s.lifecycle.block_reason.is_some() {
            blockers.push(B::Blocked);
        }
        if s.metadata.update_saving != 0 || s.metadata.activity_saving || s.metadata.activity_dirty
        {
            blockers.push(B::MetadataSaving);
        }
        if s.rebind_barrier.is_some()
            || (blockers.is_empty()
                && (s.runner.driver_running || Self::ensure_history_saved(s).is_err()))
        {
            blockers.push(B::Other);
        }
        blockers
    }
    pub(crate) fn preview_rebind_state(
        &self,
        caller: &CallerContext,
    ) -> Result<RebindPreviewSource, Fault> {
        let (mut source, records, tree) = self.read_state(caller, |s| {
            Ok((
                RebindPreviewSource {
                    blockers: Self::rebind_blockers(s),
                    agent_id: s.binding.agent_id.clone(),
                    binding_revision: s.binding.binding_revision,
                    config_revision: s.info.config_revision,
                    mode: s.info.mode,
                    config: s.info.config.clone(),
                    cold_loaded: s.transcript.loaded,
                    route_generation: s.transcript.loaded.then(|| s.transcript.tree.generation()),
                    history_position: s.transcript.loaded.then_some(s.transcript.position),
                    coverage: ExternalHistoryCoverage::Unknown {},
                    approx_bytes: None,
                },
                s.transcript.records.clone(),
                s.transcript.tree.clone(),
            ))
        })?;
        if source.cold_loaded
            && let Some(records) = records
        {
            (source.coverage, source.approx_bytes) = history_facts(&records, &tree)?;
        }
        Ok(source)
    }

    pub(crate) async fn load_cold_history_for_rebind(
        self: &Arc<Self>,
        barrier_id: u64,
    ) -> Result<(u64, u64, Option<u64>), Fault> {
        let needs_load = {
            let s = self.lock();
            require_barrier(&s, barrier_id)?;
            !s.transcript.loaded
        };
        let loaded = if needs_load {
            Some(self.backend.load().await?)
        } else {
            None
        };
        let mut s = self.lock();
        require_barrier(&s, barrier_id)?;
        if let Some(records) = loaded {
            s.replace_history_locked(records)?;
            s.transcript.loaded = true;
        }
        let records = s.transcript.records.clone().ok_or_else(|| {
            err(
                FaultKind::SessionHistoryLoadFailed,
                "history records unavailable",
            )
        })?;
        let tree = s.transcript.tree.clone();
        drop(s);
        let (_, bytes) = history_facts(&records, &tree)?;
        Ok((tree.generation(), records.len() as u64, bytes))
    }

    pub(crate) fn prepare_rebind_record(
        &self,
        barrier_id: u64,
        target_agent_id: &AgentId,
        target_agent_config_revision: ConfigRevision,
        new_config: SessionConfig,
        verified_eof: u64,
    ) -> Result<RebindCommitPlan, Fault> {
        let mut s = self.lock();
        require_barrier(&s, barrier_id)?;
        if !s.transcript.loaded || s.transcript.position != verified_eof {
            return Err(conflict());
        }
        let binding_revision = s
            .binding
            .binding_revision
            .checked_add(1)
            .ok_or_else(conflict)?;
        let config_revision = s.info.config_revision.checked_add(1).ok_or_else(conflict)?;
        let record = (s.info.mode == StorageMode::Persistent).then(|| {
            let mut r = self.record(&s);
            r.agent_id = target_agent_id.clone();
            r.data.agent_config_revision = target_agent_config_revision;
            r.data.binding_revision = binding_revision;
            r.data.config_revision = config_revision;
            r.data.effective_config = new_config;
            r.data.prompt_inheritance = PromptInheritance {
                role: true,
                instructions: true,
            };
            r.data.external_continuity = ExternalContinuity::None {};
            r.data.external_context = None;
            r
        });
        s.metadata.rebind_candidate = record.clone();
        Ok(RebindCommitPlan {
            record,
            binding_revision,
            config_revision,
        })
    }

    pub(crate) async fn persist_rebind_record(
        self: &Arc<Self>,
        record: Option<SessionRecord>,
    ) -> Result<(), DiskWriteError> {
        let Some(record) = record else {
            return Ok(());
        };
        let _io = self.metadata_lock.lock().await;
        {
            let s = self.lock();
            if !matches!(s.rebind_barrier, Some(RebindBarrier::Executing(_)))
                || s.metadata.rebind_candidate.as_ref() != Some(&record)
            {
                return Err(DiskWriteError::NotPublished(conflict()));
            }
        }
        let store = self.store_owned().ok_or_else(|| {
            DiskWriteError::NotPublished(err(
                FaultKind::SessionHistoryWriteFailed,
                "Session store unavailable",
            ))
        })?;
        disk_write(FaultKind::SessionHistoryWriteFailed, move || {
            store.save_classified(&record)
        })
        .await
    }

    fn resync_visibility(&self, agent: &AgentId) -> Vec<Record> {
        self.access.observation.resync_automation_agent(
            agent,
            err(
                FaultKind::HostObservationResyncRequired,
                "session visibility changed",
            ),
        )
    }

    pub(crate) fn mark_reconcile_required(
        &self,
        barrier_id: u64,
        operation_id: OperationId,
        fault: Fault,
    ) {
        let mut s = self.lock();
        if s.rebind_barrier != Some(RebindBarrier::Executing(barrier_id)) {
            return;
        }
        let was_visible = Self::is_automation_visible_locked(&s);
        s.pending_reconcile_op = Some(operation_id.clone());
        s.info.pending_reconcile_operation_id = Some(operation_id);
        s.rebind_barrier = None;
        s.lifecycle.set_block_reason(err(
            FaultKind::SessionReconcileRequired,
            format!(
                "Session metadata publication uncertain: {}",
                fault.message()
            ),
        ));
        let resync_logs = if was_visible {
            self.resync_visibility(&s.binding.agent_id)
        } else {
            Vec::new()
        };
        self.publish(&mut s);
        drop(s);
        diagnostic::emit(resync_logs);
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn commit_rebind_in_memory(
        self: &Arc<Self>,
        barrier_id: u64,
        target_agent_id: AgentId,
        target_agent_config_revision: ConfigRevision,
        target_prompts: SharedAgentPrompts,
        target_enabled: Arc<AtomicBool>,
        target_lifecycle_epoch: u64,
        new_config: SessionConfig,
        saved_record: Option<SessionRecord>,
    ) -> SessionRebindCommitOutput {
        let mut s = self.lock();
        assert_eq!(s.rebind_barrier, Some(RebindBarrier::Executing(barrier_id)));
        let old_visible_agent =
            Self::is_automation_visible_locked(&s).then(|| s.binding.agent_id.clone());
        let binding_revision = s.binding.binding_revision + 1;
        let config_revision = s.info.config_revision + 1;
        s.binding = SessionBinding {
            agent_id: target_agent_id.clone(),
            binding_revision,
            last_applied_agent_lifecycle_epoch: target_lifecycle_epoch,
        };
        s.info.agent_id = target_agent_id;
        s.info.binding_revision = binding_revision;
        s.info.config_revision = config_revision;
        s.info.agent_config_revision = target_agent_config_revision;
        s.info.config = new_config;
        s.agent_enabled = target_enabled;
        *self.agent_prompts.lock().expect("agent prompts poisoned") = Some(target_prompts);
        s.compactor.prompt_inheritance = PromptInheritance {
            role: true,
            instructions: true,
        };
        let old_remote_generation = s.external.retire_generation();
        s.binding_epoch += 1;
        s.metadata.record_base = saved_record;
        s.metadata.rebind_candidate = None;
        let resync_logs = old_visible_agent
            .as_ref()
            .map_or_else(Vec::new, |agent| self.resync_visibility(agent));
        self.publish(&mut s);
        let output = SessionRebindCommitOutput {
            binding_revision,
            config_revision,
            old_remote_generation,
            labels: Self::labels_from_state(&s),
            state_data: self.snapshots.borrow().data.clone(),
        };
        drop(s);
        diagnostic::emit(resync_logs);
        output
    }

    pub(crate) fn finish_rebind_post_commit(self: &Arc<Self>, barrier_id: u64) {
        if self.lock().rebind_barrier == Some(RebindBarrier::Executing(barrier_id)) {
            self.invalidate_prefix();
            self.release_rebind_barrier(barrier_id);
        }
    }

    pub(crate) async fn reconcile_from_disk(
        self: &Arc<Self>,
        operation_id: &OperationId,
        resolve_agent: impl FnOnce(
            &AgentId,
        ) -> Result<
            (ConfigRevision, SharedAgentPrompts, Arc<AtomicBool>, u64),
            Fault,
        >,
    ) -> Result<SessionReconcileResult, Fault> {
        let io = self.metadata_lock.lock().await;
        if self.lock().pending_reconcile_op.as_ref() != Some(operation_id) {
            return Err(conflict());
        }
        let store = self.store_owned().ok_or_else(|| {
            err(
                FaultKind::SessionReconcileRequired,
                "Session store unavailable",
            )
        })?;
        let record = disk(FaultKind::SessionReconcileRequired, move || {
            let r = store.load()?;
            store.sync_dir()?;
            Ok(r)
        })
        .await?;
        let changed = {
            let s = self.lock();
            if s.metadata.record_base.as_ref() == Some(&record) {
                false
            } else if s.metadata.rebind_candidate.as_ref() == Some(&record) {
                true
            } else {
                return Err(conflict());
            }
        };
        drop(io);
        let (_, prompts, enabled, epoch) = resolve_agent(&record.agent_id)?;
        let result = SessionReconcileResult {
            resolved_agent_id: record.agent_id.clone(),
            binding_revision: record.data.binding_revision,
            config_revision: record.data.config_revision,
        };
        // The pending operation still fences execution, so no Turn can build
        // against the recovered configuration before its cache is invalidated.
        if changed {
            self.invalidate_prefix();
        }
        let (labels, old, resync_logs) = {
            let mut s = self.lock();
            if s.pending_reconcile_op.as_ref() != Some(operation_id) {
                return Err(conflict());
            }
            let old = if changed {
                s.binding_epoch += 1;
                s.binding = SessionBinding {
                    agent_id: record.agent_id.clone(),
                    binding_revision: record.data.binding_revision,
                    last_applied_agent_lifecycle_epoch: epoch,
                };
                s.info.agent_id = record.agent_id.clone();
                s.info.binding_revision = record.data.binding_revision;
                s.info.config_revision = record.data.config_revision;
                s.info.agent_config_revision = record.data.agent_config_revision;
                s.info.config = record.data.effective_config.clone();
                s.compactor.prompt_inheritance = record.data.prompt_inheritance;
                Some(s.external.retire_generation())
            } else {
                None
            };
            s.agent_enabled = enabled;
            *self.agent_prompts.lock().expect("agent prompts poisoned") = Some(prompts);
            s.metadata.record_base = Some(record);
            s.metadata.rebind_candidate = None;
            s.pending_reconcile_op = None;
            s.info.pending_reconcile_operation_id = None;
            s.lifecycle.block_reason = None;
            let resync_logs = if !changed && Self::is_automation_visible_locked(&s) {
                self.resync_visibility(&s.binding.agent_id)
            } else {
                Vec::new()
            };
            self.publish(&mut s);
            (Self::labels_from_state(&s), old, resync_logs)
        };
        diagnostic::emit(resync_logs);
        if let Some(old) = old {
            let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
                self.close_external_generation_owned(old);
            }));
        }
        self.push_usage_labels(labels);
        Ok(result)
    }

    pub(crate) fn set_initial_delivery_pending(&self, pending: bool) {
        let mut s = self.lock();
        s.initial_delivery_pending = pending;
        if !pending {
            self.publish(&mut s);
        }
    }
}
