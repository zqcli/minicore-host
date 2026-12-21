//! External compaction keeps Host history intact and saves only confirmed facts.
use super::*;
use crate::session::runner::external_agent::ExternalCheckpoint;
use crate::storage::{ExternalRecovery, UtilityUsageSample};
use crate::{ExternalAgentCompactionRequest, ExternalAgentCompactionResult};

pub(super) struct ExternalCommit {
    original: ExternalCheckpoint,
    epoch: u64,
    invalidation_epoch: u64,
    pub(super) generation: u64,
    model: ModelRef,
}

impl SessionController {
    pub(super) async fn run_external(
        self: &Arc<Self>,
        binding: &CompactionBinding,
        request: Option<ExternalAgentCompactionRequest>,
        epoch: u64,
        resolver: Arc<dyn crate::ResourceResolver>,
        close_routes: Option<Arc<crate::configuration::ExternalCloseRoutes>>,
    ) {
        let Some(request) = request else {
            self.complete_compaction(binding, CompactionOutcome::Unchanged {}, Ok(()))
                .await;
            return;
        };
        let mut prepared = match resolver.prepare_external_compaction(request).await {
            Ok(prepared) => prepared,
            Err(fault) => {
                self.fail_compaction(binding, fault).await;
                return;
            }
        };
        // A generation may have retired while the resolver was binding the utility request.
        let request = &prepared.request;
        if !resolver
            .external_resume_binding(&request.config.source)
            .is_some_and(|(caps, instance)| {
                caps.compaction
                    && caps.accepts_checkpoint(
                        &request.config.source,
                        &resolver.external_resume_domain(&request.config.source),
                        instance,
                        &request.external_session,
                        request.expected_instance_id,
                    )
            })
        {
            self.fail_compaction(
                binding,
                err(
                    FaultKind::SessionConfigInvalid,
                    "external compaction driver generation changed",
                ),
            )
            .await;
            return;
        }
        prepared.close_routes = close_routes;
        let commit = match self
            .prepare_external(
                binding,
                epoch,
                &prepared.request,
                prepared.recovery_scope.as_deref(),
            )
            .await
        {
            Ok(commit) => commit,
            Err(fault) => {
                self.fail_compaction(binding, fault).await;
                return;
            }
        };
        let result =
            match AssertUnwindSafe(async { resolver.compact_external_session(prepared).await })
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err(failure("external compaction worker panicked")))
            {
                Ok(result) => result,
                Err(fault) => {
                    self.discard_external_compaction(commit.generation);
                    self.fail_compaction(binding, fault).await;
                    return;
                }
            };
        self.commit_external_compaction(binding, commit, result)
            .await;
    }

    // Withdraw confirmation before any remote write, retaining only recovery identity.
    async fn prepare_external(
        &self,
        binding: &CompactionBinding,
        epoch: u64,
        request: &ExternalAgentCompactionRequest,
        scope: Option<&str>,
    ) -> Result<ExternalCommit, Fault> {
        let _io = self.metadata_lock.lock().await;
        let commit = {
            let state = self.lock();
            let mut original = ExternalCheckpoint::current(&state);
            if state.binding_epoch != epoch
                || original.instance != request.expected_instance_id
                || state.external.next_remote_generation != request.remote_generation
                || !matches!(&original.continuity,ExternalContinuity::Confirmed{reference,..} if reference == &request.external_session)
                || !original.valid_prefix(&state, state.transcript.position as usize)
                || state
                    .compactor
                    .active
                    .as_ref()
                    .is_none_or(|w| &w.binding != binding)
                || request.cancellation.is_cancelled()
            {
                return Err(stale());
            }
            original.recovery = ExternalRecovery::bind(&state, &request.external_session, scope)?;
            ExternalCommit {
                original,
                epoch,
                invalidation_epoch: state.external.invalidation_epoch,
                generation: request.remote_generation,
                model: request.config.model.clone(),
            }
        };
        self.save_external_checkpoint(ExternalCheckpoint::unconfirmed(
            commit.original.recovery.clone(),
        ))
        .await?;
        let cancelled = {
            let mut state = self.lock();
            if state.binding_epoch != epoch
                || state.external.invalidation_epoch != commit.invalidation_epoch
            {
                return Err(stale());
            }
            let work = state
                .compactor
                .active
                .as_mut()
                .filter(|w| &w.binding == binding)
                .ok_or_else(stale)?;
            if work.cancellation.is_cancelled() {
                true
            } else {
                work.external_dispatched = true;
                work.activity.state = CompactionState::Summarizing {};
                self.publish(&mut state);
                false
            }
        };
        if cancelled {
            self.publish_external_compaction(commit).await?;
            return Err(failure("compaction cancelled during backend preparation"));
        }
        Ok(commit)
    }

    pub(super) fn discard_external_compaction(&self, generation: u64) {
        {
            let mut state = self.lock();
            if state.external.next_remote_generation == generation {
                state.external.retire_generation();
                self.publish(&mut state);
            }
        }
        self.close_external_generation_owned(generation);
    }

    async fn commit_external_compaction(
        self: &Arc<Self>,
        binding: &CompactionBinding,
        mut commit: ExternalCommit,
        result: ExternalAgentCompactionResult,
    ) {
        let ExternalAgentCompactionResult {
            mut outcome,
            context,
            usage,
            usage_source,
        } = result;
        if matches!(&outcome, CompactionOutcome::Compacted { .. })
            || matches!(&outcome, CompactionOutcome::ExternalCompacted {compaction} if compaction.validate().is_err())
        {
            outcome = CompactionOutcome::Failed {
                fault: failure("invalid external checkpoint"),
            };
        }
        let _append = self.append_lock.lock().await;
        let (record, pre_diag) = {
            let mut state = self.lock();
            let Some(work) = state
                .compactor
                .active
                .as_mut()
                .filter(|w| &w.binding == binding)
            else {
                return;
            };
            work.activity.utility_usage = usage
                .map(|usage| {
                    vec![CompactionUsage {
                        request_index: 0,
                        usage: Some(usage),
                        completed: matches!(outcome, CompactionOutcome::ExternalCompacted { .. }),
                    }]
                })
                .unwrap_or_default();
            let entry = if let CompactionOutcome::ExternalCompacted { compaction } = &outcome {
                // Confirmation wins over a late local cancellation.
                work.activity.state = CompactionState::CommittingExternal {
                    compaction: compaction.clone(),
                };
                Some(HistoryEntry::ExternalCompaction {
                    compaction: compaction.clone(),
                })
            } else {
                usage.map(|_| HistoryEntry::UtilityUsage)
            };
            let pre_diag = work.committing().then(|| {
                diagnostics::compaction(
                    &self.identity(),
                    binding,
                    &work.activity,
                    diagnostics::CompactionEvent::Committing,
                )
            });
            let record = entry.map(|entry| {
                let mut record =
                    HistoryRecord::new(self.id.clone(), state.transcript.position, entry);
                record.execution = Some(transcript::execution_origin(&state));
                record.usage_source = usage_source;
                record.usage_model = Some(commit.model.clone());
                record.utility_usage = usage
                    .map(|usage| vec![UtilityUsageSample::new(Some(usage))])
                    .unwrap_or_default();
                state.info.last_activity_at = state.info.last_activity_at.max(record.recorded_at);
                record
            });
            if matches!(outcome, CompactionOutcome::ExternalCompacted { .. })
                && let ExternalContinuity::Confirmed {
                    reference,
                    confirmed_position_exclusive,
                    coverage,
                    ..
                } = &mut commit.original.continuity
            {
                *confirmed_position_exclusive = state.transcript.position + 1;
                *coverage = ExternalHistoryCoverage::ExternalCompacted {};
                commit.original.context = context.filter(|c| {
                    c.external_session_id == reference.session_id && c.model == commit.model
                });
            }
            (record, pre_diag)
        };
        let fault = match &outcome {
            CompactionOutcome::Failed { fault } => Some(fault.clone().ensure_diagnostic_id()),
            _ => None,
        };
        let confirmed = matches!(
            outcome,
            CompactionOutcome::ExternalCompacted { .. } | CompactionOutcome::Unchanged {}
        );
        let generation = commit.generation;
        if !confirmed {
            self.discard_external_compaction(generation);
        }
        let publish = confirmed.then_some(commit);
        if let Some(record) = record {
            if self
                .append_compaction_entry(binding, record, pre_diag, fault, publish, |_| outcome)
                .await
            {
                self.checkpoint_tree().await;
            }
        } else {
            if let Some(commit) = publish {
                let result = {
                    let _io = self.metadata_lock.lock().await;
                    self.publish_external_compaction(commit).await
                };
                if let Err(fault) = result {
                    self.fail_compaction(binding, fault).await;
                    return;
                }
            }
            self.complete_compaction(binding, outcome, fault.map_or(Ok(()), Err))
                .await;
        }
    }

    // Called under metadata_lock, after any required journal append has synced.
    pub(super) async fn publish_external_compaction(
        &self,
        commit: ExternalCommit,
    ) -> Result<(), Fault> {
        let valid = {
            let state = self.lock();
            state.binding_epoch == commit.epoch
                && state.external.invalidation_epoch == commit.invalidation_epoch
                && state.external.next_remote_generation == commit.generation
                && state.lifecycle.block_reason.is_none()
                && state.compactor.active.as_ref().is_some_and(|work| {
                    work.unconfirmed_cleanup
                        .as_ref()
                        .is_none_or(|slot| slot.lock().unwrap_or_else(|e| e.into_inner()).is_none())
                })
        };
        if !valid {
            self.discard_external_compaction(commit.generation);
            return Ok(());
        }
        if let Err(fault) = self.save_external_checkpoint(commit.original).await {
            self.lock().lifecycle.set_block_reason(fault.clone());
            self.discard_external_compaction(commit.generation);
            return Err(fault);
        }
        Ok(())
    }
}
