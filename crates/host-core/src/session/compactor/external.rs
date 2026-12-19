//! External compaction keeps Host history intact and saves only confirmed facts.
use super::*;
use crate::storage::UtilityUsageSample;
use crate::{ExternalAgentCompactionRequest, ExternalAgentCompactionResult};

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
        if !resolver
            .external_resume_domain(&request.config.source)
            .accepts(request.external_session.resume_domain.as_deref())
        {
            self.fail_compaction(
                binding,
                err(
                    FaultKind::SessionConfigInvalid,
                    "external session resume domain changed",
                ),
            )
            .await;
            return;
        }
        let mut prepared = match resolver.prepare_external_compaction(request).await {
            Ok(prepared) => prepared,
            Err(fault) => {
                self.fail_compaction(binding, fault).await;
                return;
            }
        };
        prepared.close_routes = close_routes;
        if let Err(fault) = self
            .prepare_external(binding, epoch, &prepared.request)
            .await
        {
            self.fail_compaction(binding, fault).await;
            return;
        }
        let model = prepared.request.config.model.clone();
        let result = match resolver.compact_external_session(prepared).await {
            Ok(result) => result,
            Err(fault) => {
                self.fail_compaction(binding, fault).await;
                return;
            }
        };
        self.commit_external_compaction(binding, epoch, model, result)
            .await;
    }

    // A crash after dispatch must never resurrect the old occupancy. Serialize
    // this save with config updates and activity checkpoints, not remote I/O.
    async fn prepare_external(
        &self,
        binding: &CompactionBinding,
        epoch: u64,
        request: &ExternalAgentCompactionRequest,
    ) -> Result<(), Fault> {
        let _io = self.metadata_lock.lock().await;
        let candidate = {
            let state = self.lock();
            if state.binding_epoch != epoch
                || state.external.session.as_ref() != Some(&request.external_session)
                || state
                    .compactor
                    .active
                    .as_ref()
                    .is_none_or(|w| &w.binding != binding)
                || request.cancellation.is_cancelled()
            {
                return Err(stale());
            }
            (state.info.mode == StorageMode::Persistent).then(|| {
                let mut candidate = self.record(&state);
                candidate.data.external_context = None;
                candidate
            })
        };
        self.save_record(candidate.clone()).await?;
        let mut state = self.lock();
        if let Some(record) = candidate {
            state.metadata.record_base = Some(record);
        }
        if state.binding_epoch != epoch {
            return Err(stale());
        }
        state.external.context = None;
        let work = state
            .compactor
            .active
            .as_mut()
            .filter(|w| &w.binding == binding)
            .ok_or_else(stale)?;
        if work.cancellation.is_cancelled() {
            return Err(failure("compaction cancelled during backend preparation"));
        }
        work.external_dispatched = true;
        work.activity.state = CompactionState::Summarizing {};
        self.publish(&mut state);
        Ok(())
    }

    async fn commit_external_compaction(
        self: &Arc<Self>,
        binding: &CompactionBinding,
        epoch: u64,
        model: ModelRef,
        result: ExternalAgentCompactionResult,
    ) {
        let ExternalAgentCompactionResult {
            outcome,
            context,
            usage,
            usage_source,
        } = result;
        let _append = self.append_lock.lock().await;
        let io = self.metadata_lock.lock().await;
        let (record, pre_diag, candidate) = {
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
                // The external checkpoint already exists. Late cancellation must
                // not claim that this change was rolled back while Host saves it.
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
                record.usage_source = usage_source;
                record.usage_model = Some(model.clone());
                record.utility_usage = usage
                    .map(|usage| vec![UtilityUsageSample::new(Some(usage))])
                    .unwrap_or_default();
                state.info.last_activity_at = state.info.last_activity_at.max(record.recorded_at);
                record
            });
            let candidate = context
                .filter(|context| {
                    matches!(outcome, CompactionOutcome::ExternalCompacted { .. })
                        && state.binding_epoch == epoch
                        && context.model == model
                        && state.external.session.as_ref().is_some_and(|reference| {
                            reference.session_id == context.external_session_id
                        })
                })
                .and_then(|context| {
                    state.external.context = Some(context);
                    (state.info.mode == StorageMode::Persistent).then(|| self.record(&state))
                });
            (record, pre_diag, candidate)
        };
        if let Some(candidate) = candidate {
            match self.save_record(Some(candidate.clone())).await {
                Ok(()) => self.lock().metadata.record_base = Some(candidate),
                Err(fault) => {
                    // Disk still says Unknown. Keep the confirmed checkpoint
                    // and report the failed occupancy save independently.
                    let rev = self.lock().controller_revision;
                    diagnostics::history_failed(
                        diagnostics::compaction_context(&self.identity(), binding),
                        &fault.ensure_diagnostic_id(),
                        "external_context",
                        rev,
                    )
                    .emit();
                }
            }
        }
        drop(io);
        let fault = match &outcome {
            CompactionOutcome::Failed { fault } => Some(fault.clone().ensure_diagnostic_id()),
            _ => None,
        };
        if let Some(record) = record {
            if self
                .append_compaction_entry(binding, record, pre_diag, fault, |_| outcome)
                .await
            {
                self.checkpoint_tree().await;
            }
        } else {
            self.complete_compaction(binding, outcome, fault.map_or(Ok(()), Err))
                .await;
        }
    }
}
