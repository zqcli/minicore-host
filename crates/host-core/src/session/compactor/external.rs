//! External compaction keeps Host history intact and saves only confirmed facts.
use super::*;
use crate::storage::UtilityUsageSample;
use crate::{ExternalAgentCompactionRequest, ExternalAgentCompactionResult, ResourceResolver};

impl SessionController {
    pub(super) async fn run_external(
        self: &Arc<Self>,
        binding: &CompactionBinding,
        config: SessionConfig,
        resolver: Arc<dyn ResourceResolver>,
    ) {
        let request = {
            let mut state = self.lock();
            let reference = state.external.session.clone();
            let context = state.external.context.clone();
            let Some(work) = state
                .compactor
                .active
                .as_mut()
                .filter(|w| &w.binding == binding)
            else {
                return;
            };
            let cancellation = work.cancellation.clone();
            work.activity.state = CompactionState::Summarizing {};
            self.publish(&mut state);
            reference.map(|external_session| ExternalAgentCompactionRequest {
                session_id: self.id.clone(),
                config: config.clone(),
                external_session,
                context,
                cancellation,
            })
        };
        let Some(request) = request else {
            self.complete_compaction(binding, CompactionOutcome::Unchanged, Ok(()))
                .await;
            return;
        };
        if request.cancellation.is_cancelled() {
            self.complete_compaction(
                binding,
                CompactionOutcome::Cancelled,
                Err(failure("compaction cancelled before backend preparation")),
            )
            .await;
            return;
        }
        let result = match resolver.compact_external_session(request).await {
            Ok(result) => result,
            Err(fault) => {
                self.fail_compaction(binding, fault).await;
                return;
            }
        };
        self.commit_external_compaction(binding, &config, result)
            .await;
    }

    async fn commit_external_compaction(
        self: &Arc<Self>,
        binding: &CompactionBinding,
        config: &SessionConfig,
        result: ExternalAgentCompactionResult,
    ) {
        let ExternalAgentCompactionResult {
            outcome,
            context,
            usage,
            usage_source,
        } = result;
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
            if state.info.config.model == config.model {
                if let Some(context) = context.filter(|context| {
                    context.model == config.model
                        && state.external.session.as_ref().is_some_and(|reference| {
                            reference.session_id == context.external_session_id
                        })
                }) {
                    state.external.context = Some(context);
                } else if matches!(
                    outcome,
                    CompactionOutcome::ExternalCompacted { .. } | CompactionOutcome::Failed { .. }
                ) {
                    // A pre-compaction occupancy is no longer current.
                    state.external.context = None;
                }
            }
            let record = entry.map(|entry| {
                let mut record =
                    HistoryRecord::new(self.id.clone(), state.transcript.position, entry);
                record.usage_source = usage_source;
                record.usage_model = Some(config.model.clone());
                record.utility_usage = usage
                    .map(|usage| vec![UtilityUsageSample::new(Some(usage))])
                    .unwrap_or_default();
                state.info.last_activity_at = state.info.last_activity_at.max(record.recorded_at);
                record
            });
            (record, pre_diag)
        };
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
