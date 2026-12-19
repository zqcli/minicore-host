//! Compaction model execution and utility accounting before transcript commit.
use super::*;
use crate::CompactionResourceFuture;
use crate::compaction::{self as engine};
use crate::diagnostics::{self as diagnostic};
use minicore_host_runtime::model::{Model, ModelCallContext};
use minicore_host_runtime::prompt::PromptError;
use std::time::Duration;

const DEFAULT_PROMPT_TIMEOUT: Duration = Duration::from_secs(30);

impl SessionController {
    pub(super) async fn run_manual(
        self: &Arc<Self>,
        binding: &CompactionBinding,
        config: &SessionConfig,
        history: RequestHistory,
        preparation: CompactionResourceFuture,
        prompts: engine::CompactionPrompts,
    ) {
        let (cancellation, source) = {
            let state = self.lock();
            let w = state.compactor.active.as_ref().expect("manual work");
            (w.cancellation.clone(), w.source.clone())
        };
        if source.items.is_empty() {
            self.complete_compaction(binding, CompactionOutcome::Unchanged {}, Ok(()))
                .await;
            return;
        }
        let prepared = tokio::select! {
            _ = cancellation.cancelled() => Err(PromptError::Cancelled),
            r = tokio::time::timeout(DEFAULT_PROMPT_TIMEOUT, preparation) => match r {
                Ok(Ok(res)) => Ok(res),
                Ok(Err(f)) => { self.fail_compaction(binding, f).await; return; }
                Err(_) => Err(PromptError::Cancelled),
            },
        };
        let Ok(resources) = prepared else {
            self.fail_compaction(
                binding,
                failure("compaction preparation cancelled or timed out"),
            )
            .await;
            return;
        };
        let Ok(loop_id) = LoopId::new() else {
            self.fail_compaction(binding, failure("failed to allocate compaction loop id"))
                .await;
            return;
        };
        let dl = tokio::time::Instant::now() + DEFAULT_PROMPT_TIMEOUT;
        let plan = history
            .prepare_manual(
                source,
                &resources,
                self,
                loop_id,
                &config.execution.compaction,
                &cancellation,
                dl,
            )
            .await;
        let advances = |p: &engine::CompactionPlan| {
            self.lock()
                .compactor
                .active
                .as_ref()
                .filter(|w| &w.binding == binding)
                .is_some_and(|w| p.covered().end > usize::from(w.previous_coverage > 0))
        };
        match plan {
            Ok(Some(plan)) if advances(&plan) => {
                let dl = tokio::time::Instant::now()
                    + Duration::from_millis(config.execution.model_timeout_ms);
                let ctx = ModelCallContext::new(loop_id, 0, cancellation, dl.into_std());
                self.generate_and_commit(binding, plan, resources.model, ctx, &prompts)
                    .await;
            }
            Ok(_) => {
                self.complete_compaction(binding, CompactionOutcome::Unchanged {}, Ok(()))
                    .await
            }
            Err(fault) => self.fail_compaction(binding, fault).await,
        }
    }

    pub(super) async fn generate_and_commit(
        self: &Arc<Self>,
        binding: &CompactionBinding,
        plan: engine::CompactionPlan,
        model: Arc<dyn Model>,
        context: ModelCallContext,
        prompts: &engine::CompactionPrompts,
    ) {
        {
            let mut state = self.lock();
            let Some(w) = state
                .compactor
                .active
                .as_mut()
                .filter(|w| &w.binding == binding)
            else {
                return;
            };
            if !self.access.execution_allowed_owned() {
                w.activity.cancellation_requested = true;
                w.cancellation.cancel();
            }
            w.activity.state = CompactionState::Summarizing {};
            self.publish(&mut state);
        }
        let utility_loop = context.loop_id;
        let candidate =
            match engine::generate_with_prompts(&plan, model.as_ref(), context, prompts).await {
                Ok(c) => c,
                Err(error) => {
                    self.record_utility(binding, utility_loop, &error.utility_usage);
                    let fault = match error.error {
                        engine::CompactionError::Model(e) => {
                            runner::model_fault_with_kind(FaultKind::SessionCompactionFailed, &e)
                        }
                        e => failure(e.to_string()),
                    };
                    self.fail_after_utility(binding, model.as_ref(), &error.utility_usage, fault)
                        .await;
                    return;
                }
            };
        self.record_utility(binding, utility_loop, &candidate.utility_usage);
        self.commit_compaction(binding, &candidate, model.as_ref())
            .await;
    }

    fn record_utility(
        &self,
        binding: &CompactionBinding,
        loop_id: LoopId,
        usage: &[engine::UtilityUsage],
    ) {
        let mut state = self.lock();
        let Some(w) = state
            .compactor
            .active
            .as_mut()
            .filter(|w| &w.binding == binding)
        else {
            return;
        };
        w.activity.utility_usage = usage
            .iter()
            .map(|v| CompactionUsage {
                request_index: v.request_index,
                usage: v.usage,
                completed: v.completed,
            })
            .collect();
        w.activity.state = CompactionState::Merging {};
        let recs =
            diagnostics::compaction_utilities(&self.identity(), binding, &w.activity, loop_id);
        self.publish(&mut state);
        let recs: Vec<_> = recs
            .into_iter()
            .map(|r| r.published(state.controller_revision, state.runner_revision))
            .collect();
        drop(state);
        diagnostic::emit(recs);
    }
}
