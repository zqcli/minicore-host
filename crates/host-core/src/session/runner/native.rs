//! Native Runtime turn execution loop, steering claim, and step boundary pauses.
use super::*;
use crate::diagnostics::{self as diagnostic};
use crate::resources::BoundResources;
use minicore_host_runtime::model::{
    AssistantPart, ModelCallEvent, ModelCallParams, ModelDriver, ModelDriverConfig,
    ModelFinishReason, ModelRequest, ModelResponse, ModelTiming, ToolCall,
};
use minicore_host_runtime::tools::{
    ToolBatchContext, ToolBatchStop, ToolOutputEmitter, run_tool_batch,
};
use std::collections::BTreeSet;
use tokio_util::sync::CancellationToken;

struct NativeStepCtx<'a> {
    fragments: crate::hooks::PromptFragments,
    turn_id: &'a TurnId,
    loop_id: LoopId,
    execution: &'a mut ExecutionConfig,
    compaction_prompts: &'a crate::compaction::CompactionPrompts,
    binding: &'a crate::PreparedTurnBinding,
    driver: &'a ModelDriver<'a>,
    cancellation: &'a CancellationToken,
    options: &'a minicore_host_runtime::ExecutionOptions,
    seen_tools: Arc<BTreeSet<minicore_host_runtime::ToolCallId>>,
}

impl SessionController {
    pub(super) async fn run_turn(
        self: &Arc<Self>,
        turn_id: TurnId,
        batch: Vec<QueuedInput>,
        resources: PreparedTurnResources,
        binding: crate::PreparedTurnBinding,
    ) {
        let initial_prompt = if matches!(resources, PreparedTurnResources::ExternalAgent(_)) {
            external_agent::format_external_agent_input_batch(&batch)
        } else {
            String::new()
        };
        let records = {
            let mut s = self.lock();
            let recs = self.accept_bound_inputs(&mut s, batch);
            let a = s.runner.active.as_mut().expect("bound Turn");
            if a.info.state == TurnState::Starting {
                a.info.state = TurnState::Running;
            }
            self.publish(&mut s);
            recs.into_iter()
                .map(|r| r.published(s.controller_revision, s.runner_revision))
                .collect::<Vec<_>>()
        };
        diagnostic::emit(records);
        let result = match resources {
            PreparedTurnResources::Native(b, p) => {
                AssertUnwindSafe(self.run_steps(&turn_id, b, p, binding))
                    .catch_unwind()
                    .await
            }
            PreparedTurnResources::ExternalAgent(b) => {
                AssertUnwindSafe(self.run_external_agent_steps(
                    &turn_id,
                    b,
                    initial_prompt,
                    binding,
                ))
                .catch_unwind()
                .await
            }
        };
        let (outcome, fault) = result.unwrap_or_else(|_| {
            (
                TurnOutcome::Failed,
                Some(err(
                    FaultKind::TurnInternalUnexpected,
                    "Turn execution panicked",
                )),
            )
        });
        self.finish_turn(&turn_id, outcome, fault).await;
    }

    async fn run_steps(
        self: &Arc<Self>,
        turn_id: &TurnId,
        resources: BoundResources,
        compaction_prompts: crate::compaction::CompactionPrompts,
        binding: crate::PreparedTurnBinding,
    ) -> (TurnOutcome, Option<Fault>) {
        if let Err(e) = resources.options.validate() {
            return (
                TurnOutcome::Failed,
                Some(err(FaultKind::TurnInternalUnexpected, e.to_string())),
            );
        }
        let mut execution = resources.execution;
        let options = &resources.options;
        let model = Arc::clone(execution.model());
        let driver = match ModelDriver::new(
            model.as_ref(),
            ModelDriverConfig::new(
                options.model_timeout,
                options.model_retry_attempts,
                options.model_retry_base_delay,
            ),
        ) {
            Ok(d) => d,
            Err(e) => return (TurnOutcome::Failed, Some(runtime_model_fault(&e))),
        };
        let (loop_id, cancellation) = {
            let s = self.lock();
            let a = s.runner.active.as_ref().expect("owned Turn");
            (a.loop_id, a.cancellation.clone())
        };
        let mut fragments = crate::hooks::PromptFragments::default();
        let prepared = fragments.refresh(&binding, &cancellation).await;
        if binding
            .hooks
            .as_ref()
            .is_some_and(|hooks| hooks.has_prompts())
            && self.turn_stopped(turn_id, options.deadline)
        {
            return (TurnOutcome::Cancelled, None);
        }
        if let Err(fault) = prepared {
            return (TurnOutcome::Failed, Some(fault));
        }
        let mut ctx = NativeStepCtx {
            fragments,
            turn_id,
            loop_id,
            execution: &mut execution,
            compaction_prompts: &compaction_prompts,
            binding: &binding,
            driver: &driver,
            cancellation: &cancellation,
            options,
            seen_tools: Arc::default(),
        };
        loop {
            if !self
                .wait_while_paused(turn_id, options.deadline, &cancellation)
                .await
            {
                return (TurnOutcome::Cancelled, None);
            }
            let reqs = self
                .lock()
                .runner
                .active
                .as_ref()
                .expect("owned Turn")
                .info
                .requests;
            let Ok(req_idx) = u32::try_from(reqs) else {
                return (
                    TurnOutcome::Failed,
                    Some(err(
                        FaultKind::TurnInternalUnexpected,
                        "response index exhausted",
                    )),
                );
            };
            let request = match self.prepare_step_request(&mut ctx, req_idx).await {
                Ok(r) => r,
                Err(term) => return term,
            };
            let (response, timing) = match self.execute_model_step(&ctx, req_idx, request).await {
                Ok(v) => v,
                Err(term) => return term,
            };
            let calls: Vec<_> = response
                .parts()
                .iter()
                .filter_map(AssistantPart::as_tool_call)
                .collect();
            for c in &calls {
                Arc::make_mut(&mut ctx.seen_tools).insert(c.tool_call_id().clone());
            }
            let finish = calls
                .is_empty()
                .then(|| finish_for_reason(response.finish_reason()));
            if let Some((TurnOutcome::Failed, fault)) = &finish {
                self.claim_turn(turn_id, TurnOutcome::Failed, fault.clone());
            }
            let item = HistoryItem::Assistant(minicore_host_runtime::AssistantHistory {
                loop_id,
                request_index: req_idx,
                model: ctx.execution.descriptor().model_ref.clone(),
                reasoning: ctx.execution.reasoning(),
                content: response.parts().to_vec(),
                provider_replay: response.provider_replay().cloned(),
                finish_reason: response.finish_reason(),
                usage: response.usage().copied().unwrap_or_default(),
                timing,
            });
            if self.save_history(turn_id, &[item]).await.is_err() {
                return finish.unwrap_or((TurnOutcome::Failed, None));
            }
            if let Some((outcome, fault)) = finish {
                if outcome == TurnOutcome::Failed {
                    return (outcome, fault);
                }
                if self.claim_or_complete_turn(turn_id, options.deadline) {
                    continue;
                }
                return (TurnOutcome::Completed, None);
            }
            if !self
                .wait_while_paused(turn_id, options.deadline, &cancellation)
                .await
                || self.turn_stopped(turn_id, options.deadline)
            {
                cancellation.cancel();
            }
            if let Some(term) = self.execute_tool_step(&ctx, req_idx, &calls).await {
                return term;
            }
        }
    }

    fn claim_or_complete_turn(
        &self,
        turn_id: &TurnId,
        deadline: Option<tokio::time::Instant>,
    ) -> bool {
        let (continued, recs) = {
            let mut s = self.lock();
            if self.stop_turn_locked(&mut s, turn_id, deadline) {
                (false, Vec::new())
            } else if let Some(recs) = self.claim_steering_locked(&mut s, turn_id, true) {
                (true, recs)
            } else {
                s.runner
                    .active
                    .as_mut()
                    .expect("owned Turn")
                    .claim_terminal(TurnOutcome::Completed, None);
                self.publish(&mut s);
                (false, Vec::new())
            }
        };
        diagnostic::emit(recs);
        continued
    }

    async fn prepare_step_request(
        self: &Arc<Self>,
        ctx: &mut NativeStepCtx<'_>,
        req_idx: u32,
    ) -> Result<ModelRequest, (TurnOutcome, Option<Fault>)> {
        let mut dl = step_deadline(ctx.options.deadline, ctx.options.prompt_timeout);
        loop {
            if self.turn_stopped(ctx.turn_id, ctx.options.deadline) {
                return Err((TurnOutcome::Cancelled, None));
            }
            self.consume_steering(ctx.turn_id);
            let prepared = self
                .prepare_request(
                    ctx.turn_id,
                    req_idx,
                    ctx.execution,
                    &mut ctx.fragments,
                    ctx.binding,
                    ctx.compaction_prompts,
                    ctx.cancellation,
                    &mut dl,
                    ctx.options,
                )
                .await;
            if self.turn_stopped(ctx.turn_id, ctx.options.deadline) {
                return Err((TurnOutcome::Cancelled, None));
            }
            let req = prepared.map_err(|f| {
                let keep = f.kind() != Some(FaultKind::SessionHistoryWriteFailed);
                (TurnOutcome::Failed, keep.then_some(f))
            })?;
            if self.consume_steering(ctx.turn_id) {
                continue;
            }
            if self.begin_model_request(ctx.turn_id, req_idx, ctx.options.deadline) {
                return Ok(req);
            }
            if self.turn_stopped(ctx.turn_id, ctx.options.deadline) {
                return Err((TurnOutcome::Cancelled, None));
            }
            if self.lock().lifecycle.is_step_paused() {
                if !self
                    .wait_while_paused(ctx.turn_id, ctx.options.deadline, ctx.cancellation)
                    .await
                {
                    return Err((TurnOutcome::Cancelled, None));
                }
                dl = step_deadline(ctx.options.deadline, ctx.options.prompt_timeout);
            }
        }
    }

    async fn execute_model_step(
        &self,
        ctx: &NativeStepCtx<'_>,
        req_idx: u32,
        request: ModelRequest,
    ) -> Result<(ModelResponse, Option<ModelTiming>), (TurnOutcome, Option<Fault>)> {
        let params = ModelCallParams {
            loop_id: ctx.loop_id,
            request_index: req_idx,
            cancellation: ctx.cancellation.clone(),
            deadline: ctx.options.deadline.map(tokio::time::Instant::into_std),
            session_id: Some(Arc::from(self.id.as_str())),
            prior_tool_call_ids: Some(Arc::clone(&ctx.seen_tools)),
        };
        let (mut started_at, mut first_token_ms) = (None::<tokio::time::Instant>, None::<u64>);
        let report = ctx
            .driver
            .call(request, params, &mut |event| {
                match &event {
                    ModelCallEvent::AttemptStarted(_) => {
                        started_at = Some(tokio::time::Instant::now());
                        first_token_ms = None;
                    }
                    ModelCallEvent::TextDelta(_) | ModelCallEvent::ReasoningDelta(_) => {
                        if first_token_ms.is_none()
                            && let Some(s) = started_at
                        {
                            first_token_ms = Some(elapsed_ms(s));
                        }
                    }
                    _ => {}
                }
                self.observe_model_call(ctx.turn_id, req_idx, event);
            })
            .await;
        let timing = started_at.map(|s| ModelTiming {
            first_token_ms,
            duration_ms: Some(elapsed_ms(s)),
        });
        let source = {
            let mut s = self.lock();
            let a = s.runner.active.as_mut().expect("owned Turn");
            a.info.model_attempts.resize(req_idx as usize + 1, 0);
            a.info.model_attempts[req_idx as usize] = report.attempts;
            a.info.model_retry = None;
            let src = self.turn_identity(&a.info);
            self.publish(&mut s);
            src
        };
        let prov = ctx
            .execution
            .model()
            .usage_source()
            .map(|s| s.provider.as_str());
        let model_ref = ctx.execution.descriptor().model_ref.as_str();
        diagnostic::emit(diagnostics::model_reported(
            &source,
            ctx.loop_id,
            req_idx,
            model_ref,
            prov,
            timing,
            &report,
        ));
        match report.outcome {
            Ok(r) => Ok((r, timing)),
            Err(mut f) => {
                let dl = f.deadline_source() == Some(minicore_host_runtime::DeadlineSource::Turn);
                let stopped = self.turn_stopped(ctx.turn_id, ctx.options.deadline) || dl;
                {
                    let mut s = self.lock();
                    let a = s.runner.active.as_mut().expect("owned Turn");
                    a.pending_partial = f.partial.take().map(|v| *v);
                    a.deadline_expired |= dl;
                }
                let fault = (!stopped).then(|| runtime_model_fault(f.error()));
                let out = if stopped {
                    TurnOutcome::Cancelled
                } else {
                    TurnOutcome::Failed
                };
                Err((out, fault))
            }
        }
    }

    async fn execute_tool_step(
        self: &Arc<Self>,
        ctx: &NativeStepCtx<'_>,
        req_idx: u32,
        calls: &[&ToolCall],
    ) -> Option<(TurnOutcome, Option<Fault>)> {
        {
            let mut s = self.lock();
            let a = s.runner.active.as_mut().expect("owned Turn");
            a.info.tool_rounds += 1;
            a.info.phase = Some(TurnPhase::Tools);
            self.publish(&mut s);
        }
        let (sref, tid) = (Arc::clone(self), ctx.turn_id.clone());
        let emitter: ToolOutputEmitter =
            Arc::new(move |cid, ch, txt| sref.emit_tool_batch_output(&tid, cid, ch, txt));
        let host = Arc::new(super::interaction::SessionToolHost {
            session: Arc::clone(self),
            turn_id: ctx.turn_id.clone(),
        });
        let batch_ctx = ToolBatchContext {
            loop_id: ctx.loop_id,
            request_index: req_idx,
            cancellation: ctx.cancellation.clone(),
            deadline: ctx.options.deadline.map(tokio::time::Instant::into_std),
            tool_timeout: ctx.options.tool_timeout,
            output_emitter: Some(emitter),
        };
        let batch = run_tool_batch(ctx.execution, calls, batch_ctx, host).await;
        let stop = batch.stop.map(|s| match s {
            ToolBatchStop::Cancelled => (TurnOutcome::Cancelled, None),
            ToolBatchStop::Deadline => {
                self.lock()
                    .runner
                    .active
                    .as_mut()
                    .expect("owned Turn")
                    .deadline_expired = true;
                (TurnOutcome::Cancelled, None)
            }
            ToolBatchStop::Policy(d)
            | ToolBatchStop::Interaction(d)
            | ToolBatchStop::Internal(d) => (
                TurnOutcome::Failed,
                Some(err(FaultKind::TurnInternalUnexpected, d.message().as_str())),
            ),
        });
        if let Some((outcome, fault)) = &stop {
            self.claim_turn(ctx.turn_id, *outcome, fault.clone());
        }
        let results: Vec<_> = batch
            .results
            .into_iter()
            .map(HistoryItem::ToolResult)
            .collect();
        if self.save_history(ctx.turn_id, &results).await.is_err() {
            return Some(stop.unwrap_or((TurnOutcome::Failed, None)));
        }
        stop
    }
}

fn elapsed_ms(started: tokio::time::Instant) -> u64 {
    started.elapsed().as_millis().min(u64::MAX as u128) as u64
}

fn step_deadline(
    turn_dl: Option<tokio::time::Instant>,
    step_timeout: std::time::Duration,
) -> tokio::time::Instant {
    let local = tokio::time::Instant::now() + step_timeout;
    turn_dl.map_or(local, |d| d.min(local))
}

fn finish_for_reason(reason: ModelFinishReason) -> (TurnOutcome, Option<Fault>) {
    let (kind, msg) = match reason {
        ModelFinishReason::Stop => return (TurnOutcome::Completed, None),
        ModelFinishReason::Unknown | ModelFinishReason::ToolCalls => {
            let summary = minicore_host_runtime::error::DiagnosticSummary::new(
                Text::new("model returned an invalid response"),
                false,
            )
            .expect("static");
            let e = minicore_host_runtime::model::ModelError::started(
                minicore_host_runtime::model::ModelErrorKind::InvalidProviderResponse,
                summary,
            );
            return (TurnOutcome::Failed, Some(runtime_model_fault(&e)));
        }
        ModelFinishReason::Length => (
            FaultKind::TurnModelOutputLimit,
            "model output exceeded the configured limit",
        ),
        ModelFinishReason::Refused => (
            FaultKind::TurnModelResponseRejected,
            "model refused to answer",
        ),
        ModelFinishReason::ContentFiltered => (
            FaultKind::TurnModelResponseRejected,
            "model response was content filtered",
        ),
    };
    (TurnOutcome::Failed, Some(err(kind, msg)))
}
