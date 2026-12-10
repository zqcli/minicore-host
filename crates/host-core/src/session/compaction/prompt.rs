//! Session request preparation over a shared accepted history view.
use super::*;
use minicore_host_runtime::{
    HistoryView,
    model::{ModelLimits, ModelRequest},
    prompt::{PreparedPrompt, PromptError, PromptRequest},
};
use std::collections::BTreeSet;

/// Sharing the native buffer avoids copying full history bodies. Input metadata
/// is copied for this view; only actual compaction flattens the selected native
/// context, outside the owner lock.
pub(super) struct RequestHistory {
    raw: Arc<Vec<HistoryItem>>,
    summary: Option<HistoryItem>,
    input_provenance: input_provenance::InputProvenance,
    revision: u64,
    covered: usize,
    usage_from: usize,
    preserve_from: usize,
    active_turn_start: Option<usize>,
    delegated_by: Option<SessionRef>,
    pub(super) previous_coverage: u64,
}
impl RequestHistory {
    pub(super) fn new(state: &SessionState) -> Result<Self, Fault> {
        let covered = state
            .projection
            .as_ref()
            .map_or(0, |value| value.marker.covered_items);
        let covered_index = usize::try_from(covered).map_err(|_| stale())?;
        if covered_index > state.history.len() {
            return Err(stale());
        }
        let summary = state
            .projection
            .as_ref()
            .map(|value| HistoryItem::Summary(value.marker.summary.clone()));
        let prefix = usize::from(summary.is_some());
        let mut input_provenance = input_provenance::InputProvenance::default();
        input_provenance.append_range(
            &state.input_provenance,
            covered_index..state.history.len(),
            prefix,
        );
        let mut preserve = state
            .active
            .as_ref()
            .map_or(state.history.len(), |active| active.save_cursor);
        if let Some(start) = incomplete_tail(&state.history[..preserve]) {
            preserve = preserve.min(start);
        }
        let active_turn_start = state
            .active
            .as_ref()
            .map(|active| prefix + active.start_history.saturating_sub(covered_index));
        Ok(Self {
            raw: Arc::clone(&state.history),
            summary,
            input_provenance,
            revision: state.history_position,
            covered: covered_index,
            usage_from: state.projection.as_ref().map_or(0, |p| p.source_items),
            preserve_from: prefix + preserve.saturating_sub(covered_index),
            active_turn_start,
            delegated_by: state.info.delegated_by.clone(),
            previous_coverage: covered,
        })
    }
    pub(super) fn continuation_hint(&self) -> engine::ContinuationHint {
        let Some(turn_start) = self.active_turn_start else {
            return engine::ContinuationHint {
                active_directives: Vec::new(),
                active_turn: false,
            };
        };
        let active_directives = self
            .view()
            .iter()
            .enumerate()
            .skip(turn_start)
            .filter_map(|(index, item)| {
                matches!(item, HistoryItem::User(_))
                    .then(|| {
                        is_authoritative_directive(
                            self.input_provenance.source(index),
                            self.delegated_by.as_ref(),
                        )
                        .then_some(index)
                    })
                    .flatten()
            })
            .collect();
        engine::ContinuationHint {
            active_directives,
            active_turn: true,
        }
    }
    pub(super) fn view(&self) -> HistoryView<'_> {
        HistoryView::new(self.summary.as_slice(), &self.raw[self.covered..])
    }
    pub(super) fn snapshot(&self) -> HistorySnapshot {
        HistorySnapshot {
            revision: self.revision,
            items: self.view().iter().cloned().collect::<Vec<_>>().into(),
        }
    }
    pub(super) fn usage_anchor(&self, current_model: &str) -> Option<engine::UsageAnchor> {
        let len = self.view().len();
        // Retained responses may have measured the prefix the summary replaced.
        // Only a response produced after this marker can calibrate this prompt.
        self.raw[self.usage_from..]
            .iter()
            .rev()
            .enumerate()
            .find_map(|(rev_index, item)| {
                let effective_item_index = len - 1 - rev_index;
                let HistoryItem::Assistant(response) = item else {
                    return None;
                };
                if response.model.as_str() != current_model {
                    return None;
                }
                let usage = response.usage;
                let input_tokens = usage.provider_input_tokens().or_else(|| {
                    let uncached = usage.input_tokens()?;
                    Some(
                        uncached
                            .saturating_add(usage.cache_read_tokens().unwrap_or(0))
                            .saturating_add(usage.cache_write_tokens().unwrap_or(0)),
                    )
                })?;
                if input_tokens == 0 {
                    return None;
                }
                Some(engine::UsageAnchor {
                    effective_item_index,
                    input_tokens,
                    output_tokens: usage.output_tokens(),
                })
            })
    }
    pub(super) fn matches(&self, state: &SessionState) -> bool {
        self.revision == state.history_position
            && Arc::ptr_eq(&self.raw, &state.history)
            && self.previous_coverage
                == state
                    .projection
                    .as_ref()
                    .map_or(0, |p| p.marker.covered_items)
    }
    async fn project(
        &self,
        execution: &ExecutionConfig,
        loop_id: LoopId,
        request_index: u32,
        cancellation: &CancellationToken,
        deadline: tokio::time::Instant,
    ) -> Result<PreparedPrompt, PromptError> {
        let tools = execution.tools().specs();
        let child = cancellation.child_token();
        let prepare = async {
            execution
                .prompt()
                .prepare(PromptRequest {
                    loop_id,
                    request_index,
                    history: self.view(),
                    model: execution.descriptor(),
                    reasoning: execution.reasoning(),
                    tools,
                    cancellation: child.clone(),
                    deadline,
                })
                .await
        };
        tokio::pin!(prepare);
        // Declared after the future so unwind/drop cancels the provider's
        // child before destroying its retained future.
        let _cancel = child.clone().drop_guard();
        let result = tokio::select! {
            _ = cancellation.cancelled() => Err(PromptError::Cancelled),
            _ = tokio::time::sleep_until(deadline) => Err(PromptError::Cancelled),
            result = &mut prepare => result,
        };
        child.cancel();
        self.input_provenance.project(self.view(), result?)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn prepare_manual(
        &self,
        source: HistorySnapshot,
        resources: &crate::BoundCompactionResources,
        loop_id: LoopId,
        settings: &CompactionSettings,
        cancellation: &CancellationToken,
        deadline: tokio::time::Instant,
    ) -> Result<Option<engine::CompactionPlan>, Fault> {
        let child = cancellation.child_token();
        let prepare = async {
            resources
                .prompt
                .prepare(PromptRequest {
                    loop_id,
                    request_index: 0,
                    history: self.view(),
                    model: resources.model.descriptor(),
                    reasoning: resources.reasoning,
                    tools: &resources.tools,
                    cancellation: child.clone(),
                    deadline,
                })
                .await
        };
        tokio::pin!(prepare);
        let _cancel = child.clone().drop_guard();
        let prompt = tokio::select! {
            _ = cancellation.cancelled() => Err(PromptError::Cancelled),
            _ = tokio::time::sleep_until(deadline) => Err(PromptError::Cancelled),
            result = &mut prepare => result,
        };
        child.cancel();
        let prompt = prompt
            .and_then(|prompt| self.input_provenance.project(self.view(), prompt))
            .map_err(|error| failure(error.to_string()))?;
        let request = ModelRequest::new(
            prompt.messages,
            resources.tools.clone(),
            ModelLimits::default(),
            resources.reasoning,
        )
        .map_err(|error| failure(error.to_string()))?
        .with_web_search(Some(minicore_host_runtime::model::WebSearchMode::Off));
        let anchor = self.usage_anchor(resources.model.descriptor().model_ref.as_str());
        let continuation = self.continuation_hint();
        engine::prepare_with_anchor(
            source,
            self.view().len(),
            resources.model.descriptor(),
            settings,
            request,
            anchor,
        )
        .map(|plan| plan.map(|plan| plan.with_continuation(continuation)))
        .map_err(|error| failure(error.to_string()))
    }
}

/// Returns true if a `HistoryItem::User` entry represents an authoritative
/// controlling directive for this Session rather than a child completion
/// notification or non-controlling peer message:
/// - Top-level sessions accept `MessageSource::User` (never child `[delegation result]` notices).
/// - Delegated subagents accept `MessageSource::User` (direct operator steer) or
///   non-result directives from their direct parent (`relation == Parent`, or
///   matching `delegated_by` when `relation` is absent).
/// - Synthetic entries with no provenance (`None`) remain accepted for unit fixtures.
pub(super) fn is_authoritative_directive(
    source: Option<&MessageSource>,
    delegated_by: Option<&SessionRef>,
) -> bool {
    match source {
        None | Some(MessageSource::User) => true,
        Some(MessageSource::Agent {
            source: sender,
            relation,
            message_kind,
            ..
        }) => {
            let Some(parent) = delegated_by else {
                return false;
            };
            if *message_kind == Some(AgentMessageKind::Result) {
                return false;
            }
            *relation == Some(AgentMessageRelation::Parent)
                || (relation.is_none() && sender == parent)
        }
    }
}

fn incomplete_tail(raw: &[HistoryItem]) -> Option<usize> {
    let start = raw
        .iter()
        .rposition(|item| !matches!(item, HistoryItem::ToolResult(_)))?;
    let HistoryItem::Assistant(assistant) = &raw[start] else {
        return None;
    };
    let results: BTreeSet<_> = raw[start + 1..]
        .iter()
        .filter_map(|item| match item {
            HistoryItem::ToolResult(result) => Some((
                result.loop_id,
                result.request_index,
                &result.call_id,
                &result.tool_name,
            )),
            _ => None,
        })
        .collect();
    assistant
        .content
        .iter()
        .filter_map(minicore_host_runtime::model::AssistantPart::as_tool_call)
        .any(|call| {
            !results.contains(&(
                assistant.loop_id,
                assistant.request_index,
                call.tool_call_id(),
                call.name(),
            ))
        })
        .then_some(start)
}

impl SessionController {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::session) async fn prepare_request(
        self: &Arc<Self>,
        turn_id: &TurnId,
        request_index: u32,
        execution: &mut ExecutionConfig,
        turn_binding: &crate::PreparedTurnBinding,
        compaction_prompts: &engine::CompactionPrompts,
        cancellation: &CancellationToken,
        prompt_deadline: &mut tokio::time::Instant,
        options: &minicore_host_runtime::ExecutionOptions,
    ) -> Result<ModelRequest, Fault> {
        let prepare = self.prepare_request_inner(
            turn_id,
            request_index,
            execution,
            turn_binding,
            compaction_prompts,
            cancellation,
            prompt_deadline,
            options,
        );
        tokio::select! {
            _ = cancellation.cancelled() => Err(prompt_fault("prompt preparation cancelled")),
            result = AssertUnwindSafe(prepare).catch_unwind() => result.unwrap_or_else(|_| Err(prompt_fault("prompt preparation panicked"))),
        }
    }
    #[allow(clippy::too_many_arguments)]
    async fn prepare_request_inner(
        self: &Arc<Self>,
        turn_id: &TurnId,
        request_index: u32,
        execution: &mut ExecutionConfig,
        turn_binding: &crate::PreparedTurnBinding,
        compaction_prompts: &engine::CompactionPrompts,
        cancellation: &CancellationToken,
        prompt_deadline: &mut tokio::time::Instant,
        options: &minicore_host_runtime::ExecutionOptions,
    ) -> Result<ModelRequest, Fault> {
        let (history, loop_id, load_id, settings) = {
            let state = self.state.lock().expect("Session mutex poisoned");
            let active = state
                .active
                .as_ref()
                .filter(|active| &active.info.id == turn_id)
                .ok_or_else(stale)?;
            (
                RequestHistory::new(&state)?,
                active.loop_id,
                active.info.load_id.clone(),
                active.info.config.execution.compaction.clone(),
            )
        };
        let prompt = history
            .project(
                execution,
                loop_id,
                request_index,
                cancellation,
                *prompt_deadline,
            )
            .await
            .map_err(|error| prompt_fault(error.to_string()))?;
        let request = execution
            .request(prompt.messages)
            .map_err(|error| prompt_fault(error.to_string()))?;
        if !settings.enabled {
            return Ok(request);
        }
        let anchor = history.usage_anchor(execution.descriptor().model_ref.as_str());
        let Some(plan) = engine::prepare_automatic_with_anchor(
            || history.snapshot(),
            history.view().len(),
            history.preserve_from,
            execution.descriptor(),
            &settings,
            request.clone(),
            anchor,
        )
        .map_err(|error| failure(error.to_string()))?
        else {
            return Ok(request);
        };
        let plan = plan.with_continuation(history.continuation_hint());
        if plan.covered().end <= usize::from(history.previous_coverage > 0) {
            return Ok(request);
        }
        let source = plan.source().clone();
        let binding = CompactionBinding::Automatic {
            turn_id: turn_id.clone(),
            load_id,
            loop_id,
            request_index,
        };
        let compaction_deadline = options.deadline.map_or_else(
            || tokio::time::Instant::now() + options.model_timeout,
            |turn| turn.min(tokio::time::Instant::now() + options.model_timeout),
        );
        let mut completion = self.start_automatic(
            binding,
            source,
            history.previous_coverage,
            plan,
            execution.model().clone(),
            compaction_prompts.clone(),
            cancellation.child_token(),
            compaction_deadline,
        )?;
        // The registered compaction/save owns its work even when the caller's
        // timeout drops this wait. Finalization fences that original work.
        loop {
            if let Some(result) = completion.borrow_and_update().clone() {
                result?;
                break;
            }
            completion.changed().await.map_err(|_| stale())?;
        }
        drop(history);
        // Compaction is a separate operation. Its time does not consume or
        // reset an outstanding prompt call; this is a new projection of the
        // newly committed context. Steering rebuilds retain this deadline.
        *prompt_deadline = options.deadline.map_or_else(
            || tokio::time::Instant::now() + options.prompt_timeout,
            |turn| turn.min(tokio::time::Instant::now() + options.prompt_timeout),
        );
        let (history, latest_config) = {
            let state = self.state.lock().expect("Session mutex poisoned");
            (RequestHistory::new(&state)?, state.info.config.clone())
        };
        if let Ok(resolver) = self.resources_owned()
            && let Some(refreshed) = resolver
                .refresh_turn_prompt(&latest_config, turn_binding.clone())
                .await?
        {
            *execution = execution.clone().with_prompt(refreshed);
        }
        let prompt = history
            .project(
                execution,
                loop_id,
                request_index,
                cancellation,
                *prompt_deadline,
            )
            .await
            .map_err(|error| prompt_fault(error.to_string()))?;
        execution
            .request(prompt.messages)
            .map_err(|error| prompt_fault(error.to_string()))
    }
}

fn prompt_fault(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::TurnInternalUnexpected, message.into())
}

#[cfg(test)]
#[path = "../input_provenance_tests.rs"]
mod input_provenance_tests;

#[cfg(test)]
mod usage_anchor_tests {
    use super::*;
    use minicore_host_runtime::{
        AssistantHistory,
        model::{AssistantPart, ModelFinishReason, ReasoningPreference as RuntimeReasoning, Usage},
    };

    fn assistant(model: &str, usage: Usage) -> HistoryItem {
        HistoryItem::Assistant(AssistantHistory {
            loop_id: LoopId::new().unwrap(),
            request_index: 0,
            model: model.parse().unwrap(),
            reasoning: RuntimeReasoning::Auto,
            content: vec![AssistantPart::Text("ok".into())],
            provider_replay: None,
            finish_reason: ModelFinishReason::Stop,
            usage,
            timing: None,
        })
    }

    fn history(items: Vec<HistoryItem>) -> RequestHistory {
        RequestHistory {
            raw: Arc::new(items),
            summary: None,
            input_provenance: input_provenance::InputProvenance::default(),
            revision: 0,
            covered: 0,
            usage_from: 0,
            preserve_from: 0,
            active_turn_start: None,
            delegated_by: None,
            previous_coverage: 0,
        }
    }

    #[test]
    fn usage_anchor_prefers_provider_input_tokens_without_cache_breakdown() {
        let older = assistant("test/model", Usage::new(1_000, 50, 0));
        // Simulates upstream returning prompt_tokens without prompt_tokens_details.cached_tokens.
        let latest = assistant(
            "test/model",
            Usage::default().with_provider_token_parts(Some(8_500), Some(120)),
        );
        let req = history(vec![older, latest]);
        let anchor = req.usage_anchor("test/model").expect("latest anchor");
        assert_eq!(anchor.effective_item_index, 1);
        assert_eq!(anchor.input_tokens, 8_500);
        assert_eq!(anchor.output_tokens, None);
    }

    #[test]
    fn usage_anchor_falls_back_to_disjoint_parts_and_skips_zero_provider_input() {
        let disjoint = assistant(
            "test/model",
            Usage::from_optional(Some(500), Some(40), Some(0))
                .with_cache_read_tokens(Some(300))
                .with_cache_write_tokens(Some(50)),
        );
        let zero_provider = assistant(
            "test/model",
            Usage::default().with_provider_token_parts(Some(0), Some(10)),
        );
        let req = history(vec![disjoint, zero_provider]);
        let anchor = req.usage_anchor("test/model").expect("fallback anchor");
        assert_eq!(anchor.effective_item_index, 0);
        assert_eq!(anchor.input_tokens, 850);
        assert_eq!(anchor.output_tokens, Some(40));
    }
}

#[cfg(test)]
#[path = "prompt_tests.rs"]
mod tests;
