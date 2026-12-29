//! Session request preparation over a shared accepted history view.
use super::*;
use history_projection::NativeProjection;
use minicore_host_runtime::{
    HistoryView,
    model::{ModelLimits, ModelRequest, ReasoningPreference},
    prompt::{
        HistoryHead, PreparedPrompt, PromptError, PromptHistory, PromptProvider, PromptRequest,
    },
};
use std::collections::BTreeSet;
use std::time::Duration;

pub(in crate::session) struct RequestHistory {
    raw: Arc<Vec<HistoryItem>>,
    summary: Option<HistoryItem>,
    input_provenance: transcript::provenance::InputProvenance,
    revision: u64,
    covered: usize,
    usage_from: usize,
    preserve_from: usize,
    active_turn_start: Option<usize>,
    pub(in crate::session) previous_coverage: u64,
}

impl RequestHistory {
    pub(in crate::session) fn new(state: &SessionState) -> Result<Self, Fault> {
        let covered = state
            .transcript
            .projection
            .as_ref()
            .map_or(0, |v| v.marker.covered_items);
        let covered_index = usize::try_from(covered).map_err(|_| stale())?;
        if covered_index > state.transcript.runtime_items.len() {
            return Err(stale());
        }
        let summary = state
            .transcript
            .projection
            .as_ref()
            .map(|v| HistoryItem::Summary(v.marker.summary.clone()));
        let prefix = usize::from(summary.is_some());
        let mut input_provenance = transcript::provenance::InputProvenance::default();
        input_provenance.append_range(
            &state.transcript.provenance,
            covered_index..state.transcript.runtime_items.len(),
            prefix,
        );
        if let Some(active) = state.runner.active.as_ref()
            && let Some(context) = active.delegation.as_ref()
            && active.start_history >= covered_index
        {
            input_provenance
                .bind_delegation(prefix + active.start_history - covered_index, context);
        }
        let mut preserve = state
            .runner
            .active
            .as_ref()
            .map_or(state.transcript.runtime_items.len(), |a| a.save_cursor);
        if let Some(start) = incomplete_tail(&state.transcript.runtime_items[..preserve]) {
            preserve = preserve.min(start);
        }
        let active_turn_start = state
            .runner
            .active
            .as_ref()
            .map(|a| prefix + a.start_history.saturating_sub(covered_index));
        let mut usage_from = state
            .transcript
            .projection
            .as_ref()
            .map_or(0, |p| p.source_items);
        // Stop at a foreign or unknown response even when an older model matches.
        for (index, origin) in state.transcript.assistant_origins() {
            if index < usage_from {
                break;
            }
            if !origin.is_some_and(|e| {
                e.agent_id == state.binding.agent_id
                    && e.source.is_native()
                    && e.usage_scope == UsageScope::SingleRequest
            }) {
                usage_from = index + 1;
                break;
            }
        }
        Ok(Self {
            raw: Arc::clone(&state.transcript.runtime_items),
            summary,
            input_provenance,
            revision: state.transcript.position,
            covered: covered_index,
            usage_from,
            preserve_from: prefix + preserve.saturating_sub(covered_index),
            active_turn_start,
            previous_coverage: covered,
        })
    }

    pub(in crate::session) fn continuation_hint(&self) -> engine::ContinuationHint {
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
                        is_authoritative_directive(self.input_provenance.source(index))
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

    pub(in crate::session) fn view(&self) -> HistoryView<'_> {
        HistoryView::new(self.summary.as_slice(), &self.raw[self.covered..])
    }

    pub(in crate::session) fn snapshot(&self) -> HistorySnapshot {
        HistorySnapshot {
            revision: self.revision,
            items: self.view().iter().cloned().collect::<Vec<_>>().into(),
        }
    }

    pub(in crate::session) fn usage_anchor(
        &self,
        current_model: &str,
    ) -> Option<engine::UsageAnchor> {
        let len = self.view().len();
        self.raw[self.usage_from..]
            .iter()
            .rev()
            .enumerate()
            .find_map(|(rev_index, item)| {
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
                    effective_item_index: len - 1 - rev_index,
                    input_tokens,
                    output_tokens: usage.output_tokens(),
                })
            })
    }

    pub(in crate::session) fn matches(&self, state: &SessionState) -> bool {
        self.revision == state.transcript.position
            && Arc::ptr_eq(&self.raw, &state.transcript.runtime_items)
            && self.previous_coverage
                == state
                    .transcript
                    .projection
                    .as_ref()
                    .map_or(0, |p| p.marker.covered_items)
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::session) async fn run_prompt(
        &self,
        prompt: &dyn PromptProvider,
        target: NativeProjection,
        loop_id: LoopId,
        request_index: u32,
        model: &minicore_host_runtime::model::ModelDescriptor,
        reasoning: ReasoningPreference,
        tools: &[minicore_host_runtime::tools::ToolSpec],
        cancellation: &CancellationToken,
        deadline: tokio::time::Instant,
    ) -> Result<PreparedPrompt, PromptError> {
        let history = self.view();
        let child = cancellation.child_token();
        let prepare = async {
            let messages = target.project(history, loop_id)?;
            if child.is_cancelled() || deadline <= tokio::time::Instant::now() {
                return Err(PromptError::Cancelled);
            }
            let request = PromptRequest {
                loop_id,
                request_index,
                history: PromptHistory::Projected {
                    messages,
                    head: history.iter().next().map(HistoryHead::from),
                },
                model,
                reasoning,
                tools,
                cancellation: child.clone(),
                deadline,
            };
            let prompt = prompt.prepare(request).await?;
            if child.is_cancelled() || deadline <= tokio::time::Instant::now() {
                return Err(PromptError::Cancelled);
            }
            Ok(prompt)
        };
        tokio::pin!(prepare);
        let _cancel = child.clone().drop_guard();
        let result = tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err(PromptError::Cancelled),
            _ = tokio::time::sleep_until(deadline) => Err(PromptError::Cancelled),
            result = &mut prepare => result,
        };
        child.cancel();
        let prompt = result?;
        if let Some(indices) = &prompt.history_indices
            && (indices.last().is_some_and(|&i| i >= prompt.messages.len())
                || indices.windows(2).any(|pair| pair[0] >= pair[1]))
        {
            return Err(PromptError::InvalidHistory);
        }
        self.input_provenance.project(history, prompt)
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::session) async fn prepare_manual(
        &self,
        source: HistorySnapshot,
        resources: &crate::BoundCompactionResources,
        session: &SessionController,
        loop_id: LoopId,
        settings: &CompactionSettings,
        cancellation: &CancellationToken,
        deadline: tokio::time::Instant,
    ) -> Result<Option<engine::CompactionPlan>, Fault> {
        let projection = {
            let state = session.lock();
            if !self.matches(&state) {
                return Err(stale());
            }
            NativeProjection::capture_for(&state, resources.replay_origin.as_ref())?
        };
        let prompt = self
            .run_prompt(
                resources.prompt.as_ref(),
                projection,
                loop_id,
                0,
                resources.model.descriptor(),
                resources.reasoning,
                &resources.tools,
                cancellation,
                deadline,
            )
            .await
            .map_err(|e| failure(e.to_string()))?;
        let history_indices = prompt.history_indices;
        let request = ModelRequest::new(
            prompt.messages,
            resources.tools.clone(),
            ModelLimits::default(),
            resources.reasoning,
        )
        .map_err(|e| failure(e.to_string()))?
        .with_web_search(Some(minicore_host_runtime::model::WebSearchMode::Off));
        let anchor = self.usage_anchor(resources.model.descriptor().model_ref.as_str());
        let continuation = self.continuation_hint();
        engine::prepare(
            source,
            self.view().len(),
            resources.model.descriptor(),
            settings,
            request,
            anchor,
            history_indices.as_deref(),
        )
        .map(|plan| plan.map(|p| p.with_continuation(continuation)))
        .map_err(|e| failure(e.to_string()))
    }
}

pub(in crate::session) fn is_authoritative_directive(source: Option<&MessageSource>) -> bool {
    matches!(
        source,
        None | Some(
            MessageSource::User {}
                | MessageSource::Agent {
                    relation: Some(AgentMessageRelation::Parent),
                    message_kind: Some(AgentMessageKind::Task),
                    ..
                }
        )
    )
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
            HistoryItem::ToolResult(r) => {
                Some((r.loop_id, r.request_index, &r.call_id, &r.tool_name))
            }
            _ => None,
        })
        .collect();
    assistant
        .content
        .iter()
        .filter_map(minicore_host_runtime::model::AssistantPart::as_tool_call)
        .any(|c| {
            !results.contains(&(
                assistant.loop_id,
                assistant.request_index,
                c.tool_call_id(),
                c.name(),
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
        fragments: &mut crate::hooks::PromptFragments,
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
            fragments,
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
        fragments: &mut crate::hooks::PromptFragments,
        turn_binding: &crate::PreparedTurnBinding,
        compaction_prompts: &engine::CompactionPrompts,
        cancellation: &CancellationToken,
        prompt_deadline: &mut tokio::time::Instant,
        options: &minicore_host_runtime::ExecutionOptions,
    ) -> Result<ModelRequest, Fault> {
        let (history, target, loop_id, load_id, settings) = {
            let state = self.lock();
            let active = state
                .runner
                .active
                .as_ref()
                .filter(|a| &a.info.id == turn_id)
                .ok_or_else(stale)?;
            (
                RequestHistory::new(&state)?,
                NativeProjection::capture(&state)?,
                active.loop_id,
                active.info.load_id.clone(),
                active.info.config.execution.compaction.clone(),
            )
        };
        let mut prompt = history
            .run_prompt(
                execution.prompt(),
                target,
                loop_id,
                request_index,
                execution.descriptor(),
                execution.reasoning(),
                execution.tools().specs(),
                cancellation,
                *prompt_deadline,
            )
            .await
            .map_err(|e| prompt_fault(e.to_string()))?;
        fragments.append(&mut prompt, history.view().len());
        let history_indices = prompt.history_indices;
        let request = execution
            .request(prompt.messages)
            .map_err(|e| prompt_fault(e.to_string()))?;
        if !settings.enabled {
            return Ok(request);
        }
        let anchor = history.usage_anchor(execution.descriptor().model_ref.as_str());
        let Some(plan) = engine::prepare_automatic(
            || history.snapshot(),
            history.view().len(),
            history.preserve_from,
            execution.descriptor(),
            &settings,
            request.clone(),
            anchor,
            history_indices.as_deref(),
        )
        .map_err(|e| failure(e.to_string()))?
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
        let mut completion = self.start_automatic(
            binding,
            source,
            history.previous_coverage,
            plan,
            execution.model().clone(),
            compaction_prompts.clone(),
            cancellation.child_token(),
            clamp_deadline(options.deadline, options.model_timeout),
        )?;
        loop {
            if let Some(result) = completion.borrow_and_update().clone() {
                result?;
                break;
            }
            completion.changed().await.map_err(|_| stale())?;
        }
        drop(history);
        *prompt_deadline = clamp_deadline(options.deadline, options.prompt_timeout);
        let (history, target, latest_config) = {
            let state = self.lock();
            (
                RequestHistory::new(&state)?,
                NativeProjection::capture(&state)?,
                {
                    let active = state
                        .runner
                        .active
                        .as_ref()
                        .filter(|a| &a.info.id == turn_id)
                        .ok_or_else(stale)?;
                    let mut config = state.info.config.clone();
                    config.model.clone_from(&active.info.config.model);
                    config.reasoning = active.info.config.reasoning;
                    config.web_search = active.info.config.web_search;
                    config
                },
            )
        };
        if let Ok(resolver) = self.resources_owned()
            && let Some(refreshed) = resolver
                .refresh_turn_prompt(&latest_config, turn_binding.clone())
                .await?
        {
            *execution = execution.clone().with_prompt(refreshed);
        }
        fragments.refresh(turn_binding, cancellation).await?;
        let mut prompt = history
            .run_prompt(
                execution.prompt(),
                target,
                loop_id,
                request_index,
                execution.descriptor(),
                execution.reasoning(),
                execution.tools().specs(),
                cancellation,
                *prompt_deadline,
            )
            .await
            .map_err(|e| prompt_fault(e.to_string()))?;
        fragments.append(&mut prompt, history.view().len());
        execution
            .request(prompt.messages)
            .map_err(|e| prompt_fault(e.to_string()))
    }
}

fn clamp_deadline(turn: Option<tokio::time::Instant>, timeout: Duration) -> tokio::time::Instant {
    let local = tokio::time::Instant::now() + timeout;
    turn.map_or(local, |d| d.min(local))
}

fn prompt_fault(message: impl Into<String>) -> Fault {
    err(FaultKind::TurnInternalUnexpected, message.into())
}

#[cfg(test)]
impl RequestHistory {
    pub(in crate::session) fn test_raw(&self) -> &Arc<Vec<HistoryItem>> {
        &self.raw
    }

    pub(in crate::session) fn test_revision(&self) -> u64 {
        self.revision
    }

    pub(in crate::session) fn test_project_prompt(
        &self,
        prompt: PreparedPrompt,
    ) -> Result<PreparedPrompt, PromptError> {
        self.input_provenance.project(self.view(), prompt)
    }
}

#[cfg(test)]
#[path = "usage_anchor_tests.rs"]
mod usage_anchor_tests;

#[cfg(test)]
#[path = "../compaction/prompt_tests.rs"]
mod tests;
