use std::collections::BTreeSet;

use crate::model::ProviderReplay;
use serde_json::Value;

use crate::error::DiagnosticSummary;
use crate::ids::ToolCallId;
use crate::tools::{ToolName, ToolSpec};
use crate::value::{Text, normalize_model_text};

use super::super::web_search::valid_web_search_id;
use super::super::{
    AssistantPart, IncompleteToolCall, ModelFinishReason, ModelPartial, ModelResponse,
    ReasoningContent, ToolCall, Usage, WebSearchAction, WebSearchCall, WebSearchPhase,
};
use super::super::{ModelError, ModelErrorKind, ModelEvent};
use super::ModelDriverProgress;

pub(super) struct Assembler<'a> {
    request_tools: &'a [ToolSpec],
    prior_tool_call_ids: Option<&'a BTreeSet<ToolCallId>>,
    slots: Vec<PartSlot>,
    text: String,
    reasoning: String,
    text_ended_with_cr: bool,
    reasoning_ended_with_cr: bool,
    tools: Vec<ToolAssembly>,
    web_searches: Vec<WebSearchAssembly>,
    usage: Option<Usage>,
    provider_replay: Option<ProviderReplay>,
    finish_reason: Option<ModelFinishReason>,
    pub(super) observed_event: bool,
}

#[derive(Clone, Copy)]
enum PartSlot {
    Text,
    Reasoning,
    Tool(usize),
    WebSearch(usize),
}

struct WebSearchAssembly {
    id: String,
    phase: WebSearchPhase,
    action: Option<WebSearchAction>,
}

impl WebSearchAssembly {
    fn to_call(&self) -> WebSearchCall {
        WebSearchCall::new(self.id.clone(), self.phase, self.action.clone())
            .expect("validated web search id")
    }
}

struct ToolAssembly {
    tool_call_id: ToolCallId,
    name: ToolName,
    arguments_text: String,
    call: Option<ToolCall>,
    call_index: u32,
}

impl<'a> Assembler<'a> {
    pub(super) fn new(
        request_tools: &'a [ToolSpec],
        prior_tool_call_ids: Option<&'a BTreeSet<ToolCallId>>,
    ) -> Self {
        Self {
            request_tools,
            prior_tool_call_ids,
            slots: Vec::new(),
            text: String::new(),
            reasoning: String::new(),
            text_ended_with_cr: false,
            reasoning_ended_with_cr: false,
            tools: Vec::new(),
            web_searches: Vec::new(),
            usage: None,
            provider_replay: None,
            finish_reason: None,
            observed_event: false,
        }
    }

    pub(super) fn push(
        &mut self,
        event: ModelEvent,
    ) -> Result<Option<ModelDriverProgress>, ModelError> {
        if self.finish_reason.is_some() {
            return Err(assembler_error(
                ModelErrorKind::InvalidProviderResponse,
                "invalid model provider response (event after finish)",
            ));
        }
        match event {
            ModelEvent::TextDelta { delta } => {
                let delta = normalized_delta(delta, &mut self.text_ended_with_cr);
                if delta.is_empty() {
                    return Ok(None);
                }
                if self.text.is_empty() {
                    self.slots.push(PartSlot::Text);
                }
                self.text.push_str(delta.as_str());
                Ok(Some(ModelDriverProgress::TextDelta(delta)))
            }
            ModelEvent::ReasoningDelta { delta } => {
                let delta = normalized_delta(delta, &mut self.reasoning_ended_with_cr);
                if delta.is_empty() {
                    return Ok(None);
                }
                if self.reasoning.is_empty() {
                    self.slots.push(PartSlot::Reasoning);
                }
                self.reasoning.push_str(delta.as_str());
                Ok(Some(ModelDriverProgress::ReasoningDelta(delta)))
            }
            ModelEvent::ToolCallStart {
                tool_call_id,
                tool_name,
            } => {
                if !self
                    .request_tools
                    .iter()
                    .any(|tool| tool.name() == &tool_name)
                {
                    return Err(assembler_error(
                        ModelErrorKind::UnexpectedToolCall,
                        "unexpected tool call in model response",
                    ));
                }
                if self
                    .prior_tool_call_ids
                    .is_some_and(|prior| prior.contains(&tool_call_id))
                {
                    return Err(ModelError::started(
                        ModelErrorKind::InvalidProviderResponse,
                        DiagnosticSummary::static_text(
                            "provider reused a tool_call_id from an earlier turn step",
                            false,
                        ),
                    ));
                }
                if self
                    .tools
                    .iter()
                    .any(|tool| tool.tool_call_id == tool_call_id)
                {
                    return Err(assembler_error(
                        ModelErrorKind::InvalidProviderResponse,
                        "invalid model provider response (duplicate tool_call_id)",
                    ));
                }
                let call_index = u32::try_from(self.tools.len()).map_err(|_| {
                    assembler_error(
                        ModelErrorKind::InvalidProviderResponse,
                        "invalid model provider response (tool call index overflow)",
                    )
                })?;
                let index = self.tools.len();
                self.tools.push(ToolAssembly {
                    tool_call_id,
                    name: tool_name,
                    arguments_text: String::new(),
                    call: None,
                    call_index,
                });
                self.slots.push(PartSlot::Tool(index));
                Ok(None)
            }
            ModelEvent::ToolCallArgumentsDelta {
                tool_call_id,
                delta,
            } => {
                let tool = self.tool_mut(&tool_call_id)?;
                if tool.call.is_some() {
                    return Err(assembler_error(
                        ModelErrorKind::InvalidProviderResponse,
                        "invalid model provider response (arguments delta after tool call end)",
                    ));
                }
                if tool.arguments_text.is_empty() {
                    tool.arguments_text = delta;
                } else {
                    tool.arguments_text.push_str(&delta);
                }
                Ok(None)
            }
            ModelEvent::ToolCallArgumentsSnapshot {
                tool_call_id,
                arguments,
            } => {
                let tool = self.tool_mut(&tool_call_id)?;
                if tool.call.is_some() {
                    return Err(assembler_error(
                        ModelErrorKind::InvalidProviderResponse,
                        "invalid model provider response (arguments snapshot after tool call end)",
                    ));
                }
                tool.arguments_text = arguments;
                Ok(None)
            }
            ModelEvent::ToolCallEnd { tool_call_id } => {
                let tool = self.tool_mut(&tool_call_id)?;
                if tool.call.is_some() || tool.arguments_text.is_empty() {
                    return Err(assembler_error(
                        ModelErrorKind::InvalidProviderResponse,
                        "invalid model provider response (duplicate end or empty tool arguments)",
                    ));
                }
                let arguments: Value =
                    serde_json::from_str(&tool.arguments_text).map_err(|_| {
                        assembler_error(
                            ModelErrorKind::InvalidProviderResponse,
                            "invalid model provider response (malformed tool arguments JSON)",
                        )
                    })?;
                tool.call = Some(
                    ToolCall::new(
                        tool.tool_call_id.clone(),
                        tool.name.clone(),
                        arguments,
                        tool.call_index,
                    )
                    .map_err(|_| {
                        assembler_error(
                            ModelErrorKind::InvalidProviderResponse,
                            "invalid model provider response (tool arguments not JSON object)",
                        )
                    })?,
                );
                // Keep failed arguments verbatim, but release a completed call's raw allocation.
                tool.arguments_text = String::new();
                Ok(None)
            }
            ModelEvent::WebSearchUpdate { id, phase, action } => {
                if !valid_web_search_id(&id) {
                    return Err(assembler_error(
                        ModelErrorKind::InvalidProviderResponse,
                        "invalid model provider response (invalid web search id)",
                    ));
                }
                if let Some(existing) = self.web_searches.iter_mut().find(|entry| entry.id == id) {
                    if existing.phase.is_terminal() {
                        if phase != existing.phase {
                            return Err(assembler_error(
                                ModelErrorKind::InvalidProviderResponse,
                                "invalid model provider response (conflicting terminal web search phase)",
                            ));
                        }
                    } else if existing.phase == WebSearchPhase::Searching
                        && phase == WebSearchPhase::InProgress
                    {
                        return Err(assembler_error(
                            ModelErrorKind::InvalidProviderResponse,
                            "invalid model provider response (regressing web search phase)",
                        ));
                    }
                    let phase_changed = existing.phase != phase;
                    existing.phase = phase;
                    let action_changed = match action {
                        Some(next) if existing.action.as_ref() != Some(&next) => {
                            existing.action = Some(next);
                            true
                        }
                        _ => false,
                    };
                    if phase_changed || action_changed {
                        Ok(Some(ModelDriverProgress::WebSearchUpdate(
                            existing.to_call(),
                        )))
                    } else {
                        Ok(None)
                    }
                } else {
                    let index = self.web_searches.len();
                    let entry = WebSearchAssembly { id, phase, action };
                    let call = entry.to_call();
                    self.web_searches.push(entry);
                    self.slots.push(PartSlot::WebSearch(index));
                    Ok(Some(ModelDriverProgress::WebSearchUpdate(call)))
                }
            }
            ModelEvent::Usage { usage } => {
                if self.usage.replace(usage).is_some() {
                    self.usage = None;
                    return Err(assembler_error(
                        ModelErrorKind::InvalidProviderResponse,
                        "invalid model provider response (duplicate usage event)",
                    ));
                }
                Ok(None)
            }
            ModelEvent::ProviderReplay { replay } => {
                if self.provider_replay.replace(replay).is_some() {
                    return Err(assembler_error(
                        ModelErrorKind::InvalidProviderResponse,
                        "invalid model provider response (duplicate provider_replay event)",
                    ));
                }
                Ok(None)
            }
            ModelEvent::Finish { reason } => {
                if self.tools.iter().any(|tool| tool.call.is_none()) {
                    return Err(assembler_error(
                        ModelErrorKind::InvalidProviderResponse,
                        "invalid model provider response (finish before tool call completed)",
                    ));
                }
                if self
                    .web_searches
                    .iter()
                    .any(|search| !search.phase.is_terminal())
                {
                    return Err(assembler_error(
                        ModelErrorKind::InvalidProviderResponse,
                        "invalid model provider response (finish before web search completed)",
                    ));
                }
                self.finish_reason = Some(reason);
                Ok(None)
            }
        }
    }

    pub(super) fn finish(&mut self) -> Result<ModelResponse, ModelError> {
        let reason = self.finish_reason.ok_or_else(|| {
            super::failure::generated_error(
                ModelErrorKind::IncompleteResponse,
                super::failure::observed_delivery(self.observed_event),
            )
        })?;
        let has_tools = !self.tools.is_empty();
        if (has_tools
            && !matches!(
                reason,
                ModelFinishReason::ToolCalls | ModelFinishReason::Unknown
            ))
            || (!has_tools && reason == ModelFinishReason::ToolCalls)
        {
            return Err(assembler_error(
                ModelErrorKind::InvalidProviderResponse,
                "invalid model provider response (finish_reason conflicts with tool calls)",
            ));
        }
        if matches!(
            reason,
            ModelFinishReason::ContentFiltered | ModelFinishReason::Refused
        ) && self.text.is_empty()
        {
            return Err(assembler_error(
                ModelErrorKind::InvalidProviderResponse,
                "invalid model provider response (empty refusal/filter text)",
            ));
        }
        if self.slots.is_empty() && self.provider_replay.is_none() {
            return Err(assembler_error(
                ModelErrorKind::InvalidProviderResponse,
                "invalid model provider response (empty response content)",
            ));
        }
        let mut parts = Vec::with_capacity(self.slots.len());
        for slot in std::mem::take(&mut self.slots) {
            match slot {
                PartSlot::Text => {
                    parts.push(AssistantPart::Text(std::mem::take(&mut self.text).into()))
                }
                PartSlot::Reasoning => {
                    let reasoning = ReasoningContent::new(
                        Some(std::mem::take(&mut self.reasoning)),
                        None,
                        None,
                        None,
                    )
                    .map_err(|_| {
                        assembler_error(
                            ModelErrorKind::InvalidProviderResponse,
                            "invalid model provider response (invalid reasoning content)",
                        )
                    })?;
                    parts.push(AssistantPart::Reasoning(reasoning));
                }
                PartSlot::Tool(index) => {
                    let call = self.tools[index]
                        .call
                        .take()
                        .expect("Finish requires completed tools");
                    parts.push(AssistantPart::ToolCall(call));
                }
                PartSlot::WebSearch(index) => {
                    parts.push(AssistantPart::WebSearch(self.web_searches[index].to_call()));
                }
            }
        }
        ModelResponse::new_with_provider_replay(
            parts,
            reason,
            self.usage,
            self.provider_replay.take(),
        )
        .map_err(|_| {
            assembler_error(
                ModelErrorKind::InvalidProviderResponse,
                "invalid model provider response (response validation failed)",
            )
        })
    }

    pub(super) fn into_partial(mut self, request_index: u32) -> Option<ModelPartial> {
        let mut content = Vec::with_capacity(self.slots.len());
        let mut incomplete_tool_calls = Vec::new();
        for (part_index, slot) in self.slots.into_iter().enumerate() {
            match slot {
                PartSlot::Text if !self.text.is_empty() => {
                    content.push(AssistantPart::Text(std::mem::take(&mut self.text).into()));
                }
                PartSlot::Reasoning if !self.reasoning.is_empty() => {
                    content.push(AssistantPart::Reasoning(
                        ReasoningContent::new(
                            Some(std::mem::take(&mut self.reasoning)),
                            None,
                            None,
                            None,
                        )
                        .expect("assembled reasoning is normalized"),
                    ));
                }
                PartSlot::Tool(index) => {
                    let tool = &mut self.tools[index];
                    match tool.call.take() {
                        Some(call) => content.push(AssistantPart::ToolCall(call)),
                        None => incomplete_tool_calls.push(IncompleteToolCall {
                            part_index,
                            call_index: tool.call_index,
                            tool_call_id: tool.tool_call_id.clone(),
                            tool_name: tool.name.clone(),
                            arguments_text: std::mem::take(&mut tool.arguments_text),
                        }),
                    }
                }
                PartSlot::WebSearch(index) => {
                    content.push(AssistantPart::WebSearch(self.web_searches[index].to_call()));
                }
                PartSlot::Text | PartSlot::Reasoning => {}
            }
        }
        if content.is_empty()
            && incomplete_tool_calls.is_empty()
            && self.provider_replay.is_none()
            && self.usage.is_none()
        {
            return None;
        }
        Some(ModelPartial {
            request_index,
            content,
            incomplete_tool_calls,
            usage: self.usage,
            provider_replay: self.provider_replay,
        })
    }

    fn tool_mut(&mut self, tool_call_id: &ToolCallId) -> Result<&mut ToolAssembly, ModelError> {
        self.tools
            .iter_mut()
            .find(|tool| &tool.tool_call_id == tool_call_id)
            .ok_or_else(|| {
                assembler_error(
                    ModelErrorKind::InvalidProviderResponse,
                    "invalid model provider response (unknown tool_call_id)",
                )
            })
    }
}

fn normalized_delta(delta: Text, ended_with_cr: &mut bool) -> Text {
    if delta.is_empty() {
        return delta;
    }
    let raw = delta.as_str();
    let text = if *ended_with_cr {
        raw.strip_prefix('\n').unwrap_or(raw)
    } else {
        raw
    };
    *ended_with_cr = raw.ends_with('\r');
    match normalize_model_text(text) {
        std::borrow::Cow::Borrowed(text) if text.len() == raw.len() => delta,
        text => Text::new(text),
    }
}

fn assembler_error(kind: ModelErrorKind, message: &str) -> ModelError {
    let diagnostic =
        DiagnosticSummary::new(Text::new(message), false).expect("valid diagnostic text");
    ModelError::started(kind, diagnostic)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn completed_tool_releases_raw_buffer_and_remains_in_partial() {
        let tools =
            [ToolSpec::new("echo".parse().unwrap(), "echo", json!({"type": "object"})).unwrap()];
        let mut assembler = Assembler::new(&tools, None);
        let id: ToolCallId = "completed-call".parse().unwrap();
        let expected = json!({"value": "🐈".repeat(8_192)});
        assembler
            .push(ModelEvent::ToolCallStart {
                tool_call_id: id.clone(),
                tool_name: tools[0].name().clone(),
            })
            .unwrap();
        assembler
            .push(ModelEvent::tool_call_arguments_delta(
                id.clone(),
                expected.to_string(),
            ))
            .unwrap();
        assert!(assembler.tools[0].arguments_text.capacity() > 0);
        assembler
            .push(ModelEvent::ToolCallEnd { tool_call_id: id })
            .unwrap();
        assert_eq!(assembler.tools[0].arguments_text.capacity(), 0);

        // A later interruption retains the validated call without its old raw buffer.
        let partial = assembler.into_partial(7).unwrap();
        assert_eq!(partial.request_index, 7);
        assert!(partial.incomplete_tool_calls.is_empty());
        assert_eq!(partial.content.len(), 1);
        assert_eq!(
            partial.content[0].as_tool_call().unwrap().arguments(),
            &expected
        );
    }

    #[test]
    fn web_search_updates_assemble_enrich_and_survive_partial() {
        use crate::model::WebSearchSource;

        let mut assembler = Assembler::new(&[], None);
        assert!(matches!(
            assembler
                .push(ModelEvent::WebSearchUpdate {
                    id: "ws_1".into(),
                    phase: WebSearchPhase::InProgress,
                    action: None,
                })
                .unwrap(),
            Some(ModelDriverProgress::WebSearchUpdate(call))
                if call.id() == "ws_1" && call.phase() == WebSearchPhase::InProgress
        ));
        // Duplicate phase with no new action is a quiet no-op.
        assert_eq!(
            assembler
                .push(ModelEvent::WebSearchUpdate {
                    id: "ws_1".into(),
                    phase: WebSearchPhase::InProgress,
                    action: None,
                })
                .unwrap(),
            None
        );
        assert!(matches!(
            assembler
                .push(ModelEvent::WebSearchUpdate {
                    id: "ws_1".into(),
                    phase: WebSearchPhase::Searching,
                    action: None,
                })
                .unwrap(),
            Some(ModelDriverProgress::WebSearchUpdate(call))
                if call.phase() == WebSearchPhase::Searching
        ));
        // Regressing from Searching back to InProgress fails cleanly.
        assert_eq!(
            assembler
                .push(ModelEvent::WebSearchUpdate {
                    id: "ws_1".into(),
                    phase: WebSearchPhase::InProgress,
                    action: None,
                })
                .unwrap_err()
                .kind(),
            ModelErrorKind::InvalidProviderResponse
        );
        let base_action = WebSearchAction::Search {
            query: Some("rust ratatui".into()),
            queries: Vec::new(),
            sources: Vec::new(),
        };
        assert!(matches!(
            assembler
                .push(ModelEvent::WebSearchUpdate {
                    id: "ws_1".into(),
                    phase: WebSearchPhase::Completed,
                    action: Some(base_action),
                })
                .unwrap(),
            Some(ModelDriverProgress::WebSearchUpdate(call))
                if call.phase() == WebSearchPhase::Completed
        ));
        // Terminal enrichment (e.g. sources on response.completed) updates in place.
        let enriched = WebSearchAction::Search {
            query: Some("rust ratatui".into()),
            queries: Vec::new(),
            sources: vec![WebSearchSource::Url {
                url: "https://ratatui.rs".into(),
            }],
        };
        assert!(matches!(
            assembler
                .push(ModelEvent::WebSearchUpdate {
                    id: "ws_1".into(),
                    phase: WebSearchPhase::Completed,
                    action: Some(enriched.clone()),
                })
                .unwrap(),
            Some(ModelDriverProgress::WebSearchUpdate(call))
                if call.action() == Some(&enriched)
        ));
        assembler
            .push(ModelEvent::text_delta("Found Ratatui."))
            .unwrap();
        assembler
            .push(ModelEvent::Finish {
                reason: ModelFinishReason::Stop,
            })
            .unwrap();
        let response = assembler.finish().unwrap();
        assert_eq!(response.parts().len(), 2);
        let search = response.parts()[0].as_web_search().unwrap();
        assert_eq!(search.id(), "ws_1");
        assert_eq!(search.phase(), WebSearchPhase::Completed);
        assert_eq!(search.action(), Some(&enriched));
        assert!(
            matches!(&response.parts()[1], AssistantPart::Text(t) if t.as_ref() == "Found Ratatui.")
        );

        // Interrupted search is retained in ModelPartial with its live phase.
        let mut interrupted = Assembler::new(&[], None);
        interrupted
            .push(ModelEvent::WebSearchUpdate {
                id: "ws_live".into(),
                phase: WebSearchPhase::Searching,
                action: None,
            })
            .unwrap();
        assert_eq!(
            interrupted
                .push(ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                })
                .unwrap_err()
                .kind(),
            ModelErrorKind::InvalidProviderResponse
        );
        let partial = interrupted.into_partial(2).unwrap();
        assert_eq!(partial.content.len(), 1);
        let retained = partial.content[0].as_web_search().unwrap();
        assert_eq!(retained.id(), "ws_live");
        assert_eq!(retained.phase(), WebSearchPhase::Searching);
    }
}
