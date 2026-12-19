use minicore_host_runtime::{
    ToolCallId,
    model::{ModelError, ModelErrorKind, WebSearchAction, WebSearchPhase, WebSearchSource},
    tools::ToolName,
};
use serde_json::Value;

use super::wire::{self, Annotation, Event, Item, Response};
use crate::{error, sse};

pub(super) enum FrameOutcome {
    Ignored,
    Failed(Response),
    Incomplete(Response),
    Lifecycle(Response),
    Event(Box<Event>),
}

pub(super) fn decode_frame(
    frame: &sse::Frame,
    error_context: &mut error::ResponseContext,
    seen: &mut bool,
) -> Result<FrameOutcome, ModelError> {
    if frame.event.as_deref() == Some("error") {
        return Err(error::sse_error_event(&frame.data, *seen, error_context));
    }
    if frame.data.as_ref().trim_ascii() == b"[DONE]" {
        return Err(error::stream_with_message(
            ModelErrorKind::IncompleteResponse,
            *seen,
            "stream ended with [DONE] before response.completed",
        ));
    }
    let raw = std::str::from_utf8(&frame.data)
        .map_err(|_| error_context.malformed("non-UTF-8 Responses frame", *seen))?;
    let event = match serde_json::from_str::<Event>(raw) {
        Ok(event) => event,
        Err(_) => {
            let value: Value = serde_json::from_str(raw)
                .map_err(|_| error_context.malformed("unparseable Responses event JSON", *seen))?;
            let extracted = error::extract_upstream_error_value(&value, error_context.secrets());
            error_context.record_request_id(extracted.request_id.as_deref());
            if extracted.is_error_envelope {
                *seen |= extracted.has_response_progress;
                return Err(error::from_extracted_stream(
                    &extracted,
                    *seen,
                    error_context,
                ));
            }
            let kind = value.get("type").and_then(Value::as_str);
            if !kind.is_some_and(is_consumed_event) {
                return Ok(FrameOutcome::Ignored);
            }
            return Err(error_context.malformed("invalid Responses event payload", *seen));
        }
    };
    error_context.record_request_id(event.request_id.as_deref());
    let failed = event.kind == "response.failed"
        || (event.kind == "response.done"
            && event
                .response
                .as_ref()
                .is_some_and(|r| r.status == "failed"));
    let flat_error = event.kind == "error"
        || (is_flat_error_kind(&event.kind) && (event.message.is_some() || event.code.is_some()));
    // Failure envelopes do not by themselves acknowledge a request. Output or
    // usage carried by the same frame does, even before any deltas arrive.
    if (failed || flat_error || event.error.is_some())
        && let Some(response) = event.response.as_ref()
    {
        *seen |= !response.output.is_empty() || response.usage.is_some();
    }
    if let Some(value) = event.error.as_ref() {
        return Err(error::provider(value, *seen, error_context));
    }
    if flat_error {
        let extracted = error::extract_upstream_error(raw.as_bytes(), error_context.secrets());
        return Err(error::from_extracted_stream(
            &extracted,
            *seen,
            error_context,
        ));
    }
    if failed {
        let response = event
            .response
            .ok_or_else(|| error_context.malformed("response.failed missing response", *seen))?;
        return Ok(FrameOutcome::Failed(response));
    }
    if !is_consumed_event(&event.kind) {
        return Ok(FrameOutcome::Ignored);
    }
    *seen = true;
    match event.kind.as_str() {
        "response.created" | "response.in_progress" => {
            let response = event.response.ok_or_else(|| {
                error_context.malformed("Responses lifecycle event missing response", *seen)
            })?;
            Ok(FrameOutcome::Lifecycle(response))
        }
        "response.incomplete" => {
            let response = event.response.ok_or_else(|| {
                error_context.malformed("response.incomplete missing response", *seen)
            })?;
            Ok(FrameOutcome::Incomplete(response))
        }
        _ => Ok(FrameOutcome::Event(Box::new(event))),
    }
}

pub(super) struct Output {
    pub id: String,
    pub done: bool,
    pub incomplete: bool,
    pub body: Body,
}

pub(super) enum Body {
    Message {
        content: Vec<Part>,
        native: Item,
    },
    Reasoning {
        summary: Vec<Part>,
        content: Vec<Part>,
        native: Option<Item>,
    },
    Tool {
        call_id: ToolCallId,
        name: ToolName,
        arguments_emitted: bool,
        arguments_done: bool,
    },
    WebSearch {
        progress: Option<SearchProgress>,
        emitted_phase: WebSearchPhase,
        emitted_action: Option<WebSearchAction>,
        native: Option<Item>,
    },
    Ignored,
}

impl Body {
    pub(super) fn accept_snapshot(&mut self, mut item: Item) {
        match self {
            Self::Message { native, .. } => {
                if item.phase.is_none() {
                    item.phase = native.phase.take();
                }
                if item.role.is_none() {
                    item.role = native.role.take();
                }
                if item.content.as_ref().is_none_or(Vec::is_empty) {
                    item.content = native.content.take();
                }
                *native = item;
            }
            Self::Reasoning { native, .. } => match native {
                Some(prev) => {
                    if item.encrypted_content.is_some() {
                        prev.encrypted_content = item.encrypted_content;
                    }
                    if item.status.is_some() {
                        prev.status = item.status;
                    }
                }
                None => *native = Some(item),
            },
            Self::WebSearch { native, .. } => *native = Some(item),
            Self::Tool { .. } | Self::Ignored => {}
        }
    }
}

pub(super) struct Part {
    pub kind: String,
    pub emitted: bool,
    pub annotations: Vec<Annotation>,
    pub text_done: bool,
    pub done: bool,
}

impl Part {
    pub(super) fn new(kind: String) -> Self {
        Self {
            kind,
            emitted: false,
            annotations: Vec::new(),
            text_done: false,
            done: false,
        }
    }

    pub(super) fn enrich_annotations(&mut self, annotations: Vec<Annotation>) {
        if annotations.len() > self.annotations.len() {
            self.annotations = annotations;
        }
    }
}

#[derive(Clone, Copy, PartialEq, PartialOrd)]
pub(super) enum SearchProgress {
    InProgress,
    Searching,
    Completed,
}

pub(super) fn web_search_phase_advances(previous: WebSearchPhase, next: WebSearchPhase) -> bool {
    let rank = |phase| match phase {
        WebSearchPhase::InProgress => 0_u8,
        WebSearchPhase::Searching => 1,
        WebSearchPhase::Completed | WebSearchPhase::Failed | WebSearchPhase::Incomplete => 2,
    };
    rank(next) > rank(previous)
}

pub(super) fn web_search_terminal_phase(status: Option<&str>) -> Option<WebSearchPhase> {
    match status {
        Some("completed") => Some(WebSearchPhase::Completed),
        Some("failed") => Some(WebSearchPhase::Failed),
        Some("incomplete") => Some(WebSearchPhase::Incomplete),
        _ => None,
    }
}

pub(super) fn convert_search_action(action: &wire::SearchAction) -> WebSearchAction {
    match action {
        wire::SearchAction::Search {
            queries,
            query,
            sources,
        } => WebSearchAction::Search {
            query: query.clone(),
            queries: queries.clone().unwrap_or_default(),
            sources: sources
                .as_deref()
                .unwrap_or_default()
                .iter()
                .map(|source| match source {
                    wire::SearchSource::Url { url } => WebSearchSource::Url { url: url.clone() },
                })
                .collect(),
        },
        wire::SearchAction::OpenPage { url } => WebSearchAction::OpenPage { url: url.clone() },
        wire::SearchAction::FindInPage { pattern, url } => WebSearchAction::FindInPage {
            pattern: pattern.clone(),
            url: url.clone(),
        },
    }
}

fn is_flat_error_kind(kind: &str) -> bool {
    kind == "error"
        || (!kind.starts_with("response.")
            && (kind.ends_with("_error") || kind.ends_with(".error") || kind.ends_with(".failed")))
}

fn is_consumed_event(kind: &str) -> bool {
    matches!(
        kind,
        "response.created"
            | "response.in_progress"
            | "response.metadata"
            | "response.output_item.added"
            | "response.output_item.done"
            | "response.content_part.added"
            | "response.reasoning_summary_part.added"
            | "response.content_part.done"
            | "response.reasoning_summary_part.done"
            | "response.output_text.annotation.added"
            | "response.web_search_call.in_progress"
            | "response.web_search_call.searching"
            | "response.web_search_call.completed"
            | "response.output_text.delta"
            | "response.refusal.delta"
            | "response.reasoning_text.delta"
            | "response.reasoning_summary_text.delta"
            | "response.output_text.done"
            | "response.refusal.done"
            | "response.reasoning_text.done"
            | "response.reasoning_summary_text.done"
            | "response.function_call_arguments.delta"
            | "response.function_call_arguments.done"
            | "response.completed"
            | "response.done"
            | "response.incomplete"
            | "response.failed"
    )
}
