use std::collections::VecDeque;

use minicore_host_runtime::{
    ToolCallId,
    model::{
        ModelError, ModelErrorKind, ModelEvent, ModelFinishReason, ProviderReplay, Usage,
        WebSearchAction, WebSearchPhase, WebSearchSource,
    },
    tools::ToolName,
};
use serde_json::json;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{
    replay::{
        self, Fingerprint, Normalized, Replay, ReplayItem, ReplayText, TextRange, append_range,
    },
    wire::{self, Annotation, Content, Event, Item, ProviderUsage, Response},
};
use crate::{
    error,
    sse::{self, Frames},
};

pub(super) enum Source {
    Sse(Frames),
    WebSocket(Box<super::websocket::SocketLease>),
}

impl Source {
    pub(super) fn sse(response: reqwest::Response) -> Self {
        Self::Sse(Frames::new(Box::pin(response.bytes_stream())))
    }

    pub(super) fn websocket(lease: super::websocket::SocketLease) -> Self {
        Self::WebSocket(Box::new(lease))
    }

    fn release_clean(&mut self) {
        if let Self::WebSocket(lease) = self {
            lease.return_to_pool();
        }
    }

    fn discard(&mut self) {
        if let Self::WebSocket(lease) = self {
            lease.discard();
        }
    }

    async fn frame(
        &mut self,
        cancellation: &CancellationToken,
        deadline: Instant,
    ) -> Result<Option<sse::Frame>, error::FrameError> {
        match self {
            Self::Sse(frames) => frames.frame(cancellation, deadline).await,
            Self::WebSocket(lease) => {
                let Some(socket) = lease.socket_mut() else {
                    return Err(error::FrameError::new(
                        ModelErrorKind::IncompleteResponse,
                        "WebSocket already released",
                    ));
                };
                super::websocket::frame(socket)
                    .await
                    .map(|data| Some(sse::Frame { event: None, data }))
            }
        }
    }
}

pub(super) struct State {
    source: Source,
    error_context: error::ResponseContext,
    pending: VecDeque<ModelEvent>,
    pending_error: Option<ModelError>,
    cancellation: CancellationToken,
    deadline: Instant,
    timeout_scope: error::TimeoutScope,
    done: bool,
    seen: bool,
    response_id: Option<String>,
    terminal_status: Option<String>,
    incomplete_details: Option<wire::IncompleteDetails>,
    usage: Option<ProviderUsage>,
    runtime_usage: Option<Usage>,
    model: String,
    items: Vec<Output>,
    incomplete_tool_header: Option<Item>,
    text: Normalized,
    reasoning: Normalized,
    reasoning_source: Option<(usize, bool, usize)>,
    reasoning_ends_newline: bool,
    refusal: bool,
}

struct Output {
    id: String,
    done: bool,
    incomplete: bool,
    body: Body,
}

enum Body {
    Message {
        phase: Option<String>,
        content: Vec<Part>,
    },
    Reasoning {
        summary: Vec<Part>,
        content: Vec<Part>,
        native: Option<Item>,
    },
    Tool {
        call_id: ToolCallId,
        name: ToolName,
        arguments: Fingerprint,
        arguments_done: bool,
    },
    WebSearch {
        progress: Option<SearchProgress>,
        emitted_phase: WebSearchPhase,
        emitted_action: Option<WebSearchAction>,
        native: Option<Item>,
    },
}

impl Body {
    fn accept_snapshot(&mut self, item: Item) {
        match self {
            Self::Message { phase, content } => {
                *phase = item.phase;
                for (part, snapshot) in content.iter_mut().zip(item.content.into_iter().flatten()) {
                    part.enrich_annotations(snapshot.annotations);
                }
            }
            Self::Reasoning { native, .. } | Self::WebSearch { native, .. } => *native = Some(item),
            Self::Tool { .. } => {}
        }
    }
}

#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum SearchProgress {
    InProgress,
    Searching,
    Completed,
}

fn web_search_phase_advances(previous: WebSearchPhase, next: WebSearchPhase) -> bool {
    let rank = |phase| match phase {
        WebSearchPhase::InProgress => 0_u8,
        WebSearchPhase::Searching => 1,
        WebSearchPhase::Completed | WebSearchPhase::Failed | WebSearchPhase::Incomplete => 2,
    };
    rank(next) > rank(previous)
}

fn web_search_terminal_phase(status: Option<&str>) -> Option<WebSearchPhase> {
    match status {
        Some("completed") => Some(WebSearchPhase::Completed),
        Some("failed") => Some(WebSearchPhase::Failed),
        Some("incomplete") => Some(WebSearchPhase::Incomplete),
        _ => None,
    }
}

fn convert_search_action(action: &wire::SearchAction) -> WebSearchAction {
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

struct Part {
    kind: String,
    raw: Fingerprint,
    ranges: Vec<TextRange>,
    annotations: Vec<Annotation>,
    text_done: bool,
    done: bool,
}

impl Part {
    fn new(kind: String) -> Self {
        Self {
            kind,
            raw: Fingerprint::default(),
            ranges: Vec::new(),
            annotations: Vec::new(),
            text_done: false,
            done: false,
        }
    }

    fn check_snapshot(&self, snapshot: &Content) -> Result<(), ()> {
        // Not all snapshots carry annotation metadata. Keep the longest
        // observed prefix while rejecting contradictory annotations.
        if self.kind != snapshot.kind
            || !self.raw.matches(snapshot.text()?)
            || !(snapshot.annotations.starts_with(&self.annotations)
                || self.annotations.starts_with(&snapshot.annotations))
        {
            return Err(());
        }
        Ok(())
    }

    fn enrich_annotations(&mut self, annotations: Vec<Annotation>) {
        if annotations.len() > self.annotations.len() {
            self.annotations = annotations;
        }
    }
}

impl State {
    pub(super) fn new(
        source: Source,
        error_context: error::ResponseContext,
        cancellation: CancellationToken,
        deadline: Instant,
        timeout_scope: error::TimeoutScope,
        model: String,
    ) -> Self {
        Self {
            source,
            error_context,
            pending: VecDeque::new(),
            pending_error: None,
            cancellation,
            deadline,
            timeout_scope,
            done: false,
            seen: false,
            response_id: None,
            terminal_status: None,
            incomplete_details: None,
            usage: None,
            runtime_usage: None,
            model,
            items: Vec::new(),
            incomplete_tool_header: None,
            text: Normalized::default(),
            reasoning: Normalized::default(),
            reasoning_source: None,
            reasoning_ends_newline: false,
            refusal: false,
        }
    }

    fn malformed(&self, reason: &str) -> ModelError {
        self.error_context.malformed(reason, self.seen)
    }

    fn handle(&mut self, frame: &sse::Frame) -> Result<(), ModelError> {
        if frame.event.as_deref() == Some("error") {
            return Err(error::sse_error_event(
                &frame.data,
                self.seen,
                &mut self.error_context,
            ));
        }
        if frame.data.as_ref().trim_ascii() == b"[DONE]" {
            return Err(error::stream_with_message(
                ModelErrorKind::IncompleteResponse,
                self.seen,
                "stream ended with [DONE] before response.completed",
            ));
        }
        let frame = std::str::from_utf8(&frame.data)
            .map_err(|_| self.malformed("non-UTF-8 Responses frame"))?;
        let event = match serde_json::from_str::<Event>(frame) {
            Ok(event) => event,
            Err(_) => {
                // Rejections take precedence over malformed normal fields. A
                // separate typed envelope still rejects repeated known fields.
                let envelope: wire::ErrorEnvelope = serde_json::from_str(frame)
                    .map_err(|_| self.malformed("unparseable Responses event JSON"))?;
                self.error_context.record_request_id(
                    envelope
                        .request_id
                        .as_ref()
                        .and_then(serde_json::Value::as_str),
                );
                let nested = if envelope.error.is_none()
                    && matches!(
                        envelope.kind.as_deref(),
                        Some("response.failed" | "response.done")
                    ) {
                    let response = serde_json::from_str::<wire::FailedEnvelope>(frame)
                        .map_err(|_| self.malformed("invalid response.failed payload"))?
                        .response;
                    if let Some(response) = response {
                        self.seen |= response
                            .output
                            .as_ref()
                            .is_some_and(|output| !output.is_empty());
                        response.error
                    } else {
                        None
                    }
                } else {
                    None
                };
                let value = envelope.error.or(nested).or_else(|| {
                    let is_flat_error = envelope.kind.as_deref() == Some("error")
                        || envelope.kind.as_deref().is_some_and(|kind| {
                            is_flat_error_kind(kind)
                                && (envelope.message.as_ref().is_some_and(|v| !v.is_null())
                                    || envelope.code.as_ref().is_some_and(|v| !v.is_null()))
                        });
                    is_flat_error.then(|| {
                        json!({
                            "type": envelope.kind.as_deref().unwrap_or("error"),
                            "code": envelope.code,
                            "message": envelope.message,
                            "request_id": envelope.request_id,
                        })
                    })
                });
                if let Some(value) = value {
                    return Err(error::provider(&value, self.seen, &self.error_context));
                }
                if !envelope.kind.as_deref().is_some_and(is_consumed_event) {
                    // Match pi and OpenAI SDK: ignore unrecognized non-error
                    // frames (keepalive/heartbeat, codex.*, responsesapi.*,
                    // typeless pings, future event types) without flipping
                    // delivery to Started.
                    return Ok(());
                }
                return Err(self.malformed("unrecognized Responses error envelope"));
            }
        };
        self.error_context
            .record_request_id(event.request_id.as_deref());
        if let Some(value) = event.error.as_ref() {
            return Err(error::provider(value, self.seen, &self.error_context));
        }
        if event.kind == "error"
            || (is_flat_error_kind(&event.kind)
                && (event.message.is_some() || event.code.is_some()))
        {
            return Err(error::provider(
                &json!({"type":event.kind, "code":event.code, "message":event.message, "request_id":event.request_id}),
                self.seen,
                &self.error_context,
            ));
        }
        if event.kind == "response.failed" {
            let response = event
                .response
                .ok_or_else(|| self.malformed("response.failed missing response"))?;
            return self.failed(response);
        }
        if !is_consumed_event(&event.kind) {
            // Match pi and OpenAI SDK: ignore unrecognized non-error events
            // without marking delivery Started or authorizing completion/tools.
            return Ok(());
        }
        self.seen = true;
        let kind = event.kind.clone();
        let result = match kind.as_str() {
            "response.created" => self.created(event.response.ok_or(())),
            "response.in_progress" => self.in_progress(event.response.ok_or(())),
            "response.metadata" => {
                if self.response_id.is_some()
                    && event.response_id.as_deref() == self.response_id.as_deref()
                    && self.terminal_status.is_none()
                {
                    Ok(())
                } else {
                    Err(())
                }
            }
            "response.output_item.added" => {
                self.add_item(event.output_index.ok_or(()), event.item.ok_or(()))
            }
            "response.output_item.done" => {
                self.finish_item(event.output_index.ok_or(()), event.item.ok_or(()))
            }
            "response.content_part.added" => self.add_part(event, false),
            "response.reasoning_summary_part.added" => self.add_part(event, true),
            "response.content_part.done" => self.finish_part(event, false),
            "response.reasoning_summary_part.done" => self.finish_part(event, true),
            "response.output_text.annotation.added" => self.annotation_added(event),
            "response.web_search_call.in_progress" => {
                self.search_progress(&event, SearchProgress::InProgress)
            }
            "response.web_search_call.searching" => {
                self.search_progress(&event, SearchProgress::Searching)
            }
            "response.web_search_call.completed" => {
                self.search_progress(&event, SearchProgress::Completed)
            }
            "response.output_text.delta" => self.text_delta(&event, false, "output_text"),
            "response.refusal.delta" => self.text_delta(&event, false, "refusal"),
            "response.reasoning_text.delta" => self.text_delta(&event, false, "reasoning_text"),
            "response.reasoning_summary_text.delta" => {
                self.text_delta(&event, true, "summary_text")
            }
            "response.output_text.done" => self.text_done(&event, false, "output_text"),
            "response.refusal.done" => self.text_done(&event, false, "refusal"),
            "response.reasoning_text.done" => self.text_done(&event, false, "reasoning_text"),
            "response.reasoning_summary_text.done" => self.text_done(&event, true, "summary_text"),
            "response.function_call_arguments.delta" => self.arguments_delta(&event),
            "response.function_call_arguments.done" => self.arguments_done(&event),
            "response.completed" => self.complete(event.response.ok_or(())),
            "response.done" => {
                let response = event
                    .response
                    .ok_or_else(|| self.malformed("response.done missing response"))?;
                match response.status.as_str() {
                    "incomplete" => return self.incomplete(response),
                    "failed" => return self.failed(response),
                    _ => self.complete(Ok(response)),
                }
            }
            "response.incomplete" => {
                let response = event
                    .response
                    .ok_or_else(|| self.malformed("response.incomplete missing response"))?;
                return self.incomplete(response);
            }
            _ => return Ok(()),
        };
        result.map_err(|_| self.malformed(&format!("invalid payload in {kind}")))
    }

    fn failed(&mut self, response: Response) -> Result<(), ModelError> {
        let value = response
            .error
            .as_ref()
            .ok_or_else(|| self.malformed("response.failed missing error"))?;
        // A first-frame structured rejection may still prove NotStarted;
        // response.created or any actual output forbids that inference.
        let seen = self.seen || !response.output.is_empty();
        let failure = error::provider(value, seen, &self.error_context);
        self.terminal_metadata(&response, "failed")
            .map_err(|_| self.malformed("response.failed metadata mismatch"))?;
        self.seen = seen;
        Err(failure)
    }

    fn incomplete(&mut self, response: Response) -> Result<(), ModelError> {
        self.terminal_metadata(&response, "incomplete")
            .map_err(|_| self.malformed("response.incomplete metadata mismatch"))?;
        Err(self.error_context.incomplete(
            response
                .incomplete_details
                .as_ref()
                .map(|details| details.reason.as_str()),
            self.seen,
        ))
    }

    fn response_identity(&self, response: &Response) -> Result<(), ()> {
        if !wire::valid_id(&response.id)
            || self
                .response_id
                .as_ref()
                .is_some_and(|id| id != &response.id)
        {
            return Err(());
        }
        Ok(())
    }

    fn created(&mut self, response: Result<Response, ()>) -> Result<(), ()> {
        let response = response?;
        self.response_identity(&response)?;
        if self.response_id.is_some()
            || !self.items.is_empty()
            || !matches!(response.status.as_str(), "in_progress" | "queued")
            || !response.output.is_empty()
            || response.error.is_some()
            || response.usage.is_some()
            || response.incomplete_details.is_some()
        {
            return Err(());
        }
        self.response_id = Some(response.id);
        Ok(())
    }

    fn in_progress(&self, response: Result<Response, ()>) -> Result<(), ()> {
        let response = response?;
        self.response_identity(&response)?;
        if self.response_id.is_none()
            || response.status != "in_progress"
            || !response.output.is_empty()
            || response.error.is_some()
            || response.usage.is_some()
            || response.incomplete_details.is_some()
        {
            return Err(());
        }
        Ok(())
    }

    fn add_item(&mut self, index: Result<usize, ()>, item: Result<Item, ()>) -> Result<(), ()> {
        let index = index?;
        let item = item?;
        if item.kind == "function_call" {
            self.incomplete_tool_header = Some(item.clone());
        }
        if self.response_id.is_none()
            || index != self.items.len()
            || !wire::valid_id(&item.id)
            || self.items.iter().any(|output| output.id == item.id)
            || item.status.as_deref().is_some_and(|status| {
                status != "in_progress"
                    && !(item.kind == "web_search_call" && status == "searching")
            })
            || (item.kind != "web_search_call" && item.action.is_some())
        {
            return Err(());
        }
        let body = match item.kind.as_str() {
            "message" => {
                if item.role.as_deref() != Some("assistant")
                    || !wire::valid_phase(item.phase.as_deref())
                    || item
                        .content
                        .as_ref()
                        .is_none_or(|content| !content.is_empty())
                    || item.summary.is_some()
                    || item.encrypted_content.is_some()
                    || item.call_id.is_some()
                    || item.name.is_some()
                    || item.arguments.is_some()
                {
                    return Err(());
                }
                Body::Message {
                    phase: item.phase,
                    content: Vec::new(),
                }
            }
            "reasoning" => {
                if item.role.is_some()
                    || item.phase.is_some()
                    || item.call_id.is_some()
                    || item.name.is_some()
                    || item.arguments.is_some()
                    || item
                        .summary
                        .as_ref()
                        .is_none_or(|summary| !summary.is_empty())
                    || item
                        .content
                        .as_ref()
                        .is_some_and(|content| !content.is_empty())
                {
                    return Err(());
                }
                // Added encrypted_content can be provisional. Only the actual
                // completed item is eligible for native history replay.
                Body::Reasoning {
                    summary: Vec::new(),
                    content: Vec::new(),
                    native: None,
                }
            }
            "function_call" => {
                if item.role.is_some()
                    || item.phase.is_some()
                    || item.content.is_some()
                    || item.summary.is_some()
                    || item.encrypted_content.is_some()
                {
                    return Err(());
                }
                let call_id =
                    ToolCallId::new(item.call_id.as_deref().ok_or(())?).map_err(|_| ())?;
                let name: ToolName = item.name.as_deref().ok_or(())?.parse().map_err(|_| ())?;
                if self.items.iter().any(|output| matches!(&output.body, Body::Tool { call_id: previous, .. } if previous == &call_id)) { return Err(()); }
                let initial = item.arguments.as_deref().ok_or(())?;
                let mut arguments = Fingerprint::default();
                arguments.push(initial)?;
                self.pending.push_back(ModelEvent::ToolCallStart {
                    tool_call_id: call_id.clone(),
                    tool_name: name.clone(),
                });
                if !initial.is_empty() {
                    self.pending
                        .push_back(ModelEvent::tool_call_arguments_delta(
                            call_id.clone(),
                            initial,
                        ));
                }
                Body::Tool {
                    call_id,
                    name,
                    arguments,
                    arguments_done: false,
                }
            }
            "web_search_call" => {
                wire::validate_web_search_structure(&item)?;
                let initial_phase = match item.status.as_deref() {
                    Some("searching") => WebSearchPhase::Searching,
                    _ => WebSearchPhase::InProgress,
                };
                let initial_action = item.action.as_deref().map(convert_search_action);
                self.pending.push_back(ModelEvent::WebSearchUpdate {
                    id: item.id.clone(),
                    phase: initial_phase,
                    action: initial_action.clone(),
                });
                Body::WebSearch {
                    progress: None,
                    emitted_phase: initial_phase,
                    emitted_action: initial_action,
                    native: None,
                }
            }
            _ => return Err(()),
        };
        self.incomplete_tool_header = None;
        self.items.push(Output {
            id: item.id,
            done: false,
            incomplete: false,
            body,
        });
        Ok(())
    }

    fn reference(&self, event: &Event) -> Result<usize, ()> {
        let index = event.output_index.ok_or(())?;
        let output = self.items.get(index).ok_or(())?;
        if output.done || event.item_id.as_deref() != Some(output.id.as_str()) {
            return Err(());
        }
        Ok(index)
    }

    fn search_progress(&mut self, event: &Event, next: SearchProgress) -> Result<(), ()> {
        let index = self.reference(event)?;
        let id = self.items[index].id.clone();
        let Body::WebSearch {
            progress,
            emitted_phase,
            ..
        } = &mut self.items[index].body
        else {
            return Err(());
        };
        if progress.is_some_and(|previous| previous >= next) {
            return Err(());
        }
        *progress = Some(next);
        let phase = match next {
            SearchProgress::InProgress => WebSearchPhase::InProgress,
            SearchProgress::Searching => WebSearchPhase::Searching,
            SearchProgress::Completed => WebSearchPhase::Completed,
        };
        if web_search_phase_advances(*emitted_phase, phase) {
            *emitted_phase = phase;
            self.pending.push_back(ModelEvent::WebSearchUpdate {
                id,
                phase,
                action: None,
            });
        }
        Ok(())
    }

    fn parts(&mut self, index: usize, summary: bool) -> Result<&mut Vec<Part>, ()> {
        match &mut self.items.get_mut(index).ok_or(())?.body {
            Body::Message { content, .. } if !summary => Ok(content),
            Body::Reasoning { summary: parts, .. } if summary => Ok(parts),
            Body::Reasoning { content, .. } => Ok(content),
            _ => Err(()),
        }
    }

    fn part_index(event: &Event, summary: bool) -> Result<usize, ()> {
        if summary {
            if event.content_index.is_some() {
                return Err(());
            }
            event.summary_index.ok_or(())
        } else {
            if event.summary_index.is_some() {
                return Err(());
            }
            event.content_index.ok_or(())
        }
    }

    fn add_part(&mut self, event: Event, summary: bool) -> Result<(), ()> {
        let index = self.reference(&event)?;
        let part_index = Self::part_index(&event, summary)?;
        let part = event.part.ok_or(())?;
        let text = part.text()?;
        let expected = match (&self.items[index].body, summary) {
            (Body::Message { .. }, false)
                if matches!(part.kind.as_str(), "output_text" | "refusal") =>
            {
                part.kind.as_str()
            }
            (Body::Reasoning { .. }, false) => "reasoning_text",
            (Body::Reasoning { .. }, true) => "summary_text",
            _ => return Err(()),
        };
        if part.kind != expected {
            return Err(());
        }
        let parts = self.parts(index, summary)?;
        if part_index != parts.len() || parts.last().is_some_and(|part| !part.done) {
            return Err(());
        }
        parts.push(Part::new(part.kind.clone()));
        self.append_text(index, part_index, summary, text)?;
        self.parts(index, summary)?[part_index].annotations = part.annotations;
        Ok(())
    }

    fn annotation_added(&mut self, event: Event) -> Result<(), ()> {
        let index = self.reference(&event)?;
        let part_index = Self::part_index(&event, false)?;
        let part = self.parts(index, false)?.get_mut(part_index).ok_or(())?;
        let annotation = event.annotation.ok_or(())?;
        if part.kind != "output_text" || part.done || !annotation.valid() {
            return Err(());
        }
        match event.annotation_index {
            Some(idx) if idx == part.annotations.len() => part.annotations.push(annotation),
            Some(idx) if idx < part.annotations.len() => {
                if part.annotations[idx] != annotation {
                    return Err(());
                }
            }
            None => part.annotations.push(annotation),
            _ => return Err(()),
        }
        Ok(())
    }

    fn append_text(
        &mut self,
        index: usize,
        part_index: usize,
        summary: bool,
        value: &str,
    ) -> Result<(), ()> {
        let reasoning = matches!(self.items[index].body, Body::Reasoning { .. });
        let part = self.parts(index, summary)?.get_mut(part_index).ok_or(())?;
        if part.done || part.text_done {
            return Err(());
        }
        part.raw.push(value)?;
        let refusal = part.kind == "refusal";
        if reasoning && !value.is_empty() {
            let source = (index, summary, part_index);
            if self
                .reasoning_source
                .is_some_and(|previous| previous != source)
                && !self.reasoning_ends_newline
                && !value.starts_with(['\n', '\r'])
            {
                // Display separators belong to canonical reasoning, not the
                // provider's raw part fingerprint or native replay item.
                self.reasoning.push("\n")?;
                self.pending.push_back(ModelEvent::reasoning_delta("\n"));
            }
            self.reasoning_source = Some(source);
            self.reasoning_ends_newline = value.ends_with(['\n', '\r']);
        }
        let range = if reasoning {
            self.reasoning.push(value)?
        } else {
            self.text.push(value)?
        };
        if !reasoning {
            append_range(&mut self.parts(index, summary)?[part_index].ranges, range);
        }
        self.refusal |= refusal && !value.is_empty();
        if !value.is_empty() {
            self.pending.push_back(if reasoning {
                ModelEvent::reasoning_delta(value)
            } else {
                ModelEvent::text_delta(value)
            });
        }
        Ok(())
    }

    fn text_delta(&mut self, event: &Event, summary: bool, kind: &str) -> Result<(), ()> {
        let index = self.reference(event)?;
        let part_index = Self::part_index(event, summary)?;
        if self.parts(index, summary)?.get(part_index).ok_or(())?.kind != kind {
            return Err(());
        }
        self.append_text(
            index,
            part_index,
            summary,
            event.delta.as_deref().ok_or(())?,
        )
    }

    fn text_done(&mut self, event: &Event, summary: bool, kind: &str) -> Result<(), ()> {
        let index = self.reference(event)?;
        let part_index = Self::part_index(event, summary)?;
        let value = if kind == "refusal" {
            event.refusal.as_deref()
        } else {
            event.text.as_deref()
        }
        .ok_or(())?;
        let part = self.parts(index, summary)?.get_mut(part_index).ok_or(())?;
        if part.done || part.text_done || part.kind != kind || !part.raw.matches(value) {
            return Err(());
        }
        part.text_done = true;
        Ok(())
    }

    fn finish_part(&mut self, event: Event, summary: bool) -> Result<(), ()> {
        let index = self.reference(&event)?;
        let part_index = Self::part_index(&event, summary)?;
        let snapshot = event.part.ok_or(())?;
        let part = self.parts(index, summary)?.get_mut(part_index).ok_or(())?;
        if part.done || !part.text_done {
            return Err(());
        }
        part.check_snapshot(&snapshot)?;
        part.enrich_annotations(snapshot.annotations);
        part.done = true;
        Ok(())
    }

    fn arguments_delta(&mut self, event: &Event) -> Result<(), ()> {
        let index = self.reference(event)?;
        let value = event.delta.as_deref().ok_or(())?;
        let Body::Tool {
            call_id,
            arguments,
            arguments_done,
            ..
        } = &mut self.items[index].body
        else {
            return Err(());
        };
        if *arguments_done {
            return Err(());
        }
        arguments.push(value)?;
        self.pending
            .push_back(ModelEvent::tool_call_arguments_delta(
                call_id.clone(),
                value,
            ));
        Ok(())
    }

    fn arguments_done(&mut self, event: &Event) -> Result<(), ()> {
        let index = self.reference(event)?;
        let Body::Tool {
            call_id,
            arguments,
            arguments_done,
            ..
        } = &mut self.items[index].body
        else {
            return Err(());
        };
        let complete = event.arguments.as_deref().ok_or(())?;
        // Validate the received prefix without keeping a second argument buffer.
        // get() also rejects shorter snapshots and non-UTF-8 byte boundaries.
        let prefix = complete.get(..arguments.bytes).ok_or(())?;
        if *arguments_done || !arguments.matches(prefix) {
            return Err(());
        }
        let suffix = &complete[arguments.bytes..];
        if !suffix.is_empty() {
            arguments.push(suffix)?;
            self.pending
                .push_back(ModelEvent::tool_call_arguments_delta(
                    call_id.clone(),
                    suffix,
                ));
        }
        *arguments_done = true;
        Ok(())
    }

    fn check_parts(parts: &[Part], snapshots: &[Content], incomplete: bool) -> Result<(), ()> {
        if parts.len() != snapshots.len() {
            return Err(());
        }
        for (part, snapshot) in parts.iter().zip(snapshots) {
            if !incomplete && !part.done {
                return Err(());
            }
            part.check_snapshot(snapshot)?;
        }
        Ok(())
    }

    fn check_item(&self, index: usize, item: &Item, terminal: bool) -> Result<(), ()> {
        let output = self.items.get(index).ok_or(())?;
        if output.id != item.id
            || output.done != terminal
            || (terminal && output.incomplete)
            || (item.kind != "web_search_call" && item.action.is_some())
        {
            return Err(());
        }
        let incomplete = !terminal && item.status.as_deref() == Some("incomplete");
        match &output.body {
            Body::Message { phase, content } => {
                // Non-terminal `output_item.done` may finalize a provisional
                // phase set on `output_item.added` (e.g. final_answer -> commentary).
                if (!incomplete && content.is_empty())
                    || item.kind != "message"
                    || item.role.as_deref() != Some("assistant")
                    || (!incomplete && item.status.as_deref() != Some("completed"))
                    || !wire::valid_phase(item.phase.as_deref())
                    || (terminal && phase != &item.phase)
                    || item.summary.is_some()
                    || item.encrypted_content.is_some()
                    || item.call_id.is_some()
                    || item.name.is_some()
                    || item.arguments.is_some()
                {
                    return Err(());
                }
                Self::check_parts(content, item.content.as_deref().ok_or(())?, incomplete)
            }
            Body::Tool {
                call_id,
                name,
                arguments,
                arguments_done,
            } => {
                if item.kind != "function_call"
                    || (!incomplete && item.status.as_deref() != Some("completed"))
                    || item.call_id.as_deref() != Some(call_id.as_str())
                    || item.name.as_deref() != Some(name.as_str())
                    || (!incomplete && !arguments_done)
                    || !arguments.matches(item.arguments.as_deref().ok_or(())?)
                    || item.role.is_some()
                    || item.phase.is_some()
                    || item.content.is_some()
                    || item.summary.is_some()
                    || item.encrypted_content.is_some()
                {
                    return Err(());
                }
                Ok(())
            }
            Body::Reasoning {
                summary,
                content,
                native,
            } => {
                if incomplete {
                    wire::validate_reasoning_structure(item)?;
                } else {
                    wire::validate_reasoning(item)?;
                }
                Self::check_parts(summary, item.summary.as_deref().ok_or(())?, incomplete)?;
                Self::check_parts(
                    content,
                    item.content.as_deref().unwrap_or_default(),
                    incomplete,
                )?;
                if terminal {
                    let mut expected = native.as_ref().ok_or(())?.clone();
                    if expected.encrypted_content.is_none() {
                        expected.encrypted_content = item.encrypted_content.clone();
                    }
                    if expected.status.is_none() {
                        expected.status = item.status.clone();
                    }
                    if expected.content.is_none() && item.content.as_deref() == Some(&[]) {
                        expected.content = item.content.clone();
                    }
                    if expected.content.as_deref() == Some(&[]) && item.content.is_none() {
                        expected.content = None;
                    }
                    if expected != *item {
                        return Err(());
                    }
                }
                Ok(())
            }
            Body::WebSearch {
                progress, native, ..
            } => {
                wire::validate_web_search(item)?;
                if (*progress == Some(SearchProgress::Completed)
                    && item.status.as_deref() != Some("completed"))
                    || (terminal
                        && !native
                            .as_ref()
                            .is_some_and(|previous| wire::web_search_agrees(previous, item)))
                {
                    return Err(());
                }
                Ok(())
            }
        }
    }

    fn finish_item(&mut self, index: Result<usize, ()>, item: Result<Item, ()>) -> Result<(), ()> {
        let index = index?;
        let item = item?;
        // A closed reasoning item can carry a real summary without delta
        // events. Deliver that actual data once, then retain the native item.
        if matches!(
            self.items.get(index).map(|o| &o.body),
            Some(Body::Reasoning { .. })
        ) {
            wire::validate_reasoning_structure(&item)?;
            if self.items[index].done
                || self.items[index].id != item.id
                || !matches!(
                    item.status.as_deref(),
                    None | Some("completed" | "incomplete")
                )
            {
                return Err(());
            }
            for (summary, snapshots) in [
                (true, item.summary.as_deref().unwrap_or_default()),
                (false, item.content.as_deref().unwrap_or_default()),
            ] {
                if self.parts(index, summary)?.is_empty() && !snapshots.is_empty() {
                    for (part_index, snapshot) in snapshots.iter().enumerate() {
                        self.parts(index, summary)?
                            .push(Part::new(snapshot.kind.clone()));
                        self.append_text(index, part_index, summary, snapshot.text()?)?;
                        let part = &mut self.parts(index, summary)?[part_index];
                        part.text_done = true;
                        part.done = true;
                    }
                }
            }
        }
        self.check_item(index, &item, false)?;
        let output = &mut self.items[index];
        // A closed hosted search can itself be incomplete while the model
        // finishes successfully. Only unfinished local output blocks completion.
        output.incomplete = item.status.as_deref() == Some("incomplete")
            && !matches!(output.body, Body::WebSearch { .. });
        if let Body::WebSearch {
            emitted_phase,
            emitted_action,
            ..
        } = &mut output.body
        {
            let phase = web_search_terminal_phase(item.status.as_deref()).ok_or(())?;
            let action = item.action.as_deref().map(convert_search_action);
            if phase != *emitted_phase || action != *emitted_action {
                *emitted_phase = phase;
                *emitted_action = action.clone();
                self.pending.push_back(ModelEvent::WebSearchUpdate {
                    id: item.id.clone(),
                    phase,
                    action,
                });
            }
        }
        output.body.accept_snapshot(item);
        output.done = true;
        Ok(())
    }

    fn terminal_metadata(&mut self, response: &Response, expected: &str) -> Result<(), ()> {
        self.response_identity(response)?;
        if self.terminal_status.is_some() || response.status != expected {
            return Err(());
        }
        self.response_id = Some(response.id.clone());
        self.terminal_status = Some(response.status.clone());
        self.incomplete_details = response.incomplete_details.as_ref().and_then(|details| {
            self.error_context
                .text(&details.reason)
                .map(|reason| wire::IncompleteDetails { reason })
        });
        self.usage = response.usage.clone();
        self.runtime_usage = self
            .usage
            .as_ref()
            .map(ProviderUsage::runtime)
            .transpose()?;
        Ok(())
    }

    fn complete(&mut self, response: Result<Response, ()>) -> Result<(), ()> {
        let response = response?;
        if self.response_id.is_none()
            || self.items.is_empty()
            || response.output.len() != self.items.len()
            || response.error.is_some()
            || response.incomplete_details.is_some()
        {
            return Err(());
        }
        self.terminal_metadata(&response, "completed")?;
        for (index, item) in response.output.iter().enumerate() {
            self.check_item(index, item, true)?;
        }
        // All identities and snapshots are verified before retaining enrichment.
        for (output, item) in self.items.iter_mut().zip(response.output) {
            output.body.accept_snapshot(item);
            if let Body::WebSearch {
                emitted_phase,
                emitted_action,
                native: Some(snapshot),
                ..
            } = &mut output.body
            {
                let phase = web_search_terminal_phase(snapshot.status.as_deref()).ok_or(())?;
                let action = snapshot.action.as_deref().map(convert_search_action);
                if phase != *emitted_phase || action != *emitted_action {
                    *emitted_phase = phase;
                    *emitted_action = action.clone();
                    self.pending.push_back(ModelEvent::WebSearchUpdate {
                        id: output.id.clone(),
                        phase,
                        action,
                    });
                }
            }
        }
        let tool_ids: Vec<_> = self
            .items
            .iter()
            .filter_map(|item| match &item.body {
                Body::Tool { call_id, .. } => Some(call_id.clone()),
                _ => None,
            })
            .collect();
        if self.refusal && !tool_ids.is_empty() {
            return Err(());
        }
        let opaque_reasoning = self.items.iter().any(|item| matches!(&item.body, Body::Reasoning { native: Some(native), .. } if native.encrypted_content.is_some()));
        if self.text.fingerprint.bytes == 0
            && self.reasoning.fingerprint.bytes == 0
            && tool_ids.is_empty()
            && !opaque_reasoning
        {
            return Err(());
        }
        let reason = if !tool_ids.is_empty() {
            ModelFinishReason::ToolCalls
        } else if self.refusal {
            ModelFinishReason::Refused
        } else {
            ModelFinishReason::Stop
        };
        // Metadata precedes every ToolCallEnd. Runtime alone parses arguments
        // and decides whether this protocol-complete attempt is a response.
        let replay = self.take_replay(replay::FORMAT)?;
        self.pending
            .push_back(ModelEvent::ProviderReplay { replay });
        if let Some(usage) = self.runtime_usage.take() {
            self.pending.push_back(ModelEvent::Usage { usage });
        }
        for tool_call_id in tool_ids {
            self.pending
                .push_back(ModelEvent::ToolCallEnd { tool_call_id });
        }
        self.pending.push_back(ModelEvent::Finish { reason });
        self.done = true;
        // Return a cleanly completed WebSocket to the session pool immediately
        // so back-to-back turns observe the idle socket without racing drop().
        self.source.release_clean();
        Ok(())
    }

    fn take_replay(&mut self, format: &str) -> Result<ProviderReplay, ()> {
        let items = std::mem::take(&mut self.items)
            .into_iter()
            .filter_map(|output| match output.body {
                Body::Message { phase, content } => Some(ReplayItem::Message {
                    id: output.id,
                    phase,
                    content: content
                        .into_iter()
                        .map(|part| ReplayText {
                            kind: part.kind,
                            ranges: part.ranges,
                            annotations: part.annotations,
                        })
                        .collect(),
                }),
                Body::Tool { call_id, name, .. } => Some(ReplayItem::FunctionCall {
                    id: output.id,
                    call_id: call_id.as_str().to_owned(),
                    name: name.as_str().to_owned(),
                }),
                Body::Reasoning {
                    native: Some(item), ..
                } => Some(ReplayItem::Reasoning { item }),
                Body::WebSearch {
                    native: Some(item), ..
                } => Some(ReplayItem::WebSearch { item }),
                Body::Reasoning { native: None, .. } | Body::WebSearch { native: None, .. } => None,
            })
            .collect();
        let replay = Replay {
            model: self.model.clone(),
            response_id: self.response_id.take(),
            status: self.terminal_status.take(),
            text: self.text.fingerprint.checksum(),
            reasoning: self.reasoning.fingerprint.checksum(),
            items,
            usage: self.usage.take(),
            incomplete_details: self.incomplete_details.take(),
            incomplete_tool_header: self.incomplete_tool_header.take(),
        };
        ProviderReplay::new(format, serde_json::to_value(replay).map_err(|_| ())?).map_err(|_| ())
    }

    fn fail(&mut self, failure: ModelError) -> Result<ModelEvent, ModelError> {
        let failure = self.error_context.attach(failure);
        self.pending.clear();
        self.done = true;
        self.source.discard();
        if (self.seen || self.usage.is_some() || self.incomplete_tool_header.is_some())
            && let Ok(replay) = self.take_replay(replay::PARTIAL_FORMAT)
        {
            if let Some(usage) = self.runtime_usage.take() {
                self.pending.push_back(ModelEvent::Usage { usage });
            }
            self.pending_error = Some(failure);
            return Ok(ModelEvent::ProviderReplay { replay });
        }
        Err(failure)
    }
}

pub(super) async fn next(mut state: State) -> Option<(Result<ModelEvent, ModelError>, State)> {
    loop {
        if let Some(event) = state.pending.pop_front() {
            return Some((Ok(event), state));
        }
        if let Some(error) = state.pending_error.take() {
            return Some((Err(error), state));
        }
        if state.done {
            return None;
        }
        let frame = tokio::select! {
            biased;
            _ = state.cancellation.cancelled() => Err(error::FrameError::cancelled()),
            _ = tokio::time::sleep_until(state.deadline) => Err(error::FrameError::timeout()),
            frame = state.source.frame(&state.cancellation, state.deadline) => frame,
        };
        let result = match frame {
            Ok(Some(frame)) => state.handle(&frame),
            Ok(None) => Err(error::stream_with_message(
                ModelErrorKind::IncompleteResponse,
                state.seen,
                "model stream ended before completion",
            )),
            Err(frame_error) => {
                let message = match (frame_error.kind, frame_error.message) {
                    (ModelErrorKind::Timeout, None) => state.timeout_scope.describe("model stream"),
                    (_, Some(message)) => state
                        .error_context
                        .text(&message)
                        .unwrap_or_else(|| error::describe_kind(frame_error.kind).to_owned()),
                    (kind, None) => error::describe_kind(kind).to_owned(),
                };
                if frame_error.kind == ModelErrorKind::InvalidProviderResponse {
                    Err(state.malformed(&message))
                } else {
                    Err(error::stream_with_message(
                        frame_error.kind,
                        state.seen,
                        message,
                    ))
                }
            }
        };
        if let Err(error) = result {
            let result = state.fail(error);
            return Some((result, state));
        }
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
