use minicore_host_runtime::model::{
    ModelError, ModelErrorKind, ModelEvent, ModelFinishReason, ProviderReplay,
};
use serde_json::{Map, Value};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{
    decoder::{Decoder, FrameOutcome, decode_frame},
    replay,
    wire::{self, ProviderUsage},
};
use crate::{
    error,
    sse::{self, Frames},
    startup::StreamControl,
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
    control: StreamControl,
    seen: bool,
    response_id: Option<String>,
    terminal_status: Option<String>,
    incomplete_details: Option<wire::IncompleteDetails>,
    usage: Option<ProviderUsage>,
    model: String,
    decoder: Decoder,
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
            control: StreamControl::new(cancellation, deadline, timeout_scope),
            seen: false,
            response_id: None,
            terminal_status: None,
            incomplete_details: None,
            usage: None,
            model,
            decoder: Decoder::default(),
        }
    }

    fn malformed(&self, reason: &str) -> ModelError {
        self.error_context.malformed(reason, self.seen)
    }

    fn handle(&mut self, frame: &sse::Frame) -> Result<(), ModelError> {
        match decode_frame(frame, &mut self.error_context, &mut self.seen)? {
            FrameOutcome::Ignored => Ok(()),
            FrameOutcome::Failed(root) => self.failed(root),
            FrameOutcome::Incomplete(response) => self.incomplete(response),
            FrameOutcome::Lifecycle(response) => self.lifecycle(&response),
            FrameOutcome::Completed(response) => self
                .complete(response)
                .map_err(|reason| self.malformed(reason)),
            FrameOutcome::Event { kind, object } => self
                .decoder
                .apply_event(&kind, object, &mut self.control.pending)
                .map_err(|reason| self.malformed(reason)),
        }
    }

    fn lifecycle(&mut self, response: &Map<String, Value>) -> Result<(), ModelError> {
        let id = self
            .response_identity(response)
            .map_err(|reason| self.malformed(reason))?;
        self.response_id = Some(id);
        if let Some(usage) = wire::parse_usage(response).map_err(|r| self.malformed(r))? {
            self.usage = Some(usage);
        }
        Ok(())
    }

    fn failed(&mut self, root: Map<String, Value>) -> Result<(), ModelError> {
        let response = root
            .get("response")
            .and_then(Value::as_object)
            .ok_or_else(|| self.malformed("response.failed missing response"))?;
        let value = response
            .get("error")
            .filter(|v| !v.is_null())
            .ok_or_else(|| self.malformed("response.failed missing error"))?;
        let failure = error::provider(value, self.seen, &self.error_context);
        // Preserve the upstream error even if optional response metadata is missing or invalid.
        if let Ok(id) = self.response_identity(response) {
            self.response_id = Some(id);
        }
        self.terminal_status = Some("failed".to_owned());
        self.incomplete_details = response
            .get("incomplete_details")
            .and_then(Value::as_object)
            .and_then(|d| d.get("reason"))
            .and_then(Value::as_str)
            .and_then(|reason| self.error_context.text(reason))
            .map(|reason| wire::IncompleteDetails { reason });
        if let Ok(Some(usage)) = wire::parse_usage(response) {
            self.usage = Some(usage);
        }
        Err(failure)
    }

    fn incomplete(&mut self, mut response: Map<String, Value>) -> Result<(), ModelError> {
        self.record_terminal_metadata(&response, "incomplete")
            .map_err(|reason| self.malformed(reason))?;
        let raw_reason = response
            .get("incomplete_details")
            .and_then(Value::as_object)
            .and_then(|d| d.get("reason"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let mut output_ok = true;
        let mut saw_tool_in_output = false;
        match response.remove("output") {
            None | Some(Value::Null) => {}
            Some(Value::Array(output)) => {
                saw_tool_in_output = output
                    .iter()
                    .any(|item| item.get("type").and_then(Value::as_str) == Some("function_call"));
                if !output.is_empty()
                    && self
                        .decoder
                        .apply_terminal_output(output, false, &mut self.control.pending)
                        .is_err()
                {
                    output_ok = false;
                }
            }
            Some(_) => output_ok = false,
        }
        let tool_ids = self.decoder.tool_ids();
        if raw_reason.as_deref() == Some("max_output_tokens")
            && output_ok
            && !saw_tool_in_output
            && tool_ids.is_empty()
            && !self.decoder.has_incomplete_tool_header()
            && !self.decoder.has_unfinished_web_search()
            && self.decoder.has_output(false)
        {
            return self
                .finish_stream(tool_ids, ModelFinishReason::Length)
                .map_err(|reason| self.malformed(reason));
        }
        Err(self
            .error_context
            .incomplete(raw_reason.as_deref(), self.seen))
    }

    fn complete(&mut self, mut response: Map<String, Value>) -> Result<(), &'static str> {
        if response
            .get("incomplete_details")
            .is_some_and(|v| !v.is_null())
        {
            return Err("response.completed contains incomplete_details");
        }
        match response.get("status").and_then(Value::as_str) {
            None | Some("") | Some("completed") => {}
            _ => return Err("unexpected status in response.completed"),
        }
        self.record_terminal_metadata(&response, "completed")?;
        let output = match response.remove("output") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(items)) => items,
            Some(_) => return Err("response output must be an array"),
        };
        if self.decoder.slots.is_empty() && output.is_empty() {
            return Err("empty completion without output");
        }
        if !output.is_empty() {
            self.decoder
                .apply_terminal_output(output, true, &mut self.control.pending)?;
        }
        if self.decoder.has_unfinished_tool() {
            return Err("unfinished function_call at response.completed");
        }
        if self.decoder.slots.values().any(|slot| slot.incomplete) {
            return Err("incomplete output item in response.completed");
        }
        let tool_ids = self.decoder.tool_ids();
        if self.decoder.refusal && !tool_ids.is_empty() {
            return Err("refusal combined with tool calls");
        }
        if !self.decoder.has_output(true) {
            return Err("empty completion without output");
        }
        let reason = if !tool_ids.is_empty() {
            ModelFinishReason::ToolCalls
        } else if self.decoder.refusal {
            ModelFinishReason::Refused
        } else {
            ModelFinishReason::Stop
        };
        self.finish_stream(tool_ids, reason)
    }

    fn finish_stream(
        &mut self,
        tool_ids: Vec<minicore_host_runtime::ToolCallId>,
        reason: ModelFinishReason,
    ) -> Result<(), &'static str> {
        let runtime_usage = self.usage.as_ref().map(ProviderUsage::runtime);
        let replay = self.take_replay(replay::FORMAT)?;
        self.control
            .pending
            .push_back(ModelEvent::ProviderReplay { replay });
        if let Some(usage) = runtime_usage {
            self.control.pending.push_back(ModelEvent::Usage { usage });
        }
        for tool_call_id in tool_ids {
            self.control
                .pending
                .push_back(ModelEvent::ToolCallEnd { tool_call_id });
        }
        self.control
            .pending
            .push_back(ModelEvent::Finish { reason });
        self.control.done = true;
        self.source.release_clean();
        Ok(())
    }

    fn response_identity(&self, response: &Map<String, Value>) -> Result<String, &'static str> {
        let id = response
            .get("id")
            .and_then(Value::as_str)
            .ok_or("response missing string id")?;
        if !wire::valid_id(id) || self.response_id.as_deref().is_some_and(|prev| prev != id) {
            return Err("invalid or conflicting response id");
        }
        Ok(id.to_owned())
    }

    fn record_terminal_metadata(
        &mut self,
        response: &Map<String, Value>,
        expected: &'static str,
    ) -> Result<(), &'static str> {
        let id = self.response_identity(response)?;
        if response
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty() && s != expected)
        {
            return Err("response terminal status mismatch");
        }
        self.response_id = Some(id);
        self.terminal_status = Some(expected.to_owned());
        self.incomplete_details = response
            .get("incomplete_details")
            .and_then(Value::as_object)
            .and_then(|d| d.get("reason"))
            .and_then(Value::as_str)
            .and_then(|reason| self.error_context.text(reason))
            .map(|reason| wire::IncompleteDetails { reason });
        if let Some(usage) = wire::parse_usage(response)? {
            self.usage = Some(usage);
        }
        Ok(())
    }

    fn take_replay(&mut self, format: &str) -> Result<ProviderReplay, &'static str> {
        self.decoder.take_replay(
            format,
            self.model.clone(),
            self.response_id.take(),
            self.terminal_status.take(),
            self.usage.take(),
            self.incomplete_details.take(),
        )
    }

    fn fail(&mut self, failure: ModelError) -> Result<ModelEvent, ModelError> {
        let failure = self.error_context.attach(failure);
        self.control.pending.clear();
        self.control.done = true;
        self.source.discard();
        if self.seen || self.usage.is_some() || self.decoder.has_incomplete_tool_header() {
            let runtime_usage = self.usage.as_ref().map(ProviderUsage::runtime);
            if let Ok(replay) = self.take_replay(replay::PARTIAL_FORMAT) {
                if let Some(usage) = runtime_usage {
                    self.control.pending.push_back(ModelEvent::Usage { usage });
                }
                self.control.pending_error = Some(failure);
                return Ok(ModelEvent::ProviderReplay { replay });
            }
        }
        Err(failure)
    }
}

pub(super) async fn next(mut state: State) -> Option<(Result<ModelEvent, ModelError>, State)> {
    loop {
        if let Some(ready) = state.control.poll_ready() {
            return Some((ready, state));
        }
        if state.control.done {
            return None;
        }
        let frame = state
            .control
            .read_frame(
                state
                    .source
                    .frame(&state.control.cancellation, state.control.deadline),
            )
            .await;
        let result = match frame {
            Ok(Some(frame)) => state.handle(&frame),
            Ok(None) => Err(error::stream_with_message(
                ModelErrorKind::IncompleteResponse,
                state.seen,
                "model stream ended before completion",
            )),
            Err(frame_error) => {
                let message = match (frame_error.kind, frame_error.message) {
                    (ModelErrorKind::Timeout, None) => {
                        state.control.timeout_scope.describe("model stream")
                    }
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
