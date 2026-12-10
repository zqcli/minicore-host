use std::collections::VecDeque;

use minicore_host_runtime::model::{
    ModelError, ModelErrorKind, ModelEvent, ModelFinishReason, ProviderReplay, Usage,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{
    accumulator::Accumulator,
    events::{FrameOutcome, decode_frame},
    replay,
    wire::{self, ProviderUsage, Response},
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
    accumulator: Accumulator,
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
            accumulator: Accumulator::default(),
        }
    }

    fn malformed(&self, reason: &str) -> ModelError {
        self.error_context.malformed(reason, self.seen)
    }

    fn set_usage(&mut self, usage: ProviderUsage) {
        self.runtime_usage = Some(usage.runtime());
        self.usage = Some(usage);
    }

    fn handle(&mut self, frame: &sse::Frame) -> Result<(), ModelError> {
        let event = match decode_frame(frame, &mut self.error_context, &mut self.seen)? {
            FrameOutcome::Ignored => return Ok(()),
            FrameOutcome::Failed(response) => return self.failed(response),
            FrameOutcome::Incomplete(response) => return self.incomplete(response),
            FrameOutcome::Lifecycle(response) => return self.lifecycle(response),
            FrameOutcome::Event(event) => *event,
        };
        let kind = event.kind.clone();
        let result = match kind.as_str() {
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
            _ => self.accumulator.apply_event(event, &mut self.pending),
        };
        result.map_err(|_| self.malformed(&format!("invalid payload in {kind}")))
    }

    fn lifecycle(&mut self, response: Response) -> Result<(), ModelError> {
        if let Some(err) = response.error.as_ref() {
            return Err(error::provider(err, self.seen, &self.error_context));
        }
        self.response_identity(&response)
            .map_err(|_| self.malformed("invalid response id in lifecycle event"))?;
        self.response_id = Some(response.id);
        if let Some(usage) = response.usage {
            self.set_usage(usage);
        }
        Ok(())
    }

    fn failed(&mut self, response: Response) -> Result<(), ModelError> {
        let value = response
            .error
            .as_ref()
            .ok_or_else(|| self.malformed("response.failed missing error"))?;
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
        if let Some(usage) = response.usage.clone() {
            self.set_usage(usage);
        }
        Ok(())
    }

    fn complete(&mut self, response: Result<Response, ()>) -> Result<(), ()> {
        let response = response?;
        if response.error.is_some()
            || response.incomplete_details.is_some()
            || response.output.is_empty()
        {
            return Err(());
        }
        self.accumulator
            .materialize_completed_items(&response.output, &mut self.pending)?;
        self.terminal_metadata(&response, "completed")?;
        let (tool_ids, refusal) = self
            .accumulator
            .finalize_output(response.output, &mut self.pending)?;
        let reason = if !tool_ids.is_empty() {
            ModelFinishReason::ToolCalls
        } else if refusal {
            ModelFinishReason::Refused
        } else {
            ModelFinishReason::Stop
        };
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
        self.source.release_clean();
        Ok(())
    }

    fn take_replay(&mut self, format: &str) -> Result<ProviderReplay, ()> {
        self.accumulator.take_replay(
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
        self.pending.clear();
        self.done = true;
        self.source.discard();
        if (self.seen || self.usage.is_some() || self.accumulator.has_incomplete_tool_header())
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
