//! Transport facts only. The provider has no Host registry or invented local
//! chain. The owning Session separately reports authoritative Runtime outcomes.
use futures_util::Stream;
use minicore_host_runtime::diagnostics::{Context, EventData, EventSpec, Scope};
use minicore_host_runtime::model::{
    DeliveryState, ModelCallContext, ModelError, ModelErrorKind, ModelEvent, ModelStream,
    RetryHint, Usage,
};
use std::{
    pin::Pin,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
    time::{Duration, Instant},
};
use tracing::Level;

const STARTED: EventSpec = EventSpec {
    level: Level::DEBUG,
    scope: Scope::Runtime,
    component: "provider.http",
    event: "model.transport_started",
    message: "Model transport attempt started",
    attributes: &[
        "loop_id",
        "request_index",
        "api",
        "stream_transport",
        "model",
        "provider",
        "network",
    ],
};
const FINISHED: EventSpec = EventSpec {
    level: Level::DEBUG,
    scope: Scope::Runtime,
    component: "provider.http",
    event: "model.transport_finished",
    message: "Model transport attempt ended; Runtime owns its business outcome",
    attributes: &[
        "loop_id",
        "request_index",
        "api",
        "stream_transport",
        "model",
        "provider",
        "network",
        "duration_ms",
        "first_token_ms",
        "outcome",
        "upstream_status",
        "upstream_request_id",
        "error_kind",
        "error_stage",
        "reused",
        "connection_age_ms",
        "idle_ms",
        "received_app_frame",
        "close_code",
        "delivery",
        "retry_after_ms",
        "input_tokens",
        "output_tokens",
        "reasoning_tokens",
        "cache_read_tokens",
        "cache_write_tokens",
        "provider_total_tokens",
    ],
};

/// Per checkout, shared only between the response reader and its outer
/// diagnostic observer. Never carry frame observations across pool returns.
pub(super) struct WebSocketConnection {
    reused: bool,
    connection_age_ms: Option<u64>,
    idle_ms: Option<u64>,
    received_app_frame: AtomicBool,
    close_code: OnceLock<u16>,
}

impl WebSocketConnection {
    pub(super) fn new(age: Duration, idle: Option<Duration>) -> Self {
        Self {
            reused: idle.is_some(),
            connection_age_ms: u64::try_from(age.as_millis()).ok(),
            idle_ms: idle.and_then(|d| u64::try_from(d.as_millis()).ok()),
            received_app_frame: AtomicBool::new(false),
            close_code: OnceLock::new(),
        }
    }

    pub(super) fn app_frame(&self) {
        self.received_app_frame.store(true, Ordering::Relaxed);
    }

    pub(super) fn closed(&self, code: u16) {
        self.close_code.get_or_init(|| code);
    }
}

pub(super) enum WebSocketStage {
    Dial,
    Send(Arc<WebSocketConnection>),
    Stream(Arc<WebSocketConnection>),
}

impl WebSocketStage {
    fn attributes(&self, mut data: EventData, failed: bool) -> EventData {
        let (stage, connection) = match self {
            Self::Dial => ("dial", None),
            Self::Send(connection) => ("send", Some(connection)),
            Self::Stream(connection) => ("stream", Some(connection)),
        };
        if failed {
            data = data.attribute("error_stage", stage);
        }
        data = data
            .attribute("reused", connection.is_some_and(|c| c.reused))
            .attribute(
                "received_app_frame",
                connection.is_some_and(|c| c.received_app_frame.load(Ordering::Relaxed)),
            );
        if let Some(connection) = connection {
            if let Some(age) = connection.connection_age_ms {
                data = data.attribute("connection_age_ms", age);
            }
            if let Some(idle) = connection.idle_ms {
                data = data.attribute("idle_ms", idle);
            }
            if let Some(&code) = connection.close_code.get() {
                data = data.attribute("close_code", u64::from(code));
            }
        }
        data
    }
}

pub(super) struct RequestMetadata {
    pub(super) api: &'static str,
    pub(super) stream_transport: &'static str,
    pub(super) model: String,
    pub(super) provider: Option<String>,
    pub(super) network: Option<String>,
}

pub(super) struct Request {
    loop_id: minicore_host_runtime::LoopId,
    request_index: u32,
    metadata: RequestMetadata,
    started: Instant,
    first_token_ms: Option<u64>,
    status: Option<u16>,
    upstream_request_id: Option<String>,
    pub(super) websocket: Option<WebSocketStage>,
    usage: Option<Usage>,
    finished: bool,
    span: tracing::Span,
}
impl Request {
    pub(super) fn start(context: &ModelCallContext, metadata: RequestMetadata) -> Self {
        let request = Self {
            loop_id: context.loop_id,
            request_index: context.request_index,
            metadata,
            started: Instant::now(),
            first_token_ms: None,
            status: None,
            upstream_request_id: None,
            websocket: None,
            usage: None,
            finished: false,
            span: Context::default().span(),
        };
        STARTED.emit(|| request.data());
        request
    }
    pub(super) fn span(&self) -> tracing::Span {
        self.span.clone()
    }
    fn data(&self) -> EventData {
        // A provider invocation may run standalone or in a spawned Runtime
        // task. Do not accidentally inherit an unrelated caller's Host span.
        let mut data = EventData::default()
            .context(Context::default())
            .attribute("loop_id", self.loop_id.to_string())
            .attribute("request_index", u64::from(self.request_index))
            .attribute("api", self.metadata.api)
            .attribute("stream_transport", self.metadata.stream_transport)
            .attribute("model", self.metadata.model.as_str());
        if let Some(provider) = &self.metadata.provider {
            data = data.attribute("provider", provider.as_str());
        }
        if let Some(network) = &self.metadata.network {
            data = data.attribute("network", network.as_str());
        }
        data
    }
    pub(super) fn response(&mut self, status: u16, request_id: Option<&str>) {
        self.status = Some(status);
        if self.upstream_request_id.is_none()
            && let Some(id) = request_id
        {
            self.upstream_request_id = Some(id.to_owned());
        }
    }
    pub(super) fn observe_event(&mut self, event: &ModelEvent) {
        if self.first_token_ms.is_none()
            && matches!(
                event,
                ModelEvent::TextDelta { .. }
                    | ModelEvent::ReasoningDelta { .. }
                    | ModelEvent::ToolCallStart { .. }
            )
            && let Ok(ms) = u64::try_from(self.started.elapsed().as_millis())
        {
            self.first_token_ms = Some(ms);
        }
    }
    fn finish(&mut self, outcome: &'static str, error: Option<&ModelError>) {
        if self.finished {
            return;
        }
        self.finished = true;
        FINISHED.emit(|| {
            let mut data = self.data().attribute("outcome", outcome);
            if let Ok(duration) = u64::try_from(self.started.elapsed().as_millis()) {
                data = data.attribute("duration_ms", duration);
            }
            if let Some(first_token_ms) = self.first_token_ms {
                data = data.attribute("first_token_ms", first_token_ms);
            }
            if let Some(status) = self.status {
                data = data.attribute("upstream_status", u64::from(status));
            }
            if let Some(request_id) = &self.upstream_request_id {
                data = data.attribute("upstream_request_id", request_id.as_str());
            }
            if let Some(websocket) = &self.websocket {
                data = websocket.attributes(data, error.is_some());
            }
            if let Some(error) = error {
                data = data.attribute("error_kind", kind(error.kind())).attribute(
                    "delivery",
                    match error.delivery() {
                        DeliveryState::NotStarted => "not_started",
                        DeliveryState::Started => "started",
                        DeliveryState::Unknown => "unknown",
                    },
                );
                if let RetryHint::Retryable {
                    retry_after: Some(delay),
                } = error.retry_hint()
                    && let Ok(delay) = u64::try_from(delay.as_millis())
                {
                    data = data.attribute("retry_after_ms", delay);
                }
            }
            if let Some(usage) = self.usage {
                for (name, value) in [
                    ("input_tokens", usage.input_tokens()),
                    ("output_tokens", usage.output_tokens()),
                    ("reasoning_tokens", usage.reasoning_tokens()),
                    ("cache_read_tokens", usage.cache_read_tokens()),
                    ("cache_write_tokens", usage.cache_write_tokens()),
                    ("provider_total_tokens", usage.provider_total_tokens()),
                ] {
                    if let Some(value) = value {
                        data = data.attribute(name, value);
                    }
                }
            }
            data
        });
    }
    pub(super) fn failed(&mut self, error: &ModelError) {
        self.finish("error", Some(error));
    }
    pub(super) fn observe(self, stream: ModelStream) -> ModelStream {
        Box::pin(ObservedStream {
            stream,
            diagnostic: self,
        })
    }
}
impl Drop for Request {
    fn drop(&mut self) {
        // Dropped is not a fabricated completion, cancellation or upstream error.
        self.finish("dropped", None);
    }
}
struct ObservedStream {
    stream: ModelStream,
    diagnostic: Request,
}
impl Stream for ObservedStream {
    type Item = Result<ModelEvent, ModelError>;
    fn poll_next(
        self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        // This guard lasts for one synchronous poll, never across an await.
        let span = this.diagnostic.span.clone();
        let _span = span.enter();
        let result = this.stream.as_mut().poll_next(context);
        match &result {
            Poll::Ready(Some(Ok(ModelEvent::Usage { usage }))) => {
                this.diagnostic.usage = Some(*usage)
            }
            Poll::Ready(Some(Ok(ModelEvent::Finish { .. }))) => {
                this.diagnostic.finish("stream_finished", None)
            }
            Poll::Ready(Some(Ok(event))) => this.diagnostic.observe_event(event),
            Poll::Ready(Some(Err(error))) => this.diagnostic.failed(error),
            Poll::Ready(None) => this.diagnostic.finish("stream_ended", None),
            _ => {}
        }
        result
    }
}
fn kind(kind: ModelErrorKind) -> &'static str {
    match kind {
        ModelErrorKind::InvalidRequest => "invalid_request",
        ModelErrorKind::Unavailable => "unavailable",
        ModelErrorKind::ProviderUnavailable => "provider_unavailable",
        ModelErrorKind::UpstreamUnclassified => "upstream_unclassified",
        ModelErrorKind::AuthMissing => "auth_missing",
        ModelErrorKind::AuthRejected => "auth_rejected",
        ModelErrorKind::RateLimited => "rate_limited",
        ModelErrorKind::QuotaExceeded => "quota_exceeded",
        ModelErrorKind::ContextOverflow => "context_overflow",
        ModelErrorKind::Timeout => "timeout",
        ModelErrorKind::TransportUnavailable => "transport_unavailable",
        ModelErrorKind::Cancelled => "cancelled",
        ModelErrorKind::InvalidProviderResponse => "invalid_provider_response",
        ModelErrorKind::IncompleteResponse => "incomplete_response",
        ModelErrorKind::StreamInterrupted => "stream_interrupted",
        ModelErrorKind::RequestOutcomeUnknown => "request_outcome_unknown",
        ModelErrorKind::UnexpectedToolCall => "unexpected_tool_call",
        ModelErrorKind::Panicked => "panicked",
        ModelErrorKind::Internal => "internal",
    }
}
