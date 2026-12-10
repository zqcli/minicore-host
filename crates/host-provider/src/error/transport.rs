use std::{
    error::Error as StdError,
    io::ErrorKind,
    time::{Duration, Instant},
};

use minicore_host_runtime::model::{DeliveryState, ModelError, ModelErrorKind};
use tokio::time::Instant as TokioInstant;

use super::extract::summary;

#[derive(Clone, Copy, Debug)]
pub(crate) enum TimeoutScope {
    ModelDeadline,
    ProviderRequest(Duration),
    Connect(Duration),
}

impl TimeoutScope {
    pub(crate) fn for_request(
        deadline: Instant,
        request_timeout: Option<Duration>,
    ) -> (TokioInstant, Self) {
        let model = TokioInstant::from_std(deadline);
        match request_timeout.and_then(|t| TokioInstant::now().checked_add(t).map(|d| (t, d))) {
            Some((t, d)) if d < model => (d, Self::ProviderRequest(t)),
            _ => (model, Self::ModelDeadline),
        }
    }

    pub(crate) fn describe(self, phase: &str) -> String {
        let fmt_dur = |d: Duration| match d.as_millis() {
            0 => "0ms".to_owned(),
            ms if ms.is_multiple_of(1000) => format!("{}s", ms / 1000),
            ms if ms < 10_000 => format!("{ms}ms"),
            _ => format!("{:.1}s", d.as_secs_f64()),
        };
        match self {
            Self::ModelDeadline => format!("{phase} timed out (model deadline)"),
            Self::ProviderRequest(d) => {
                format!(
                    "{phase} timed out after {} (provider request_timeout_ms)",
                    fmt_dur(d)
                )
            }
            Self::Connect(d) => {
                format!(
                    "{phase} timed out after {} (connect_timeout_ms)",
                    fmt_dur(d)
                )
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct FrameError {
    pub(crate) kind: ModelErrorKind,
    pub(crate) message: Option<String>,
}

impl FrameError {
    pub(crate) fn new(kind: ModelErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: Some(message.into()),
        }
    }
    pub(crate) fn timeout() -> Self {
        Self {
            kind: ModelErrorKind::Timeout,
            message: None,
        }
    }
    pub(crate) fn cancelled() -> Self {
        Self::new(ModelErrorKind::Cancelled, "model stream cancelled")
    }
}

pub(crate) fn describe_kind(kind: ModelErrorKind) -> &'static str {
    match kind {
        ModelErrorKind::RateLimited => "rate limited",
        ModelErrorKind::ProviderUnavailable => "service overloaded",
        ModelErrorKind::QuotaExceeded => "quota exceeded",
        ModelErrorKind::AuthMissing => "missing authentication credentials",
        ModelErrorKind::AuthRejected => "authentication rejected",
        ModelErrorKind::InvalidRequest => "invalid request",
        ModelErrorKind::ContextOverflow => "context window exceeded",
        ModelErrorKind::Timeout => "request timed out",
        ModelErrorKind::Cancelled => "request cancelled",
        ModelErrorKind::Unavailable => "provider unavailable",
        ModelErrorKind::TransportUnavailable => "connection failed",
        ModelErrorKind::RequestOutcomeUnknown => "connection closed before response completed",
        ModelErrorKind::StreamInterrupted => "model stream interrupted",
        ModelErrorKind::IncompleteResponse => "model stream ended before completion",
        ModelErrorKind::InvalidProviderResponse => "malformed provider response",
        ModelErrorKind::UnexpectedToolCall => "unexpected tool call",
        ModelErrorKind::UpstreamUnclassified => "upstream error",
        ModelErrorKind::Internal => "internal provider error",
        ModelErrorKind::Panicked => "provider task panicked",
    }
}

pub(crate) fn local_with_message(kind: ModelErrorKind, msg: impl Into<String>) -> ModelError {
    ModelError::permanent(kind, DeliveryState::NotStarted, summary(msg))
}
pub(crate) fn unknown_with_message(kind: ModelErrorKind, msg: impl Into<String>) -> ModelError {
    ModelError::unknown(kind, summary(msg))
}
pub(crate) fn stream_with_message(
    kind: ModelErrorKind,
    seen: bool,
    msg: impl Into<String>,
) -> ModelError {
    if seen {
        ModelError::started(kind, summary(msg))
    } else {
        ModelError::unknown(kind, summary(msg))
    }
}
pub(crate) fn retryable_with_message(
    kind: ModelErrorKind,
    delay: Option<Duration>,
    msg: impl Into<String>,
) -> ModelError {
    ModelError::not_started(kind, delay, summary(msg))
}
pub(crate) fn connect_unavailable_with_message(msg: impl Into<String>) -> ModelError {
    retryable_with_message(ModelErrorKind::TransportUnavailable, None, msg)
}

pub(crate) fn describe_io_kind(kind: ErrorKind) -> Option<&'static str> {
    match kind {
        ErrorKind::TimedOut => Some("timed out"),
        ErrorKind::ConnectionRefused => Some("connection refused"),
        ErrorKind::ConnectionReset => Some("connection reset"),
        ErrorKind::ConnectionAborted => Some("connection aborted"),
        ErrorKind::NotConnected => Some("not connected"),
        ErrorKind::AddrNotAvailable => Some("address not available"),
        ErrorKind::HostUnreachable => Some("host unreachable"),
        ErrorKind::NetworkUnreachable => Some("network unreachable"),
        ErrorKind::BrokenPipe => Some("broken pipe"),
        ErrorKind::UnexpectedEof => Some("unexpected EOF"),
        _ => None,
    }
}

pub(super) fn find_io_kind(mut source: Option<&(dyn StdError + 'static)>) -> Option<ErrorKind> {
    while let Some(err) = source {
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            return Some(io.kind());
        }
        source = err.source();
    }
    None
}

pub(crate) fn stream_frame_error(error: &reqwest::Error) -> FrameError {
    let io_kind = find_io_kind(Some(error));
    if error.is_timeout() || io_kind == Some(ErrorKind::TimedOut) {
        return FrameError::timeout();
    }
    let msg = match io_kind.and_then(describe_io_kind) {
        Some(d) => format!("model stream interrupted ({d})"),
        None => "model stream interrupted before completion".to_owned(),
    };
    FrameError::new(ModelErrorKind::StreamInterrupted, msg)
}

pub(crate) fn send(error: reqwest::Error, timeout_scope: TimeoutScope) -> ModelError {
    if error.is_builder() {
        return local_with_message(
            ModelErrorKind::InvalidRequest,
            "failed to build HTTP request",
        );
    }
    let io_kind = find_io_kind(Some(&error));
    let timed_out = error.is_timeout() || io_kind == Some(ErrorKind::TimedOut);
    if error.is_connect() {
        if timed_out {
            return retryable_with_message(
                ModelErrorKind::Timeout,
                None,
                timeout_scope.describe("model connect"),
            );
        }
        let msg = io_kind.and_then(describe_io_kind).map_or_else(
            || "connection failed".into(),
            |d| format!("connection failed ({d})"),
        );
        connect_unavailable_with_message(msg)
    } else if timed_out {
        unknown_with_message(
            ModelErrorKind::Timeout,
            timeout_scope.describe("model request"),
        )
    } else {
        let msg = io_kind.and_then(describe_io_kind).map_or_else(
            || "connection closed before response completed".into(),
            |d| format!("model request failed ({d})"),
        );
        unknown_with_message(ModelErrorKind::RequestOutcomeUnknown, msg)
    }
}
