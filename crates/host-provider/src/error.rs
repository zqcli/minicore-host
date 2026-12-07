//! Error classification follows MiniCore Agent's conservative delivery model.
//! See PROVENANCE.md. Only a credential-redacted provider message and selected
//! source facts cross the model boundary. Raw responses and reqwest errors are
//! never copied into diagnostics; diagnostic events do not record message text.

use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use futures_util::StreamExt;
use minicore_host_runtime::{
    error::{DiagnosticCategory, DiagnosticCode, DiagnosticSummary},
    model::{DeliveryState, ModelCallContext, ModelError, ModelErrorKind, ModelUpstreamDetails},
    value::Text,
};
use serde_json::Value;
use tokio::time::Instant as TokioInstant;

#[derive(Clone, Copy, Debug)]
pub(crate) enum TimeoutScope {
    ModelDeadline,
    ProviderRequest(Duration),
    Connect(Duration),
}

impl TimeoutScope {
    pub(crate) fn for_request(
        context_deadline: Instant,
        request_timeout: Option<Duration>,
    ) -> (TokioInstant, Self) {
        let model_deadline = TokioInstant::from_std(context_deadline);
        match request_timeout.and_then(|timeout| {
            TokioInstant::now()
                .checked_add(timeout)
                .map(|deadline| (timeout, deadline))
        }) {
            Some((timeout, transport_deadline)) if transport_deadline < model_deadline => {
                (transport_deadline, Self::ProviderRequest(timeout))
            }
            _ => (model_deadline, Self::ModelDeadline),
        }
    }

    pub(crate) fn describe(self, phase: &str) -> String {
        match self {
            Self::ModelDeadline => format!("{phase} timed out (model deadline)"),
            Self::ProviderRequest(duration) => format!(
                "{phase} timed out after {} (provider request_timeout_ms)",
                format_duration_compact(duration)
            ),
            Self::Connect(duration) => format!(
                "{phase} timed out after {} (connect_timeout_ms)",
                format_duration_compact(duration)
            ),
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
        Self {
            kind: ModelErrorKind::Cancelled,
            message: Some("model stream cancelled".to_owned()),
        }
    }
}

pub(crate) fn format_duration_compact(duration: Duration) -> String {
    let millis = duration.as_millis();
    if millis == 0 {
        "0ms".to_owned()
    } else if millis.is_multiple_of(1000) {
        format!("{}s", millis / 1000)
    } else if millis < 10_000 {
        format!("{millis}ms")
    } else {
        format!("{:.1}s", duration.as_secs_f64())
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

/// Response facts and the credentials bound to this exact attempt. This remains
/// provider-private and is never serialized or exposed by Debug.
#[derive(Clone)]
pub(crate) struct ResponseContext {
    pub(crate) status: u16,
    pub(crate) retry_at: Option<Instant>,
    request_id: Option<String>,
    plain_text_content_type: bool,
    secrets: Arc<[String]>,
}

impl ResponseContext {
    #[cfg(test)]
    pub(crate) fn fixture(status: u16) -> Self {
        Self {
            status,
            retry_at: None,
            request_id: None,
            plain_text_content_type: false,
            secrets: Arc::from([String::from("fixture-key")]),
        }
    }

    pub(crate) fn new(response: &reqwest::Response, secrets: &Arc<[String]>) -> Self {
        Self::from_headers(response.status().as_u16(), response.headers(), secrets)
    }

    pub(crate) fn from_headers(
        status: u16,
        headers: &reqwest::header::HeaderMap,
        secrets: &Arc<[String]>,
    ) -> Self {
        let plain_text_content_type = headers
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("text/plain"));
        let mut context = Self {
            status,
            retry_at: retry_after(headers),
            request_id: None,
            plain_text_content_type,
            secrets: Arc::clone(secrets),
        };
        context.request_id = ["x-request-id", "request-id"]
            .into_iter()
            .find_map(|name| headers.get(name).and_then(|value| value.to_str().ok()))
            .and_then(|value| context.text(value));
        context
    }

    pub(crate) fn text(&self, value: &str) -> Option<String> {
        if value.trim().is_empty() {
            return None;
        }
        // Redact before control escaping so credentials with punctuation are
        // matched exactly, covering both the API key and secret custom headers.
        let mut redacted = value.to_owned();
        for secret in self.secrets.iter().filter(|secret| !secret.is_empty()) {
            if redacted.contains(secret.as_str()) {
                redacted = redacted.replace(secret.as_str(), "[REDACTED]");
            }
        }
        let value = redacted;
        // DiagnosticSummary accepts LF/TAB but no other control characters.
        // Show those characters explicitly without dropping the useful message.
        let mut safe = String::with_capacity(value.len());
        for character in value.chars() {
            if character.is_control() && !matches!(character, '\n' | '\t') {
                safe.extend(character.escape_default());
            } else {
                safe.push(character);
            }
        }
        Some(safe)
    }

    fn field(&self, value: Option<&Value>, name: &str) -> Option<String> {
        value
            .and_then(|value| value.get(name))
            .and_then(Value::as_str)
            .and_then(|value| self.text(value))
    }

    fn upstream_message(&self, value: Option<&Value>) -> Option<String> {
        value
            .and_then(Value::as_str)
            .and_then(|value| self.text(value))
            .or_else(|| self.field(value, "message"))
            .or_else(|| self.field(value, "detail"))
            .or_else(|| self.field(value, "error_description"))
    }

    fn plain_text_message(&self, body: &[u8]) -> Option<String> {
        if !self.plain_text_content_type {
            return None;
        }
        let raw = std::str::from_utf8(body).ok()?.trim();
        if raw.is_empty() || raw.starts_with('{') || raw.starts_with('[') {
            return None;
        }
        let prefix: String = raw.chars().take(128).collect();
        let lower = prefix.to_ascii_lowercase();
        if lower.starts_with("<!doctype")
            || lower.starts_with("<html")
            || lower.contains("<html")
            || lower.contains("<head")
            || lower.contains("<body")
        {
            return None;
        }
        let first_line = raw.lines().find(|line| !line.trim().is_empty())?.trim();
        let bounded: String = first_line.chars().take(256).collect();
        self.text(&bounded)
    }

    fn is_success_or_upgrade(&self) -> bool {
        (200..300).contains(&self.status) || self.status == 101
    }

    pub(crate) fn request_id(&self) -> Option<&str> {
        self.request_id.as_deref()
    }

    pub(crate) fn record_request_id(&mut self, value: Option<&str>) {
        if self.request_id.is_none() {
            self.request_id = value.and_then(|value| self.text(value));
        }
    }

    fn diagnostic(&self, kind: ModelErrorKind, value: Option<&Value>) -> DiagnosticSummary {
        self.diagnostic_with_message(kind, self.upstream_message(value), value)
    }

    fn diagnostic_with_message(
        &self,
        kind: ModelErrorKind,
        message: Option<String>,
        value: Option<&Value>,
    ) -> DiagnosticSummary {
        let mut message = match message {
            Some(message) => format!("provider HTTP {}: {message}", self.status),
            None => format!("provider HTTP {}: {}", self.status, describe_kind(kind)),
        };
        let details = self.details(value);
        for (name, value) in [
            ("provider_type", details.provider_type),
            ("provider_code", details.provider_code),
            ("request_id", details.request_id),
        ] {
            if let Some(value) = value {
                message.push('\n');
                message.push_str(name);
                message.push_str(": ");
                message.push_str(&value);
            }
        }
        diagnostic_message(kind, Some(self.status), Some(message))
    }

    fn details(&self, value: Option<&Value>) -> ModelUpstreamDetails {
        ModelUpstreamDetails {
            http_status: Some(self.status),
            retry_after: self
                .retry_at
                .and_then(|at| at.checked_duration_since(Instant::now())),
            provider_type: self.field(value, "type"),
            provider_code: self.field(value, "code"),
            request_id: self
                .request_id
                .clone()
                .or_else(|| self.field(value, "request_id")),
        }
    }

    fn request_id_only_details(&self) -> Option<ModelUpstreamDetails> {
        self.request_id
            .as_ref()
            .map(|request_id| ModelUpstreamDetails {
                http_status: None,
                retry_after: None,
                provider_type: None,
                provider_code: None,
                request_id: Some(request_id.clone()),
            })
    }

    pub(crate) fn malformed(&self, reason: &str, seen: bool) -> ModelError {
        let delivery = if seen {
            DeliveryState::Started
        } else {
            DeliveryState::NotStarted
        };
        self.malformed_with_delivery(reason, delivery)
    }

    pub(crate) fn malformed_stream(&self, reason: &str, seen: bool) -> ModelError {
        let delivery = if seen {
            DeliveryState::Started
        } else {
            DeliveryState::Unknown
        };
        self.malformed_with_delivery(reason, delivery)
    }

    fn malformed_with_delivery(&self, reason: &str, delivery: DeliveryState) -> ModelError {
        let diagnostic = if self.is_success_or_upgrade() {
            let mut message = format!("malformed provider response ({reason})");
            if let Some(request_id) = &self.request_id {
                message.push_str("\nrequest_id: ");
                message.push_str(request_id);
            }
            diagnostic_message(
                ModelErrorKind::InvalidProviderResponse,
                Some(self.status),
                Some(message),
            )
        } else {
            self.diagnostic_with_message(
                ModelErrorKind::InvalidProviderResponse,
                Some(format!("malformed provider response ({reason})")),
                None,
            )
        };
        ModelError::permanent(
            ModelErrorKind::InvalidProviderResponse,
            delivery,
            diagnostic,
        )
        .with_upstream(self.details(None))
    }

    pub(crate) fn attach(&self, error: ModelError) -> ModelError {
        if error.upstream().is_some() {
            return error;
        }
        let kind = error.kind();
        let existing = error.diagnostic().message().as_str();
        // Never mask local/transport failures after a successful HTTP 200 or
        // WebSocket 101 handshake as an upstream HTTP rejection.
        if self.is_success_or_upgrade()
            && matches!(
                kind,
                ModelErrorKind::Timeout
                    | ModelErrorKind::Cancelled
                    | ModelErrorKind::StreamInterrupted
                    | ModelErrorKind::IncompleteResponse
                    | ModelErrorKind::RequestOutcomeUnknown
            )
        {
            let mut message = existing.to_owned();
            if let Some(request_id) = &self.request_id
                && !message.contains("request_id:")
            {
                message.push_str("\nrequest_id: ");
                message.push_str(request_id);
            }
            let diagnostic = diagnostic_message(kind, None, Some(message));
            let rebuilt = match *error.retry_hint() {
                minicore_host_runtime::model::RetryHint::Never => {
                    ModelError::permanent(kind, error.delivery(), diagnostic)
                }
                minicore_host_runtime::model::RetryHint::Retryable { retry_after } => {
                    ModelError::not_started(kind, retry_after, diagnostic)
                }
            };
            return match self.request_id_only_details() {
                Some(details) => rebuilt.with_upstream(details),
                None => rebuilt,
            };
        }
        let custom = (!existing.starts_with("provider request:")).then(|| existing.to_owned());
        let diagnostic = self.diagnostic_with_message(kind, custom, None);
        let rebuilt = match *error.retry_hint() {
            minicore_host_runtime::model::RetryHint::Never => {
                ModelError::permanent(kind, error.delivery(), diagnostic)
            }
            minicore_host_runtime::model::RetryHint::Retryable { retry_after } => {
                ModelError::not_started(kind, retry_after, diagnostic)
            }
        };
        rebuilt.with_upstream(self.details(None))
    }

    pub(crate) fn incomplete(&self, reason: Option<&str>, seen: bool) -> ModelError {
        let message = reason
            .and_then(|value| self.text(value))
            .map(|reason| format!("response incomplete: {reason}"));
        let diagnostic =
            self.diagnostic_with_message(ModelErrorKind::IncompleteResponse, message, None);
        let error = if seen {
            ModelError::started(ModelErrorKind::IncompleteResponse, diagnostic)
        } else {
            ModelError::unknown(ModelErrorKind::IncompleteResponse, diagnostic)
        };
        error.with_upstream(self.details(None))
    }
}

pub(crate) fn local_with_message(kind: ModelErrorKind, message: impl Into<String>) -> ModelError {
    ModelError::permanent(
        kind,
        DeliveryState::NotStarted,
        diagnostic_message(kind, None, Some(message.into())),
    )
}
pub(crate) fn unknown_with_message(kind: ModelErrorKind, message: impl Into<String>) -> ModelError {
    ModelError::unknown(kind, diagnostic_message(kind, None, Some(message.into())))
}
pub(crate) fn stream_with_message(
    kind: ModelErrorKind,
    seen: bool,
    message: impl Into<String>,
) -> ModelError {
    let diagnostic = diagnostic_message(kind, None, Some(message.into()));
    if seen {
        ModelError::started(kind, diagnostic)
    } else {
        ModelError::unknown(kind, diagnostic)
    }
}
pub(crate) fn retryable_with_message(
    kind: ModelErrorKind,
    delay: Option<Duration>,
    message: impl Into<String>,
) -> ModelError {
    ModelError::not_started(
        kind,
        delay,
        diagnostic_message(kind, None, Some(message.into())),
    )
}

pub(crate) fn connect_unavailable_with_message(message: impl Into<String>) -> ModelError {
    retryable_with_message(ModelErrorKind::TransportUnavailable, None, message)
}

pub(crate) fn classify_io_kind(kind: std::io::ErrorKind) -> Option<&'static str> {
    use std::io::ErrorKind;
    match kind {
        ErrorKind::ConnectionRefused => Some("connection refused"),
        ErrorKind::ConnectionReset => Some("connection reset"),
        ErrorKind::ConnectionAborted => Some("connection aborted"),
        ErrorKind::NotConnected => Some("socket not connected"),
        ErrorKind::BrokenPipe => Some("broken pipe"),
        ErrorKind::TimedOut => Some("timed out"),
        ErrorKind::UnexpectedEof => Some("unexpected EOF"),
        ErrorKind::HostUnreachable => Some("host unreachable"),
        ErrorKind::NetworkUnreachable => Some("network unreachable"),
        _ => None,
    }
}

pub(crate) fn classify_reqwest_cause(error: &reqwest::Error) -> &'static str {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = source {
        if let Some(io) = current.downcast_ref::<std::io::Error>()
            && let Some(label) = classify_io_kind(io.kind())
        {
            return label;
        }
        let display = current.to_string();
        let lower = display.to_ascii_lowercase();
        if lower.contains("tls")
            || lower.contains("certificate")
            || lower.contains("handshake")
            || lower.contains("invalid peer")
        {
            return "TLS handshake failed";
        }
        if lower.contains("dns") || lower.contains("failed to lookup address") {
            return "DNS resolution failed";
        }
        if lower.contains("proxy") || lower.contains("tunnel") {
            return "proxy connection failed";
        }
        source = current.source();
    }
    if error.is_timeout() {
        "timed out"
    } else if error.is_connect() {
        "connection failed"
    } else {
        "connection closed before response completed"
    }
}

pub(crate) fn send(error: reqwest::Error, timeout_scope: TimeoutScope) -> ModelError {
    if error.is_builder() {
        local_with_message(
            ModelErrorKind::InvalidRequest,
            "failed to build HTTP request",
        )
    } else if error.is_connect() {
        let cause = classify_reqwest_cause(&error);
        let message = if cause == "connection failed" {
            "connection failed".to_owned()
        } else if cause.ends_with("failed") {
            cause.to_owned()
        } else {
            format!("connection failed ({cause})")
        };
        connect_unavailable_with_message(message)
    } else if error.is_timeout() {
        unknown_with_message(
            ModelErrorKind::Timeout,
            timeout_scope.describe("model request"),
        )
    } else {
        let cause = classify_reqwest_cause(&error);
        let message = if cause == "connection closed before response completed" {
            cause.to_owned()
        } else {
            format!("model request failed ({cause})")
        };
        unknown_with_message(ModelErrorKind::RequestOutcomeUnknown, message)
    }
}

fn diagnostic_message(
    kind: ModelErrorKind,
    status: Option<u16>,
    message: Option<String>,
) -> DiagnosticSummary {
    let code = match kind {
        ModelErrorKind::InvalidRequest | ModelErrorKind::ContextOverflow => {
            DiagnosticCode::InvalidConfiguration
        }
        ModelErrorKind::Cancelled => DiagnosticCode::RuntimeTerminated,
        ModelErrorKind::Timeout => DiagnosticCode::ModelTimeout,
        ModelErrorKind::InvalidProviderResponse
        | ModelErrorKind::IncompleteResponse
        | ModelErrorKind::StreamInterrupted
        | ModelErrorKind::UnexpectedToolCall => DiagnosticCode::ModelMalformedResponse,
        ModelErrorKind::Internal | ModelErrorKind::Panicked => DiagnosticCode::Internal,
        _ => DiagnosticCode::ModelUnavailable,
    };
    let text = message.unwrap_or_else(|| match status {
        Some(status) => format!("provider HTTP {status}: {}", describe_kind(kind)),
        None => format!("provider request: {}", describe_kind(kind)),
    });
    DiagnosticSummary::new(code, DiagnosticCategory::Model, Text::new(text), false)
        .expect("static diagnostic is valid")
}

fn structured_kind(error: &Value) -> Option<ModelErrorKind> {
    let codes: Vec<_> = ["code", "type"]
        .into_iter()
        .filter_map(|key| error.get(key).and_then(Value::as_str))
        .collect();
    // A hard quota always wins over a generic rate-limit type.
    if codes.iter().any(|code| {
        matches!(
            *code,
            "insufficient_quota"
                | "quota_exceeded"
                | "credit_balance_exhausted"
                | "billing_hard_limit_reached"
                | "billing_hard_limit_exceeded"
                | "billing_limit_reached"
                | "usage_limit_reached"
                | "usage_limit_exceeded"
                | "organization_quota_exceeded"
                | "project_quota_exceeded"
                | "budget_exceeded"
                | "spend_limit_exceeded"
                | "spend_limit_reached"
                | "organization_budget_exceeded"
                | "project_budget_exceeded"
                | "organization_usage_limit_reached"
                | "organization_usage_limit_exceeded"
                | "project_usage_limit_reached"
                | "project_usage_limit_exceeded"
                | "organization_spend_limit_reached"
                | "organization_spend_limit_exceeded"
                | "project_spend_limit_reached"
                | "project_spend_limit_exceeded"
                | "organization_limit_reached"
                | "organization_limit_exceeded"
                | "project_limit_reached"
                | "project_limit_exceeded"
        )
    }) {
        return Some(ModelErrorKind::QuotaExceeded);
    }
    codes.into_iter().find_map(|code| match code {
        "context_length_exceeded" | "context_window_exceeded" | "context_overflow" => {
            Some(ModelErrorKind::ContextOverflow)
        }
        "rate_limit_exceeded" | "rate_limit_error" => Some(ModelErrorKind::RateLimited),
        // Match the specific overload identifier, not the broader
        // service_unavailable_error type: that alone does not prove safe delivery.
        "overloaded_error" | "server_overloaded" | "server_is_overloaded" | "model_overloaded" => {
            Some(ModelErrorKind::ProviderUnavailable)
        }
        "invalid_api_key" | "authentication_error" => Some(ModelErrorKind::AuthRejected),
        "invalid_request_error" | "model_not_found" | "unsupported_transport" => {
            Some(ModelErrorKind::InvalidRequest)
        }
        _ => None,
    })
}

pub(crate) fn provider(value: &Value, seen: bool, context: &ResponseContext) -> ModelError {
    let recognized = structured_kind(value);
    let kind = recognized.unwrap_or(ModelErrorKind::UpstreamUnclassified);
    let diagnostic = context.diagnostic(kind, Some(value));
    let error = if seen {
        ModelError::started(kind, diagnostic)
    } else {
        match recognized {
            Some(ModelErrorKind::RateLimited | ModelErrorKind::ProviderUnavailable) => {
                ModelError::not_started(
                    kind,
                    context
                        .retry_at
                        .and_then(|at| at.checked_duration_since(Instant::now())),
                    diagnostic,
                )
            }
            Some(_) => ModelError::permanent(kind, DeliveryState::NotStarted, diagnostic),
            None => ModelError::unknown(kind, diagnostic),
        }
    };
    error.with_upstream(context.details(Some(value)))
}

pub(crate) fn sse_error_event(
    data: &[u8],
    seen: bool,
    context: &mut ResponseContext,
) -> ModelError {
    let Ok(text) = std::str::from_utf8(data) else {
        return context.malformed_stream("non-UTF-8 SSE error frame", seen);
    };
    let trimmed = text.trim();
    if let Ok(value) = serde_json::from_str::<Value>(trimmed) {
        context.record_request_id(value.get("request_id").and_then(Value::as_str));
        let err_value = value
            .get("error")
            .filter(|inner| !inner.is_null())
            .unwrap_or(&value);
        return provider(err_value, seen, context);
    }
    let payload = if trimmed.is_empty() {
        serde_json::json!({ "type": "error" })
    } else {
        serde_json::json!({ "type": "error", "message": trimmed })
    };
    provider(&payload, seen, context)
}

async fn read_body(
    response: reqwest::Response,
    source: &ResponseContext,
    context: &ModelCallContext,
    deadline: TokioInstant,
) -> Result<Vec<u8>, ModelError> {
    let status = source.status;
    let mut bytes = response.bytes_stream();
    let mut body = Vec::new();
    loop {
        let next = tokio::select! {
            biased;
            _ = context.cancellation.cancelled() => {
                return Err(source.attach(unknown_with_message(
                    ModelErrorKind::Cancelled,
                    format!("cancelled while reading error response body (HTTP {status})"),
                )));
            }
            _ = tokio::time::sleep_until(deadline) => {
                return Err(source.attach(unknown_with_message(
                    ModelErrorKind::Timeout,
                    format!("timed out while reading error response body (HTTP {status})"),
                )));
            }
            next = bytes.next() => next,
        };
        match next {
            Some(Ok(chunk)) => {
                body.extend_from_slice(&chunk);
            }
            Some(Err(error)) if error.is_timeout() => {
                return Err(source.attach(unknown_with_message(
                    ModelErrorKind::Timeout,
                    format!("timed out while reading error response body (HTTP {status})"),
                )));
            }
            Some(Err(error)) => {
                let cause = classify_reqwest_cause(&error);
                return Err(source.attach(unknown_with_message(
                    ModelErrorKind::RequestOutcomeUnknown,
                    format!("connection lost while reading error response body ({cause})"),
                )));
            }
            None => return Ok(body),
        }
    }
}

pub(crate) async fn http(
    response: reqwest::Response,
    context: &ModelCallContext,
    deadline: TokioInstant,
    secrets: &Arc<[String]>,
) -> ModelError {
    let source = ResponseContext::new(&response, secrets);
    match read_body(response, &source, context, deadline).await {
        Ok(body) => http_rejection(source, &body),
        Err(error) => error,
    }
}

/// Handle a `2xx` response with `application/json` (or `*+json`) when an SSE
/// stream was requested: surface a structured upstream JSON error when present,
/// otherwise reject cleanly as a non-streaming response.
pub(crate) async fn http_json_success(
    response: reqwest::Response,
    context: &ModelCallContext,
    deadline: TokioInstant,
    secrets: &Arc<[String]>,
) -> ModelError {
    let mut source = ResponseContext::new(&response, secrets);
    let body = match read_body(response, &source, context, deadline).await {
        Ok(body) => body,
        Err(error) => return error,
    };
    if let Ok(value) = serde_json::from_slice::<Value>(&body) {
        source.record_request_id(value.get("request_id").and_then(Value::as_str));
        if let Some(err_value) = value.get("error").filter(|inner| !inner.is_null()) {
            return provider(err_value, false, &source);
        }
        let is_flat_error = value
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|kind| {
                kind == "error"
                    || kind.ends_with("_error")
                    || kind.ends_with(".error")
                    || kind.ends_with(".failed")
            });
        if is_flat_error {
            return provider(&value, false, &source);
        }
    }
    source.malformed_stream("expected SSE stream, got application/json response", false)
}

pub(crate) fn http_rejection(mut source: ResponseContext, body: &[u8]) -> ModelError {
    let status = source.status;
    let envelope = serde_json::from_slice::<Value>(body).ok();
    source.record_request_id(
        envelope
            .as_ref()
            .and_then(|value| value.get("request_id"))
            .and_then(Value::as_str),
    );
    let value = envelope
        .as_ref()
        .map(|value| value.get("error").unwrap_or(value));
    let recognized = value.and_then(structured_kind);
    let (kind, delivery, retry) = match (status, recognized) {
        (_, Some(ModelErrorKind::QuotaExceeded)) => (
            ModelErrorKind::QuotaExceeded,
            DeliveryState::NotStarted,
            false,
        ),
        (400 | 422, Some(ModelErrorKind::ContextOverflow)) => (
            ModelErrorKind::ContextOverflow,
            DeliveryState::NotStarted,
            false,
        ),
        (401 | 403, _) => (
            ModelErrorKind::AuthRejected,
            DeliveryState::NotStarted,
            false,
        ),
        (503 | 529, Some(ModelErrorKind::ProviderUnavailable)) => (
            ModelErrorKind::ProviderUnavailable,
            DeliveryState::NotStarted,
            true,
        ),
        // A 429 rejects the request before processing whatever its body says.
        (429, _) => (ModelErrorKind::RateLimited, DeliveryState::NotStarted, true),
        (408, _) => (ModelErrorKind::Timeout, DeliveryState::Unknown, false),
        (400..=499, _) => (
            recognized.unwrap_or(ModelErrorKind::InvalidRequest),
            DeliveryState::NotStarted,
            false,
        ),
        _ => (
            recognized.unwrap_or(ModelErrorKind::UpstreamUnclassified),
            DeliveryState::Unknown,
            false,
        ),
    };
    let message = source
        .upstream_message(value)
        .or_else(|| {
            envelope
                .as_ref()
                .and_then(|root| source.upstream_message(Some(root)))
        })
        .or_else(|| {
            envelope
                .is_none()
                .then(|| source.plain_text_message(body))
                .flatten()
        });
    let diagnostic = source.diagnostic_with_message(kind, message, value);
    let error = if retry {
        ModelError::not_started(
            kind,
            source
                .retry_at
                .and_then(|at| at.checked_duration_since(Instant::now())),
            diagnostic,
        )
    } else {
        ModelError::permanent(kind, delivery, diagnostic)
    };
    error.with_upstream(source.details(value))
}

pub(crate) fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<Instant> {
    let now = Instant::now();
    let decimal = |value: &str, divisor: f64| {
        Duration::try_from_secs_f64(value.trim().parse::<f64>().ok()? / divisor).ok()
    };
    let duration = headers
        .get("retry-after-ms")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| decimal(value, 1000.0))
        .or_else(|| {
            let value = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
            decimal(value, 1.0).or_else(|| {
                httpdate::parse_http_date(value)
                    .ok()?
                    .duration_since(SystemTime::now())
                    .ok()
            })
        })?;
    now.checked_add(duration)
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderMap;

    #[test]
    fn official_overload_preserves_started_delivery_and_quota_priority() {
        use minicore_host_runtime::model::RetryHint;
        use serde_json::json;

        let overload = json!({"type":"service_unavailable_error","code":"server_is_overloaded"});
        let context = ResponseContext::fixture(200);
        let started = provider(&overload, true, &context);
        assert_eq!(started.kind(), ModelErrorKind::ProviderUnavailable);
        assert_eq!(started.delivery(), DeliveryState::Started);
        assert_eq!(*started.retry_hint(), RetryHint::Never);

        // Keep the existing code/type compatibility and hard-quota precedence.
        assert_eq!(
            structured_kind(&json!({"type":"server_is_overloaded"})),
            Some(ModelErrorKind::ProviderUnavailable)
        );
        for error in [
            json!({"type":"insufficient_quota","code":"server_is_overloaded"}),
            json!({"type":"server_is_overloaded","code":"insufficient_quota"}),
        ] {
            let error = provider(&error, false, &context);
            assert_eq!(error.kind(), ModelErrorKind::QuotaExceeded);
            assert_eq!(error.delivery(), DeliveryState::NotStarted);
            assert_eq!(*error.retry_hint(), RetryHint::Never);
        }
    }

    #[test]
    fn retry_after_honors_milliseconds_seconds_and_http_dates() {
        for (name, value) in [("retry-after-ms", "2500"), ("retry-after", "2.5")] {
            let mut headers = HeaderMap::new();
            headers.insert(name, value.parse().unwrap());
            let delay = retry_after(&headers)
                .unwrap()
                .checked_duration_since(Instant::now())
                .unwrap();
            assert!(delay > Duration::from_secs(2) && delay <= Duration::from_millis(2500));
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            "retry-after",
            httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(60))
                .parse()
                .unwrap(),
        );
        let delay = retry_after(&headers)
            .unwrap()
            .checked_duration_since(Instant::now())
            .unwrap();
        assert!(delay > Duration::from_secs(58) && delay <= Duration::from_secs(60));
        headers.insert("retry-after", "-1".parse().unwrap());
        assert!(retry_after(&headers).is_none());
        headers.insert("retry-after", "NaN".parse().unwrap());
        assert!(retry_after(&headers).is_none());
    }

    #[test]
    fn attach_after_success_or_ws_upgrade_preserves_local_timeout_without_fake_http_status() {
        for status in [200_u16, 101_u16] {
            let mut ctx = ResponseContext::fixture(status);
            ctx.record_request_id(Some("req-midstream"));
            let local = stream_with_message(
                ModelErrorKind::Timeout,
                true,
                TimeoutScope::ProviderRequest(Duration::from_secs(120)).describe("model stream"),
            );
            let attached = ctx.attach(local);
            assert_eq!(attached.kind(), ModelErrorKind::Timeout);
            assert_eq!(attached.delivery(), DeliveryState::Started);
            let msg = attached.diagnostic().message().as_str();
            assert!(
                !msg.contains("provider HTTP 200") && !msg.contains("provider HTTP 101"),
                "must not mask local timeout with HTTP {status}: {msg}"
            );
            assert!(
                msg.contains("model stream timed out after 120s (provider request_timeout_ms)"),
                "{msg}"
            );
            assert!(msg.contains("request_id: req-midstream"), "{msg}");
            let upstream = attached.upstream().expect("request_id retained");
            assert_eq!(upstream.http_status, None);
            assert_eq!(upstream.request_id.as_deref(), Some("req-midstream"));
        }
    }

    #[test]
    fn http_rejection_passes_through_nonstandard_json_and_plain_text_with_redaction() {
        let string_err = http_rejection(
            ResponseContext::fixture(401),
            br#"{"error":"bad key fixture-key"}"#,
        );
        assert_eq!(
            string_err.diagnostic().message().as_str(),
            "provider HTTP 401: bad key [REDACTED]"
        );

        let detail_err = http_rejection(
            ResponseContext::fixture(422),
            br#"{"detail":"unsupported model parameter"}"#,
        );
        assert_eq!(
            detail_err.diagnostic().message().as_str(),
            "provider HTTP 422: unsupported model parameter"
        );

        let mut plain_ctx = ResponseContext::fixture(502);
        plain_ctx.plain_text_content_type = true;
        let plain_err = http_rejection(
            plain_ctx,
            b"upstream connect error: fixture-key\nsecond line",
        );
        assert_eq!(
            plain_err.diagnostic().message().as_str(),
            "provider HTTP 502: upstream connect error: [REDACTED]"
        );

        let mut html_ctx = ResponseContext::fixture(502);
        html_ctx.plain_text_content_type = true;
        let html_err = http_rejection(
            html_ctx,
            b"<html><head><title>502 Bad Gateway</title></head><body>oops</body></html>",
        );
        assert_eq!(
            html_err.diagnostic().message().as_str(),
            "provider HTTP 502: upstream error"
        );

        let raw_json_err = http_rejection(
            ResponseContext::fixture(429),
            b"{\"error\":{\"message\":\"broken json",
        );
        assert_eq!(
            raw_json_err.diagnostic().message().as_str(),
            "provider HTTP 429: rate limited"
        );
    }
}
