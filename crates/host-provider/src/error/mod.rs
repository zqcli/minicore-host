//! Coarse HTTP-status error classification and lossless credential-redacted
//! upstream passthrough. Structured metadata travels in `ModelUpstreamDetails`.

use std::{
    io::ErrorKind,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::StreamExt;
use minicore_host_runtime::{
    error::DiagnosticSummary,
    model::{
        DeliveryState, ModelCallContext, ModelError, ModelErrorKind, ModelUpstreamDetails,
        RetryHint,
    },
};
use serde_json::Value;
use tokio::time::Instant as TokioInstant;

mod extract;
mod transport;

#[cfg(test)]
mod tests;

use extract::{
    MAX_ERROR_MESSAGE_CHARS, is_context_overflow_code, is_quota_code, redact_and_bound, summary,
};
pub(crate) use extract::{
    UpstreamError, extract_upstream_error, extract_upstream_error_value, retry_after,
};
use transport::find_io_kind;
pub(crate) use transport::{
    FrameError, TimeoutScope, connect_unavailable_with_message, describe_io_kind, describe_kind,
    local_with_message, retryable_with_message, send, stream_frame_error, stream_with_message,
    unknown_with_message,
};

const MAX_ERROR_BODY_BYTES: usize = 1024 * 1024;

#[derive(Clone)]
pub(crate) struct ResponseContext {
    pub(crate) status: u16,
    pub(crate) retry_at: Option<Instant>,
    request_id: Option<String>,
    secrets: Arc<[String]>,
}

impl ResponseContext {
    #[cfg(test)]
    pub(crate) fn fixture(status: u16) -> Self {
        Self {
            status,
            retry_at: None,
            request_id: None,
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
        let request_id = ["x-request-id", "request-id"]
            .into_iter()
            .find_map(|n| headers.get(n).and_then(|v| v.to_str().ok()))
            .and_then(|v| redact_and_bound(v, secrets, 256));
        Self {
            status,
            retry_at: retry_after(headers),
            request_id,
            secrets: Arc::clone(secrets),
        }
    }
    pub(crate) fn secrets(&self) -> &[String] {
        &self.secrets
    }
    pub(crate) fn text(&self, value: &str) -> Option<String> {
        redact_and_bound(value, &self.secrets, MAX_ERROR_MESSAGE_CHARS)
    }
    pub(crate) fn request_id(&self) -> Option<&str> {
        self.request_id.as_deref()
    }
    pub(crate) fn record_request_id(&mut self, value: Option<&str>) {
        if self.request_id.is_none() {
            self.request_id = value.and_then(|v| redact_and_bound(v, &self.secrets, 256));
        }
    }
    fn is_ok_or_ws(&self) -> bool {
        (200..300).contains(&self.status) || self.status == 101
    }
    fn retry_delay(&self) -> Option<Duration> {
        self.retry_at
            .and_then(|at| at.checked_duration_since(Instant::now()))
    }
    fn http_summary(&self, kind: ModelErrorKind, msg: Option<&str>) -> DiagnosticSummary {
        summary(format!(
            "provider HTTP {}: {}",
            self.status,
            msg.unwrap_or_else(|| describe_kind(kind))
        ))
    }
    fn details(&self, ext: Option<&UpstreamError>) -> ModelUpstreamDetails {
        ModelUpstreamDetails {
            http_status: Some(self.status),
            retry_after: self.retry_delay(),
            provider_type: ext.and_then(|e| e.provider_type.clone()),
            provider_code: ext.and_then(|e| e.provider_code.clone()),
            request_id: self
                .request_id
                .clone()
                .or_else(|| ext.and_then(|e| e.request_id.clone())),
        }
    }
    pub(crate) fn malformed(&self, reason: &str, seen: bool) -> ModelError {
        self.malformed_at(
            reason,
            if seen {
                DeliveryState::Started
            } else {
                DeliveryState::NotStarted
            },
        )
    }
    pub(crate) fn malformed_stream(&self, reason: &str, seen: bool) -> ModelError {
        self.malformed_at(
            reason,
            if seen {
                DeliveryState::Started
            } else {
                DeliveryState::Unknown
            },
        )
    }
    fn malformed_at(&self, reason: &str, delivery: DeliveryState) -> ModelError {
        let text = format!("malformed provider response ({reason})");
        let diag = if self.is_ok_or_ws() {
            summary(text)
        } else {
            self.http_summary(ModelErrorKind::InvalidProviderResponse, Some(&text))
        };
        ModelError::permanent(ModelErrorKind::InvalidProviderResponse, delivery, diag)
            .with_upstream(self.details(None))
    }
    pub(crate) fn attach(&self, error: ModelError) -> ModelError {
        if error.upstream().is_some() {
            return error;
        }
        let kind = error.kind();
        if self.is_ok_or_ws()
            && matches!(
                kind,
                ModelErrorKind::Timeout
                    | ModelErrorKind::Cancelled
                    | ModelErrorKind::StreamInterrupted
                    | ModelErrorKind::IncompleteResponse
                    | ModelErrorKind::RequestOutcomeUnknown
            )
        {
            return match &self.request_id {
                Some(id) => error.with_upstream(ModelUpstreamDetails {
                    request_id: Some(id.clone()),
                    ..ModelUpstreamDetails::default()
                }),
                None => error,
            };
        }
        let msg = error.diagnostic().message().as_str();
        let diag = self.http_summary(kind, (!msg.starts_with("provider request:")).then_some(msg));
        let rebuilt = match *error.retry_hint() {
            RetryHint::Never => ModelError::permanent(kind, error.delivery(), diag),
            RetryHint::Retryable { retry_after } => {
                ModelError::not_started(kind, retry_after, diag)
            }
        };
        rebuilt.with_upstream(self.details(None))
    }
    pub(crate) fn incomplete(&self, reason: Option<&str>, seen: bool) -> ModelError {
        let msg = reason
            .and_then(|v| self.text(v))
            .map(|r| format!("response incomplete: {r}"));
        let diag = self.http_summary(ModelErrorKind::IncompleteResponse, msg.as_deref());
        let err = if seen {
            ModelError::started(ModelErrorKind::IncompleteResponse, diag)
        } else {
            ModelError::unknown(ModelErrorKind::IncompleteResponse, diag)
        };
        err.with_upstream(self.details(None))
    }
}

pub(crate) fn from_extracted_stream(
    ext: &UpstreamError,
    seen: bool,
    ctx: &ResponseContext,
) -> ModelError {
    let recognized = ext.recognized_stream_kind();
    let kind = recognized.unwrap_or(ModelErrorKind::UpstreamUnclassified);
    let diag = ctx.http_summary(kind, ext.message.as_deref());
    let err = if seen || ext.has_response_progress {
        ModelError::started(kind, diag)
    } else {
        match recognized {
            Some(ModelErrorKind::RateLimited | ModelErrorKind::ProviderUnavailable) => {
                ModelError::not_started(kind, ctx.retry_delay(), diag)
            }
            Some(_) => ModelError::permanent(kind, DeliveryState::NotStarted, diag),
            None => ModelError::unknown(kind, diag),
        }
    };
    err.with_upstream(ctx.details(Some(ext)))
}

pub(crate) fn provider(value: &Value, seen: bool, context: &ResponseContext) -> ModelError {
    from_extracted_stream(
        &UpstreamError::from_inner(value, context.secrets()),
        seen,
        context,
    )
}

pub(crate) fn sse_error_event(
    data: &[u8],
    seen: bool,
    context: &mut ResponseContext,
) -> ModelError {
    if std::str::from_utf8(data).is_err() {
        return context.malformed_stream("non-UTF-8 SSE error frame", seen);
    }
    let ext = extract_upstream_error(data, context.secrets());
    context.record_request_id(ext.request_id.as_deref());
    from_extracted_stream(&ext, seen, context)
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
                let take = chunk
                    .len()
                    .min(MAX_ERROR_BODY_BYTES.saturating_sub(body.len()));
                body.extend_from_slice(&chunk[..take]);
                if body.len() >= MAX_ERROR_BODY_BYTES {
                    return Ok(body);
                }
            }
            Some(Err(err))
                if err.is_timeout() || find_io_kind(Some(&err)) == Some(ErrorKind::TimedOut) =>
            {
                return Err(source.attach(unknown_with_message(
                    ModelErrorKind::Timeout,
                    format!("timed out while reading error response body (HTTP {status})"),
                )));
            }
            Some(Err(err)) => {
                let msg = find_io_kind(Some(&err))
                    .and_then(describe_io_kind)
                    .map_or_else(
                        || "connection lost while reading error response body".into(),
                        |d| format!("connection lost while reading error response body ({d})"),
                    );
                return Err(source.attach(unknown_with_message(
                    ModelErrorKind::RequestOutcomeUnknown,
                    msg,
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
    read_body(response, &source, context, deadline)
        .await
        .map_or_else(|err| err, |body| http_rejection(source, &body))
}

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
    let ext = extract_upstream_error(&body, source.secrets());
    source.record_request_id(ext.request_id.as_deref());
    if ext.is_error_envelope {
        from_extracted_stream(&ext, false, &source)
    } else {
        source.malformed_stream("expected SSE stream, got application/json response", false)
    }
}

pub(crate) fn http_rejection(mut source: ResponseContext, body: &[u8]) -> ModelError {
    let ext = extract_upstream_error(body, source.secrets());
    source.record_request_id(ext.request_id.as_deref());
    let (kind, retry) = match source.status {
        401 | 403 => (ModelErrorKind::AuthRejected, false),
        408 => (ModelErrorKind::Timeout, true),
        429 if ext.has_code(is_quota_code) => (ModelErrorKind::QuotaExceeded, false),
        429 => (ModelErrorKind::RateLimited, true),
        400 | 404 | 413 | 422 if ext.has_code(is_context_overflow_code) => {
            (ModelErrorKind::ContextOverflow, false)
        }
        400 | 404 | 413 | 422 => (ModelErrorKind::InvalidRequest, false),
        500 => (ModelErrorKind::Unavailable, true),
        502 | 503 | 504 | 529 => (ModelErrorKind::ProviderUnavailable, true),
        501..=599 => (ModelErrorKind::Unavailable, true),
        400..=499 => (ModelErrorKind::InvalidRequest, false),
        _ => (ModelErrorKind::UpstreamUnclassified, false),
    };
    let diag = source.http_summary(kind, ext.message.as_deref());
    let err = if retry {
        ModelError::not_started(kind, source.retry_delay(), diag)
    } else {
        ModelError::permanent(kind, DeliveryState::NotStarted, diag)
    };
    err.with_upstream(source.details(Some(&ext)))
}
