use std::time::{Duration, Instant, SystemTime};

use minicore_host_runtime::{error::DiagnosticSummary, model::ModelErrorKind, value::Text};
use serde_json::{Map, Value};

pub(crate) const MAX_ERROR_MESSAGE_CHARS: usize = 2048;

pub(super) fn summary(text: impl Into<String>) -> DiagnosticSummary {
    DiagnosticSummary::new(Text::new(text.into()), false).expect("sanitized diagnostic is valid")
}

pub(super) fn redact_and_bound(raw: &str, secrets: &[String], max_chars: usize) -> Option<String> {
    if raw.trim().is_empty() {
        return None;
    }
    let mut text = raw.to_owned();
    for secret in secrets.iter().filter(|s| !s.is_empty()) {
        if text.contains(secret.as_str()) {
            text = text.replace(secret.as_str(), "[REDACTED]");
        }
    }
    let mut safe = String::with_capacity(text.len().min(max_chars + 16));
    for (idx, ch) in text.chars().enumerate() {
        if idx >= max_chars {
            safe.push_str("...");
            break;
        }
        if ch.is_control() && !matches!(ch, '\n' | '\t') {
            safe.extend(ch.escape_default());
        } else {
            safe.push(ch);
        }
    }
    Some(safe)
}

#[derive(Default)]
pub(crate) struct UpstreamError {
    pub(crate) message: Option<String>,
    pub(crate) provider_type: Option<String>,
    pub(crate) provider_code: Option<String>,
    pub(crate) request_id: Option<String>,
    pub(super) raw_type: Option<String>,
    pub(super) raw_code: Option<String>,
    pub(crate) is_error_envelope: bool,
    pub(crate) has_response_progress: bool,
}

impl UpstreamError {
    pub(super) fn from_obj(
        obj: &Map<String, Value>,
        secrets: &[String],
        is_error_envelope: bool,
    ) -> Self {
        let raw_msg = ["message", "detail", "error_description"]
            .into_iter()
            .find_map(|k| obj.get(k).and_then(Value::as_str));
        let raw_type = obj.get("type").and_then(Value::as_str).map(str::to_owned);
        let raw_code = obj.get("code").and_then(|v| match v {
            Value::String(s) => Some(s.clone()),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        });
        Self {
            message: raw_msg.and_then(|v| redact_and_bound(v, secrets, MAX_ERROR_MESSAGE_CHARS)),
            provider_type: raw_type
                .as_deref()
                .and_then(|v| redact_and_bound(v, secrets, 256)),
            provider_code: raw_code
                .as_deref()
                .and_then(|v| redact_and_bound(v, secrets, 256)),
            request_id: obj
                .get("request_id")
                .and_then(Value::as_str)
                .and_then(|v| redact_and_bound(v, secrets, 256)),
            raw_type,
            raw_code,
            is_error_envelope,
            has_response_progress: false,
        }
    }

    pub(super) fn from_inner(value: &Value, secrets: &[String]) -> Self {
        match value {
            Value::String(s) => Self {
                message: redact_and_bound(s, secrets, MAX_ERROR_MESSAGE_CHARS),
                is_error_envelope: true,
                ..Self::default()
            },
            Value::Object(obj) => Self::from_obj(obj, secrets, true),
            _ => Self {
                is_error_envelope: true,
                ..Self::default()
            },
        }
    }

    fn has_code(&self, pred: fn(&str) -> bool) -> bool {
        [self.raw_code.as_deref(), self.raw_type.as_deref()]
            .into_iter()
            .flatten()
            .any(pred)
    }

    pub(super) fn permanent_kind(&self) -> Option<ModelErrorKind> {
        if self.has_code(is_quota_code) {
            return Some(ModelErrorKind::QuotaExceeded);
        }
        if self.has_code(is_context_overflow_code) {
            return Some(ModelErrorKind::ContextOverflow);
        }
        if self.has_code(|c| matches!(c, "invalid_api_key" | "authentication_error")) {
            return Some(ModelErrorKind::AuthRejected);
        }
        if self.has_code(|c| {
            matches!(
                c,
                "invalid_request_error" | "model_not_found" | "unsupported_transport"
            )
        }) {
            return Some(ModelErrorKind::InvalidRequest);
        }
        None
    }

    pub(super) fn recognized_stream_kind(&self) -> Option<ModelErrorKind> {
        if let Some(kind) = self.permanent_kind() {
            return Some(kind);
        }
        [self.raw_code.as_deref(), self.raw_type.as_deref()]
            .into_iter()
            .flatten()
            .find_map(|c| match c {
                "rate_limit_exceeded" | "rate_limit_error" => Some(ModelErrorKind::RateLimited),
                "overloaded_error"
                | "server_overloaded"
                | "server_is_overloaded"
                | "model_overloaded" => Some(ModelErrorKind::ProviderUnavailable),
                _ => None,
            })
    }
}

pub(crate) fn extract_upstream_error_value(value: &Value, secrets: &[String]) -> UpstreamError {
    if value.is_string() {
        return UpstreamError::from_inner(value, secrets);
    }
    let Some(root) = value.as_object() else {
        return UpstreamError::default();
    };
    let top_req = root
        .get("request_id")
        .and_then(Value::as_str)
        .and_then(|v| redact_and_bound(v, secrets, 256));
    let resp = root.get("response").and_then(Value::as_object);
    let has_progress = resp.is_some_and(|r| {
        r.get("output")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty())
            || r.get("usage").is_some_and(Value::is_object)
    });
    if let Some(err) = root
        .get("error")
        .filter(|v| !v.is_null())
        .or_else(|| resp.and_then(|r| r.get("error")).filter(|v| !v.is_null()))
    {
        let mut out = UpstreamError::from_inner(err, secrets);
        if out.message.is_none() {
            out.message = UpstreamError::from_obj(root, secrets, true).message;
        }
        out.request_id = out.request_id.or(top_req);
        out.has_response_progress = has_progress;
        return out;
    }
    let mut out = UpstreamError::from_obj(root, secrets, false);
    out.request_id = out.request_id.or(top_req);
    out.has_response_progress = has_progress;
    out.is_error_envelope = match out.raw_type.as_deref() {
        Some("error") => true,
        Some(t) => {
            !t.starts_with("response.")
                && (t.ends_with("_error") || t.ends_with(".error") || t.ends_with(".failed"))
                && (out.message.is_some() || out.raw_code.is_some())
        }
        None => {
            !root.contains_key("choices")
                && !root.contains_key("response")
                && (out.message.is_some() || out.raw_code.is_some())
        }
    };
    out
}

/// Unified parser for `{ "error": { ... } }`, `{ "error": "..." }`,
/// `{ "message", "code" }`, `{ "response": { "error": ... } }`, and plain text.
pub(crate) fn extract_upstream_error(body: &[u8], secrets: &[String]) -> UpstreamError {
    let Ok(trimmed) = std::str::from_utf8(body).map(str::trim) else {
        return UpstreamError::default();
    };
    if trimmed.is_empty() {
        return UpstreamError::default();
    }
    if let Ok(value) = serde_json::from_str::<Value>(trimmed) {
        return extract_upstream_error_value(&value, secrets);
    }
    if trimmed.starts_with(['{', '[']) {
        return UpstreamError::default();
    }
    let head = trimmed
        .chars()
        .take(128)
        .collect::<String>()
        .to_ascii_lowercase();
    if ["<!doctype", "<html", "<head", "<body"]
        .iter()
        .any(|tag| head.contains(tag))
    {
        return UpstreamError::default();
    }
    let line = trimmed
        .lines()
        .find(|l| !l.trim().is_empty())
        .map(str::trim);
    UpstreamError {
        message: line.and_then(|l| redact_and_bound(l, secrets, MAX_ERROR_MESSAGE_CHARS)),
        ..UpstreamError::default()
    }
}

fn is_quota_code(code: &str) -> bool {
    matches!(
        code,
        "insufficient_quota" | "quota_exceeded" | "billing_hard_limit_reached"
    )
}

fn is_context_overflow_code(code: &str) -> bool {
    matches!(
        code,
        "context_length_exceeded"
            | "context_window_exceeded"
            | "context_overflow"
            | "string_above_max_length"
            | "prompt_too_long"
    )
}

fn parse_reset_duration(raw: &str) -> Option<Duration> {
    let s = raw.trim();
    if let Ok(secs) = s.parse::<f64>() {
        return Duration::try_from_secs_f64(secs).ok();
    }
    let (mut rest, mut total, mut matched) = (s, Duration::ZERO, false);
    while !rest.is_empty() {
        let end = rest
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or(0);
        if end == 0 {
            return None;
        }
        let val: f64 = rest[..end].parse().ok()?;
        rest = &rest[end..];
        let (mult, len) = if rest.starts_with("ms") {
            (0.001, 2)
        } else if rest.starts_with('h') {
            (3600.0, 1)
        } else if rest.starts_with('m') {
            (60.0, 1)
        } else if rest.starts_with('s') {
            (1.0, 1)
        } else {
            return None;
        };
        total = total.checked_add(Duration::try_from_secs_f64(val * mult).ok()?)?;
        rest = &rest[len..];
        matched = true;
    }
    matched.then_some(total)
}

pub(crate) fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<Instant> {
    let now = Instant::now();
    let dec =
        |v: &str, div: f64| Duration::try_from_secs_f64(v.trim().parse::<f64>().ok()? / div).ok();
    let dur = headers
        .get("retry-after-ms")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| dec(v, 1000.0))
        .or_else(|| {
            let v = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
            dec(v, 1.0).or_else(|| {
                httpdate::parse_http_date(v)
                    .ok()?
                    .duration_since(SystemTime::now())
                    .ok()
            })
        })
        .or_else(|| {
            ["x-ratelimit-reset-requests", "x-ratelimit-reset-tokens"]
                .into_iter()
                .filter_map(|n| headers.get(n).and_then(|v| v.to_str().ok()))
                .filter_map(parse_reset_duration)
                .max()
        })?;
    now.checked_add(dur)
}
