use std::time::{Duration, Instant};

use minicore_host_runtime::model::{ModelErrorKind, RetryHint};
use reqwest::header::HeaderMap;
use serde_json::json;

use super::extract::MAX_ERROR_MESSAGE_CHARS;
use super::*;

#[test]
fn http_status_classification_and_redacted_passthrough() {
    for status in [502_u16, 503, 504, 529] {
        for body in [
            &b""[..],
            &b"{}"[..],
            &b"<html>503 Service Unavailable</html>"[..],
        ] {
            let err = http_rejection(ResponseContext::fixture(status), body);
            assert_eq!(err.kind(), ModelErrorKind::ProviderUnavailable);
            assert!(matches!(err.retry_hint(), RetryHint::Retryable { .. }));
        }
    }
    for status in [425_u16, 500] {
        let err = http_rejection(ResponseContext::fixture(status), b"{}");
        assert_eq!(err.kind(), ModelErrorKind::Unavailable);
        assert!(matches!(err.retry_hint(), RetryHint::Retryable { .. }));
    }
    for status in [501_u16, 505, 599] {
        let err = http_rejection(ResponseContext::fixture(status), b"{}");
        assert_eq!(*err.retry_hint(), RetryHint::Never);
    }
    assert!(matches!(
        http_rejection(ResponseContext::fixture(408), b"").retry_hint(),
        RetryHint::Retryable { .. }
    ));
    assert_eq!(
        http_rejection(
            ResponseContext::fixture(401),
            br#"{"error":"bad fixture-key"}"#
        )
        .diagnostic()
        .message()
        .as_str(),
        "provider HTTP 401: bad [REDACTED]"
    );
    assert_eq!(
        http_rejection(ResponseContext::fixture(429), b"{}").kind(),
        ModelErrorKind::RateLimited
    );
    for code in [
        "insufficient_quota",
        "quota_exceeded",
        "billing_hard_limit_reached",
    ] {
        let b = json!({"error": {"code": code}}).to_string();
        let err = http_rejection(ResponseContext::fixture(429), b.as_bytes());
        assert_eq!(err.kind(), ModelErrorKind::QuotaExceeded);
        assert_eq!(*err.retry_hint(), RetryHint::Never);
    }
    for status in [400_u16, 404, 413, 422] {
        assert_eq!(
            http_rejection(
                ResponseContext::fixture(status),
                br#"{"error":{"code":"context_length_exceeded"}}"#
            )
            .kind(),
            ModelErrorKind::ContextOverflow
        );
        assert_eq!(
            http_rejection(ResponseContext::fixture(status), b"{}").kind(),
            ModelErrorKind::InvalidRequest
        );
    }
}

#[test]
fn retry_headers_truncation_and_clean_summary_without_duplicate_metadata_lines() {
    let mut headers = HeaderMap::new();
    headers.insert("x-ratelimit-reset-requests", "2500ms".parse().unwrap());
    let delay = retry_after(&headers)
        .unwrap()
        .duration_since(Instant::now());
    assert!(delay > Duration::from_secs(2) && delay <= Duration::from_millis(2500));

    let mut ctx = ResponseContext::fixture(400);
    ctx.record_request_id(Some("req-123"));
    let tail = format!("{}fixture-key", "x".repeat(MAX_ERROR_MESSAGE_CHARS - 4));
    let b =
        json!({"error":{"type":"invalid_request_error","code":"bad","message":tail}}).to_string();
    let err = http_rejection(ctx, b.as_bytes());
    let msg = err.diagnostic().message().as_str();
    assert!(!msg.contains("fixture-key") && !msg.contains("request_id:") && msg.ends_with("..."));
    assert_eq!(
        err.upstream().unwrap().request_id.as_deref(),
        Some("req-123")
    );
}
