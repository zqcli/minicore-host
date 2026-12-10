//! Maps runtime ModelError failures onto Host Faults with upstream/retry metadata.
use super::*;
use minicore_host_runtime::model::{ModelError, ModelErrorKind as K, RetryHint};

pub(in crate::session) fn runtime_model_fault(error: &ModelError) -> Fault {
    let upstream = error.upstream().is_some_and(|s| {
        s.http_status.is_some_and(|c| c >= 400)
            || s.provider_type.is_some()
            || s.provider_code.is_some()
    });
    let kind = match error.kind() {
        K::RateLimited => FaultKind::TurnModelUpstreamRateLimited,
        K::ProviderUnavailable => FaultKind::TurnModelUpstreamOverloaded,
        K::QuotaExceeded => FaultKind::TurnModelUpstreamQuotaExhausted,
        K::AuthRejected => FaultKind::TurnModelUpstreamAuthenticationFailed,
        K::Internal | K::Panicked => {
            return err(
                FaultKind::TurnInternalUnexpected,
                error.diagnostic().message().as_str(),
            );
        }
        K::InvalidRequest if error.upstream().is_none() => {
            return err(
                FaultKind::TurnModelRequestFailed,
                error.diagnostic().message().as_str(),
            );
        }
        K::Unavailable | K::AuthMissing | K::TransportUnavailable | K::Cancelled => {
            FaultKind::TurnModelRequestFailed
        }
        K::Timeout | K::RequestOutcomeUnknown => {
            if upstream {
                FaultKind::TurnModelUpstreamUnclassified
            } else {
                FaultKind::TurnModelRequestFailed
            }
        }
        K::IncompleteResponse | K::StreamInterrupted => FaultKind::TurnModelStreamInterrupted,
        _ => FaultKind::TurnModelUpstreamUnclassified,
    };
    let mut fault = model_fault_with_kind(kind, error);
    if kind.allows_retry_after_ms()
        && let RetryHint::Retryable {
            retry_after: Some(d),
        } = error.retry_hint()
        && let Ok(ms) = u64::try_from(d.as_millis())
    {
        fault = fault
            .with_retry_after_ms(ms)
            .expect("registered model fault");
    }
    fault
}

pub(in crate::session) fn model_fault_with_kind(kind: FaultKind, error: &ModelError) -> Fault {
    let fault = err(kind, error.diagnostic().message().as_str());
    match error.upstream() {
        Some(s) => fault
            .with_details(FaultDetails::Upstream(UpstreamDetails {
                http_status: s.http_status,
                provider_type: s.provider_type.clone(),
                provider_code: s.provider_code.clone(),
                request_id: s.request_id.clone(),
            }))
            .expect("upstream details"),
        None => fault,
    }
}
