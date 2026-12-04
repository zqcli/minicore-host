use std::time::Duration;

use tokio::time::Instant as TokioInstant;
use tokio_util::sync::CancellationToken;

use crate::error::{DiagnosticCategory, DiagnosticCode, DiagnosticSummary};
use crate::time::DeadlineSource;
use crate::value::Text;

use super::super::{DeliveryState, ModelError, ModelErrorKind, ModelPartial, RetryHint};
use super::MAX_MODEL_RETRY_DELAY;

#[derive(Clone, Copy, Debug)]
pub(super) struct RetryPolicySnapshot {
    pub(super) max_attempts: u8,
    pub(super) base_delay: Duration,
}

impl RetryPolicySnapshot {
    pub(super) fn new(max_attempts: u8, base_delay: Duration) -> Self {
        Self {
            max_attempts,
            base_delay,
        }
    }

    pub(super) fn delay_for_retry(
        self,
        retry_index: u8,
        retry_after: Option<Duration>,
    ) -> Option<Duration> {
        let mut exponential = self.base_delay;
        for _ in 0..retry_index {
            exponential = exponential
                .checked_mul(2)
                .unwrap_or(MAX_MODEL_RETRY_DELAY)
                .min(MAX_MODEL_RETRY_DELAY);
        }
        match retry_after {
            Some(value) if value > MAX_MODEL_RETRY_DELAY => None,
            Some(value) => Some(value.max(exponential)),
            None => Some(exponential),
        }
    }

    pub(super) fn evaluate_retry(
        self,
        attempt: u8,
        failure: &AttemptFailure,
        deadline: TokioInstant,
    ) -> Option<Duration> {
        if attempt + 1 >= self.max_attempts
            || matches!(
                failure.error.kind(),
                ModelErrorKind::Cancelled | ModelErrorKind::Panicked
            )
            || failure.deadline_source.is_some()
            || failure.partial.is_some()
            || failure.usage.is_some()
            || failure.error.delivery() == DeliveryState::Started
        {
            return None;
        }
        let retry_after = match failure.error.retry_hint() {
            RetryHint::Retryable { retry_after }
                if matches!(
                    failure.error.kind(),
                    ModelErrorKind::RateLimited
                        | ModelErrorKind::ProviderUnavailable
                        | ModelErrorKind::Timeout
                        | ModelErrorKind::TransportUnavailable
                ) =>
            {
                *retry_after
            }
            RetryHint::Never
                if matches!(
                    failure.error.kind(),
                    ModelErrorKind::Timeout
                        | ModelErrorKind::ProviderUnavailable
                        | ModelErrorKind::UpstreamUnclassified
                ) && failure.error.upstream().is_some_and(|details| {
                    matches!(details.http_status, Some(408 | 500 | 502 | 503 | 504 | 529))
                }) =>
            {
                failure
                    .error
                    .upstream()
                    .and_then(|source| source.retry_after)
            }
            _ => return None,
        };
        let delay = self.delay_for_retry(attempt, retry_after)?;
        if retry_fits(deadline, delay) {
            Some(delay)
        } else {
            None
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelDriverFailure {
    pub(super) error: Box<ModelError>,
    pub(super) deadline_source: Option<DeadlineSource>,
    pub partial: Option<Box<ModelPartial>>,
    pub usage: Option<crate::model::Usage>,
}

impl ModelDriverFailure {
    pub fn error(&self) -> &ModelError {
        &self.error
    }

    pub fn into_error(self) -> ModelError {
        *self.error
    }

    pub const fn deadline_source(&self) -> Option<DeadlineSource> {
        self.deadline_source
    }

    pub(crate) fn ordinary(error: ModelError) -> Self {
        Self {
            error: Box::new(error),
            deadline_source: None,
            partial: None,
            usage: None,
        }
    }

    pub(super) fn deadline(error: ModelError, source: DeadlineSource) -> Self {
        Self {
            error: Box::new(error),
            deadline_source: Some(source),
            partial: None,
            usage: None,
        }
    }
}

pub(super) struct AttemptFailure {
    pub(super) error: Box<ModelError>,
    pub(super) deadline_source: Option<DeadlineSource>,
    partial: Option<Box<ModelPartial>>,
    usage: Option<crate::model::Usage>,
}

impl AttemptFailure {
    pub(super) fn new(error: ModelError) -> Self {
        Self {
            error: Box::new(error),
            deadline_source: None,
            partial: None,
            usage: None,
        }
    }

    pub(super) fn deadline(error: ModelError, source: DeadlineSource) -> Self {
        Self {
            error: Box::new(error),
            deadline_source: Some(source),
            partial: None,
            usage: None,
        }
    }

    pub(super) fn into_driver_failure(self) -> ModelDriverFailure {
        ModelDriverFailure {
            error: self.error,
            deadline_source: self.deadline_source,
            partial: self.partial,
            usage: self.usage,
        }
    }

    pub(super) fn with_observation(
        mut self,
        usage: Option<crate::model::Usage>,
        partial: Option<ModelPartial>,
    ) -> Self {
        self.usage = usage;
        self.partial = partial.map(Box::new);
        self
    }
}

pub(super) fn observed_delivery(observed_event: bool) -> DeliveryState {
    if observed_event {
        DeliveryState::Started
    } else {
        DeliveryState::Unknown
    }
}

pub(super) fn normalize_after_event(error: ModelError, observed_event: bool) -> ModelError {
    if observed_event
        && (error.delivery() != DeliveryState::Started || *error.retry_hint() != RetryHint::Never)
    {
        error.after_observation()
    } else {
        error
    }
}

pub(super) fn generated_error(kind: ModelErrorKind, delivery: DeliveryState) -> ModelError {
    let (code, msg) = match kind {
        ModelErrorKind::Cancelled => (DiagnosticCode::RuntimeTerminated, "model request cancelled"),
        ModelErrorKind::Timeout => (DiagnosticCode::ModelTimeout, "model request timed out"),
        ModelErrorKind::Panicked => (DiagnosticCode::Internal, "model driver panicked"),
        ModelErrorKind::InvalidRequest => (
            DiagnosticCode::InvalidConfiguration,
            "invalid model request",
        ),
        ModelErrorKind::InvalidProviderResponse
        | ModelErrorKind::UnexpectedToolCall
        | ModelErrorKind::IncompleteResponse => (
            DiagnosticCode::ModelMalformedResponse,
            "invalid model provider response",
        ),
        ModelErrorKind::ProviderUnavailable | ModelErrorKind::Unavailable => (
            DiagnosticCode::ModelUnavailable,
            "model provider unavailable",
        ),
        _ => (DiagnosticCode::Internal, "model operation failed"),
    };
    let diagnostic = DiagnosticSummary::new(code, DiagnosticCategory::Model, Text::new(msg), false)
        .expect("valid diagnostic text");
    match delivery {
        DeliveryState::NotStarted => {
            ModelError::permanent(kind, DeliveryState::NotStarted, diagnostic)
        }
        DeliveryState::Started => ModelError::started(kind, diagnostic),
        DeliveryState::Unknown => ModelError::unknown(kind, diagnostic),
    }
}

pub(super) fn retry_fits(deadline: TokioInstant, delay: Duration) -> bool {
    TokioInstant::now()
        .checked_add(delay)
        .is_some_and(|retry_at| retry_at < deadline)
}

pub(super) async fn wait_for_retry(
    cancellation: &CancellationToken,
    deadline: TokioInstant,
    deadline_source: DeadlineSource,
    retry_at: TokioInstant,
    error: ModelError,
) -> Result<(), ModelDriverFailure> {
    let deadline_source = tokio::select! {
        biased;
        _ = cancellation.cancelled() => None,
        _ = tokio::time::sleep_until(deadline) => Some(deadline_source),
        _ = tokio::time::sleep_until(retry_at) => return Ok(()),
    };
    Err(ModelDriverFailure {
        error: Box::new(error),
        deadline_source,
        partial: None,
        usage: None,
    })
}
