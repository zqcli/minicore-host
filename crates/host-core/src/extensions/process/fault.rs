use super::{protocol::RpcError, transport::Failure};
use minicore_host_protocol::{
    Fault, FaultClass, FaultDetails, FaultDetailsSchema, FaultKind, UpstreamDetails,
};
use minicore_host_runtime::tools::ToolError;
use serde_json::Value;
use std::fmt;

#[derive(Clone)]
pub(super) struct RemoteError {
    pub code: i64,
    pub message: String,
    pub fault_kind: Option<FaultKind>,
    pub error_kind: Option<minicore_host_runtime::model::ModelErrorKind>,
    pub retryable: Option<bool>,
    pub details: Option<UpstreamDetails>,
    pub retry_after_ms: Option<u64>,
    pub delivery_state: Option<String>,
}

impl fmt::Debug for RemoteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteError")
            .field("code", &self.code)
            .field("fault_kind", &self.fault_kind)
            .field("has_delivery_state", &self.delivery_state.is_some())
            .finish_non_exhaustive()
    }
}

impl From<RpcError> for RemoteError {
    fn from(error: RpcError) -> Self {
        let mut data = error.data.unwrap_or_default();
        let mut end = error.message.len().min(2048);
        while !error.message.is_char_boundary(end) {
            end -= 1;
        }
        Self {
            code: error.code,
            message: error.message[..end].replace(
                |c: char| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'),
                " ",
            ),
            retryable: data.get("retryable").and_then(Value::as_bool),
            error_kind: data
                .get_mut("error_kind")
                .and_then(|v| serde_json::from_value(v.take()).ok()),
            fault_kind: data
                .get_mut("fault_kind")
                .filter(|v| v.is_string())
                .and_then(|v| serde_json::from_value(v.take()).ok()),
            details: data
                .get_mut("details")
                .filter(|v| v.is_object())
                .and_then(|v| serde_json::from_value(v.take()).ok()),
            retry_after_ms: data.get("retry_after_ms").and_then(Value::as_u64),
            delivery_state: data
                .get_mut("delivery_state")
                .and_then(|v| serde_json::from_value(v.take()).ok()),
        }
    }
}

// Only a well-formed JSON-RPC error may supply user-facing text. Protocol
// failures, including malformed gate results, always keep their safe summary.
pub(super) fn remote_message(id: &str, remote: &RemoteError) -> String {
    format!("[ext:{id}] {}", remote.message)
}

fn message(id: &str, failure: &Failure) -> String {
    match failure {
        Failure::Remote(error) => remote_message(id, error),
        _ => failure.to_string(),
    }
}

fn model_fault(id: &str, failure: Failure, kind: FaultKind) -> Fault {
    let mut fault = Fault::new(kind, message(id, &failure));
    if let Failure::Remote(remote) = failure {
        if kind.details_schema() == FaultDetailsSchema::Upstream
            && let Some(details) = remote.details
        {
            fault = fault
                .with_details(FaultDetails::Upstream(details))
                .expect("registered upstream schema");
        }
        if kind.allows_retry_after_ms()
            && let Some(ms) = remote.retry_after_ms
        {
            fault = fault
                .with_retry_after_ms(ms)
                .expect("registered retry hint");
        }
    }
    fault
}

pub(super) fn driver_turn_fault(id: &str, failure: Failure) -> Fault {
    if let Failure::Conflict(fault) = failure {
        return fault;
    }
    let kind = match &failure {
        Failure::Remote(remote) => remote.fault_kind,
        _ => None,
    }
    .filter(|kind| kind.is_a(FaultClass::TurnModel))
    .unwrap_or(FaultKind::TurnModelRequestFailed);
    model_fault(id, failure, kind)
}

pub(super) fn compaction_fault(id: &str, failure: Failure) -> Fault {
    if let Failure::Conflict(fault) = failure {
        return fault;
    }
    model_fault(id, failure, FaultKind::SessionCompactionFailed)
}

pub(super) fn command_fault(id: &str, failure: Failure) -> Fault {
    super::transport::fault(format!(
        "{}; command side effects unknown",
        message(id, &failure)
    ))
}

pub(super) fn tool_error(id: &str, failure: Failure) -> ToolError {
    match failure {
        Failure::Timeout => ToolError::TimedOut,
        _ => ToolError::internal(message(id, &failure)),
    }
}

pub(super) fn hook_fault(id: &str, failure: Failure) -> String {
    message(id, &failure)
}
