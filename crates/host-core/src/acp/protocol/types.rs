//! ACP JSON-RPC 2.0 wire types, configuration options, and error mapping.

use minicore_host_protocol::{Fault, FaultKind};
use serde::Deserialize;
use serde_json::Value;
use std::{future::Future, pin::Pin, sync::Arc};

/// Handler invoked when the ACP server sends `session/request_permission`.
pub type PermissionHandler =
    Arc<dyn Fn(Value) -> Pin<Box<dyn Future<Output = Value> + Send>> + Send + Sync + 'static>;

/// Usage counters returned on an ACP `session/prompt` response.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpUsage {
    #[serde(default)]
    pub input_tokens: Option<u64>,
    #[serde(default)]
    pub output_tokens: Option<u64>,
    #[serde(default)]
    pub thought_tokens: Option<u64>,
    #[serde(default)]
    pub cached_read_tokens: Option<u64>,
    #[serde(default)]
    pub cached_write_tokens: Option<u64>,
    #[serde(default)]
    pub total_tokens: Option<u64>,
}

/// Structured result of an ACP `session/prompt` request.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpPromptResult {
    #[serde(default)]
    pub stop_reason: Option<String>,
    #[serde(default)]
    pub usage: Option<AcpUsage>,
}

/// Selectable session configuration option (`model`, `thought_level`, etc.).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpConfigOption {
    pub id: String,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub current_value: Option<String>,
    #[serde(default)]
    pub options: Vec<AcpConfigChoiceEntry>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum AcpConfigChoiceEntry {
    Choice {
        value: String,
    },
    Group {
        #[serde(default)]
        options: Vec<AcpConfigChoice>,
    },
}

#[derive(Clone, Debug, Deserialize)]
pub struct AcpConfigChoice {
    pub value: String,
}

impl AcpConfigOption {
    pub fn values(&self) -> Vec<String> {
        let mut out = Vec::new();
        for entry in &self.options {
            match entry {
                AcpConfigChoiceEntry::Choice { value, .. } => out.push(value.clone()),
                AcpConfigChoiceEntry::Group { options } => {
                    for opt in options {
                        out.push(opt.value.clone());
                    }
                }
            }
        }
        out
    }
}

/// Parsed response of `session/new` or `session/resume`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpSessionOpened {
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub config_options: Vec<AcpConfigOption>,
}

/// Parsed `initialize` result (tolerant of extension fields).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpInitializeResult {
    #[serde(default)]
    pub agent_capabilities: Value,
}

impl AcpInitializeResult {
    pub fn supports_system_prompt_append(&self) -> bool {
        self.agent_capabilities
            .pointer("/_meta/antigravity/systemPrompt/append")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    pub fn supports_http_mcp(&self) -> bool {
        self.agent_capabilities
            .pointer("/mcpCapabilities/http")
            .or_else(|| self.agent_capabilities.pointer("/mcp_capabilities/http"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }
}

#[derive(Debug)]
pub(super) struct RpcErrorPayload {
    pub(super) code: i64,
    pub(super) message: String,
}

/// Structured JSON-RPC error returned by an ACP server, preserving the wire
/// `code` and `message` alongside the mapped [`Fault`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcpRpcError {
    pub method: &'static str,
    pub code: i64,
    pub message: String,
    pub fault: Fault,
}

/// Failure from an ACP request, distinguishing structured JSON-RPC errors from
/// transport/timeout/decode faults.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AcpRequestError {
    Rpc(Box<AcpRpcError>),
    Fault(Fault),
}

impl AcpRequestError {
    pub fn into_fault(self) -> Fault {
        match self {
            Self::Rpc(rpc) => rpc.fault,
            Self::Fault(fault) => fault,
        }
    }
}

impl From<Fault> for AcpRequestError {
    fn from(fault: Fault) -> Self {
        Self::Fault(fault)
    }
}

pub(super) fn map_rpc_error(method: &str, err: &RpcErrorPayload) -> Fault {
    let lower = err.message.to_ascii_lowercase();
    let kind = if err.code == -32000
        || lower.contains("authentication required")
        || lower.contains("no browser is available")
    {
        FaultKind::TurnModelUpstreamAuthenticationFailed
    } else if err.code == -32602 {
        FaultKind::SessionConfigInvalid
    } else if lower.contains("rate limit") || lower.contains("429") || lower.contains("quota") {
        FaultKind::TurnModelUpstreamRateLimited
    } else {
        FaultKind::TurnModelRequestFailed
    };
    let msg = if kind == FaultKind::TurnModelUpstreamAuthenticationFailed {
        format!(
            "Antigravity authentication required during `{method}` ({}): sign in via `agy` or `agy acp --login`",
            err.message
        )
    } else {
        format!("ACP `{method}` failed (code {}): {}", err.code, err.message)
    };
    Fault::new(kind, msg)
}
