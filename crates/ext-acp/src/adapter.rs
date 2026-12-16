use futures_util::future::BoxFuture;
use minicore_host_core::extensions::{ExternalAgentCapabilities, ExternalConfigChangeEffect};
use minicore_host_protocol::{ExternalAgentConfig, ExternalAgentId, Fault};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};

/// Complete environment for the child. Never log these values.
pub struct AcpLaunchSpec {
    pub command: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub profile_name: String,
    pub allow_builtin_tools: bool,
}

#[derive(Default)]
pub struct AcpPeerCapabilities {
    pub system_prompt_append: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AcpPermissionDecision {
    /// Only route to the Host MCP bridge; execution still needs Host authorization.
    HostTool,
    BuiltinTool,
    Deny,
    Cancel,
}

/// Display identity only. Never used to authorize execution.
pub struct NormalizedToolCall {
    pub tool_name: String,
    pub arguments: Value,
    pub is_minicore_mcp: bool,
}

/// Peer-specific behavior for a single ACP driver registration.
pub trait AcpAdapter: Send + Sync + 'static {
    fn id(&self) -> &ExternalAgentId;
    fn capabilities(&self) -> ExternalAgentCapabilities;
    fn normalize_config(
        &self,
        raw: Option<&ExternalAgentConfig>,
    ) -> Result<Option<ExternalAgentConfig>, Fault>;
    fn classify_config_change(
        &self,
        old: Option<&ExternalAgentConfig>,
        new: Option<&ExternalAgentConfig>,
    ) -> ExternalConfigChangeEffect;
    fn resolve_launch(&self, config: Option<&ExternalAgentConfig>) -> Result<AcpLaunchSpec, Fault>;
    fn prepare_launch<'a>(
        &'a self,
        config: Option<&'a ExternalAgentConfig>,
    ) -> BoxFuture<'a, Result<AcpLaunchSpec, Fault>> {
        Box::pin(async move { self.resolve_launch(config) })
    }
    fn parse_peer_capabilities(&self, _agent_capabilities: &Value) -> AcpPeerCapabilities {
        AcpPeerCapabilities::default()
    }
    fn session_meta(&self, _system_prompt_append: &str) -> Option<Value> {
        None
    }
    fn mcp_tool_meta(&self) -> Option<Value> {
        None
    }
    /// Command name as advertised by the peer, without a leading slash.
    fn compact_command(&self) -> Option<&str> {
        None
    }
    fn classify_permission(
        &self,
        _request: &Value,
        _registered: &HashSet<String>,
    ) -> AcpPermissionDecision {
        AcpPermissionDecision::Deny
    }
    fn auth_required_message(&self) -> &'static str {
        "ACP authentication required"
    }
    fn auth_prompt_prefix(&self) -> Option<&'static str> {
        None
    }
    fn normalize_tool_call(&self, update: &Value) -> NormalizedToolCall {
        normalize_tool_call(update)
    }
}

pub(crate) fn normalize_tool_call(update: &Value) -> NormalizedToolCall {
    let name = update["name"]
        .as_str()
        .or_else(|| update["title"].as_str())
        .unwrap_or_default();
    let arguments = match update.get("rawInput").or_else(|| update.get("args")) {
        Some(value @ Value::Object(_)) => value.clone(),
        None | Some(Value::Null) => json!({}),
        Some(other) => json!({"input": other}),
    };
    let mut name: String = name
        .chars()
        .take(64)
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-') {
                ch
            } else {
                '_'
            }
        })
        .collect();
    if name.is_empty() {
        name.push_str("acp_tool");
    }
    NormalizedToolCall {
        tool_name: name,
        arguments,
        is_minicore_mcp: false,
    }
}
