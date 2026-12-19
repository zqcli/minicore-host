//! Sanitized, secret-free Host configuration and resource description DTOs
//! returned by `host.config.get`, `host.extensions`, `provider.list`, `model.list`, and `network.list`.
//!
//! No raw credentials, literal header values, or `InlineSecrets` can exist here.

use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

use crate::{
    AgentRef, AgentSource, ConfigRevision, ExtensionId, ExternalAgentId, HostIncarnation, ModelRef,
    ReasoningPreference, SessionId, WebSearchMode,
};

crate::validated_dto!(
    ExternalAgentCapabilityDescription,
    ExternalAgentCapabilityDescriptionWire {
        id: ExternalAgentId,
        supports_compaction: bool,
        resume_capability: crate::ExternalResumeCapability,
        structured_history_replay: bool,
        chunked_history_import: bool,
        separate_session_prepare: bool,
    }
);
impl ExternalAgentCapabilityDescription {
    pub fn validate(&self) -> Result<(), crate::ValidationError> {
        if self.chunked_history_import && !self.structured_history_replay {
            return Err(crate::invalid(
                "chunked history import requires structured history replay",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtensionKind {
    Builtin,
    Process,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtensionHealthState {
    Ready,
    Disabled,
    Degraded,
    Stopped,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtensionCommandScope {
    Host,
    Session,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionCommandDescription {
    pub name: String,
    pub description: String,
    pub scope: ExtensionCommandScope,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionPackageDescription {
    pub id: ExtensionId,
    pub kind: ExtensionKind,
    pub enabled: bool,
    pub health: ExtensionHealthState,
    pub tools: Vec<String>,
    pub hook_points: Vec<String>,
    pub commands: Vec<ExtensionCommandDescription>,
    pub model_provider: bool,
    pub external_agent: Option<ExternalAgentCapabilityDescription>,
}

/// Extension packages from one published Host configuration.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostExtensionsSnapshot {
    pub host_incarnation: HostIncarnation,
    pub config_revision: ConfigRevision,
    pub packages: Vec<ExtensionPackageDescription>,
}

/// Built-in reserved outbound network name representing a direct connection
/// using the OS system root certificate store merged with `webpki-roots`.
pub const DIRECT_NETWORK: &str = "direct";

/// Explicit provider wire protocol. Endpoint paths do not select or negotiate it.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum ProviderApi {
    ChatCompletions,
    Responses,
    Extension(ExtensionId),
    External(ExternalAgentId),
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum TaggedApi<T> {
    Extension { extension_id: T },
}

impl Serialize for ProviderApi {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::ChatCompletions => s.serialize_str("chat_completions"),
            Self::Responses => s.serialize_str("responses"),
            Self::External(id) => s.serialize_str(id.as_str()),
            Self::Extension(extension_id) => TaggedApi::Extension { extension_id }.serialize(s),
        }
    }
}
impl<'de> Deserialize<'de> for ProviderApi {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Name(String),
            Tagged(TaggedApi<ExtensionId>),
        }
        let name = match Wire::deserialize(d)? {
            Wire::Name(name) => name,
            Wire::Tagged(TaggedApi::Extension { extension_id }) => {
                return Ok(Self::Extension(extension_id));
            }
        };
        match name.as_str() {
            "chat_completions" => Ok(Self::ChatCompletions),
            "responses" => Ok(Self::Responses),
            id => id
                .parse()
                .map(Self::External)
                .map_err(serde::de::Error::custom),
        }
    }
}
impl ProviderApi {
    pub fn required_agent_source(&self) -> Option<AgentSource> {
        match self {
            Self::External(id) => Some(AgentSource::External(id.clone())),
            _ => None,
        }
    }
    pub fn compatible_with_source(&self, source: &AgentSource) -> bool {
        match (self, source) {
            (Self::External(id), AgentSource::External(other)) => id == other,
            (Self::ChatCompletions | Self::Responses | Self::Extension(_), AgentSource::Native) => {
                true
            }
            _ => false,
        }
    }
    pub const fn is_external_agent(&self) -> bool {
        matches!(self, Self::External(_))
    }
    pub const fn uses_http(&self) -> bool {
        matches!(self, Self::ChatCompletions | Self::Responses)
    }
    /// Whether this wire protocol supports provider-hosted web search.
    pub const fn supports_web_search(&self) -> bool {
        matches!(self, Self::Responses)
    }

    /// Whether this wire protocol supports selectable stream transport (`wss` / `sse`).
    pub const fn supports_stream_transport(&self) -> bool {
        matches!(self, Self::Responses)
    }
}

/// Connection transport configured for a Responses provider or model.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResponsesStream {
    Wss,
    Sse,
}

/// Read-only provider summary exposed by `provider.list` and `host.config.get`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderDescription {
    pub name: String,
    pub api: ProviderApi,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<ResponsesStream>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_network: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_network: Option<String>,
    pub custom_header_count: usize,
}

/// Resolves preferred default reasoning from an explicit default and supported list.
pub fn resolve_default_reasoning(
    default_reasoning: Option<ReasoningPreference>,
    supported: &[ReasoningPreference],
) -> ReasoningPreference {
    default_reasoning.unwrap_or_else(|| {
        if supported.contains(&ReasoningPreference::Auto) {
            ReasoningPreference::Auto
        } else {
            supported
                .first()
                .copied()
                .unwrap_or(ReasoningPreference::Auto)
        }
    })
}

/// Read-only model summary exposed by `model.list` and `host.config.get`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelDescription {
    pub model: ModelRef,
    pub provider: String,
    /// Explicit model override, omitted when inheriting the provider transport.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<ResponsesStream>,
    pub context_window: u64,
    pub supported_reasoning: Vec<ReasoningPreference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_reasoning: Option<ReasoningPreference>,
    pub supports_tools: bool,
    pub supports_web_search: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_search: Option<WebSearchMode>,
}

impl ModelDescription {
    /// Preferred reasoning level when selecting this model: explicit
    /// `default_reasoning`, otherwise `Auto` if supported, otherwise the first
    /// supported reasoning level.
    pub fn effective_default_reasoning(&self) -> ReasoningPreference {
        resolve_default_reasoning(self.default_reasoning, &self.supported_reasoning)
    }
}

/// Read-only outbound network profile summary exposed by `network.list` and `host.config.get`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkDescription {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub is_default: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_proxy: Option<String>,
    pub has_ca_cert: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_timeout_ms: Option<u64>,
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogLevel {
    Error,
    Warn,
    #[default]
    Info,
    Debug,
    Trace,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LogOutput {
    #[default]
    Stderr,
    File {
        path: String,
    },
}

/// Read-only diagnostic logging configuration summary.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogDescription {
    pub level: LogLevel,
    pub output: LogOutput,
}

/// Read-only inbound remote listener summary (environment variable name only, never key bytes).
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteDescription {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen: Option<SocketAddr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_env: Option<String>,
}

impl RemoteDescription {
    pub const fn is_empty(&self) -> bool {
        self.listen.is_none() && self.access_key_env.is_none()
    }
}

/// Sanitized, secret-free Host configuration view returned by `host.config.get`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfigDescription {
    pub config_revision: ConfigRevision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<ModelRef>,
    pub selected_network: String,
    pub providers: Vec<ProviderDescription>,
    pub models: Vec<ModelDescription>,
    pub networks: Vec<NetworkDescription>,
    pub workspace_roots: Vec<String>,
    pub logging: LogDescription,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<RemoteDescription>,
}

/// Omit the target to list every tool available on this Host. A target reads
/// that owner's committed selection; it does not select a server-side Session.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolListRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<ToolListTarget>,
}

/// Existing complete owner references. Agent and Session references have
/// disjoint required fields and reject unknown fields, so mixed targets fail
/// rather than dropping a Host or Session qualifier.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum ToolListTarget {
    Agent(AgentRef),
    Session { session_id: SessionId },
}

/// Select a runtime outbound network override for one provider (affecting all
/// models under that provider) or all configured providers (`provider: None`),
/// or clear overrides (`network: None`) to restore configured defaults.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkSelectRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default)]
    pub network: Option<String>,
}

/// Effective runtime network state after `network.select`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkSelectResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_network: Option<String>,
    pub default_network: String,
    pub effective_network: String,
}
