//! Sanitized, secret-free Host configuration and resource description DTOs
//! returned by `host.config.get`, `provider.list`, `model.list`, and `network.list`.
//!
//! No raw credentials, literal header values, or `InlineSecrets` can exist here.

use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

use crate::{AgentSource, ConfigRevision, ModelRef, ReasoningPreference, WebSearchMode};

/// Built-in reserved outbound network name representing a direct connection
/// using the OS system root certificate store merged with `webpki-roots`.
pub const DIRECT_NETWORK: &str = "direct";

/// Explicit provider wire protocol. Endpoint paths do not select or negotiate it.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderApi {
    ChatCompletions,
    Responses,
    /// Local Antigravity CLI ACP harness (`agy acp`).
    Agy,
}

impl ProviderApi {
    /// External harness `AgentSource` required by this provider protocol, or
    /// `None` for standard native HTTP LLM APIs.
    pub const fn required_agent_source(self) -> Option<AgentSource> {
        match self {
            Self::ChatCompletions | Self::Responses => None,
            Self::Agy => Some(AgentSource::Agy),
        }
    }

    /// Whether an agent with `source` may select and execute models backed by
    /// this provider protocol.
    pub const fn compatible_with_source(self, source: AgentSource) -> bool {
        matches!(
            (self.required_agent_source(), source),
            (None, AgentSource::Native) | (Some(AgentSource::Agy), AgentSource::Agy)
        )
    }

    /// Whether this wire protocol represents a local external agent harness rather than an HTTP LLM API.
    pub const fn is_external_harness(self) -> bool {
        self.required_agent_source().is_some()
    }

    /// Whether this wire protocol supports provider-hosted web search.
    pub const fn supports_web_search(self) -> bool {
        matches!(self, Self::Responses)
    }

    /// Whether this wire protocol supports selectable stream transport (`wss` / `sse`).
    pub const fn supports_stream_transport(self) -> bool {
        matches!(self, Self::Responses)
    }
}

/// Preferred connection transport for a Responses provider entry.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResponsesStream {
    Wss,
    Sse,
}

/// Sanitized custom HTTP header name provenance (never exposes secret values).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "source",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum HeaderNameDescription {
    Literal(String),
    Env(String),
}

/// Sanitized custom HTTP header value provenance (never exposes secret bytes).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case", deny_unknown_fields)]
pub enum HeaderValueDescription {
    Inline,
    Env { env: String },
}

/// Sanitized custom HTTP header view (names and environment-variable references only).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProviderHeaderDescription {
    Pair {
        name: HeaderNameDescription,
        value: HeaderValueDescription,
    },
    EnvLine {
        env: String,
    },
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
    pub default_network: String,
    pub active_network: String,
    #[serde(default)]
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
    pub context_window: u64,
    pub supported_reasoning: Vec<ReasoningPreference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_reasoning: Option<ReasoningPreference>,
    pub supports_tools: bool,
    #[serde(default)]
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_model: Option<ModelRef>,
    pub selected_network: String,
    #[serde(default)]
    pub providers: Vec<ProviderDescription>,
    #[serde(default)]
    pub models: Vec<ModelDescription>,
    #[serde(default)]
    pub networks: Vec<NetworkDescription>,
    #[serde(default)]
    pub workspace_roots: Vec<String>,
    pub logging: LogDescription,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<RemoteDescription>,
}
