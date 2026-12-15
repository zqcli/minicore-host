use crate::{ValidationError, invalid};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt};

use super::{ModelRef, nonblank};

/// Execution backend source for an Agent/Session.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentSource {
    #[default]
    Native,
    Agy,
}
impl AgentSource {
    /// Whether this source executes via MiniCore's native model/tool loop.
    pub const fn is_native(&self) -> bool {
        matches!(self, Self::Native)
    }
    pub const fn is_external(&self) -> bool {
        !self.is_native()
    }
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Agy => "agy",
        }
    }
}
impl fmt::Display for AgentSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Policy governing whether an external agent may invoke its own built-in tools.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuiltinToolsPolicy {
    /// Disable/block external agent built-in tools so MiniCore MCP tools are used exclusively.
    #[default]
    Deny,
    /// Allow external agent built-in tools alongside MiniCore MCP tools.
    Allow,
}
impl BuiltinToolsPolicy {
    pub const fn is_default(&self) -> bool {
        matches!(self, Self::Deny)
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Configuration for a non-native external agent (e.g., `source: "agy"`).
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ExternalAgentConfig {
    /// Optional isolated profile root directory (e.g., `"~/.local/share/agy-profiles/account2"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_dir: Option<String>,
    /// Optional relative app-data directory under `--gemini-dir` (defaults to `"antigravity-cli"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_data_dir: Option<String>,
    /// Optional executable path or binary name (defaults to `"agy"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    /// Extra CLI arguments appended to the external agent launch command.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    /// Extra environment variables (supports `"$ENV_VAR"` references).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Optional ACP authentication method ID (defaults to `"oauth-personal"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_method: Option<String>,
    /// Whether to include the external agent's default customizations (defaults to `false`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_default_customizations: bool,
    /// Whether to deny or allow external agent built-in tools (defaults to `deny`).
    #[serde(default, skip_serializing_if = "BuiltinToolsPolicy::is_default")]
    pub builtin_tools: BuiltinToolsPolicy,
    /// Optional explicit custom agent name overriding the generated minimal bridge agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}
impl ExternalAgentConfig {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if let Some(value) = &self.profile_dir {
            nonblank(value, "external agent profile_dir")?;
        }
        if let Some(value) = &self.app_data_dir {
            nonblank(value, "external agent app_data_dir")?;
            if value.contains(['/', '\\']) || value == "." || value == ".." {
                return Err(invalid(
                    "external agent app_data_dir must be a single relative directory name",
                ));
            }
        }
        if let Some(value) = &self.command {
            nonblank(value, "external agent command")?;
        }
        for arg in &self.args {
            if arg.contains('\0') {
                return Err(invalid("external agent args must not contain NUL"));
            }
        }
        for (key, value) in &self.env {
            nonblank(key, "external agent env key")?;
            if key.contains('=') || value.contains('\0') {
                return Err(invalid(
                    "external agent env entry contains invalid characters",
                ));
            }
        }
        if let Some(value) = &self.auth_method {
            nonblank(value, "external agent auth_method")?;
        }
        if let Some(value) = &self.agent {
            nonblank(value, "external agent name")?;
        }
        Ok(())
    }
}

/// Durable reference to an external agent conversation/session ID for resume.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalSessionRef {
    pub external_agent: AgentSource,
    pub session_id: String,
}

/// Latest context occupancy reported for an external conversation and model.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalContextSnapshot {
    pub model: ModelRef,
    pub external_session_id: String,
    pub used_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_tokens: Option<u64>,
}
