//! Readable Host values, without owners, credentials or runtime resources.
use minicore_host_protocol::*;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, fmt, net::SocketAddr};

use crate::invalid;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    pub name: String,
    #[serde(default)]
    pub instructions: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<ModelRef>,
    pub models: Vec<OpenAiModelSettings>,
    /// Used solely when loading explicit credentials from host.json.
    #[doc(hidden)]
    #[serde(skip)]
    pub inline_model_keys: InlineModelKeys,
    /// Available selections from the statically compiled tool registry.
    pub tools: Vec<ToolBinding>,
    /// Explicit directory-picker roots. Empty exposes no directories.
    #[serde(default)]
    pub workspace_roots: Vec<String>,
    pub network: NetworkSettings,
    pub logging: LogSettings,
}
impl Default for HostConfig {
    fn default() -> Self {
        Self {
            name: "MiniCore".into(),
            instructions: String::new(),
            default_model: None,
            models: Vec::new(),
            inline_model_keys: InlineModelKeys::default(),
            tools: Vec::new(),
            workspace_roots: Vec::new(),
            network: NetworkSettings::default(),
            logging: LogSettings::default(),
        }
    }
}
/// Private input to resource preparation; not serialized or shown in Debug.
#[derive(Clone, Default, Eq, PartialEq)]
pub struct InlineModelKeys(std::collections::BTreeMap<ModelRef, std::sync::Arc<str>>);
impl fmt::Debug for InlineModelKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InlineModelKeys([REDACTED])")
    }
}
impl InlineModelKeys {
    pub(crate) fn insert(&mut self, model: ModelRef, key: std::sync::Arc<str>) {
        self.0.insert(model, key);
    }
    pub fn get(&self, model: &ModelRef) -> Option<&str> {
        self.0.get(model).map(AsRef::as_ref)
    }
}

impl HostConfig {
    pub fn validate(&self) -> Result<(), Fault> {
        if self.name.trim().is_empty()
            || self.name.contains('\0')
            || self.instructions.contains('\0')
        {
            return Err(invalid("Host name and framework instructions are invalid"));
        }
        let mut models = BTreeSet::new();
        for model in &self.models {
            if !models.insert(&model.model)
                || model.context_window == 0
                || model.supported_reasoning.is_empty()
                || model.request_timeout_ms == Some(0)
                || model.provider_model.trim().is_empty()
            {
                return Err(invalid("model configuration is invalid or duplicated"));
            }
            if model.web_search.is_some() && model.api != OpenAiModelApi::Responses {
                return Err(invalid("web_search requires the Responses API"));
            }
            if model.stream.is_some() && model.api != OpenAiModelApi::Responses {
                return Err(invalid("stream requires the Responses API"));
            }
            if self.inline_model_keys.get(&model.model).is_none() {
                environment_name(&model.api_key_env)?;
            }
        }
        if let Some(default_model) = &self.default_model
            && !models.contains(default_model)
        {
            return Err(invalid(format!(
                "default_model {default_model} is not configured in models"
            )));
        }
        let mut tools = BTreeSet::new();
        for tool in &self.tools {
            tool.validate()
                .map_err(|error| invalid(error.to_string()))?;
            if !tools.insert(&tool.name) {
                return Err(invalid("duplicate configured tool"));
            }
        }
        for root in &self.workspace_roots {
            if !std::path::Path::new(root).is_absolute() || root.contains('\0') {
                return Err(invalid("workspace roots must be absolute directory paths"));
            }
        }
        if let Some(source) = &self.network.access_key_env {
            environment_name(source)?;
        }
        if self.network.listen.is_some() && self.network.access_key_env.is_none() {
            return Err(invalid(
                "network listening requires a configured access key source",
            ));
        }
        if let LogOutput::File { path } = &self.logging.output
            && (!std::path::Path::new(path).is_absolute() || path.contains('\0'))
        {
            return Err(invalid("log file must be an absolute path"));
        }
        Ok(())
    }
    pub fn restart_changes(&self, candidate: &Self) -> Vec<RestartField> {
        let mut changes = Vec::new();
        if self.network.listen != candidate.network.listen {
            changes.push(RestartField::NetworkListen);
        }
        if self.logging != candidate.logging {
            changes.push(RestartField::Logging);
        }
        changes
    }

    /// Resolves the fallback model for an open Session whose saved model is no
    /// longer present in `self.models`:
    /// 1. The owning Agent's `session_defaults.model` (if configured)
    /// 2. `self.default_model` (if configured)
    /// 3. The first configured model in `self.models`
    pub fn resolve_fallback_model(
        &self,
        agent_default: Option<&ModelRef>,
    ) -> Option<&OpenAiModelSettings> {
        if let Some(target) = agent_default
            && let Some(found) = self.models.iter().find(|m| &m.model == target)
        {
            return Some(found);
        }
        if let Some(target) = &self.default_model
            && let Some(found) = self.models.iter().find(|m| &m.model == target)
        {
            return Some(found);
        }
        self.models.first()
    }
}

/// Explicit provider wire protocol. Endpoint paths do not select or negotiate it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpenAiModelApi {
    ChatCompletions,
    Responses,
}

/// Preferred connection for a single upstream Responses model entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResponsesStream {
    Wss,
    Sse,
}

/// Optional access mode for the provider-managed Responses web search tool.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpenAiWebSearch {
    Live,
    Cached,
}

/// Explicit OpenAI-compatible configuration. Capability values are declarations
/// from the user's model configuration, not discovered or guessed capabilities.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenAiModelSettings {
    pub model: ModelRef,
    pub api: OpenAiModelApi,
    pub endpoint: String,
    pub provider_model: String,
    pub api_key_env: String,
    pub context_window: u64,
    pub supported_reasoning: Vec<ReasoningPreference>,
    pub supports_tools: bool,
    pub request_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<ResponsesStream>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_search: Option<OpenAiWebSearch>,
}
impl fmt::Debug for OpenAiModelSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiModelSettings")
            .field("model", &self.model)
            .field("api", &self.api)
            .field("context_window", &self.context_window)
            .field("supported_reasoning", &self.supported_reasoning)
            .field("supports_tools", &self.supports_tools)
            .finish_non_exhaustive()
    }
}
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkSettings {
    /// Listener startup value. Reload does not start, replace, or stop listeners.
    pub listen: Option<SocketAddr>,
    pub access_key_env: Option<String>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogSettings {
    pub level: LogLevel,
    pub output: LogOutput,
}
impl Default for LogSettings {
    fn default() -> Self {
        Self {
            level: LogLevel::Info,
            output: LogOutput::Stderr,
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogLevel {
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LogOutput {
    Stderr,
    File { path: String },
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelDescription {
    pub model: ModelRef,
    pub api: OpenAiModelApi,
    pub context_window: u64,
    pub supported_reasoning: Vec<ReasoningPreference>,
    pub supports_tools: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_search: Option<OpenAiWebSearch>,
}
impl From<&OpenAiModelSettings> for ModelDescription {
    fn from(value: &OpenAiModelSettings) -> Self {
        Self {
            model: value.model.clone(),
            api: value.api,
            context_window: value.context_window,
            supported_reasoning: value.supported_reasoning.clone(),
            supports_tools: value.supports_tools,
            web_search: value.web_search,
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfigSnapshot {
    pub config: HostConfig,
    pub config_revision: ConfigRevision,
}
fn environment_name(name: &str) -> Result<(), Fault> {
    if name.is_empty() || name.contains(['=', '\0']) {
        return Err(invalid("credential environment name is invalid"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_model(name: &str) -> OpenAiModelSettings {
        OpenAiModelSettings {
            model: name.parse().unwrap(),
            api: OpenAiModelApi::Responses,
            endpoint: "https://provider.example/v1/responses".into(),
            provider_model: name.into(),
            api_key_env: "TEST_KEY".into(),
            context_window: 128_000,
            supported_reasoning: vec![ReasoningPreference::Auto, ReasoningPreference::High],
            supports_tools: true,
            request_timeout_ms: None,
            stream: None,
            web_search: None,
        }
    }

    #[test]
    fn default_model_validation_and_three_level_fallback_resolution() {
        let mut cfg = HostConfig {
            models: vec![sample_model("p/first"), sample_model("p/second")],
            default_model: Some("p/missing".parse().unwrap()),
            ..HostConfig::default()
        };
        assert!(cfg.validate().is_err());

        cfg.default_model = Some("p/second".parse().unwrap());
        assert!(cfg.validate().is_ok());

        let first: ModelRef = "p/first".parse().unwrap();
        let gone: ModelRef = "p/gone".parse().unwrap();
        // Level 1: configured Agent default wins.
        assert_eq!(
            cfg.resolve_fallback_model(Some(&first)).unwrap().model,
            first
        );
        // Level 2: Host default_model wins when Agent default is absent/gone.
        assert_eq!(
            cfg.resolve_fallback_model(Some(&gone))
                .unwrap()
                .model
                .as_str(),
            "p/second"
        );
        // Level 3: First configured model when neither Agent nor Host default exists.
        cfg.default_model = None;
        assert_eq!(
            cfg.resolve_fallback_model(Some(&gone))
                .unwrap()
                .model
                .as_str(),
            "p/first"
        );
    }
}
