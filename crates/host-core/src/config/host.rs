//! Readable Host values, without owners, credentials or runtime resources.
use minicore_host_protocol::*;
pub use minicore_host_protocol::{
    DIRECT_NETWORK, HeaderNameDescription, HeaderValueDescription, HostConfigDescription,
    LogDescription, LogLevel, LogOutput, ModelDescription, NetworkDescription, ProviderApi,
    ProviderDescription, ProviderHeaderDescription, RemoteDescription, ResponsesStream,
    resolve_default_reasoning,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::NonZeroUsize,
    path::Path,
    sync::Arc,
};

use crate::config::{
    DollarValue, HeaderStringSource, HeaderValueSource, HostPrompts, NetworkProfile,
    ProviderHeaderEntry, ProviderSettings, RemoteSettings, invalid, parse_dollar_value,
};

/// Diagnostic logging configuration settings.
pub type LogSettings = LogDescription;

/// Default active delegation limit per root team, excluding the root.
pub const DEFAULT_MAX_ACTIVE_TEAM_MEMBERS: NonZeroUsize = NonZeroUsize::new(12).unwrap();

pub(crate) const fn default_max_active_team_members() -> NonZeroUsize {
    DEFAULT_MAX_ACTIVE_TEAM_MEMBERS
}

pub(crate) const fn default_model_retries() -> u8 {
    1
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    pub name: String,
    /// Resolved Host prompt texts. Native serialization retains this field so
    /// strict durable-record reads never discard an explicit empty `prompts`.
    #[serde(default)]
    pub prompts: HostPrompts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<ModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_network: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub providers: BTreeMap<String, ProviderSettings>,
    pub models: Vec<ModelSettings>,
    /// Extra ordinary model attempts after a transient, unobserved failure.
    #[serde(default = "default_model_retries")]
    pub model_retries: u8,
    /// Used solely when loading explicit inline values from `host.json`.
    #[doc(hidden)]
    #[serde(skip)]
    pub inline_secrets: InlineSecrets,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extensions: BTreeMap<ExtensionId, super::ExtensionDeclaration>,
    /// Available selections from core and extension tools.
    pub tools: Vec<ToolBinding>,
    /// Maximum active delegated members in each root team (not its root).
    #[serde(default = "default_max_active_team_members")]
    pub max_active_team_members: NonZeroUsize,
    /// Explicit directory-picker roots. Empty exposes no directories.
    #[serde(default)]
    pub workspace_roots: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub network: BTreeMap<String, NetworkProfile>,
    #[serde(default, skip_serializing_if = "RemoteSettings::is_default")]
    pub remote: RemoteSettings,
    pub logging: LogSettings,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self {
            name: "MiniCore".into(),
            prompts: HostPrompts::default(),
            default_model: None,
            default_network: None,
            providers: BTreeMap::new(),
            models: Vec::new(),
            model_retries: default_model_retries(),
            inline_secrets: InlineSecrets::default(),
            extensions: BTreeMap::new(),
            tools: Vec::new(),
            max_active_team_members: DEFAULT_MAX_ACTIVE_TEAM_MEMBERS,
            workspace_roots: Vec::new(),
            network: BTreeMap::new(),
            remote: RemoteSettings::default(),
            logging: LogSettings::default(),
        }
    }
}

/// Private input to resource preparation; never serialized or shown in Debug.
#[derive(Clone, Default, Eq, PartialEq)]
pub struct InlineSecrets {
    provider_keys: BTreeMap<String, Arc<str>>,
    network_proxies: BTreeMap<String, Arc<str>>,
    header_literals: Vec<Arc<str>>,
}

impl fmt::Debug for InlineSecrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InlineSecrets([REDACTED])")
    }
}

impl InlineSecrets {
    pub(crate) fn insert_provider_key(&mut self, provider: String, key: Arc<str>) {
        self.provider_keys.insert(provider, key);
    }
    pub fn provider_key(&self, provider: &str) -> Option<&str> {
        self.provider_keys.get(provider).map(AsRef::as_ref)
    }
    pub(crate) fn insert_network_proxy(&mut self, name: String, proxy: Arc<str>) {
        self.network_proxies.insert(name, proxy);
    }
    pub fn network_proxy(&self, name: &str) -> Option<&str> {
        self.network_proxies.get(name).map(AsRef::as_ref)
    }
    pub fn push_header_literal(&mut self, value: impl Into<Arc<str>>) -> usize {
        let index = self.header_literals.len();
        self.header_literals.push(value.into());
        index
    }
    pub fn header_literal(&self, index: usize) -> Option<&str> {
        self.header_literals.get(index).map(AsRef::as_ref)
    }
}

impl HostConfig {
    pub fn validate(&self) -> Result<(), Fault> {
        self.validate_host()?;
        self.validate_extensions()
    }

    pub(super) fn validate_host(&self) -> Result<(), Fault> {
        if self.name.trim().is_empty() || self.name.contains('\0') {
            return Err(invalid("Host name is invalid"));
        }
        self.prompts.validate()?;
        if self.model_retries > 3 {
            return Err(invalid("model_retries must be between 0 and 3"));
        }
        for (name, profile) in &self.network {
            if name == DIRECT_NETWORK {
                return Err(invalid("network profile name \"direct\" is reserved"));
            }
            if name.trim().is_empty()
                || name.chars().any(|ch| ch.is_whitespace() || ch.is_control())
            {
                return Err(invalid(format!("network profile name {name:?} is invalid")));
            }
            profile.validate(name)?;
        }
        if let Some(default_network) = &self.default_network
            && default_network != DIRECT_NETWORK
            && !self.network.contains_key(default_network)
        {
            return Err(invalid(format!(
                "default_network {default_network:?} is not defined in network"
            )));
        }
        for (name, provider) in &self.providers {
            if name.is_empty() || name.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
                return Err(invalid(format!("provider name {name:?} is invalid")));
            }
            provider.validate(name, &self.network, &self.inline_secrets)?;
        }
        let mut models = BTreeSet::new();
        for model in &self.models {
            if !models.insert(&model.model)
                || model.context_window == 0
                || model.supported_reasoning.is_empty()
                || model.provider_model.trim().is_empty()
            {
                return Err(invalid("model configuration is invalid or duplicated"));
            }
            let Some(provider) = self.providers.get(&model.provider) else {
                return Err(invalid(format!(
                    "model {} references unknown provider {:?}",
                    model.model, model.provider
                )));
            };
            if let Some(default_reasoning) = model.default_reasoning
                && !model.supported_reasoning.contains(&default_reasoning)
            {
                return Err(invalid(format!(
                    "model {} default_reasoning is not listed in supported reasoning",
                    model.model
                )));
            }
            if model.stream.is_some() && !provider.api.supports_stream_transport() {
                return Err(invalid(format!(
                    "model {}: stream requires a provider protocol that supports selectable stream transport",
                    model.model
                )));
            }
            if model.web_search.is_some() && !provider.api.supports_web_search() {
                return Err(invalid(format!(
                    "model {}: web_search is not supported by provider {}",
                    model.model, model.provider
                )));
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
            if !Path::new(root).is_absolute() || root.contains('\0') {
                return Err(invalid("workspace roots must be absolute directory paths"));
            }
        }
        self.remote.validate()?;
        if let LogOutput::File { path } = &self.logging.output
            && (!Path::new(path).is_absolute() || path.contains('\0'))
        {
            return Err(invalid("log file must be an absolute path"));
        }
        Ok(())
    }

    pub fn restart_changes(&self, candidate: &Self) -> Vec<RestartField> {
        let mut changes = Vec::new();
        if self.remote.listen != candidate.remote.listen {
            changes.push(RestartField::RemoteListen);
        }
        if self.logging != candidate.logging {
            changes.push(RestartField::Logging);
        }
        changes
    }

    /// Resolves the Host-wide default outbound network name (`default_network` > `"direct"`).
    pub fn effective_default_network(&self) -> &str {
        self.default_network.as_deref().unwrap_or(DIRECT_NETWORK)
    }

    /// Resolves the configured default outbound network name for `provider`:
    /// `provider.network` > `default_network` > `"direct"`.
    pub fn effective_provider_network<'a>(&'a self, provider: &'a ProviderSettings) -> &'a str {
        provider
            .network
            .as_deref()
            .unwrap_or_else(|| self.effective_default_network())
    }

    /// Returns the provider declaration referenced by `model`, if configured.
    pub fn provider_for(&self, model: &ModelSettings) -> Option<&ProviderSettings> {
        self.providers.get(&model.provider)
    }

    /// Resolves the configured default outbound network name for `model` via its provider.
    pub fn effective_network<'a>(&'a self, model: &'a ModelSettings) -> &'a str {
        self.provider_for(model)
            .map(|provider| self.effective_provider_network(provider))
            .unwrap_or_else(|| self.effective_default_network())
    }

    /// Resolves the model override, provider setting or SSE default for selectable transports.
    pub fn effective_model_stream(&self, model: &ModelSettings) -> Option<ResponsesStream> {
        let provider = self.provider_for(model)?;
        provider.api.supports_stream_transport().then_some(
            model
                .stream
                .or(provider.stream)
                .unwrap_or(ResponsesStream::Sse),
        )
    }

    /// Reports whether `model`'s provider protocol supports hosted web search.
    pub fn model_supports_web_search(&self, model: &ModelSettings) -> bool {
        self.provider_for(model)
            .is_some_and(|provider| provider.api.supports_web_search())
    }

    /// Projects a read-only `ModelDescription` for `model`.
    pub fn model_description(&self, model: &ModelSettings) -> ModelDescription {
        ModelDescription {
            model: model.model.clone(),
            provider: model.provider.clone(),
            stream: model.stream,
            context_window: model.context_window,
            supported_reasoning: model.supported_reasoning.clone(),
            default_reasoning: model.default_reasoning,
            supports_tools: model.supports_tools,
            supports_web_search: self.model_supports_web_search(model),
            web_search: model.web_search,
        }
    }

    /// Projects read-only provider summaries in lexical provider-name order,
    /// incorporating per-provider runtime network overrides.
    pub fn provider_descriptions(
        &self,
        provider_overrides: &BTreeMap<String, String>,
    ) -> Vec<ProviderDescription> {
        self.providers
            .iter()
            .map(|(name, provider)| {
                let default_network = self.effective_provider_network(provider).to_owned();
                let active_network = provider_overrides
                    .get(name)
                    .map(String::as_str)
                    .unwrap_or(&default_network)
                    .to_owned();
                ProviderDescription {
                    name: name.clone(),
                    api: provider.api.clone(),
                    stream: provider.stream,
                    request_timeout_ms: provider.request_timeout_ms,
                    default_network,
                    active_network,
                    custom_header_count: provider.headers.len(),
                }
            })
            .collect()
    }

    /// Reconstructs list-form header strings for file fixture adapters.
    #[doc(hidden)]
    pub fn header_declarations(&self, provider: &ProviderSettings) -> Vec<String> {
        provider
            .headers
            .iter()
            .map(|entry| match entry {
                ProviderHeaderEntry::EnvLine { env } => format!("${env}"),
                ProviderHeaderEntry::Pair { name, value } => {
                    let k = match name {
                        HeaderStringSource::Literal(s) => s.clone(),
                        HeaderStringSource::Env(e) => format!("${e}"),
                    };
                    let v = match value {
                        HeaderValueSource::Inline(idx) => self
                            .inline_secrets
                            .header_literal(*idx)
                            .unwrap_or("inline")
                            .to_owned(),
                        HeaderValueSource::Env(e) => format!("${e}"),
                    };
                    format!("{k}: {v}")
                }
            })
            .collect()
    }

    /// Collects every environment variable name referenced by provider keys,
    /// remote access keys, network profiles (`proxy`, `no_proxy`, `ca_cert_file`),
    /// and provider custom headers so child tool processes never inherit them.
    pub fn credential_environment_names(&self) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        for provider in self.providers.values() {
            if !provider.api_key_env.is_empty() {
                names.insert(provider.api_key_env.clone());
            }
            for header in &provider.headers {
                match header {
                    ProviderHeaderEntry::Pair { name, value } => {
                        if let HeaderStringSource::Env(env) = name {
                            names.insert(env.clone());
                        }
                        if let HeaderValueSource::Env(env) = value {
                            names.insert(env.clone());
                        }
                    }
                    ProviderHeaderEntry::EnvLine { env } => {
                        names.insert(env.clone());
                    }
                }
            }
        }
        if let Some(access) = &self.remote.access_key_env {
            names.insert(access.clone());
        }
        for profile in self.network.values() {
            for field in [&profile.proxy, &profile.no_proxy, &profile.ca_cert_file] {
                if let Some(raw) = field
                    && let Ok(DollarValue::Env(env)) = parse_dollar_value(raw.trim())
                {
                    names.insert(env.to_owned());
                }
            }
        }
        names
    }

    /// Resolves the fallback model for an open Session whose saved model is no
    /// longer present in `self.models`:
    /// 1. `self.default_model` (if configured)
    /// 2. The first configured model in `self.models`
    pub fn resolve_fallback_model(&self) -> Option<&ModelSettings> {
        let is_native_compatible = |entry: &&ModelSettings| {
            self.provider_for(entry)
                .is_none_or(|provider| provider.api.compatible_with_source(&AgentSource::Native))
        };
        if let Some(target) = &self.default_model
            && let Some(found) = self
                .models
                .iter()
                .find(|m| &m.model == target && is_native_compatible(m))
        {
            return Some(found);
        }
        self.models
            .iter()
            .find(is_native_compatible)
            .or_else(|| self.models.first())
    }
}

/// Explicit model declaration referencing a provider in `HostConfig.providers`.
/// Capability values are declarations from the user's configuration, not guessed.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelSettings {
    pub model: ModelRef,
    pub provider: String,
    pub provider_model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<ResponsesStream>,
    pub context_window: u64,
    pub supported_reasoning: Vec<ReasoningPreference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_reasoning: Option<ReasoningPreference>,
    pub supports_tools: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_search: Option<WebSearchMode>,
}

impl ModelSettings {
    /// Preferred reasoning level when selecting this model: explicit
    /// `default_reasoning`, otherwise `Auto` if supported, otherwise the first
    /// supported reasoning level.
    pub fn effective_default_reasoning(&self) -> ReasoningPreference {
        resolve_default_reasoning(self.default_reasoning, &self.supported_reasoning)
    }
}

impl fmt::Debug for ModelSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ModelSettings")
            .field("model", &self.model)
            .field("provider", &self.provider)
            .field("stream", &self.stream)
            .field("context_window", &self.context_window)
            .field("supported_reasoning", &self.supported_reasoning)
            .field("default_reasoning", &self.default_reasoning)
            .field("supports_tools", &self.supports_tools)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[path = "host_tests.rs"]
mod tests;
