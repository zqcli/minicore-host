//! Readable Host values, without owners, credentials or runtime resources.
use minicore_host_protocol::*;
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    fmt,
    net::SocketAddr,
    num::NonZeroUsize,
    path::Path,
    sync::Arc,
};

use crate::{HostPrompts, invalid};

/// Built-in reserved outbound network name representing a direct connection
/// using the OS system root certificate store merged with `webpki-roots`.
pub const DIRECT_NETWORK: &str = "direct";

/// Default active delegation limit per root team, excluding the root.
pub const DEFAULT_MAX_ACTIVE_TEAM_MEMBERS: NonZeroUsize = NonZeroUsize::new(12).unwrap();

pub(crate) const fn default_max_active_team_members() -> NonZeroUsize {
    DEFAULT_MAX_ACTIVE_TEAM_MEMBERS
}

pub(crate) const fn default_model_retries() -> u8 {
    1
}

const FORBIDDEN_HEADER_NAMES: &[&str] = &[
    "accept",
    "authorization",
    "connection",
    "content-length",
    "content-type",
    "host",
    "proxy-authorization",
    "sec-websocket-accept",
    "sec-websocket-extensions",
    "sec-websocket-key",
    "sec-websocket-protocol",
    "sec-websocket-version",
    "transfer-encoding",
    "upgrade",
];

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
    /// Available selections from the statically compiled tool registry.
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

/// Parsed `"$ENV_VAR"` or literal value (with `"$$..."` escaping a leading `$`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DollarValue<'a> {
    Literal(Cow<'a, str>),
    Env(&'a str),
}

pub fn is_valid_env_identifier(value: &str) -> bool {
    let mut bytes = value.bytes();
    bytes
        .next()
        .is_some_and(|b| b == b'_' || b.is_ascii_alphabetic())
        && bytes.all(|b| b == b'_' || b.is_ascii_alphanumeric())
}

pub fn parse_dollar_value(raw: &str) -> Result<DollarValue<'_>, Fault> {
    if let Some(escaped) = raw.strip_prefix("$$") {
        return Ok(DollarValue::Literal(Cow::Owned(format!("${escaped}"))));
    }
    if let Some(env) = raw.strip_prefix('$') {
        if is_valid_env_identifier(env) {
            return Ok(DollarValue::Env(env));
        }
        return Err(invalid(format!(
            "invalid environment variable reference {raw:?}"
        )));
    }
    Ok(DollarValue::Literal(Cow::Borrowed(raw)))
}

pub(crate) fn validate_proxy_literal(raw: &str) -> Result<url::Url, Fault> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return Err(invalid(
            "network proxy URL must be nonblank and contain no control characters",
        ));
    }
    let parsed = url::Url::parse(trimmed).map_err(|_| invalid("network proxy URL is invalid"))?;
    if !matches!(parsed.scheme(), "http" | "https" | "socks5" | "socks5h") {
        return Err(invalid(
            "network proxy scheme must be http, https, socks5 or socks5h",
        ));
    }
    if parsed.host_str().is_none_or(str::is_empty)
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !matches!(parsed.path(), "" | "/")
    {
        return Err(invalid(
            "network proxy URL must contain a host without path, query or fragment",
        ));
    }
    if matches!(parsed.scheme(), "socks5" | "socks5h")
        && parsed.username().is_empty()
        && parsed.password().is_some()
    {
        return Err(invalid(
            "SOCKS5 proxy credentials require a non-empty username",
        ));
    }
    Ok(parsed)
}

pub(crate) fn is_valid_http_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

pub(crate) fn validate_literal_header_name(name: &str) -> Result<(), Fault> {
    let trimmed = name.trim();
    if !is_valid_http_header_name(trimmed) {
        return Err(invalid(format!("custom header name {name:?} is invalid")));
    }
    let lower = trimmed.to_ascii_lowercase();
    if FORBIDDEN_HEADER_NAMES.contains(&lower.as_str()) {
        return Err(invalid(format!(
            "custom header {trimmed:?} cannot override a protocol-owned header"
        )));
    }
    Ok(())
}

pub(crate) fn validate_literal_header_value(value: &str) -> Result<(), Fault> {
    let trimmed = value.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| (0x20..=0x7e).contains(&b)) {
        return Err(invalid(
            "custom header value must be nonblank visible ASCII",
        ));
    }
    Ok(())
}

impl HostConfig {
    pub fn validate(&self) -> Result<(), Fault> {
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
            if provider.api.is_external_harness() {
                if !provider.baseurl.trim().is_empty() {
                    return Err(invalid(format!(
                        "provider {name}: external harness provider does not use baseurl"
                    )));
                }
                if !provider.api_key_env.is_empty()
                    || self.inline_secrets.provider_key(name).is_some()
                {
                    return Err(invalid(format!(
                        "provider {name}: external harness provider does not use api_key"
                    )));
                }
                if provider.stream.is_some() {
                    return Err(invalid(format!(
                        "provider {name}: external harness provider does not use stream"
                    )));
                }
                if !provider.headers.is_empty() {
                    return Err(invalid(format!(
                        "provider {name}: external harness provider does not use headers"
                    )));
                }
            } else {
                if provider.endpoint().is_none() {
                    return Err(invalid(format!("provider {name} has an invalid baseurl")));
                }
                if provider.stream.is_some() && !provider.api.supports_stream_transport() {
                    return Err(invalid(format!(
                        "provider {name}: stream requires a provider protocol that supports selectable stream transport"
                    )));
                }
                if provider.request_timeout_ms == Some(0) {
                    return Err(invalid(format!(
                        "provider {name} has an invalid request timeout"
                    )));
                }
                if let Some(network) = &provider.network
                    && network != DIRECT_NETWORK
                    && !self.network.contains_key(network)
                {
                    return Err(invalid(format!(
                        "provider {name} references unknown network profile {network:?}"
                    )));
                }
                for header in &provider.headers {
                    header.validate(&self.inline_secrets)?;
                }
                if self.inline_secrets.provider_key(name).is_none() {
                    environment_name(&provider.api_key_env)?;
                }
            }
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
        if let Some(source) = &self.remote.access_key_env {
            environment_name(source)?;
        }
        if self.remote.listen.is_some() && self.remote.access_key_env.is_none() {
            return Err(invalid(
                "remote listening requires a configured access key source",
            ));
        }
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
                    api: provider.api,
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
                .is_none_or(|provider| provider.api.compatible_with_source(AgentSource::Native))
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

/// Explicit provider wire protocol. Endpoint paths do not select or negotiate it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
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
    ///
    /// - `AgentSource::Native` accepts only native HTTP LLM providers
    ///   (`required_agent_source() == None`) and rejects any harness-specific
    ///   provider (such as `agy` or future external harnesses).
    /// - A specific external harness `AgentSource` accepts only providers
    ///   targeting that same harness source.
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

/// Computes the concrete request endpoint URL for a provider `baseurl` and `api`.
pub fn provider_endpoint(base: &str, api: ProviderApi) -> Option<String> {
    if api.is_external_harness() {
        return None;
    }
    let mut url = url::Url::parse(base).ok()?;
    let allowed = match url.scheme() {
        "https" => true,
        "http" => url.host().is_some_and(|host| match host {
            url::Host::Ipv4(ip) => ip.is_loopback(),
            url::Host::Ipv6(ip) => ip.is_loopback(),
            url::Host::Domain(_) => false,
        }),
        _ => false,
    };
    if !allowed
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let mut segments = url.path_segments_mut().ok()?;
    segments.pop_if_empty();
    match api {
        ProviderApi::ChatCompletions => segments.extend(["chat", "completions"]),
        ProviderApi::Responses => segments.push("responses"),
        ProviderApi::Agy => return None,
    };
    drop(segments);
    Some(url.into())
}

/// Preferred connection for a Responses provider entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResponsesStream {
    Wss,
    Sse,
}

/// Flexible `headers` declaration accepted in `host.json` (`providers`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum HeadersConfig {
    Map(BTreeMap<String, String>),
    List(Vec<String>),
}

/// Sanitized header declaration on `ProviderSettings` (never exposes literal values).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProviderHeaderEntry {
    Pair {
        name: HeaderStringSource,
        value: HeaderValueSource,
    },
    EnvLine {
        env: String,
    },
}

impl ProviderHeaderEntry {
    fn validate(&self, inline: &InlineSecrets) -> Result<(), Fault> {
        match self {
            Self::Pair { name, value } => {
                match name {
                    HeaderStringSource::Literal(lit) => validate_literal_header_name(lit)?,
                    HeaderStringSource::Env(env) => {
                        if !is_valid_env_identifier(env) {
                            return Err(invalid(format!(
                                "custom header key environment name {env:?} is invalid"
                            )));
                        }
                    }
                }
                match value {
                    HeaderValueSource::Inline(index) => {
                        if let Some(lit) = inline.header_literal(*index) {
                            validate_literal_header_value(lit)?;
                        }
                    }
                    HeaderValueSource::Env(env) => {
                        if !is_valid_env_identifier(env) {
                            return Err(invalid(format!(
                                "custom header value environment name {env:?} is invalid"
                            )));
                        }
                    }
                }
            }
            Self::EnvLine { env } => {
                if !is_valid_env_identifier(env) {
                    return Err(invalid(format!(
                        "custom header line environment name {env:?} is invalid"
                    )));
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "source",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum HeaderStringSource {
    Literal(String),
    Env(String),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "source",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum HeaderValueSource {
    Inline(usize),
    Env(String),
}

/// Sanitized provider declaration stored on `HostConfig`. Never exposes literal secrets.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderSettings {
    #[serde(default)]
    pub baseurl: String,
    pub api: ProviderApi,
    #[serde(default)]
    pub api_key_env: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<ResponsesStream>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<ProviderHeaderEntry>,
}
impl ProviderSettings {
    /// Computes the full request endpoint URL for this provider.
    pub fn endpoint(&self) -> Option<String> {
        provider_endpoint(&self.baseurl, self.api)
    }
}
impl fmt::Debug for ProviderSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProviderSettings")
            .field("api", &self.api)
            .field("stream", &self.stream)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("network", &self.network)
            .field("custom_header_count", &self.headers.len())
            .finish_non_exhaustive()
    }
}

/// Read-only provider summary exposed by `provider.list`.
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

/// Explicit model declaration referencing a provider in `HostConfig.providers`.
/// Capability values are declarations from the user's configuration, not guessed.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelSettings {
    pub model: ModelRef,
    pub provider: String,
    pub provider_model: String,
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
            .field("context_window", &self.context_window)
            .field("supported_reasoning", &self.supported_reasoning)
            .field("default_reasoning", &self.default_reasoning)
            .field("supports_tools", &self.supports_tools)
            .finish_non_exhaustive()
    }
}

/// Named outbound transport profile declared under top-level `network`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_proxy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_timeout_ms: Option<u64>,
}

impl NetworkProfile {
    fn validate(&self, name: &str) -> Result<(), Fault> {
        if let Some(description) = &self.description
            && description.chars().any(char::is_control)
        {
            return Err(invalid(format!(
                "network {name}: description must not contain control characters"
            )));
        }
        if self.connect_timeout_ms == Some(0) {
            return Err(invalid(format!(
                "network {name}: connect_timeout_ms must be greater than zero"
            )));
        }
        if let Some(proxy) = &self.proxy {
            match parse_dollar_value(proxy.trim())? {
                DollarValue::Env(_) => {}
                DollarValue::Literal(lit) => {
                    validate_proxy_literal(&lit)
                        .map_err(|err| invalid(format!("network {name}: {err}")))?;
                }
            }
        }
        if let Some(no_proxy) = &self.no_proxy {
            match parse_dollar_value(no_proxy.trim())? {
                DollarValue::Env(_) => {}
                DollarValue::Literal(lit) => {
                    if lit.chars().any(char::is_control) {
                        return Err(invalid(format!(
                            "network {name}: no_proxy must not contain control characters"
                        )));
                    }
                }
            }
        }
        if let Some(ca_file) = &self.ca_cert_file {
            match parse_dollar_value(ca_file.trim())? {
                DollarValue::Env(_) => {}
                DollarValue::Literal(lit) => {
                    if lit.trim().is_empty()
                        || lit.contains('\0')
                        || !Path::new(lit.as_ref()).is_absolute()
                    {
                        return Err(invalid(format!(
                            "network {name}: ca_cert_file must be an absolute file path"
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Read-only outbound network profile summary exposed by `network.list`.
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

/// Inbound remote-access listener settings declared under top-level `remote`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteSettings {
    /// Listener startup value. Reload does not start, replace, or stop listeners.
    #[serde(default)]
    pub listen: Option<SocketAddr>,
    #[serde(default)]
    pub access_key_env: Option<String>,
}
impl RemoteSettings {
    pub fn is_default(&self) -> bool {
        self.listen.is_none() && self.access_key_env.is_none()
    }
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
fn resolve_default_reasoning(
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

    fn sample_provider() -> ProviderSettings {
        ProviderSettings {
            baseurl: "https://provider.example/v1".into(),
            api: ProviderApi::Responses,
            api_key_env: "TEST_KEY".into(),
            stream: None,
            request_timeout_ms: None,
            network: None,
            headers: Vec::new(),
        }
    }

    fn sample_model(name: &str) -> ModelSettings {
        ModelSettings {
            model: name.parse().unwrap(),
            provider: "p".into(),
            provider_model: name.into(),
            context_window: 128_000,
            supported_reasoning: vec![ReasoningPreference::Auto, ReasoningPreference::High],
            default_reasoning: None,
            supports_tools: true,
            web_search: None,
        }
    }

    #[test]
    fn default_model_validation_and_fallback_resolution() {
        let mut cfg = HostConfig {
            providers: BTreeMap::from([("p".into(), sample_provider())]),
            models: vec![sample_model("p/first"), sample_model("p/second")],
            default_model: Some("p/missing".parse().unwrap()),
            ..HostConfig::default()
        };
        assert!(cfg.validate().is_err());

        cfg.default_model = Some("p/second".parse().unwrap());
        assert!(cfg.validate().is_ok());

        assert_eq!(
            cfg.resolve_fallback_model().unwrap().model.as_str(),
            "p/second"
        );
        cfg.default_model = None;
        assert_eq!(
            cfg.resolve_fallback_model().unwrap().model.as_str(),
            "p/first"
        );
        cfg.models.clear();
        assert!(cfg.resolve_fallback_model().is_none());
    }

    #[test]
    fn network_validation_reserves_direct_and_collects_env_names() {
        let mut cfg = HostConfig {
            providers: BTreeMap::from([("p".into(), sample_provider())]),
            models: vec![sample_model("p/first")],
            ..HostConfig::default()
        };
        cfg.network
            .insert("direct".into(), NetworkProfile::default());
        assert!(cfg.validate().is_err());

        cfg.network.clear();
        cfg.network.insert(
            "corp".into(),
            NetworkProfile {
                description: Some("Corporate HTTP proxy".into()),
                proxy: Some("$CORP_PROXY_URL".into()),
                no_proxy: Some("$CORP_NO_PROXY".into()),
                ca_cert_file: Some("$CORP_CA_FILE".into()),
                connect_timeout_ms: Some(5_000),
            },
        );
        cfg.default_network = Some("missing".into());
        assert!(cfg.validate().is_err());

        cfg.default_network = Some("corp".into());
        cfg.models[0].default_reasoning = Some(ReasoningPreference::Medium);
        assert!(
            cfg.validate().is_err(),
            "default_reasoning must belong to supported_reasoning"
        );
        cfg.models[0].default_reasoning = Some(ReasoningPreference::High);
        cfg.providers.insert(
            "p".into(),
            ProviderSettings {
                baseurl: "https://provider.example/v1".into(),
                api: ProviderApi::Responses,
                api_key_env: "TEST_KEY".into(),
                stream: Some(ResponsesStream::Wss),
                request_timeout_ms: Some(90_000),
                network: None,
                headers: vec![
                    ProviderHeaderEntry::Pair {
                        name: HeaderStringSource::Env("DYN_HEADER_KEY".into()),
                        value: HeaderValueSource::Env("DYN_HEADER_VAL".into()),
                    },
                    ProviderHeaderEntry::EnvLine {
                        env: "RAW_HEADER_LINE".into(),
                    },
                ],
            },
        );
        assert!(cfg.validate().is_ok());
        assert_eq!(
            cfg.models[0].effective_default_reasoning(),
            ReasoningPreference::High
        );
        assert_eq!(cfg.effective_network(&cfg.models[0]), "corp");
        let desc = cfg.model_description(&cfg.models[0]);
        assert!(desc.supports_web_search);
        assert_eq!(desc.provider, "p");
        let providers = cfg.provider_descriptions(&BTreeMap::new());
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].default_network, "corp");
        assert_eq!(providers[0].active_network, "corp");
        assert_eq!(providers[0].custom_header_count, 2);
        assert_eq!(providers[0].stream, Some(ResponsesStream::Wss));
        assert_eq!(
            cfg.credential_environment_names(),
            BTreeSet::from([
                "CORP_CA_FILE".into(),
                "CORP_NO_PROXY".into(),
                "CORP_PROXY_URL".into(),
                "DYN_HEADER_KEY".into(),
                "DYN_HEADER_VAL".into(),
                "RAW_HEADER_LINE".into(),
                "TEST_KEY".into(),
            ])
        );
    }
}
