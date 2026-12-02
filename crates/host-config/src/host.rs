//! Readable Host values, without owners, credentials or runtime resources.
use minicore_host_protocol::*;
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    fmt,
    net::SocketAddr,
    path::Path,
    sync::Arc,
};

use crate::invalid;

/// Built-in reserved outbound network name representing a direct connection
/// using the OS system root certificate store merged with `webpki-roots`.
pub const DIRECT_NETWORK: &str = "direct";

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
    #[serde(default)]
    pub instructions: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<ModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_network: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub providers: BTreeMap<String, ProviderSettings>,
    pub models: Vec<OpenAiModelSettings>,
    /// Used solely when loading explicit inline values from `host.json`.
    #[doc(hidden)]
    #[serde(skip)]
    pub inline_model_keys: InlineModelKeys,
    /// Available selections from the statically compiled tool registry.
    pub tools: Vec<ToolBinding>,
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
            instructions: String::new(),
            default_model: None,
            default_network: None,
            providers: BTreeMap::new(),
            models: Vec::new(),
            inline_model_keys: InlineModelKeys::default(),
            tools: Vec::new(),
            workspace_roots: Vec::new(),
            network: BTreeMap::new(),
            remote: RemoteSettings::default(),
            logging: LogSettings::default(),
        }
    }
}

/// Private input to resource preparation; never serialized or shown in Debug.
#[derive(Clone, Default, Eq, PartialEq)]
pub struct InlineModelKeys {
    model_keys: BTreeMap<ModelRef, Arc<str>>,
    outbound_proxies: BTreeMap<String, Arc<str>>,
    header_literals: Vec<Arc<str>>,
}
impl fmt::Debug for InlineModelKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InlineModelKeys([REDACTED])")
    }
}
impl InlineModelKeys {
    pub(crate) fn insert(&mut self, model: ModelRef, key: Arc<str>) {
        self.model_keys.insert(model, key);
    }
    pub fn get(&self, model: &ModelRef) -> Option<&str> {
        self.model_keys.get(model).map(AsRef::as_ref)
    }
    pub(crate) fn insert_outbound_proxy(&mut self, name: String, proxy: Arc<str>) {
        self.outbound_proxies.insert(name, proxy);
    }
    pub fn outbound_proxy(&self, name: &str) -> Option<&str> {
        self.outbound_proxies.get(name).map(AsRef::as_ref)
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
            "outbound proxy URL must be nonblank and contain no control characters",
        ));
    }
    let parsed = url::Url::parse(trimmed).map_err(|_| invalid("outbound proxy URL is invalid"))?;
    if !matches!(parsed.scheme(), "http" | "https" | "socks5" | "socks5h") {
        return Err(invalid(
            "outbound proxy scheme must be http, https, socks5 or socks5h",
        ));
    }
    if parsed.host_str().is_none_or(str::is_empty)
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !matches!(parsed.path(), "" | "/")
    {
        return Err(invalid(
            "outbound proxy URL must contain a host without path, query or fragment",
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
        if self.name.trim().is_empty()
            || self.name.contains('\0')
            || self.instructions.contains('\0')
        {
            return Err(invalid("Host name and framework instructions are invalid"));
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
            if provider.stream.is_some() && provider.api != OpenAiModelApi::Responses {
                return Err(invalid(format!(
                    "provider {name}: stream requires the Responses API"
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
                header.validate(&self.inline_model_keys)?;
            }
            if !provider.api_key_env.is_empty() {
                environment_name(&provider.api_key_env)?;
            }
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
            if let Some(provider) = &model.provider
                && !self.providers.is_empty()
                && !self.providers.contains_key(provider)
            {
                return Err(invalid(format!(
                    "model {} references unknown provider {provider:?}",
                    model.model
                )));
            }
            if let Some(default_reasoning) = model.default_reasoning
                && !model.supported_reasoning.contains(&default_reasoning)
            {
                return Err(invalid(format!(
                    "model {} default_reasoning is not listed in supported reasoning",
                    model.model
                )));
            }
            if model.web_search.is_some() && model.api != OpenAiModelApi::Responses {
                return Err(invalid("web_search requires the Responses API"));
            }
            if model.stream.is_some() && model.api != OpenAiModelApi::Responses {
                return Err(invalid("stream requires the Responses API"));
            }
            if let Some(network) = &model.network
                && network != DIRECT_NETWORK
                && !self.network.contains_key(network)
            {
                return Err(invalid(format!(
                    "model {} references unknown network profile {network:?}",
                    model.model
                )));
            }
            for header in &model.headers {
                header.validate(&self.inline_model_keys)?;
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
            changes.push(RestartField::NetworkListen);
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

    /// Resolves the configured default outbound network name for `model`:
    /// `model.network` (inherited from its provider) > `provider.network` > `default_network` > `"direct"`.
    pub fn effective_network<'a>(&'a self, model: &'a OpenAiModelSettings) -> &'a str {
        model
            .network
            .as_deref()
            .or_else(|| {
                model
                    .provider
                    .as_deref()
                    .and_then(|name| self.providers.get(name))
                    .and_then(|provider| provider.network.as_deref())
            })
            .unwrap_or_else(|| self.effective_default_network())
    }

    /// Projects read-only provider summaries in lexical provider-name order,
    /// incorporating any runtime network overrides.
    pub fn provider_descriptions(
        &self,
        global_override: Option<&str>,
        provider_overrides: &BTreeMap<String, String>,
    ) -> Vec<ProviderDescription> {
        self.providers
            .iter()
            .map(|(name, provider)| {
                let default_network = self.effective_provider_network(provider).to_owned();
                let active_network = provider_overrides
                    .get(name)
                    .map(String::as_str)
                    .or(global_override)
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
    pub fn header_declarations(&self, model: &OpenAiModelSettings) -> Vec<String> {
        model
            .headers
            .iter()
            .map(|entry| match entry {
                ModelHeaderEntry::EnvLine { env } => format!("${env}"),
                ModelHeaderEntry::Pair { name, value } => {
                    let k = match name {
                        HeaderStringSource::Literal(s) => s.clone(),
                        HeaderStringSource::Env(e) => format!("${e}"),
                    };
                    let v = match value {
                        HeaderValueSource::Inline(idx) => self
                            .inline_model_keys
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

    /// Collects every environment variable name referenced by provider/model keys,
    /// remote access keys, network profiles (`proxy`, `no_proxy`, `ca_cert_file`),
    /// and provider custom headers so child tool processes never inherit them.
    pub fn credential_environment_names(&self) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        let collect_headers = |headers: &[ModelHeaderEntry], out: &mut BTreeSet<String>| {
            for header in headers {
                match header {
                    ModelHeaderEntry::Pair { name, value } => {
                        if let HeaderStringSource::Env(env) = name {
                            out.insert(env.clone());
                        }
                        if let HeaderValueSource::Env(env) = value {
                            out.insert(env.clone());
                        }
                    }
                    ModelHeaderEntry::EnvLine { env } => {
                        out.insert(env.clone());
                    }
                }
            }
        };
        for provider in self.providers.values() {
            if !provider.api_key_env.is_empty() {
                names.insert(provider.api_key_env.clone());
            }
            collect_headers(&provider.headers, &mut names);
        }
        for model in &self.models {
            if !model.api_key_env.is_empty() {
                names.insert(model.api_key_env.clone());
            }
            collect_headers(&model.headers, &mut names);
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

/// Flexible `headers` declaration accepted in `host.json` (`providers` & `models`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum HeadersConfig {
    Map(BTreeMap<String, String>),
    List(Vec<String>),
}

/// Sanitized header declaration on `OpenAiModelSettings` (never exposes literal values).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ModelHeaderEntry {
    Pair {
        name: HeaderStringSource,
        value: HeaderValueSource,
    },
    EnvLine {
        env: String,
    },
}

impl ModelHeaderEntry {
    fn validate(&self, inline: &InlineModelKeys) -> Result<(), Fault> {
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
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderSettings {
    pub baseurl: String,
    pub api: OpenAiModelApi,
    pub api_key_env: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<ResponsesStream>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<ModelHeaderEntry>,
}

/// Read-only provider summary exposed by `provider.list`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderDescription {
    pub name: String,
    pub api: OpenAiModelApi,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<ResponsesStream>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_timeout_ms: Option<u64>,
    pub default_network: String,
    pub active_network: String,
    #[serde(default)]
    pub custom_header_count: usize,
}

/// Explicit OpenAI-compatible configuration. Capability values are declarations
/// from the user's model configuration, not discovered or guessed capabilities.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenAiModelSettings {
    pub model: ModelRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    pub api: OpenAiModelApi,
    pub endpoint: String,
    pub provider_model: String,
    pub api_key_env: String,
    pub context_window: u64,
    pub supported_reasoning: Vec<ReasoningPreference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_reasoning: Option<ReasoningPreference>,
    pub supports_tools: bool,
    pub request_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<ResponsesStream>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_search: Option<OpenAiWebSearch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<ModelHeaderEntry>,
}
impl OpenAiModelSettings {
    /// Preferred reasoning level when selecting this model: explicit
    /// `default_reasoning`, otherwise `Auto` if supported, otherwise the first
    /// supported reasoning level.
    pub fn effective_default_reasoning(&self) -> ReasoningPreference {
        resolve_default_reasoning(self.default_reasoning, &self.supported_reasoning)
    }
}
impl fmt::Debug for OpenAiModelSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiModelSettings")
            .field("model", &self.model)
            .field("provider", &self.provider)
            .field("api", &self.api)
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
    pub is_active: bool,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    pub api: OpenAiModelApi,
    pub context_window: u64,
    pub supported_reasoning: Vec<ReasoningPreference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_reasoning: Option<ReasoningPreference>,
    pub supports_tools: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_search: Option<OpenAiWebSearch>,
}
impl ModelDescription {
    /// Preferred reasoning level when selecting this model: explicit
    /// `default_reasoning`, otherwise `Auto` if supported, otherwise the first
    /// supported reasoning level.
    pub fn effective_default_reasoning(&self) -> ReasoningPreference {
        resolve_default_reasoning(self.default_reasoning, &self.supported_reasoning)
    }
}
impl From<&OpenAiModelSettings> for ModelDescription {
    fn from(value: &OpenAiModelSettings) -> Self {
        Self {
            model: value.model.clone(),
            provider: value.provider.clone(),
            api: value.api,
            context_window: value.context_window,
            supported_reasoning: value.supported_reasoning.clone(),
            default_reasoning: value.default_reasoning,
            supports_tools: value.supports_tools,
            web_search: value.web_search,
        }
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

    fn sample_model(name: &str) -> OpenAiModelSettings {
        OpenAiModelSettings {
            model: name.parse().unwrap(),
            provider: Some("p".into()),
            api: OpenAiModelApi::Responses,
            endpoint: "https://provider.example/v1/responses".into(),
            provider_model: name.into(),
            api_key_env: "TEST_KEY".into(),
            context_window: 128_000,
            supported_reasoning: vec![ReasoningPreference::Auto, ReasoningPreference::High],
            default_reasoning: None,
            supports_tools: true,
            request_timeout_ms: None,
            stream: None,
            web_search: None,
            network: None,
            headers: Vec::new(),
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
        assert_eq!(
            cfg.resolve_fallback_model(Some(&first)).unwrap().model,
            first
        );
        assert_eq!(
            cfg.resolve_fallback_model(Some(&gone))
                .unwrap()
                .model
                .as_str(),
            "p/second"
        );
        cfg.default_model = None;
        assert_eq!(
            cfg.resolve_fallback_model(Some(&gone))
                .unwrap()
                .model
                .as_str(),
            "p/first"
        );
    }

    #[test]
    fn network_validation_reserves_direct_and_collects_env_names() {
        let mut cfg = HostConfig {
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
                api: OpenAiModelApi::Responses,
                api_key_env: "TEST_KEY".into(),
                stream: Some(ResponsesStream::Wss),
                request_timeout_ms: Some(90_000),
                network: None,
                headers: vec![
                    ModelHeaderEntry::Pair {
                        name: HeaderStringSource::Env("DYN_HEADER_KEY".into()),
                        value: HeaderValueSource::Env("DYN_HEADER_VAL".into()),
                    },
                    ModelHeaderEntry::EnvLine {
                        env: "RAW_HEADER_LINE".into(),
                    },
                ],
            },
        );
        cfg.models[0].headers = cfg.providers["p"].headers.clone();
        assert!(cfg.validate().is_ok());
        assert_eq!(
            cfg.models[0].effective_default_reasoning(),
            ReasoningPreference::High
        );
        assert_eq!(cfg.effective_network(&cfg.models[0]), "corp");
        let providers = cfg.provider_descriptions(None, &BTreeMap::new());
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
