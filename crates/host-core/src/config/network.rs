//! Network profiles, provider settings, custom headers, remote listener
//! configuration, and dollar-env credential parsing.

use crate::config::{InlineSecrets, invalid};
use minicore_host_protocol::{DIRECT_NETWORK, Fault, ProviderApi, ResponsesStream};
use minicore_host_provider::{validate_http_header_name, validate_http_header_value};
use serde::{Deserialize, Serialize};
use std::{borrow::Cow, collections::BTreeMap, fmt, net::SocketAddr, path::Path};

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
        return Err(invalid(
            "invalid environment variable reference; expected $ENV_VAR",
        ));
    }
    Ok(DollarValue::Literal(Cow::Borrowed(raw)))
}

pub(crate) fn validate_proxy_literal(raw: &str) -> Result<url::Url, Fault> {
    minicore_host_provider::validate_proxy_url(raw).map_err(|err| invalid(err.to_string()))
}

/// Computes the concrete request endpoint URL for a provider `baseurl` and `api`.
pub fn provider_endpoint(base: &str, api: ProviderApi) -> Option<String> {
    if !api.uses_http() {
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
        ProviderApi::External(_) | ProviderApi::Extension(_) => return None,
    };
    drop(segments);
    Some(url.into())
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
    pub(crate) fn validate(&self, inline: &InlineSecrets) -> Result<(), Fault> {
        match self {
            Self::Pair { name, value } => {
                match name {
                    HeaderStringSource::Literal(lit) => {
                        validate_http_header_name(lit).map_err(|err| invalid(err.to_string()))?
                    }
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
                            validate_http_header_value(lit)
                                .map_err(|err| invalid(err.to_string()))?;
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

pub(crate) fn validate_provider_network(
    api: &ProviderApi,
    name: &str,
    network: Option<&str>,
    timeout: Option<u64>,
) -> Result<(), Fault> {
    if !api.uses_http() && (network.is_some() || timeout.is_some()) {
        return Err(invalid(format!(
            "provider {name}: non-HTTP provider cannot configure network or request_timeout_ms"
        )));
    }
    Ok(())
}

impl ProviderSettings {
    /// Computes the full request endpoint URL for this provider.
    pub fn endpoint(&self) -> Option<String> {
        provider_endpoint(&self.baseurl, self.api.clone())
    }

    pub(crate) fn validate(
        &self,
        name: &str,
        network_profiles: &BTreeMap<String, NetworkProfile>,
        inline_secrets: &InlineSecrets,
    ) -> Result<(), Fault> {
        validate_provider_network(
            &self.api,
            name,
            self.network.as_deref(),
            self.request_timeout_ms,
        )?;
        if !self.api.uses_http() {
            if !self.baseurl.trim().is_empty() {
                return Err(invalid(format!(
                    "provider {name}: non-HTTP provider does not use baseurl"
                )));
            }
            if !self.api_key_env.is_empty() || inline_secrets.provider_key(name).is_some() {
                return Err(invalid(format!(
                    "provider {name}: non-HTTP provider does not use api_key"
                )));
            }
            if self.stream.is_some() {
                return Err(invalid(format!(
                    "provider {name}: non-HTTP provider does not use stream"
                )));
            }
            if !self.headers.is_empty() {
                return Err(invalid(format!(
                    "provider {name}: non-HTTP provider does not use headers"
                )));
            }
            return Ok(());
        }
        if self.endpoint().is_none() {
            return Err(invalid(format!("provider {name} has an invalid baseurl")));
        }
        if self.stream.is_some() && !self.api.supports_stream_transport() {
            return Err(invalid(format!(
                "provider {name}: stream requires a provider protocol that supports selectable stream transport"
            )));
        }
        if self.request_timeout_ms == Some(0) {
            return Err(invalid(format!(
                "provider {name} has an invalid request timeout"
            )));
        }
        if let Some(network) = &self.network
            && network != DIRECT_NETWORK
            && !network_profiles.contains_key(network)
        {
            return Err(invalid(format!(
                "provider {name} references unknown network profile {network:?}"
            )));
        }
        for header in &self.headers {
            header.validate(inline_secrets)?;
        }
        if inline_secrets.provider_key(name).is_none() {
            environment_name(&self.api_key_env)?;
        }
        Ok(())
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

/// Named outbound transport profile declared under top-level `network`.
#[derive(Clone, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// A credential-free proxy URL or `$ENV_VAR`. Directory loading keeps inline
    /// proxy credentials in `InlineSecrets` for private transport preparation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_proxy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_timeout_ms: Option<u64>,
}

impl fmt::Debug for NetworkProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NetworkProfile")
            .field("description", &self.description)
            .field("proxy", &self.proxy.as_ref().map(|_| "<redacted>"))
            .field("no_proxy", &self.no_proxy)
            .field("ca_cert_file", &self.ca_cert_file)
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .finish()
    }
}

impl NetworkProfile {
    pub(crate) fn validate(&self, name: &str) -> Result<(), Fault> {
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
            match parse_dollar_value(proxy.trim())
                .map_err(|err| invalid(format!("network {name}: proxy: {}", err.message())))?
            {
                DollarValue::Env(_) => {}
                DollarValue::Literal(lit) => {
                    let url = validate_proxy_literal(&lit)
                        .map_err(|err| invalid(format!("network {name}: {err}")))?;
                    if !url.username().is_empty() || url.password().is_some() {
                        return Err(invalid(format!(
                            "network {name}: public proxy must not contain credentials"
                        )));
                    }
                }
            }
        }
        if let Some(no_proxy) = &self.no_proxy {
            match parse_dollar_value(no_proxy.trim())
                .map_err(|err| invalid(format!("network {name}: no_proxy: {}", err.message())))?
            {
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
            match parse_dollar_value(ca_file.trim()).map_err(|err| {
                invalid(format!("network {name}: ca_cert_file: {}", err.message()))
            })? {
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

    pub(crate) fn validate(&self) -> Result<(), Fault> {
        if let Some(source) = &self.access_key_env {
            environment_name(source)?;
        }
        if self.listen.is_some() && self.access_key_env.is_none() {
            return Err(invalid(
                "remote listening requires a configured access key source",
            ));
        }
        Ok(())
    }
}

fn environment_name(name: &str) -> Result<(), Fault> {
    if name.is_empty() || name.contains(['=', '\0']) {
        return Err(invalid("credential environment name is invalid"));
    }
    Ok(())
}
