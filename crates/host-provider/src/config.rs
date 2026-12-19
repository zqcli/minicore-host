use std::{fmt, net::IpAddr, sync::Arc, time::Duration};

use minicore_host_runtime::model::ModelDescriptor;
use reqwest::{
    Url,
    header::{HeaderName, HeaderValue},
};
use thiserror::Error;

use crate::outbound::OutboundTransport;

const FORBIDDEN_HEADERS: &[&str] = &[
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

/// Check a custom header without resolving or exposing any credentials.
pub fn validate_http_header_name(name: &str) -> Result<(), ProviderConfigError> {
    parse_header_name(name).map(drop)
}

fn parse_header_name(name: &str) -> Result<HeaderName, ProviderConfigError> {
    let trimmed_name = name.trim();
    if trimmed_name.is_empty() {
        return Err(ProviderConfigError::InvalidHeader);
    }
    let header_name = HeaderName::from_bytes(trimmed_name.as_bytes())
        .map_err(|_| ProviderConfigError::InvalidHeader)?;
    if FORBIDDEN_HEADERS.contains(&header_name.as_str()) {
        return Err(ProviderConfigError::ForbiddenHeader);
    }
    Ok(header_name)
}

pub fn validate_http_header_value(value: &str) -> Result<(), ProviderConfigError> {
    let trimmed_value = value.trim();
    if trimmed_value.is_empty()
        || !trimmed_value
            .bytes()
            .all(|byte| (0x20..=0x7e).contains(&byte))
    {
        return Err(ProviderConfigError::InvalidHeader);
    }
    Ok(())
}

/// Validated, case-insensitively deduplicated custom HTTP headers for model calls.
#[derive(Clone, Default)]
pub struct CustomHeaders {
    entries: Vec<CustomHeaderEntry>,
}

#[derive(Clone)]
struct CustomHeaderEntry {
    name: HeaderName,
    value: HeaderValue,
    secret_raw: Option<String>,
}

impl fmt::Debug for CustomHeaders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.entries.iter().map(|e| e.name.as_str()).collect();
        f.debug_struct("CustomHeaders")
            .field("names", &names)
            .finish()
    }
}

impl CustomHeaders {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Insert or overwrite a header (`same-name` overwrites case-insensitively;
    /// `different-name` appends in declaration order).
    pub fn insert(
        &mut self,
        name: &str,
        value: &str,
        sensitive: bool,
    ) -> Result<(), ProviderConfigError> {
        let header_name = parse_header_name(name)?;
        validate_http_header_value(value)?;
        let trimmed_value = value.trim();
        let mut header_value =
            HeaderValue::from_str(trimmed_value).map_err(|_| ProviderConfigError::InvalidHeader)?;
        if sensitive {
            header_value.set_sensitive(true);
        }
        let secret_raw = sensitive.then(|| trimmed_value.to_owned());

        if let Some(existing) = self.entries.iter_mut().find(|e| e.name == header_name) {
            existing.value = header_value;
            existing.secret_raw = secret_raw;
        } else {
            self.entries.push(CustomHeaderEntry {
                name: header_name,
                value: header_value,
                secret_raw,
            });
        }
        Ok(())
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&HeaderName, &HeaderValue)> {
        self.entries.iter().map(|e| (&e.name, &e.value))
    }

    pub(crate) fn collect_secrets(&self, api_key: String) -> Arc<[String]> {
        let mut secrets = Vec::with_capacity(1 + self.entries.len());
        if !api_key.is_empty() {
            secrets.push(api_key);
        }
        for entry in &self.entries {
            if let Some(raw) = &entry.secret_raw
                && !raw.is_empty()
                && !secrets.contains(raw)
            {
                secrets.push(raw.clone());
            }
        }
        // Longest-first ensures superstrings are redacted before substrings.
        secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
        secrets.into()
    }
}

/// Host-private connection settings. Deliberately not serializable and not an
/// Agent/Session configuration. The endpoint is exact, not a guessed base URL.
#[derive(Clone)]
pub struct OpenAiChatConfig {
    pub endpoint: String,
    pub provider_model: String,
    pub descriptor: ModelDescriptor,
    /// Optional transport timeout, subordinate to Runtime's absolute deadline.
    /// None adds no independent total timeout or output quota.
    pub request_timeout: Option<Duration>,
    /// Optional pre-validated outbound profile (system/custom CA + proxy).
    /// `None` uses `OutboundTransport::direct()`.
    pub outbound: Option<OutboundTransport>,
    /// Optional validated custom HTTP headers.
    pub headers: CustomHeaders,
}

/// Host-private settings for a stateless OpenAI Responses endpoint.
/// The endpoint is exact; this type never appends or guesses a URL path.
#[derive(Clone)]
pub struct OpenAiResponsesConfig {
    pub endpoint: String,
    pub provider_model: String,
    pub descriptor: ModelDescriptor,
    pub request_timeout: Option<Duration>,
    /// Select WebSocket exclusively. False selects SSE; neither mode falls back.
    pub use_websocket: bool,
    /// None disables hosted search; Some selects external web access.
    pub web_search: Option<bool>,
    /// Optional pre-validated outbound profile (system/custom CA + proxy).
    /// `None` uses `OutboundTransport::direct()`.
    pub outbound: Option<OutboundTransport>,
    /// Optional validated custom HTTP/WSS headers.
    pub headers: CustomHeaders,
}

/// Validated connection inputs shared by Chat Completions and Responses.
pub(crate) struct OpenAiConnectionSettings {
    pub endpoint: String,
    pub provider_model: String,
    pub descriptor: ModelDescriptor,
    pub request_timeout: Option<Duration>,
    pub outbound: Option<OutboundTransport>,
    pub headers: CustomHeaders,
}

impl OpenAiConnectionSettings {
    pub(crate) fn validate(&self, allow_websocket: bool) -> Result<Url, ProviderConfigError> {
        validate_connection(
            &self.descriptor,
            &self.provider_model,
            self.request_timeout,
            &self.endpoint,
            allow_websocket,
        )
    }
}

impl OpenAiResponsesConfig {
    pub fn new(
        endpoint: impl Into<String>,
        provider_model: impl Into<String>,
        descriptor: ModelDescriptor,
    ) -> Self {
        Self {
            endpoint: endpoint.into(),
            provider_model: provider_model.into(),
            descriptor,
            request_timeout: None,
            use_websocket: false,
            web_search: None,
            outbound: None,
            headers: CustomHeaders::default(),
        }
    }

    pub(crate) fn into_connection_settings(self) -> OpenAiConnectionSettings {
        OpenAiConnectionSettings {
            endpoint: self.endpoint,
            provider_model: self.provider_model,
            descriptor: self.descriptor,
            request_timeout: self.request_timeout,
            outbound: self.outbound,
            headers: self.headers,
        }
    }
}

impl fmt::Debug for OpenAiResponsesConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiResponsesConfig")
            .field("descriptor", &self.descriptor)
            .field("request_timeout", &self.request_timeout)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for OpenAiChatConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiChatConfig")
            .field("descriptor", &self.descriptor)
            .field("request_timeout", &self.request_timeout)
            .finish_non_exhaustive()
    }
}

impl OpenAiChatConfig {
    pub fn new(
        endpoint: impl Into<String>,
        provider_model: impl Into<String>,
        descriptor: ModelDescriptor,
    ) -> Self {
        Self {
            endpoint: endpoint.into(),
            provider_model: provider_model.into(),
            descriptor,
            request_timeout: None,
            outbound: None,
            headers: CustomHeaders::default(),
        }
    }

    pub(crate) fn into_connection_settings(self) -> OpenAiConnectionSettings {
        OpenAiConnectionSettings {
            endpoint: self.endpoint,
            provider_model: self.provider_model,
            descriptor: self.descriptor,
            request_timeout: self.request_timeout,
            outbound: self.outbound,
            headers: self.headers,
        }
    }

    #[cfg(test)]
    pub(crate) fn validate(&self, allow_websocket: bool) -> Result<Url, ProviderConfigError> {
        validate_connection(
            &self.descriptor,
            &self.provider_model,
            self.request_timeout,
            &self.endpoint,
            allow_websocket,
        )
    }
}

fn validate_connection(
    descriptor: &ModelDescriptor,
    provider_model: &str,
    request_timeout: Option<Duration>,
    raw_endpoint: &str,
    allow_websocket: bool,
) -> Result<Url, ProviderConfigError> {
    descriptor
        .validate()
        .map_err(|_| ProviderConfigError::InvalidDescriptor)?;
    if provider_model.trim().is_empty()
        || provider_model.chars().any(char::is_control)
        || request_timeout.is_some_and(|timeout| timeout.is_zero())
    {
        return Err(ProviderConfigError::InvalidConfiguration);
    }
    let endpoint = Url::parse(raw_endpoint).map_err(|_| ProviderConfigError::InvalidEndpoint)?;
    let loopback = endpoint.host_str().is_some_and(|host| {
        // Literal loopback addresses only: DNS cannot turn a plaintext
        // test exception into a remote credential transmission.
        host.trim_matches(['[', ']'])
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
    });
    let scheme_allowed = match endpoint.scheme() {
        "https" => true,
        "http" => loopback,
        "wss" => allow_websocket,
        "ws" => allow_websocket && loopback,
        _ => false,
    };
    if endpoint.host().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || !scheme_allowed
    {
        return Err(ProviderConfigError::InvalidEndpoint);
    }
    Ok(endpoint)
}

/// A credential that cannot be serialized or exposed by Debug. It is consumed
/// into a sensitive HTTP header; it never belongs in resource descriptors.
#[derive(Clone)]
pub struct SecretApiKey(String);

impl SecretApiKey {
    pub fn new(value: impl Into<String>) -> Result<Self, ProviderConfigError> {
        let value = value.into();
        if value.is_empty() || !value.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
            return Err(ProviderConfigError::InvalidCredential);
        }
        Ok(Self(value))
    }

    pub fn from_env(name: &str) -> Result<Self, ProviderConfigError> {
        if name.is_empty() || name.contains(['=', '\0']) {
            return Err(ProviderConfigError::MissingCredential);
        }
        let value = std::env::var(name).map_err(|_| ProviderConfigError::MissingCredential)?;
        Self::new(value)
    }

    pub(crate) fn into_authorization(self) -> Result<(HeaderValue, String), ProviderConfigError> {
        let mut header = HeaderValue::from_str(&format!("Bearer {}", self.0))
            .map_err(|_| ProviderConfigError::InvalidCredential)?;
        header.set_sensitive(true);
        Ok((header, self.0))
    }
}

impl fmt::Debug for SecretApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretApiKey([REDACTED])")
    }
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum ProviderConfigError {
    #[error("model descriptor is invalid")]
    InvalidDescriptor,
    #[error("provider configuration is invalid")]
    InvalidConfiguration,
    #[error(
        "endpoint must use a supported TLS scheme (or literal loopback plaintext), without userinfo, query or fragment"
    )]
    InvalidEndpoint,
    #[error("provider credential is missing")]
    MissingCredential,
    #[error("provider credential is invalid")]
    InvalidCredential,
    #[error("outbound proxy URL is invalid or uses an unsupported scheme")]
    InvalidProxy,
    #[error("outbound CA certificate bundle is empty or invalid PEM")]
    InvalidCaCertificate,
    #[error("custom outbound header name or value is invalid")]
    InvalidHeader,
    #[error("custom outbound header attempts to override a protocol-owned header")]
    ForbiddenHeader,
    #[error("provider HTTP client initialization failed")]
    ClientBuild,
}

#[cfg(test)]
mod tests {
    use super::*;
    use minicore_host_runtime::model::ReasoningPreference;
    use std::collections::BTreeSet;

    fn config(endpoint: &str) -> OpenAiChatConfig {
        OpenAiChatConfig::new(
            endpoint,
            "test",
            ModelDescriptor::new(
                "fixture/chat".parse().unwrap(),
                128_000,
                BTreeSet::from([ReasoningPreference::Auto]),
                true,
            )
            .unwrap(),
        )
    }

    #[test]
    fn only_secure_or_literal_loopback_endpoints_are_accepted() {
        for endpoint in [
            "https://example.com/v1/chat/completions",
            "http://127.0.0.1:8000/chat/completions",
            "http://[::1]/chat/completions",
        ] {
            assert!(config(endpoint).validate(false).is_ok());
        }
        for endpoint in [
            "http://example.com/",
            "http://localhost/",
            "https://key@example.com/",
            "https://example.com/?api_key=secret",
            "https://example.com/#secret",
            "file:///tmp/provider",
        ] {
            assert_eq!(
                config(endpoint).validate(false).unwrap_err(),
                ProviderConfigError::InvalidEndpoint
            );
        }
    }

    #[test]
    fn websocket_is_responses_only_and_plaintext_requires_literal_loopback() {
        for endpoint in [
            "wss://example.com/v1/responses",
            "ws://127.0.0.1:9000/v1/responses",
            "ws://[::1]/v1/responses",
        ] {
            assert!(config(endpoint).validate(true).is_ok());
            assert_eq!(
                config(endpoint).validate(false).unwrap_err(),
                ProviderConfigError::InvalidEndpoint
            );
        }
        for endpoint in [
            "ws://example.com/v1/responses",
            "ws://localhost/v1/responses",
            "wss://user@example.com/v1/responses",
            "wss://example.com/v1/responses?key=secret",
        ] {
            assert_eq!(
                config(endpoint).validate(true).unwrap_err(),
                ProviderConfigError::InvalidEndpoint
            );
        }
    }

    #[test]
    fn credentials_and_unvalidated_endpoints_are_redacted() {
        let key = SecretApiKey::new("super-secret-key").unwrap();
        assert!(!format!("{key:?}").contains("super-secret-key"));
        assert!(
            !format!("{:?}", config("https://example.com/?key=super-secret-key"))
                .contains("super-secret-key")
        );
        let (header, _) = key.into_authorization().unwrap();
        assert!(header.is_sensitive());
        assert!(!format!("{header:?}").contains("super-secret-key"));
        for key in ["", "not a key", "bad\r\nheader"] {
            assert!(SecretApiKey::new(key).is_err());
        }
    }

    #[test]
    fn custom_headers_overwrite_case_insensitively_allow_user_agent_and_reject_framing() {
        let mut headers = CustomHeaders::new();
        headers.insert("X-Env", "prod", false).unwrap();
        headers
            .insert("User-Agent", "MiniCore-Custom/1.0", false)
            .unwrap();
        headers.insert("x-env", "staging", true).unwrap();
        assert_eq!(headers.len(), 2);
        let collected: Vec<(&str, &str, bool)> = headers
            .iter()
            .map(|(n, v)| (n.as_str(), v.to_str().unwrap(), v.is_sensitive()))
            .collect();
        assert_eq!(
            collected,
            vec![
                ("x-env", "staging", true),
                ("user-agent", "MiniCore-Custom/1.0", false),
            ]
        );
        assert!(!format!("{headers:?}").contains("staging"));
        for forbidden in [
            "Authorization",
            "Host",
            "Content-Length",
            "Transfer-Encoding",
            "Connection",
            "Upgrade",
            "Sec-WebSocket-Key",
            "Accept",
            "Content-Type",
            "Proxy-Authorization",
        ] {
            assert_eq!(
                headers.insert(forbidden, "x", false).unwrap_err(),
                ProviderConfigError::ForbiddenHeader
            );
        }
    }
}
