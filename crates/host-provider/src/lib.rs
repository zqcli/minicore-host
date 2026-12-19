#![doc = include_str!("../README.md")]

//! Production model transports for the Runtime `Model` capability.
//!
//! This crate owns neither sessions nor retries. One `start` sends one
//! model request. The Runtime ModelDriver alone decides whether another attempt is
//! safe. Fixtures in this crate exercise real transport, not a live provider.

mod config;
mod diagnostics;
mod error;
mod history;
mod outbound;
mod request;
mod responses;
mod sse;
mod startup;
mod stream;

pub use config::{
    CustomHeaders, OpenAiChatConfig, OpenAiResponsesConfig, ProviderConfigError, SecretApiKey,
    validate_http_header_name, validate_http_header_value,
};
pub use history::OMITTED_REASONING;
pub use outbound::{
    DEFAULT_CONNECT_TIMEOUT, OutboundConfig, OutboundTransport, load_rustls_root_store,
    validate_proxy_url,
};
pub use responses::{OpenAiResponsesModel, is_replay_format as is_responses_replay_format};

use std::{fmt, sync::Arc};

use minicore_host_runtime::model::{
    Model, ModelCallContext, ModelDescriptor, ModelError, ModelErrorKind, ModelRequest,
    ModelStartFuture, ModelUsageSource,
};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use tokio::time::Instant as TokioInstant;

/// OpenAI caps `prompt_cache_key` at 64 Unicode characters (matching `pi`'s
/// `OPENAI_PROMPT_CACHE_KEY_MAX_LENGTH`).
pub(crate) const OPENAI_PROMPT_CACHE_KEY_MAX_LENGTH: usize = 64;

const HEADER_SESSION_ID: HeaderName = HeaderName::from_static("session-id");
const HEADER_CLIENT_REQUEST_ID: HeaderName = HeaderName::from_static("x-client-request-id");
const HEADER_SESSION_AFFINITY: HeaderName = HeaderName::from_static("x-session-affinity");
const HEADER_OPENROUTER_SESSION_ID: HeaderName = HeaderName::from_static("x-session-id");

/// Clamp a caller-supplied session key to OpenAI's 64-character `prompt_cache_key`
/// limit without heap allocation. Empty/whitespace-only keys are treated as absent.
pub(crate) fn clamp_prompt_cache_key(session_id: Option<&str>) -> Option<&str> {
    let key = session_id.filter(|value| !value.trim().is_empty())?;
    match key.char_indices().nth(OPENAI_PROMPT_CACHE_KEY_MAX_LENGTH) {
        Some((end, _)) => Some(&key[..end]),
        None => Some(key),
    }
}

pub(crate) fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de> + Default,
{
    Ok(<Option<T> as serde::Deserialize<'de>>::deserialize(deserializer)?.unwrap_or_default())
}

pub(crate) fn is_openrouter_endpoint(endpoint: &reqwest::Url) -> bool {
    endpoint.host_str().is_some_and(|host| {
        host.eq_ignore_ascii_case("openrouter.ai")
            || host.to_ascii_lowercase().ends_with(".openrouter.ai")
    })
}

pub(crate) fn is_openai_endpoint(endpoint: &reqwest::Url) -> bool {
    endpoint
        .host_str()
        .is_some_and(|host| host.eq_ignore_ascii_case("api.openai.com"))
}

/// Apply `pi`-aligned session affinity headers before user `custom_headers` so
/// explicit user headers always win.
pub(crate) fn apply_session_headers(
    headers: &mut HeaderMap,
    endpoint: &reqwest::Url,
    session_key: Option<&str>,
    fallback_request_id: Option<&str>,
    include_chat_affinity: bool,
) {
    if is_openrouter_endpoint(endpoint) {
        if let Some(value) = session_key.and_then(|key| HeaderValue::from_str(key).ok()) {
            headers.insert(HEADER_OPENROUTER_SESSION_ID, value);
        }
        return;
    }
    let Some(value) = session_key
        .or(fallback_request_id)
        .and_then(|id| HeaderValue::from_str(id).ok())
    else {
        return;
    };
    headers.insert(HEADER_SESSION_ID, value.clone());
    headers.insert(HEADER_CLIENT_REQUEST_ID, value.clone());
    if include_chat_affinity && session_key.is_some() {
        headers.insert(HEADER_SESSION_AFFINITY, value);
    }
}

/// Immutable transport and credential state shared by Chat Completions and Responses.
pub(crate) struct OpenAiConnection {
    pub(crate) descriptor: ModelDescriptor,
    pub(crate) usage_source: Option<ModelUsageSource>,
    pub(crate) client: reqwest::Client,
    pub(crate) outbound: OutboundTransport,
    pub(crate) request_timeout: Option<std::time::Duration>,
    pub(crate) endpoint: reqwest::Url,
    pub(crate) provider_model: String,
    pub(crate) authorization: HeaderValue,
    pub(crate) custom_headers: CustomHeaders,
    pub(crate) secrets: Arc<[String]>,
}

impl OpenAiConnection {
    pub(crate) fn build(
        config: config::OpenAiConnectionSettings,
        key: SecretApiKey,
        allow_websocket: bool,
    ) -> Result<Self, ProviderConfigError> {
        let endpoint = config.validate(allow_websocket)?;
        let (authorization, raw_key) = key.into_authorization()?;
        let outbound = match config.outbound {
            Some(outbound) => outbound,
            None => OutboundTransport::direct()?,
        };
        let request_timeout = config.request_timeout;
        let client = outbound.build_http_client(request_timeout)?;
        let secrets = config.headers.collect_secrets(raw_key);
        Ok(Self {
            descriptor: config.descriptor,
            usage_source: None,
            provider_model: config.provider_model,
            endpoint,
            authorization,
            custom_headers: config.headers,
            secrets,
            outbound,
            request_timeout,
            client,
        })
    }

    pub(crate) fn with_outbound(
        &self,
        outbound: OutboundTransport,
    ) -> Result<Self, ProviderConfigError> {
        let client = outbound.build_http_client(self.request_timeout)?;
        Ok(Self {
            descriptor: self.descriptor.clone(),
            usage_source: self.usage_source.clone(),
            client,
            outbound,
            request_timeout: self.request_timeout,
            endpoint: self.endpoint.clone(),
            provider_model: self.provider_model.clone(),
            authorization: self.authorization.clone(),
            custom_headers: self.custom_headers.clone(),
            secrets: Arc::clone(&self.secrets),
        })
    }

    pub(crate) fn with_usage_source(mut self, source: ModelUsageSource) -> Self {
        self.usage_source = Some(source);
        self
    }

    // HTTP requests for both wire protocols share the same policy, credentials
    // and cancellation/deadline boundary.
    pub(crate) async fn send(
        &self,
        body: Vec<u8>,
        context: &ModelCallContext,
        timeout_scope: error::TimeoutScope,
        diagnostic: &mut diagnostics::Request,
        include_chat_affinity: bool,
    ) -> Result<reqwest::Response, ModelError> {
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, self.authorization.clone());
        headers.insert(ACCEPT, HeaderValue::from_static("text/event-stream"));
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let session_key = clamp_prompt_cache_key(context.session_id.as_deref());
        apply_session_headers(
            &mut headers,
            &self.endpoint,
            session_key,
            None,
            include_chat_affinity,
        );
        // Apply user custom headers last so explicit overrides win (matching `pi`).
        for (name, value) in self.custom_headers.iter() {
            headers.insert(name.clone(), value.clone());
        }
        let http_request = self
            .client
            .post(self.endpoint.clone())
            .headers(headers)
            .body(body)
            .build()
            .map_err(|_| {
                error::local_with_message(
                    ModelErrorKind::InvalidRequest,
                    "failed to build HTTP request",
                )
            })?;
        let deadline = TokioInstant::from_std(context.deadline);
        let response = tokio::select! {
            biased;
            _ = context.cancellation.cancelled() => {
                return Err(error::unknown_with_message(
                    ModelErrorKind::Cancelled,
                    "model request cancelled",
                ));
            }
            _ = tokio::time::sleep_until(deadline) => {
                return Err(error::unknown_with_message(
                    ModelErrorKind::Timeout,
                    timeout_scope.describe("model request"),
                ));
            }
            response = self.client.execute(http_request) => {
                response.map_err(|err| error::send(err, timeout_scope))?
            }
        };
        let response_context = error::ResponseContext::new(&response, &self.secrets);
        diagnostic.response(response.status().as_u16(), response_context.request_id());
        if !response.status().is_success() {
            return Err(error::http(response, context, deadline, &self.secrets).await);
        }
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .map(str::trim);
        if content_type.is_some_and(|value| {
            value.eq_ignore_ascii_case("application/json")
                || value.to_ascii_lowercase().ends_with("+json")
        }) {
            return Err(error::http_json_success(response, context, deadline, &self.secrets).await);
        }
        Ok(response)
    }
}

/// Immutable, shareable OpenAI-compatible Chat Completions client.
///
/// Construct a new instance for a changed configuration. Existing Turn bindings
/// keep their original instance and credentials until their owners release it.
pub struct OpenAiChatModel {
    connection: OpenAiConnection,
}

impl fmt::Debug for OpenAiChatModel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiChatModel")
            .field("descriptor", &self.connection.descriptor)
            .finish_non_exhaustive()
    }
}

impl OpenAiChatModel {
    /// Validate private Host connection settings without contacting a provider.
    pub fn new(config: OpenAiChatConfig, key: SecretApiKey) -> Result<Self, ProviderConfigError> {
        Ok(Self {
            connection: OpenAiConnection::build(config.into_connection_settings(), key, false)?,
        })
    }

    /// Clone this client with a different pre-validated outbound transport
    /// without re-reading credentials.
    pub fn with_outbound(&self, outbound: OutboundTransport) -> Result<Self, ProviderConfigError> {
        Ok(Self {
            connection: self.connection.with_outbound(outbound)?,
        })
    }

    /// Bind non-secret accounting provenance to this immutable client.
    pub fn with_usage_source(mut self, source: ModelUsageSource) -> Self {
        self.connection = self.connection.with_usage_source(source);
        self
    }

    /// Read a key from the named environment variable, never from Session config.
    pub fn from_env(config: OpenAiChatConfig, name: &str) -> Result<Self, ProviderConfigError> {
        Self::new(config, SecretApiKey::from_env(name)?)
    }

    async fn start_request(
        &self,
        request: ModelRequest,
        context: ModelCallContext,
        timeout_scope: error::TimeoutScope,
        diagnostic: &mut diagnostics::Request,
    ) -> Result<stream::State, ModelError> {
        let deadline = TokioInstant::from_std(context.deadline);
        let prompt_cache_key = is_openai_endpoint(&self.connection.endpoint)
            .then(|| clamp_prompt_cache_key(context.session_id.as_deref()))
            .flatten();
        let body = request::encode(
            &self.connection.provider_model,
            &self.connection.descriptor,
            &request,
            prompt_cache_key,
        )?;
        let response = self
            .connection
            .send(body, &context, timeout_scope, diagnostic, true)
            .await?;
        Ok(stream::State::new(
            response,
            context.cancellation,
            deadline,
            timeout_scope,
            &self.connection.secrets,
        ))
    }
}

impl Model for OpenAiChatModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.connection.descriptor
    }

    fn usage_source(&self) -> Option<&ModelUsageSource> {
        self.connection.usage_source.as_ref()
    }

    fn start<'a>(
        &'a self,
        request: ModelRequest,
        context: ModelCallContext,
    ) -> ModelStartFuture<'a> {
        Box::pin(crate::startup::start(
            &self.connection,
            context,
            "chat_completions",
            "sse",
            async move |context, scope, diagnostic| {
                self.start_request(request, context, scope, diagnostic)
                    .await
            },
            stream::next,
        ))
    }
}

#[cfg(test)]
mod affinity_tests {
    use super::*;

    #[test]
    fn clamp_prompt_cache_key_trims_empty_and_caps_unicode_scalars_at_64() {
        assert_eq!(clamp_prompt_cache_key(None), None);
        assert_eq!(clamp_prompt_cache_key(Some("")), None);
        assert_eq!(clamp_prompt_cache_key(Some("   \t\n")), None);
        assert_eq!(
            clamp_prompt_cache_key(Some("n4qwj4zjwpt0eypt362d")),
            Some("n4qwj4zjwpt0eypt362d")
        );
        let exact = "a".repeat(64);
        assert_eq!(clamp_prompt_cache_key(Some(&exact)), Some(exact.as_str()));
        let long_ascii = "x".repeat(80);
        assert_eq!(
            clamp_prompt_cache_key(Some(&long_ascii)),
            Some(&long_ascii[..64])
        );
        let long_unicode = "测".repeat(70);
        let clamped = clamp_prompt_cache_key(Some(&long_unicode)).unwrap();
        assert_eq!(clamped.chars().count(), 64);
    }

    #[test]
    fn session_headers_match_pi_for_standard_chat_and_openrouter_endpoints() {
        let standard = reqwest::Url::parse("https://api.openai.com/v1/responses").unwrap();
        assert!(is_openai_endpoint(&standard));
        assert!(!is_openrouter_endpoint(&standard));
        let mut headers = HeaderMap::new();
        apply_session_headers(&mut headers, &standard, Some("sess-1"), None, false);
        assert_eq!(headers["session-id"], "sess-1");
        assert_eq!(headers["x-client-request-id"], "sess-1");
        assert!(headers.get("x-session-affinity").is_none());

        let mut chat_headers = HeaderMap::new();
        apply_session_headers(&mut chat_headers, &standard, Some("sess-1"), None, true);
        assert_eq!(chat_headers["session-id"], "sess-1");
        assert_eq!(chat_headers["x-client-request-id"], "sess-1");
        assert_eq!(chat_headers["x-session-affinity"], "sess-1");

        let openrouter = reqwest::Url::parse("https://openrouter.ai/api/v1/responses").unwrap();
        assert!(!is_openai_endpoint(&openrouter));
        assert!(is_openrouter_endpoint(&openrouter));
        let mut or_headers = HeaderMap::new();
        apply_session_headers(&mut or_headers, &openrouter, Some("sess-2"), None, true);
        assert_eq!(or_headers["x-session-id"], "sess-2");
        assert!(or_headers.get("session-id").is_none());
        assert!(or_headers.get("x-client-request-id").is_none());
    }
}
