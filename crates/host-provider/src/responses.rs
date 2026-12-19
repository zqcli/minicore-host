//! Stateless Responses adapter with shared event semantics for HTTP/SSE and WebSocket.

use std::{fmt, sync::Arc};

use minicore_host_runtime::model::{
    Model, ModelCallContext, ModelDescriptor, ModelError, ModelRequest, ModelStartFuture,
    ModelUsageSource, WebSearchMode,
};

use crate::{
    OpenAiConnection, OpenAiResponsesConfig, ProviderConfigError, SecretApiKey, diagnostics, error,
};

mod accumulator;
mod events;
mod finalize;
mod replay;
mod request;
mod stream;
mod websocket;
mod wire;
mod ws_transport;

/// Identifies Responses replay, whose Runtime reasoning text may be a display
/// summary and must not be forwarded as another provider's reasoning.
pub fn is_replay_format(format: &str) -> bool {
    format.starts_with("minicore-host.openai-responses.")
}

/// Immutable, shareable OpenAI Responses client using complete stateless input.
pub struct OpenAiResponsesModel {
    connection: OpenAiConnection,
    websocket_endpoint: Option<reqwest::Url>,
    websocket_pool: Arc<websocket::SessionPool>,
    web_search: Option<bool>,
}

impl fmt::Debug for OpenAiResponsesModel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiResponsesModel")
            .field("descriptor", &self.connection.descriptor)
            .finish_non_exhaustive()
    }
}

impl OpenAiResponsesModel {
    pub fn new(
        config: OpenAiResponsesConfig,
        key: SecretApiKey,
    ) -> Result<Self, ProviderConfigError> {
        let web_search = config.web_search;
        let use_websocket = config.use_websocket;
        let mut connection = OpenAiConnection::build(config.into_connection_settings(), key, true)?;
        let websocket_endpoint = match connection.endpoint.scheme() {
            "https" | "http" => use_websocket.then(|| {
                let scheme = if connection.endpoint.scheme() == "https" {
                    "wss"
                } else {
                    "ws"
                };
                with_scheme(&connection.endpoint, scheme)
            }),
            "ws" | "wss" => {
                let endpoint = connection.endpoint.clone();
                let sse_scheme = if endpoint.scheme() == "wss" {
                    "https"
                } else {
                    "http"
                };
                connection.endpoint = with_scheme(&endpoint, sse_scheme);
                use_websocket.then_some(endpoint)
            }
            _ => unreachable!("validated Responses endpoint"),
        };
        Ok(Self {
            connection,
            websocket_endpoint,
            websocket_pool: Arc::new(websocket::SessionPool::new()),
            web_search,
        })
    }

    /// Bind non-secret accounting provenance to the shared connection.
    pub fn with_usage_source(mut self, source: ModelUsageSource) -> Self {
        self.connection = self.connection.with_usage_source(source);
        self
    }

    pub fn from_env(
        config: OpenAiResponsesConfig,
        name: &str,
    ) -> Result<Self, ProviderConfigError> {
        Self::new(config, SecretApiKey::from_env(name)?)
    }

    /// Clone this Responses client with a different pre-validated outbound
    /// transport without re-reading credentials.
    pub fn with_outbound(
        &self,
        outbound: crate::OutboundTransport,
    ) -> Result<Self, ProviderConfigError> {
        Ok(Self {
            connection: self.connection.with_outbound(outbound)?,
            websocket_endpoint: self.websocket_endpoint.clone(),
            // Never share pooled sockets across distinct outbound transports.
            websocket_pool: Arc::new(websocket::SessionPool::new()),
            web_search: self.web_search,
        })
    }

    async fn start_request(
        &self,
        request: ModelRequest,
        context: ModelCallContext,
        timeout_scope: error::TimeoutScope,
        diagnostic: &mut diagnostics::Request,
    ) -> Result<stream::State, ModelError> {
        let deadline = tokio::time::Instant::from_std(context.deadline);
        let search = match request.web_search() {
            None => self.web_search,
            Some(WebSearchMode::Off) => None,
            Some(WebSearchMode::Live) => Some(true),
            Some(WebSearchMode::Cached) => Some(false),
        };
        let prompt_cache_key = crate::clamp_prompt_cache_key(context.session_id.as_deref());
        let encode = |websocket| {
            request::encode(
                &self.connection.provider_model,
                &self.connection.descriptor,
                &request,
                websocket,
                search,
                prompt_cache_key,
            )
        };
        let (source, error_context) = if let Some(endpoint) = &self.websocket_endpoint {
            let lease = websocket::start(
                &self.websocket_pool,
                &self.connection,
                endpoint,
                encode(true)?,
                &context,
                deadline,
                timeout_scope,
                diagnostic,
            )
            .await?;
            let error_context = lease.error_context().clone();
            (stream::Source::websocket(lease), error_context)
        } else {
            let response = self
                .connection
                .send(encode(false)?, &context, timeout_scope, diagnostic, false)
                .await?;
            let error_context = error::ResponseContext::new(&response, &self.connection.secrets);
            (stream::Source::sse(response), error_context)
        };
        Ok(stream::State::new(
            source,
            error_context,
            context.cancellation,
            deadline,
            timeout_scope,
            self.connection.provider_model.clone(),
        ))
    }
}

fn with_scheme(endpoint: &reqwest::Url, scheme: &str) -> reqwest::Url {
    let mut endpoint = endpoint.clone();
    endpoint
        .set_scheme(scheme)
        .expect("supported transport schemes");
    endpoint
}

impl Model for OpenAiResponsesModel {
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
            "responses",
            if self.websocket_endpoint.is_some() {
                "wss"
            } else {
                "sse"
            },
            async move |context, scope, diagnostic| {
                self.start_request(request, context, scope, diagnostic)
                    .await
            },
            stream::next,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use minicore_host_runtime::model::ReasoningPreference;

    #[test]
    fn explicit_wss_uses_the_same_origin_and_path() {
        let descriptor = ModelDescriptor::new(
            "fixture/responses".parse().unwrap(),
            128_000,
            BTreeSet::from([ReasoningPreference::Auto]),
            true,
        )
        .unwrap();
        for scheme in ["https", "wss"] {
            let mut config = OpenAiResponsesConfig::new(
                format!("{scheme}://example.com:8443/custom/v1/responses"),
                "fixture",
                descriptor.clone(),
            );
            config.use_websocket = true;
            let model =
                OpenAiResponsesModel::new(config, SecretApiKey::new("fixture-key").unwrap())
                    .unwrap();
            assert_eq!(
                model.websocket_endpoint.unwrap().as_str(),
                "wss://example.com:8443/custom/v1/responses"
            );
            assert_eq!(
                model.connection.endpoint.as_str(),
                "https://example.com:8443/custom/v1/responses"
            );
        }
    }
}
