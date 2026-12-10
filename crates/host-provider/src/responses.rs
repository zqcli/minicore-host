//! Stateless Responses adapter with shared event semantics for HTTP/SSE and WebSocket.

use std::{fmt, sync::Arc, time::Instant};

use futures_util::{StreamExt, stream as futures_stream};
use minicore_host_runtime::model::{
    Model, ModelCallContext, ModelDescriptor, ModelError, ModelErrorKind, ModelRequest,
    ModelStartFuture, ModelStream, ModelUsageSource,
};
use tracing::Instrument;

use crate::{
    OpenAiChatModel, OpenAiResponsesConfig, ProviderConfigError, SecretApiKey, diagnostics, error,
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

/// Immutable, shareable OpenAI Responses client using complete stateless input.
pub struct OpenAiResponsesModel {
    connection: OpenAiChatModel,
    websocket_endpoint: Option<reqwest::Url>,
    websocket_pool: Arc<websocket::SessionPool>,
    request_timeout: Option<std::time::Duration>,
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
        let request_timeout = config.request_timeout;
        let web_search = config.web_search;
        let use_websocket = config.use_websocket;
        let mut connection = OpenAiChatModel::build(config.into_connection(), key, true)?;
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
            request_timeout,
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
            request_timeout: self.request_timeout,
            web_search: self.web_search,
        })
    }

    async fn start_request(
        &self,
        request: ModelRequest,
        context: ModelCallContext,
        diagnostic: &mut diagnostics::Request,
    ) -> Result<ModelStream, ModelError> {
        if context.cancellation.is_cancelled() {
            return Err(error::local_with_message(
                ModelErrorKind::Cancelled,
                "model request cancelled",
            ));
        }
        if Instant::now() >= context.deadline {
            return Err(error::local_with_message(
                ModelErrorKind::Timeout,
                error::TimeoutScope::ModelDeadline.describe("model request"),
            ));
        }
        let (deadline, timeout_scope) =
            error::TimeoutScope::for_request(context.deadline, self.request_timeout);
        use minicore_host_runtime::model::WebSearchMode;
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
        if let Some(endpoint) = &self.websocket_endpoint {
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
            let state = stream::State::new(
                stream::Source::websocket(lease),
                error_context,
                context.cancellation.clone(),
                deadline,
                timeout_scope,
                self.connection.provider_model.clone(),
            );
            return first_stream(state, diagnostic).await;
        }
        let body = encode(false)?;
        let context = ModelCallContext {
            deadline: deadline.into_std(),
            ..context
        };
        let response = self
            .connection
            .send(body, &context, timeout_scope, diagnostic, false)
            .await?;
        let error_context = error::ResponseContext::new(&response, &self.connection.secrets);
        let source = stream::Source::sse(response);
        let state = stream::State::new(
            source,
            error_context,
            context.cancellation,
            deadline,
            timeout_scope,
            self.connection.provider_model.clone(),
        );
        first_stream(state, diagnostic).await
    }
}

fn with_scheme(endpoint: &reqwest::Url, scheme: &str) -> reqwest::Url {
    let mut endpoint = endpoint.clone();
    endpoint
        .set_scheme(scheme)
        .expect("supported transport schemes");
    endpoint
}

async fn first_stream(
    state: stream::State,
    diagnostic: &mut diagnostics::Request,
) -> Result<ModelStream, ModelError> {
    let (first, state) = stream::next(state).await.ok_or_else(|| {
        error::unknown_with_message(
            ModelErrorKind::IncompleteResponse,
            "model stream ended before emitting any events",
        )
    })?;
    let first = first?;
    diagnostic.observe_event(&first);
    Ok(Box::pin(
        futures_stream::once(async move { Ok(first) })
            .chain(futures_stream::unfold(state, stream::next)),
    ))
}

impl Model for OpenAiResponsesModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.connection.descriptor
    }

    fn usage_source(&self) -> Option<&ModelUsageSource> {
        self.connection.usage_source()
    }

    fn start<'a>(
        &'a self,
        request: ModelRequest,
        context: ModelCallContext,
    ) -> ModelStartFuture<'a> {
        Box::pin(async move {
            let mut diagnostic = diagnostics::Request::start(
                &context,
                diagnostics::RequestMetadata {
                    api: "responses",
                    stream_transport: if self.websocket_endpoint.is_some() {
                        "wss"
                    } else {
                        "sse"
                    },
                    model: self.connection.descriptor.model_ref.as_str().to_owned(),
                    provider: self
                        .connection
                        .usage_source
                        .as_ref()
                        .map(|source| source.provider.clone()),
                    network: self.connection.outbound.name().map(str::to_owned),
                },
            );
            let span = diagnostic.span();
            let result = self
                .start_request(request, context, &mut diagnostic)
                .instrument(span)
                .await;
            match result {
                Ok(stream) => Ok(diagnostic.observe(stream)),
                Err(error) => {
                    diagnostic.failed(&error);
                    Err(error)
                }
            }
        })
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
