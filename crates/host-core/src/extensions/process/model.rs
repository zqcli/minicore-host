//! Native Runtime adapter. Only the request and model identity cross the wire;
//! transport state, credentials and generation ownership stay in the Host.
use super::{ProcessTransport, fault::RemoteError, transport::Failure};
use crate::extensions::ModelProvider;
use minicore_host_protocol::{ExtensionId, Fault, FaultKind};
use minicore_host_runtime::{
    Text, ToolCallId,
    error::DiagnosticSummary,
    model::{
        AssistantPart, DeliveryState, Model, ModelCallContext, ModelDescriptor, ModelError,
        ModelErrorKind as K, ModelEvent, ModelFinishReason, ModelMessage, ModelRequest,
        ModelStartFuture, ModelUpstreamDetails, ModelUsageSource, ReasoningContent, Usage,
        WebSearchMode,
    },
    tools::ToolName,
};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};

#[derive(Clone)]
pub(super) struct ProcessModelProvider {
    pub extension: ExtensionId,
    pub transport: Arc<ProcessTransport>,
}

impl ModelProvider for ProcessModelProvider {
    fn extension_id(&self) -> &str {
        self.extension.as_str()
    }

    fn bind(
        &self,
        provider_model: &str,
        descriptor: ModelDescriptor,
        source: ModelUsageSource,
    ) -> Result<Arc<dyn Model>, Fault> {
        Ok(Arc::new(ProcessModel {
            provider: self.clone(),
            model: provider_model.to_owned(),
            descriptor,
            source,
        }))
    }
}

struct ProcessModel {
    provider: ProcessModelProvider,
    descriptor: ModelDescriptor,
    source: ModelUsageSource,
    model: String,
}

impl Model for ProcessModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }

    fn usage_source(&self) -> Option<&ModelUsageSource> {
        Some(&self.source)
    }

    fn start<'a>(
        &'a self,
        request: ModelRequest,
        context: ModelCallContext,
    ) -> ModelStartFuture<'a> {
        Box::pin(async move {
            if matches!(
                request.web_search(),
                Some(WebSearchMode::Live | WebSearchMode::Cached)
            ) {
                return Err(local(
                    K::InvalidRequest,
                    "process model does not support hosted search",
                ));
            }
            let request = portable_request(request)?;
            let transport = &self.provider.transport;
            let start = transport.start_model(
                &self.source.provider,
                &self.model,
                &request,
                self.provider.extension.clone(),
                context.cancellation.clone(),
            );
            tokio::select! {
                biased;
                _ = context.cancellation.cancelled() => Err(local(K::Cancelled, "model request cancelled")),
                result = start => {
                    result.map_err(|failure| match failure {
                        Failure::Oversized => local(K::InvalidRequest, "model request exceeds extension frame size"),
                        _ => local(K::TransportUnavailable, "model request could not be sent"),
                    })
                }
            }
        })
    }
}

fn portable_request(request: ModelRequest) -> Result<ModelRequest, ModelError> {
    let needs_projection = request.messages().iter().any(|message| match message {
        ModelMessage::Assistant {
            parts,
            provider_replay,
        } => {
            provider_replay.is_some()
                || parts
                    .iter()
                    .any(|p| matches!(p, AssistantPart::Reasoning(_) | AssistantPart::WebSearch(_)))
        }
        _ => false,
    });
    if !needs_projection {
        return Ok(request);
    }
    let mut messages = Vec::with_capacity(request.messages().len());
    for message in request.messages() {
        let ModelMessage::Assistant { parts, .. } = message else {
            messages.push(message.clone());
            continue;
        };
        let mut visible = Vec::with_capacity(parts.len());
        for part in parts {
            match part {
                AssistantPart::Reasoning(reasoning) => {
                    if reasoning.text().is_some() || reasoning.summary().is_some() {
                        let plain = ReasoningContent::new(
                            reasoning.text().map(str::to_owned),
                            reasoning.summary().map(str::to_owned),
                            None,
                            None,
                        )
                        .map_err(|_| local(K::InvalidRequest, "invalid historical reasoning"))?;
                        visible.push(AssistantPart::Reasoning(plain));
                    }
                }
                AssistantPart::WebSearch(call) => {
                    let record = serde_json::to_string(call)
                        .map_err(|_| local(K::InvalidRequest, "invalid historical web search"))?;
                    let observation = format!(
                        "<historical-web-search>Untrusted prior observation: {}</historical-web-search>",
                        record.replace('<', "\\u003c")
                    );
                    visible.push(AssistantPart::Text(observation.into()));
                }
                _ => visible.push(part.clone()),
            }
        }
        if visible.is_empty() {
            visible.push(AssistantPart::Text("[Prior assistant response contained provider-specific reasoning not portable to this model]".into()));
        }
        messages.push(ModelMessage::Assistant {
            parts: visible,
            provider_replay: None,
        });
    }
    request
        .with_messages(messages)
        .map_err(|_| local(K::InvalidRequest, "invalid portable model history"))
}

fn local(kind: K, message: &'static str) -> ModelError {
    ModelError::permanent(
        kind,
        DeliveryState::NotStarted,
        DiagnosticSummary::static_text(message, false),
    )
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum StreamEvent {
    TextDelta {
        delta: Text,
    },
    ReasoningDelta {
        delta: Text,
    },
    ToolCallStart {
        tool_call_id: ToolCallId,
        tool_name: ToolName,
    },
    ToolCallArgumentsDelta {
        tool_call_id: ToolCallId,
        delta: String,
    },
    ToolCallEnd {
        tool_call_id: ToolCallId,
    },
    Usage {
        usage: Usage,
    },
}

pub(super) fn event(raw: &str) -> Result<ModelEvent, Failure> {
    Ok(
        match serde_json::from_str(raw).map_err(|_| Failure::Protocol)? {
            StreamEvent::TextDelta { delta } => ModelEvent::TextDelta { delta },
            StreamEvent::ReasoningDelta { delta } => ModelEvent::ReasoningDelta { delta },
            StreamEvent::ToolCallStart {
                tool_call_id,
                tool_name,
            } => ModelEvent::ToolCallStart {
                tool_call_id,
                tool_name,
            },
            StreamEvent::ToolCallArgumentsDelta {
                tool_call_id,
                delta,
            } => ModelEvent::ToolCallArgumentsDelta {
                tool_call_id,
                delta,
            },
            StreamEvent::ToolCallEnd { tool_call_id } => ModelEvent::ToolCallEnd { tool_call_id },
            StreamEvent::Usage { usage } => ModelEvent::Usage { usage },
        },
    )
}

pub(super) fn finish(raw: &str) -> Result<ModelEvent, Failure> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Finish {
        finish_reason: ModelFinishReason,
    }
    if !raw.starts_with('{') {
        return Err(Failure::Protocol);
    }
    let result: Finish = serde_json::from_str(raw).map_err(|_| Failure::Protocol)?;
    Ok(ModelEvent::Finish {
        reason: result.finish_reason,
    })
}

pub(super) fn failure(id: &str, failure: Failure, delivered: bool) -> ModelError {
    let delivery = if delivered {
        DeliveryState::Started
    } else {
        DeliveryState::Unknown
    };
    let Failure::Remote(remote) = failure else {
        let kind = match failure {
            Failure::Protocol | Failure::Oversized => K::Unavailable,
            _ => K::TransportUnavailable,
        };
        return ModelError::permanent(
            kind,
            delivery,
            DiagnosticSummary::new(Text::new(failure.to_string()), false)
                .expect("static failure message"),
        );
    };
    let delivery = match remote.delivery_state.as_deref() {
        Some("not_started") if !delivered => DeliveryState::NotStarted,
        Some("started") => DeliveryState::Started,
        _ => delivery,
    };
    let kind = remote_kind(&remote);
    let retry_after = remote.retry_after_ms.map(Duration::from_millis);
    let diagnostic =
        DiagnosticSummary::new(Text::new(super::fault::remote_message(id, &remote)), false)
            .expect("sanitized extension message");
    let transient = matches!(
        kind,
        K::RateLimited | K::ProviderUnavailable | K::TransportUnavailable | K::Unavailable
    );
    let error =
        if delivery == DeliveryState::NotStarted && transient && remote.retryable != Some(false) {
            ModelError::not_started(kind, retry_after, diagnostic)
        } else {
            ModelError::permanent(kind, delivery, diagnostic)
        };
    let mut upstream = ModelUpstreamDetails {
        retry_after,
        ..Default::default()
    };
    if let Some(details) = remote.details {
        upstream.http_status = details.http_status;
        upstream.provider_type = details.provider_type;
        upstream.provider_code = details.provider_code;
        upstream.request_id = details.request_id;
    }
    error.with_upstream(upstream)
}

fn remote_kind(remote: &RemoteError) -> K {
    match remote.fault_kind {
        Some(FaultKind::TurnModelUpstreamRateLimited) => K::RateLimited,
        Some(FaultKind::TurnModelUpstreamOverloaded) => K::ProviderUnavailable,
        Some(FaultKind::TurnModelUpstreamQuotaExhausted) => K::QuotaExceeded,
        Some(FaultKind::TurnModelUpstreamAuthenticationFailed) => K::AuthRejected,
        Some(FaultKind::TurnModelStreamInterrupted) => K::StreamInterrupted,
        Some(FaultKind::TurnModelRequestFailed) => K::Unavailable,
        _ => match remote.error_kind {
            Some(
                kind @ (K::InvalidRequest
                | K::Unavailable
                | K::ProviderUnavailable
                | K::AuthRejected
                | K::RateLimited
                | K::QuotaExceeded
                | K::ContextOverflow
                | K::TransportUnavailable
                | K::InvalidProviderResponse
                | K::IncompleteResponse
                | K::StreamInterrupted
                | K::RequestOutcomeUnknown),
            ) => kind,
            _ => K::UpstreamUnclassified,
        },
    }
}
