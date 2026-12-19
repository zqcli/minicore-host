//! Prepared model variants and extension usage attribution.
use super::resolver::session_invalid;
use minicore_host_protocol::{AgentSource, Fault, ModelRef};
use minicore_host_provider::{OpenAiChatModel, OpenAiResponsesModel, OutboundTransport};
use minicore_host_runtime::model::{
    Model, ModelCallContext, ModelDescriptor, ModelRequest, ModelStartFuture, ModelUsageSource,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
};

/// Project the immutable catalog only when a prompt actually needs model names.
pub(super) struct ModelCatalog {
    entries: BTreeMap<ModelRef, PreparedModel>,
    names: OnceLock<Arc<[String]>>,
}

impl ModelCatalog {
    pub(super) fn new(entries: BTreeMap<ModelRef, PreparedModel>) -> Self {
        Self {
            entries,
            names: OnceLock::new(),
        }
    }
    pub(super) fn get(&self, model: &ModelRef) -> Option<&PreparedModel> {
        self.entries.get(model)
    }
    pub(super) fn names(&self) -> &Arc<[String]> {
        self.names
            .get_or_init(|| self.entries.keys().map(|m| m.as_str().to_owned()).collect())
    }
}

struct BoundExtensionModel {
    model: Arc<dyn Model>,
    source: ModelUsageSource,
}

impl Model for BoundExtensionModel {
    fn descriptor(&self) -> &ModelDescriptor {
        self.model.descriptor()
    }

    fn usage_source(&self) -> Option<&ModelUsageSource> {
        Some(&self.source)
    }

    fn start<'a>(
        &'a self,
        request: ModelRequest,
        context: ModelCallContext,
    ) -> ModelStartFuture<'a> {
        self.model.start(request, context)
    }
}

pub(super) enum PreparedModel {
    Extension(Arc<dyn Model>),
    Chat(Arc<OpenAiChatModel>),
    Responses(Arc<OpenAiResponsesModel>),
    External {
        source: AgentSource,
        descriptor: ModelDescriptor,
        provider: String,
        provider_model: String,
    },
}

impl PreparedModel {
    pub(super) fn bind_extension(
        factory: &dyn crate::extensions::ModelProvider,
        provider_model: &str,
        descriptor: ModelDescriptor,
        source: ModelUsageSource,
    ) -> Result<Self, Fault> {
        let model = factory.bind(provider_model, descriptor.clone(), source.clone())?;
        if model.descriptor() != &descriptor {
            return Err(crate::config::invalid(
                "extension returned a mismatched model descriptor",
            ));
        }
        Ok(Self::Extension(Arc::new(BoundExtensionModel {
            model,
            source,
        })))
    }

    pub(super) fn required_agent_source(&self) -> Option<&AgentSource> {
        match self {
            Self::Chat(_) | Self::Responses(_) | Self::Extension(_) => None,
            Self::External { source, .. } => Some(source),
        }
    }

    pub(super) fn as_model(&self) -> Result<Arc<dyn Model>, Fault> {
        match self {
            Self::Chat(model) => Ok(Arc::clone(model) as Arc<dyn Model>),
            Self::Extension(model) => Ok(model.clone()),
            Self::Responses(model) => Ok(Arc::clone(model) as Arc<dyn Model>),
            Self::External {
                source,
                descriptor,
                provider,
                ..
            } => Err(session_invalid(format!(
                "model {} uses external agent provider {:?} and requires an agent with source {:?}",
                descriptor.model_ref,
                provider,
                source.as_str()
            ))),
        }
    }

    pub(super) fn descriptor(&self) -> &ModelDescriptor {
        match self {
            Self::Chat(model) => model.descriptor(),
            Self::Extension(model) => model.descriptor(),
            Self::Responses(model) => model.descriptor(),
            Self::External { descriptor, .. } => descriptor,
        }
    }

    pub(super) fn with_outbound(
        &self,
        outbound: OutboundTransport,
    ) -> Result<Arc<dyn Model>, Fault> {
        match self {
            Self::Chat(model) => model
                .with_outbound(outbound)
                .map(|client| Arc::new(client) as Arc<dyn Model>)
                .map_err(|err| session_invalid(format!("network override failed: {err}"))),
            Self::Responses(model) => model
                .with_outbound(outbound)
                .map(|client| Arc::new(client) as Arc<dyn Model>)
                .map_err(|err| session_invalid(format!("network override failed: {err}"))),
            Self::External { .. } | Self::Extension(_) => Err(session_invalid(
                "non-HTTP model cannot bind an outbound transport",
            )),
        }
    }
}
