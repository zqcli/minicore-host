//! Real Host/Runtime owner fixture with an explicit gated model test double.
use futures_util::stream;
use minicore_host_core::{AgentTool, CollaborationRegistry, TurnCapability};
use minicore_host_core::{
    BoundResources, ConnectionHandle, Host, HostConfig, PreparedHostConfiguration,
    PreparedTurnBinding, ResourceFuture, ResourceResolver, TurnSource,
};
use minicore_host_protocol::*;
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{
        Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelMessage,
        ModelRequest, ModelStartFuture, ModelStream, ReasoningPreference,
    },
    prompt::DefaultPromptProvider,
    tools::ToolSet,
};
use serde_json::Value;
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::sync::mpsc;

pub(crate) struct ModelCall {
    pub(crate) source: TurnSource,
    pub(crate) capability: TurnCapability,
    pub(crate) collaboration: Arc<CollaborationRegistry>,
    pub(crate) model: ModelRef,
    pub(crate) request: ModelRequest,
    pub(crate) events: mpsc::UnboundedSender<ModelEvent>,
}
impl ModelCall {
    pub(crate) fn complete(&self, text: &str) {
        self.events.send(ModelEvent::text_delta(text)).unwrap();
        self.events
            .send(ModelEvent::Finish {
                reason: ModelFinishReason::Stop,
            })
            .unwrap();
    }
    pub(crate) fn tool(&self, id: &str, args: Value) {
        self.events
            .send(ModelEvent::ToolCallStart {
                tool_call_id: id.parse().unwrap(),
                tool_name: "agent".parse().unwrap(),
            })
            .unwrap();
        self.events
            .send(ModelEvent::tool_call_arguments_delta(
                id.parse().unwrap(),
                args.to_string(),
            ))
            .unwrap();
        self.events
            .send(ModelEvent::ToolCallEnd {
                tool_call_id: id.parse().unwrap(),
            })
            .unwrap();
        self.events
            .send(ModelEvent::Finish {
                reason: ModelFinishReason::ToolCalls,
            })
            .unwrap();
    }
    pub(crate) fn last_tool_result(&self) -> Value {
        self.request
            .messages()
            .iter()
            .rev()
            .find_map(|message| {
                if let ModelMessage::Tool { output, .. } = message {
                    Some(serde_json::from_str(output.content().as_str()).unwrap())
                } else {
                    None
                }
            })
            .expect("actual Runtime ToolResult")
    }
}
struct GatedModel {
    descriptor: ModelDescriptor,
    source: TurnSource,
    capability: TurnCapability,
    collaboration: Arc<CollaborationRegistry>,
    calls: mpsc::UnboundedSender<ModelCall>,
}
impl Model for GatedModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn start<'a>(&'a self, request: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        let (events, rx) = mpsc::unbounded_channel();
        self.calls
            .send(ModelCall {
                source: self.source.clone(),
                capability: self.capability.clone(),
                collaboration: self.collaboration.clone(),
                model: self.descriptor.model_ref.clone(),
                request,
                events,
            })
            .unwrap();
        Box::pin(async move {
            Ok(
                Box::pin(stream::unfold((rx, false), |(mut rx, done)| async move {
                    if done {
                        None
                    } else {
                        rx.recv().await.map(|event| {
                            let done = matches!(event, ModelEvent::Finish { .. });
                            (Ok(event), (rx, done))
                        })
                    }
                })) as ModelStream,
            )
        })
    }
}
pub(crate) struct Resources {
    pub(crate) calls: mpsc::UnboundedSender<ModelCall>,
}
impl ResourceResolver for Resources {
    fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
        Ok(())
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        panic!("real prepared Turn binding required")
    }
    fn resolve_for_turn<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> ResourceFuture<'a> {
        Box::pin(async move {
            let model = Arc::new(GatedModel {
                descriptor: ModelDescriptor::new(
                    config.model.clone(),
                    128000,
                    BTreeSet::from([ReasoningPreference::Auto, config.reasoning]),
                    true,
                )
                .unwrap(),
                source: binding.source().clone(),
                capability: binding.capability(),
                collaboration: binding.collaboration()?,
                calls: self.calls.clone(),
            });
            let mut builder = ToolSet::builder();
            for tool in &config.tools {
                if tool.name == "agent" {
                    builder.register(AgentTool::new(
                        binding.capability(),
                        binding.collaboration()?,
                    ));
                } else {
                    return Err(Fault::new(
                        FaultKind::SessionResourceMissing,
                        format!("unknown tool {}", tool.name),
                    ));
                }
            }
            let tools = builder
                .build()
                .map_err(|error| Fault::new(FaultKind::SessionConfigInvalid, error.to_string()))?;
            Ok(BoundResources {
                replay_origin: None,
                execution: ExecutionConfig::new(
                    model,
                    config.reasoning,
                    tools,
                    None,
                    Arc::new(DefaultPromptProvider::new(None)),
                )
                .unwrap(),
                options: ExecutionOptions::default(),
            })
        })
    }
}
pub(crate) struct Fixture {
    pub(crate) host: Arc<Host>,
    pub(crate) connection: ConnectionHandle,
    pub(crate) calls: mpsc::UnboundedReceiver<ModelCall>,
}
impl Fixture {
    pub(crate) fn new() -> Self {
        Self::with_configuration(HostConfig::default()).0
    }
    pub(crate) fn with_configuration(config: HostConfig) -> (Self, Arc<Resources>) {
        let (calls, called) = mpsc::unbounded_channel();
        let resources = Arc::new(Resources { calls });
        let candidate =
            PreparedHostConfiguration::new(config, resources.clone(), Vec::new(), None).unwrap();
        let host = Host::memory_configured(candidate).unwrap();
        let connection = host.connect().unwrap();
        (
            Self {
                host,
                connection,
                calls: called,
            },
            resources,
        )
    }
    pub(crate) fn send(&self, target: &SessionRef, text: &str) -> MessageId {
        let message = MessageInput {
            message_id: MessageId::new().unwrap(),
            mode: MessageMode::FollowUp,
            text: text.into(),
            in_reply_to: None,
        };
        self.host
            .send(
                &self.connection.caller(),
                SendMessage::new(message.clone(), target.clone()),
            )
            .unwrap();
        message.message_id
    }
    pub(crate) async fn next(&mut self, session: &SessionRef) -> ModelCall {
        let call = tokio::time::timeout(Duration::from_secs(5), self.calls.recv())
            .await
            .expect("actual owner must progress")
            .unwrap();
        assert_eq!(&call.source.session, session);
        call
    }
    pub(crate) async fn delegated_calls(&mut self, parent: &SessionRef) -> (ModelCall, ModelCall) {
        let (first, second) = tokio::time::timeout(Duration::from_secs(5), async {
            (
                self.calls.recv().await.unwrap(),
                self.calls.recv().await.unwrap(),
            )
        })
        .await
        .expect("accepted startup and child must both reach their model");
        let (parent_call, child_call) = if first.source.session == *parent {
            (first, second)
        } else {
            (second, first)
        };
        assert_eq!(parent_call.source.session, *parent);
        assert_ne!(child_call.source.session, *parent);
        (parent_call, child_call)
    }
    pub(crate) async fn finished(&self, source: &TurnSource) {
        crate::support::wait_turn(
            &self.host,
            &self.connection.caller(),
            &source.session,
            &source.turn.turn_id,
        )
        .await
        .unwrap();
    }
}
