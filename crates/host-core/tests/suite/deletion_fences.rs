//! Independent deletion acceptance probes using real owners and gated model fixtures.
#![allow(dead_code)]
use futures_util::stream;
use minicore_host_core::team::{AgentTool, TeamManager};
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{
        Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelMessage,
        ModelRequest, ModelStartFuture, ModelStream, ReasoningPreference,
    },
    prompt::DefaultPromptProvider,
    tools::{Tool, ToolContext, ToolExecutionOutcome, ToolInvocation, ToolSet},
};
use serde_json::Value;
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::sync::mpsc;

struct ModelCall {
    source: TurnSource,
    request: ModelRequest,
    events: mpsc::UnboundedSender<ModelEvent>,
}
impl ModelCall {
    fn complete(&self, text: &str) {
        self.events.send(ModelEvent::text_delta(text)).unwrap();
        self.events
            .send(ModelEvent::Finish {
                reason: ModelFinishReason::Stop,
            })
            .unwrap();
    }
    fn tool(&self, id: &str, args: Value) {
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
    fn last_tool_result(&self) -> Value {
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
struct Resources {
    calls: mpsc::UnboundedSender<ModelCall>,
    bindings: mpsc::UnboundedSender<PreparedTurnBinding>,
    scopes: Arc<TeamManager>,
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
        self.bindings.send(binding.clone()).unwrap();
        Box::pin(async move {
            let model = Arc::new(GatedModel {
                descriptor: ModelDescriptor::new(
                    "fixture/model".parse().unwrap(),
                    128000,
                    BTreeSet::from([ReasoningPreference::Auto]),
                    true,
                )
                .unwrap(),
                source: binding.source().clone(),
                calls: self.calls.clone(),
            });
            let mut tools = ToolSet::builder();
            for tool in &config.tools {
                if tool.name == "agent" {
                    tools.register(AgentTool::new(
                        binding.capability(),
                        Arc::clone(&self.scopes),
                    ));
                }
            }
            Ok(BoundResources {
                replay_origin: None,
                execution: ExecutionConfig::new(
                    model,
                    ReasoningPreference::Auto,
                    tools.build().unwrap(),
                    None,
                    Arc::new(DefaultPromptProvider::new(None)),
                )
                .unwrap(),
                options: ExecutionOptions {
                    model_retry_attempts: 1,
                    ..ExecutionOptions::default()
                },
            })
        })
    }
}
struct Fixture {
    directory: tempfile::TempDir,
    host: Arc<Host>,
    connection: ConnectionHandle,
    scopes: Arc<TeamManager>,
    bindings: mpsc::UnboundedReceiver<PreparedTurnBinding>,
    calls: mpsc::UnboundedReceiver<ModelCall>,
}
impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let (calls, called) = mpsc::unbounded_channel();
        let (bindings, bound) = mpsc::unbounded_channel();
        let scopes = TeamManager::new();
        let resources = Arc::new(Resources {
            calls,
            bindings,
            scopes: Arc::clone(&scopes),
        });
        let host = Host::open_persistent(
            directory.path(),
            HostSettings {
                name: "acceptance fences".into(),
            },
            resources,
        )
        .await
        .unwrap();
        let connection = host.connect().unwrap();
        Self {
            directory,
            host,
            connection,
            scopes,
            bindings: bound,
            calls: called,
        }
    }
    async fn agent_with_tools(&self, mode: StorageMode, agent_tool: bool) -> SessionRef {
        let mut config = AgentConfig::default();
        if agent_tool {
            config.session_defaults.tools = vec![ToolBinding {
                name: "agent".into(),
            }];
        }
        let receipt = self
            .host
            .create_agent_async(
                &self.connection.caller(),
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: "fence fixture".into(),
                    mode,
                    config,
                    initial_message: None,
                },
            )
            .await
            .unwrap();
        SessionRef {
            agent_id: receipt.agent_id.unwrap(),
            session_id: receipt.session_id.unwrap(),
        }
    }
    async fn agent(&self, mode: StorageMode) -> SessionRef {
        self.agent_with_tools(mode, false).await
    }
    fn send(&self, target: &SessionRef, message: MessageInput) {
        self.host
            .send(
                &self.connection.caller(),
                SendMessage::new(message, target.clone()),
            )
            .unwrap();
    }
    async fn delegated_calls(&mut self, parent: &SessionRef) -> (ModelCall, ModelCall) {
        let first = recv(&mut self.calls).await;
        let second = recv(&mut self.calls).await;
        if first.source.session == *parent {
            (first, second)
        } else {
            (second, first)
        }
    }
    async fn stop(&self) {
        self.host
            .shutdown(
                &self.connection.caller(),
                HostShutdownRequest {
                    operation_id: OperationId::new().unwrap(),
                    strategy: HostShutdownStrategy::Force,
                },
            )
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.host.info(&self.connection.caller()).unwrap().lifecycle
                != HostLifecycle::Stopped
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual owners must settle before fixture cleanup");
        assert!(self.directory.path().is_dir());
    }
}
fn input(mode: MessageMode) -> MessageInput {
    MessageInput {
        message_id: MessageId::new().unwrap(),
        mode,
        text: "delegated fixture input".into(),
        in_reply_to: None,
    }
}
async fn recv<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("owner must progress")
        .expect("sender alive")
}

// No yield may occur between deletion acceptance and the rejected operation.
// Current-thread Tokio keeps the accepted async delete worker queued in that gap.
#[tokio::test(flavor = "current_thread")]
async fn session_delete_acceptance_expires_bound_capability_synchronously() {
    let mut f = Fixture::new().await;
    let source = f.agent(StorageMode::Persistent).await;
    let target = f.agent(StorageMode::Persistent).await;
    f.send(&source, input(MessageMode::FollowUp));
    let cap = recv(&mut f.bindings).await.capability();
    let _running_model = recv(&mut f.calls).await;
    assert!(cap.check_active().is_ok());
    let receipt = f
        .host
        .session_delete(
            &f.connection.caller(),
            SessionDeleteRequest {
                binding: BindingExpectation::Current {},
                target: source.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
                close: true,
            },
        )
        .unwrap();
    assert_eq!(receipt.result.lifecycle, SessionCloseLifecycle::Closing);
    let outcome = cap.send(SendMessage::new(
        input(MessageMode::FollowUp),
        target.clone(),
    ));
    assert_eq!(
        outcome.unwrap_err().kind(),
        Some(FaultKind::HostAccessInvalid)
    );
    assert!(
        f.host
            .input_list(&f.connection.caller(), &SessionTarget::from(&target))
            .unwrap()
            .next_turn
            .is_empty()
    );
    f.stop().await;
}

async fn root_delete_seals_descendant_scope(delete_agent: bool) {
    let mut f = Fixture::new().await;
    let root = f.agent_with_tools(StorageMode::Persistent, true).await;
    let lead_agent_seed = if delete_agent {
        Some(f.agent_with_tools(StorageMode::Persistent, true).await)
    } else {
        None
    };
    f.send(&root, input(MessageMode::FollowUp));
    let cap = recv(&mut f.bindings).await.capability();
    let root_model = recv(&mut f.calls).await;
    let mut create_lead = serde_json::json!({
        "action": "create",
        "member": "lead",
        "text": "coordinate team",
        "allow_delegation": true,
        "mode": "persistent"
    });
    if let Some(seed) = &lead_agent_seed {
        create_lead["agent"] = serde_json::json!(seed.agent_id);
    }
    root_model.tool("create-lead", create_lead);
    let (_root_after, lead_model) = f.delegated_calls(&root).await;
    let lead_cap = recv(&mut f.bindings).await.capability();
    let lead = lead_model.source.session.clone();
    let lead_agent = AgentRef {
        host_id: cap.source().host_id.clone(),
        agent_id: lead.agent_id.clone(),
    };
    let before_sessions: std::collections::BTreeSet<_> = f
        .host
        .sessions(&f.connection.caller(), &lead_agent)
        .unwrap()
        .into_iter()
        .map(|s| s.id)
        .collect();
    if delete_agent {
        f.host
            .agent_delete(
                &f.connection.caller(),
                AgentDeleteRequest {
                    target: AgentRef {
                        host_id: cap.source().host_id.clone(),
                        agent_id: root.agent_id.clone(),
                    },
                    operation_id: OperationId::new().unwrap(),
                    scope: AgentDeleteScope::Sessions {
                        session_ids: vec![root.session_id.clone()],
                        close: true,
                    },
                },
            )
            .unwrap();
    } else {
        f.host
            .session_delete(
                &f.connection.caller(),
                SessionDeleteRequest {
                    binding: BindingExpectation::Current {},
                    target: root.session_id.clone().into(),
                    operation_id: OperationId::new().unwrap(),
                    close: true,
                },
            )
            .unwrap();
    }
    // Descendant lead is still active, but its scope is sealed synchronously
    // with zero Tokio yields before any async delete/cleanup task runs.
    assert!(lead_cap.check_active().is_ok());
    let tool = AgentTool::new(lead_cap.clone(), Arc::clone(&f.scopes));
    let invocation = ToolInvocation::new(
        "create-grandchild".parse().unwrap(),
        "agent".parse().unwrap(),
        serde_json::json!({
            "action": "create",
            "member": "grandchild",
            "text": "should be rejected"
        }),
    )
    .unwrap();
    let context = ToolContext::new(
        tokio_util::sync::CancellationToken::new(),
        std::time::Instant::now() + Duration::from_secs(5),
    );
    let outcome = tokio::time::timeout(Duration::from_secs(5), tool.execute(invocation, context))
        .await
        .expect("sealed scope rejection must settle promptly")
        .unwrap();
    let output = match outcome {
        ToolExecutionOutcome::Completed(output) | ToolExecutionOutcome::Failed(output) => output,
    };
    let payload: Value = serde_json::from_str(output.content().as_str()).unwrap();
    assert!(
        payload["error"].is_object(),
        "post-delete descendant delegation must be rejected: {payload}"
    );
    let after_sessions: std::collections::BTreeSet<_> = f
        .host
        .sessions(&f.connection.caller(), &lead_agent)
        .unwrap()
        .into_iter()
        .map(|s| s.id)
        .collect();
    assert!(
        after_sessions.is_subset(&before_sessions) && after_sessions.contains(&lead.session_id),
        "sealed scope must not create a grandchild session: before={before_sessions:?} after={after_sessions:?}"
    );
    // Background root-close cleanup may also cancel `lead`'s model stream.
    let _ = lead_model
        .events
        .send(ModelEvent::text_delta("lead settled"));
    let _ = lead_model.events.send(ModelEvent::Finish {
        reason: ModelFinishReason::Stop,
    });
    f.stop().await;
}

#[tokio::test(flavor = "current_thread")]
async fn root_session_delete_acceptance_seals_descendant_scope_synchronously() {
    root_delete_seals_descendant_scope(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn root_agent_delete_acceptance_seals_descendant_scope_synchronously() {
    root_delete_seals_descendant_scope(true).await;
}

#[tokio::test(flavor = "current_thread")]
async fn agent_delete_acceptance_expires_every_owned_turn_capability_synchronously() {
    let mut f = Fixture::new().await;
    let source = f.agent(StorageMode::Persistent).await;
    let target = f.agent(StorageMode::Persistent).await;
    let agent = AgentRef {
        host_id: f.host.info(&f.connection.caller()).unwrap().host_id,
        agent_id: source.agent_id.clone(),
    };
    let sibling = f
        .host
        .create_session_async(
            &f.connection.caller(),
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: agent.clone(),
                mode: Some(StorageMode::Persistent),
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let sibling = SessionRef {
        agent_id: source.agent_id.clone(),
        session_id: sibling.session_id.unwrap(),
    };
    let mut caps = Vec::new();
    let mut running_models = Vec::new();
    for session in [&source, &sibling] {
        f.send(session, input(MessageMode::FollowUp));
        caps.push(recv(&mut f.bindings).await.capability());
        running_models.push(recv(&mut f.calls).await);
    }
    let receipt = f
        .host
        .agent_delete(
            &f.connection.caller(),
            AgentDeleteRequest {
                target: agent.clone(),
                operation_id: OperationId::new().unwrap(),
                scope: AgentDeleteScope::Sessions {
                    session_ids: vec![source.session_id, sibling.session_id],
                    close: true,
                },
            },
        )
        .unwrap();
    assert_eq!(receipt.result.lifecycle, AgentDeleteLifecycle::Retiring);
    for cap in caps {
        let outcome = cap.send(SendMessage::new(
            input(MessageMode::FollowUp),
            target.clone(),
        ));
        assert_eq!(
            outcome.unwrap_err().kind(),
            Some(FaultKind::HostAccessInvalid)
        );
    }
    assert!(
        f.host
            .input_list(&f.connection.caller(), &SessionTarget::from(&target))
            .unwrap()
            .next_turn
            .is_empty()
    );
    f.stop().await;
}

async fn unbound_memory_deletion_disposes_input(delete_agent: bool) {
    let mut f = Fixture::new().await;
    let parent = f.agent_with_tools(StorageMode::Persistent, true).await;
    let worker_agent = if delete_agent {
        Some(f.agent(StorageMode::Persistent).await)
    } else {
        None
    };
    f.send(&parent, input(MessageMode::FollowUp));
    let cap = recv(&mut f.bindings).await.capability();
    let parent_model = recv(&mut f.calls).await;
    let mut args = serde_json::json!({
        "action": "create",
        "member": "worker",
        "mode": "memory",
        "text": "short-lived child task"
    });
    if let Some(target_agent) = &worker_agent {
        args["agent"] = serde_json::json!(target_agent.agent_id);
    }
    parent_model.tool("create-worker", args);
    let (parent_after, child_model) = f.delegated_calls(&parent).await;
    let child = child_model.source.session.clone();
    let _child_binding = recv(&mut f.bindings).await;
    if let Some(target_agent) = worker_agent {
        f.host
            .agent_delete(
                &f.connection.caller(),
                AgentDeleteRequest {
                    target: AgentRef {
                        host_id: cap.source().host_id.clone(),
                        agent_id: child.agent_id.clone(),
                    },
                    operation_id: OperationId::new().unwrap(),
                    scope: AgentDeleteScope::Sessions {
                        session_ids: vec![target_agent.session_id, child.session_id.clone()],
                        close: true,
                    },
                },
            )
            .unwrap();
    } else {
        f.host
            .session_delete(
                &f.connection.caller(),
                SessionDeleteRequest {
                    binding: BindingExpectation::Current {},
                    target: child.session_id.clone().into(),
                    operation_id: OperationId::new().unwrap(),
                    close: true,
                },
            )
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while f
            .host
            .session_info(&f.connection.caller(), &SessionTarget::from(&child))
            .is_ok()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("deleted memory child must not strand deletion in Pending");
    parent_after.complete("parent done");
    f.stop().await;
}

#[tokio::test(flavor = "current_thread")]
async fn session_delete_disposes_unbound_memory_delegation_before_closed() {
    unbound_memory_deletion_disposes_input(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn agent_delete_disposes_unbound_memory_delegation_before_closed() {
    unbound_memory_deletion_disposes_input(true).await;
}
