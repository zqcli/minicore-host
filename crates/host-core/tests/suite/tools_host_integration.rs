//! Production Host owners and Runtime. Only the model is a scripted fixture.
use crate::support::input_context;
use futures_util::{StreamExt, stream};
use minicore_host_core::team::{AgentTool, TeamManager};
use minicore_host_core::{
    BoundResources, HistoryItemData, Host, PreparedTurnBinding, ResourceFuture, ResourceResolver,
};
use minicore_host_protocol::*;
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{
        Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelMessage,
        ModelRequest, ModelStartFuture, ModelStream, ReasoningPreference as RuntimeReasoning,
    },
    prompt::DefaultPromptProvider,
    tools::ToolSet,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc};

struct FixtureModel {
    descriptor: ModelDescriptor,
    agent: Mutex<Option<AgentRef>>,
    round: AtomicUsize,
    five_actions: bool,
    close_gate: Option<Arc<Semaphore>>,
    child_mode: StorageMode,
    child: Mutex<Option<SessionRef>>,
    child_gate: Arc<Semaphore>,
    calls: mpsc::UnboundedSender<(usize, ModelRequest)>,
}
impl Model for FixtureModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn start<'a>(&'a self, request: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        let is_child = request.messages().iter().any(
            |message| matches!(message,ModelMessage::User(text) if input_context::decode(text).1=="child work"),
        );
        if is_child {
            let gate = Arc::clone(&self.child_gate);
            self.calls.send((usize::MAX, request)).unwrap();
            return Box::pin(async move {
                let events = stream::once(async move {
                    gate.acquire().await.unwrap().forget();
                    stream::iter([
                        Ok(ModelEvent::text_delta("actual child result")),
                        Ok(ModelEvent::Finish {
                            reason: ModelFinishReason::Stop,
                        }),
                    ])
                })
                .flatten();
                Ok(Box::pin(events) as ModelStream)
            });
        }
        let round = self.round.fetch_add(1, Ordering::AcqRel);
        let prior = request
            .messages()
            .iter()
            .rev()
            .find_map(|message| match message {
                ModelMessage::Tool { output, .. } => {
                    serde_json::from_str::<Value>(output.content().as_str()).ok()
                }
                _ => None,
            });
        self.calls.send((round, request)).unwrap();
        let events = if self.close_gate.is_some() && round == 1 {
            let call = "close-root".parse().unwrap();
            vec![
                ModelEvent::ToolCallStart {
                    tool_call_id: call,
                    tool_name: "agent".parse().unwrap(),
                },
                ModelEvent::tool_call_arguments_delta(
                    "close-root".parse().unwrap(),
                    json!({"action":"control","command":"close","scope":true}).to_string(),
                ),
                ModelEvent::ToolCallEnd {
                    tool_call_id: "close-root".parse().unwrap(),
                },
                ModelEvent::Finish {
                    reason: ModelFinishReason::ToolCalls,
                },
            ]
        } else if self.five_actions && round < 5 {
            if round == 1 {
                let prior = prior.unwrap();
                *self.child.lock().unwrap() = Some(SessionRef {
                    agent_id: serde_json::from_value(prior["agent_id"].clone()).unwrap(),
                    session_id: serde_json::from_value(prior["session_id"].clone()).unwrap(),
                });
            }
            let arguments = match round {
                0 => {
                    json!({"action":"create","member":"worker","mode":"memory","text":"child work"})
                }
                1 => {
                    json!({"action":"wait","members":["worker"]})
                }
                2 => {
                    json!({"action":"inspect","member":"worker"})
                }
                3 => {
                    json!({"action":"send","member":"worker","text":"follow up after inspect"})
                }
                4 => {
                    json!({"action":"control","command":"close","member":"worker"})
                }
                _ => unreachable!(),
            };
            let call = format!("action-{round}").parse().unwrap();
            vec![
                ModelEvent::ToolCallStart {
                    tool_call_id: call,
                    tool_name: "agent".parse().unwrap(),
                },
                ModelEvent::tool_call_arguments_delta(
                    format!("action-{round}").parse().unwrap(),
                    arguments.to_string(),
                ),
                ModelEvent::ToolCallEnd {
                    tool_call_id: format!("action-{round}").parse().unwrap(),
                },
                ModelEvent::Finish {
                    reason: ModelFinishReason::ToolCalls,
                },
            ]
        } else if !self.five_actions && (round == 0 || (self.close_gate.is_some() && round == 3)) {
            let call_id = if round == 0 {
                "upstream-delegate"
            } else {
                "second-delegate"
            };
            let call = call_id.parse().unwrap();
            let arguments = json!({"action":"create","member":"child-work","mode":self.child_mode,"text":"child work"});
            vec![
                ModelEvent::ToolCallStart {
                    tool_call_id: call,
                    tool_name: "agent".parse().unwrap(),
                },
                ModelEvent::tool_call_arguments_delta(
                    call_id.parse().unwrap(),
                    arguments.to_string(),
                ),
                ModelEvent::ToolCallEnd {
                    tool_call_id: call_id.parse().unwrap(),
                },
                ModelEvent::Finish {
                    reason: ModelFinishReason::ToolCalls,
                },
            ]
        } else {
            vec![
                ModelEvent::text_delta(if round == 1 {
                    "launch accepted"
                } else {
                    "received child result"
                }),
                ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                },
            ]
        };
        Box::pin(async move {
            if round == 1
                && let Some(gate) = &self.close_gate
            {
                gate.acquire().await.unwrap().forget();
            }
            Ok(Box::pin(stream::iter(events.into_iter().map(Ok))) as ModelStream)
        })
    }
}
struct Resources {
    model: Arc<FixtureModel>,
    scopes: Arc<TeamManager>,
}
impl ResourceResolver for Resources {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        config
            .validate()
            .map_err(|error| Fault::new(FaultKind::SessionConfigInvalid, error.to_string()))
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            Ok(BoundResources {
                replay_origin: None,
                execution: ExecutionConfig::new(
                    self.model.clone(),
                    RuntimeReasoning::Auto,
                    ToolSet::default(),
                    None,
                    Arc::new(DefaultPromptProvider::new(None)),
                )
                .unwrap(),
                options: ExecutionOptions::default(),
            })
        })
    }
    fn resolve_for_turn<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> ResourceFuture<'a> {
        Box::pin(async move {
            let mut bound = self.resolve(config).await?;
            let mut builder = ToolSet::builder();
            for tool in &config.tools {
                if tool.name == "agent" {
                    builder.register(AgentTool::new(
                        binding.capability(),
                        Arc::clone(&self.scopes),
                    ));
                } else {
                    return Err(Fault::new(
                        FaultKind::SessionResourceMissing,
                        format!("unknown tool {}", tool.name),
                    ));
                }
            }
            let selected = builder
                .build()
                .map_err(|error| Fault::new(FaultKind::SessionConfigInvalid, error.to_string()))?;
            bound.execution = ExecutionConfig::new(
                self.model.clone(),
                RuntimeReasoning::Auto,
                selected,
                None,
                Arc::new(DefaultPromptProvider::new(None)),
            )
            .unwrap();
            Ok(bound)
        })
    }
}
async fn settled(
    host: &Host,
    caller: &minicore_host_core::CallerContext,
    target: &SessionRef,
    count: usize,
) -> Vec<minicore_host_core::TurnInfo> {
    crate::support::settled_turn_infos(host, caller, target, count).await
}
#[tokio::test]
async fn real_host_delegation_survives_parent_turn_and_client_disconnect() {
    run_host_delegation(false, false).await;
}
async fn run_host_delegation(delete_persistent: bool, delete_root: bool) {
    let (calls, mut requests) = mpsc::unbounded_channel();
    let gate = Arc::new(Semaphore::new(0));
    let model = Arc::new(FixtureModel {
        descriptor: ModelDescriptor::new(
            "fixture/model".parse().unwrap(),
            128000,
            BTreeSet::from([RuntimeReasoning::Auto]),
            true,
        )
        .unwrap(),
        agent: Mutex::new(None),
        round: AtomicUsize::new(0),
        five_actions: false,
        close_gate: None,
        child_mode: if delete_persistent {
            StorageMode::Persistent
        } else {
            StorageMode::Memory
        },
        child: Mutex::new(None),
        child_gate: Arc::clone(&gate),
        calls,
    });
    let resources = Arc::new(Resources {
        model: Arc::clone(&model),
        scopes: TeamManager::new(),
    });
    let directory =
        std::env::temp_dir().join(format!("task051-delegation-{}", SessionId::new().unwrap()));
    let host = if delete_persistent {
        std::fs::create_dir(&directory).unwrap();
        Host::open_persistent(
            &directory,
            minicore_host_core::HostSettings {
                name: "explicit deletion fixture".into(),
            },
            resources.clone(),
        )
        .await
        .unwrap()
    } else {
        Host::memory(resources.clone()).unwrap()
    };
    let connection = host.connect().unwrap();
    let mut config = AgentConfig::default();
    config.role.name = "Source role".into();
    config.role.instructions = "Preserved source instructions, not the task text".into();
    config.session_defaults.model = "fixture/model".parse().unwrap();
    config.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    let created = host
        .create_agent_async(
            &connection.caller(),
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "root".into(),
                mode: if delete_persistent {
                    StorageMode::Persistent
                } else {
                    StorageMode::Memory
                },
                config,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let root = SessionRef {
        agent_id: created.agent_id.clone().unwrap(),
        session_id: created.session_id.unwrap(),
    };
    *model.agent.lock().unwrap() = Some(AgentRef {
        host_id: created.host_id,
        agent_id: root.agent_id.clone(),
    });
    host.send(
        &connection.caller(),
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: "root work".into(),
                in_reply_to: None,
            },
            root.clone(),
        ),
    )
    .unwrap();
    let child_request = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (round, request) = requests.recv().await.unwrap();
            if round == usize::MAX {
                break request;
            }
        }
    })
    .await
    .unwrap();
    let turns = settled(&host, &connection.caller(), &root, 1).await;
    let parent = host
        .turn_result_snapshot(
            &connection.caller(),
            &SessionTarget::from(&root),
            &turns[0].id,
        )
        .await
        .unwrap();
    let tool = parent
        .history()
        .into_iter()
        .find_map(|row| match &row.item {
            HistoryItemData::ToolResult {
                tool_call_id,
                result,
                ..
            } => Some((tool_call_id.clone(), result.clone())),
            _ => None,
        })
        .unwrap();
    assert_eq!(tool.0.as_str(), "upstream-delegate");
    let launch: Value = serde_json::from_str(tool.1.output.content().as_str()).unwrap();
    assert_eq!(launch["result"]["accepted"]["delivery"], "accepted");
    let (context, body) = child_request
        .messages()
        .iter()
        .find_map(|message| {
            let ModelMessage::User(text) = message else {
                return None;
            };
            Some(input_context::decode(text))
        })
        .unwrap();
    assert_eq!(body, "child work");
    assert!(matches!(
        &context.source,
        MessageSource::Agent {
            source,
            relation: Some(AgentMessageRelation::Parent),
            message_kind: Some(AgentMessageKind::Task),
            ..
        } if source == &root
    ));
    assert_eq!(
        serde_json::to_value(context.message_id).unwrap(),
        launch["message_id"]
    );
    assert!(context.in_reply_to.is_none());
    let child = SessionRef {
        agent_id: serde_json::from_value(launch["agent_id"].clone()).unwrap(),
        session_id: serde_json::from_value(launch["session_id"].clone()).unwrap(),
    };
    assert_ne!(root, child);
    assert!(
        host.session_state(&connection.caller(), &SessionTarget::from(&child))
            .unwrap()
            .data
            .active_turn_id
            .is_some()
    );
    if delete_root && !delete_persistent {
        let agent = model.agent.lock().unwrap().clone().unwrap();
        host.agent_delete(
            &connection.caller(),
            AgentDeleteRequest {
                target: agent.clone(),
                operation_id: OperationId::new().unwrap(),
                scope: AgentDeleteScope::Sessions {
                    session_ids: vec![root.session_id.clone(), child.session_id.clone()],
                    close: true,
                },
            },
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while host.agent_info(&connection.caller(), &agent).is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        return;
    }
    if delete_root {
        host.session_delete(
            &connection.caller(),
            SessionDeleteRequest {
                target: root.session_id.clone().into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                close: true,
            },
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while host
                .session_info(&connection.caller(), &SessionTarget::from(&root))
                .is_ok()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let child_state = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let state = host
                    .session_state(&connection.caller(), &SessionTarget::from(&child))
                    .unwrap();
                if state.data.lifecycle == SessionLifecycle::Closed {
                    return state;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(child_state.data.lifecycle, SessionLifecycle::Closed);
        assert!(child_state.data.deletion.is_none());
        let child_path = directory.join("sessions").join(child.session_id.as_str());
        assert!(child_path.join("session.json").exists());
        assert!(child_path.join("history.jsonl").exists());
        host.shutdown(
            &connection.caller(),
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Force,
            },
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while host.info(&connection.caller()).unwrap().lifecycle != HostLifecycle::Stopped {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        std::fs::remove_dir_all(directory).unwrap();
        return;
    }
    connection.close();
    let replacement = host.connect().unwrap();
    gate.add_permits(1);
    let turns = settled(&host, &replacement.caller(), &root, 2).await;
    let continued = host
        .turn_result_snapshot(
            &replacement.caller(),
            &SessionTarget::from(&root),
            &turns[1].id,
        )
        .await
        .unwrap();
    let notification = continued
        .history()
        .into_iter()
        .find_map(|row| match &row.item {
            HistoryItemData::User { text, .. } if text.starts_with("<delegation-result ") => {
                Some(text.clone())
            }
            _ => None,
        })
        .unwrap();
    assert!(
        notification.starts_with("<delegation-result ")
            && notification.contains(&format!(
                "outcome=\"completed\" session=\"{}\"",
                child.session_id
            )),
        "unexpected XML delegation notification: {notification}"
    );
    assert!(
        notification.ends_with("\nactual child result\n</delegation-result>"),
        "expected raw unescaped body: {notification}"
    );
    let original = host
        .turn_result_snapshot(
            &replacement.caller(),
            &SessionTarget::from(&root),
            &turns[0].id,
        )
        .await
        .unwrap();
    let original_tool = original
        .history()
        .into_iter()
        .find_map(|row| match &row.item {
            HistoryItemData::ToolResult { result, .. } => Some(result),
            _ => None,
        })
        .unwrap();
    assert_eq!(original_tool.output, tool.1.output);
    let rows = host
        .history_read(
            &replacement.caller(),
            &SessionTarget::from(&root),
            &HistoryReadRequest {
                cursor: None,
                limit: 100,
                direction: HistoryDirection::Forward,
            },
        )
        .await
        .unwrap()
        .data
        .items;
    let launch_row = rows.iter().find(|row| matches!(&row.item,
        minicore_host_core::HistoryItemData::ToolResult { tool_call_id, .. } if tool_call_id.as_str() == "upstream-delegate")).unwrap();
    assert_eq!(launch_row.delegations.len(), 1);
    assert_eq!(launch_row.delegations[0].child, child);
    assert_eq!(launch_row.delegations[0].parent, root);
    let notice_row = rows.iter().find(|row| matches!(&row.item,
        minicore_host_core::HistoryItemData::User { in_reply_to: Some(id), .. } if id == &launch_row.delegations[0].task_message_id)).unwrap();
    let terminal = notice_row.delegations[0].clone();
    assert_eq!(terminal.origin, launch_row.delegations[0].origin);
    assert_eq!(terminal.outcome, Some(TurnOutcome::Completed));
    assert!(terminal.terminal_turn_id.is_some());
    let projection = host
        .toolcall_get(
            &replacement.caller(),
            &SessionTarget::from(&root),
            &terminal.origin,
        )
        .unwrap();
    assert_eq!(
        projection.data.state.delegations.as_slice(),
        std::slice::from_ref(&terminal)
    );
    assert_eq!(
        projection.data.state.state,
        minicore_host_core::ToolCallState::Finished
    );
    if delete_persistent {
        // The persistent child retains its own context after completion. Only
        // this explicit deletion closes/removes it, after the parent received
        // both the actual launch ToolResult and completion notification.
        host.session_delete(
            &replacement.caller(),
            SessionDeleteRequest {
                target: child.session_id.clone().into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                close: true,
            },
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if host
                    .session_info(&replacement.caller(), &SessionTarget::from(&child))
                    .is_err()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    } else {
        // Memory delegated children stay open and inspectable in Host memory
        // after completion until Host exits.
        let child_info = host
            .session_info(&replacement.caller(), &SessionTarget::from(&child))
            .unwrap();
        assert_eq!(child_info.mode, StorageMode::Memory);
        let child_history = host
            .history_read(
                &replacement.caller(),
                &SessionTarget::from(&child),
                &HistoryReadRequest {
                    cursor: None,
                    limit: 60,
                    direction: HistoryDirection::Backward,
                },
            )
            .await
            .unwrap();
        assert!(!child_history.data.items.is_empty());
        host.shutdown(
            &replacement.caller(),
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Force,
            },
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while host.info(&replacement.caller()).unwrap().lifecycle != HostLifecycle::Stopped {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            host.session_info(&replacement.caller(), &SessionTarget::from(&child))
                .is_err()
        );
    }
    if delete_persistent {
        let retained = crate::support::all_history(&host, &replacement.caller(), &root)
            .await
            .unwrap();
        assert!(retained.iter().any(|row| matches!(
            &row.item,
            HistoryItemData::ToolResult { result, .. } if result.output == tool.1.output
        )));
        assert!(retained.iter().any(|row| matches!(
            &row.item,
            HistoryItemData::User { text, .. } if text == &notification
        )));
        let child_path = directory.join("sessions").join(child.session_id.as_str());
        assert!(!child_path.exists());
        host.shutdown(
            &replacement.caller(),
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Force,
            },
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while host.info(&replacement.caller()).unwrap().lifecycle != HostLifecycle::Stopped {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(replacement);
        drop(connection);
        drop(host);
        let reopened = Host::open_persistent(
            &directory,
            minicore_host_core::HostSettings {
                name: "typed association cold read".into(),
            },
            resources,
        )
        .await
        .unwrap();
        let reader = reopened.connect().unwrap();
        let cold = reopened
            .history_read(
                &reader.caller(),
                &SessionTarget::from(&root),
                &HistoryReadRequest {
                    cursor: None,
                    limit: 100,
                    direction: HistoryDirection::Forward,
                },
            )
            .await
            .unwrap()
            .data
            .items;
        let mut cold_val = serde_json::to_value(&cold).unwrap();
        let mut rows_val = serde_json::to_value(&rows).unwrap();
        if let Some(launch) = cold_val.as_array_mut().and_then(|items| {
            items
                .iter_mut()
                .find(|r| r["tool_call_id"] == "upstream-delegate")
        }) && let Some(d) = launch["delegations"]
            .as_array_mut()
            .and_then(|d| d.first_mut())
        {
            d["outcome"] = serde_json::Value::Null;
            d["terminal_turn_id"] = serde_json::Value::Null;
        }
        if let Some(launch) = rows_val.as_array_mut().and_then(|items| {
            items
                .iter_mut()
                .find(|r| r["tool_call_id"] == "upstream-delegate")
        }) && let Some(d) = launch["delegations"]
            .as_array_mut()
            .and_then(|d| d.first_mut())
        {
            d["outcome"] = serde_json::Value::Null;
            d["terminal_turn_id"] = serde_json::Value::Null;
        }
        assert_eq!(cold_val, rows_val);
        assert!(
            reopened
                .session_state(&reader.caller(), &SessionTarget::from(&root))
                .unwrap()
                .data
                .delegation
                .is_none()
        );
        assert!(
            reopened
                .session_info(&reader.caller(), &SessionTarget::from(&child))
                .is_err(),
            "recorded anchors never restore removed child history"
        );
        drop(reader);
        drop(reopened);
        // This path was generated and created by this test only.
        std::fs::remove_dir_all(directory).unwrap();
    }
}

#[tokio::test]
async fn all_five_actions_execute_through_real_owners_and_one_runtime_turn() {
    let (calls, mut requests) = mpsc::unbounded_channel();
    let gate = Arc::new(Semaphore::new(0));
    let model = Arc::new(FixtureModel {
        descriptor: ModelDescriptor::new(
            "fixture/model".parse().unwrap(),
            128000,
            BTreeSet::from([RuntimeReasoning::Auto]),
            true,
        )
        .unwrap(),
        agent: Mutex::new(None),
        round: AtomicUsize::new(0),
        five_actions: true,
        close_gate: None,
        child_mode: StorageMode::Memory,
        child: Mutex::new(None),
        child_gate: Arc::clone(&gate),
        calls,
    });
    let host = Host::memory(Arc::new(Resources {
        model: Arc::clone(&model),
        scopes: TeamManager::new(),
    }))
    .unwrap();
    let connection = host.connect().unwrap();
    let mut config = AgentConfig::default();
    config.session_defaults.model = "fixture/model".parse().unwrap();
    config.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    let created = host
        .create_agent_async(
            &connection.caller(),
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "root".into(),
                mode: StorageMode::Memory,
                config,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let root = SessionRef {
        agent_id: created.agent_id.clone().unwrap(),
        session_id: created.session_id.unwrap(),
    };
    *model.agent.lock().unwrap() = Some(AgentRef {
        host_id: created.host_id,
        agent_id: root.agent_id.clone(),
    });
    host.send(
        &connection.caller(),
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: "root work".into(),
                in_reply_to: None,
            },
            root.clone(),
        ),
    )
    .unwrap();
    // Request 1 emits wait; release child after request 1 arrives.
    tokio::time::timeout(Duration::from_secs(5), async {
        while requests.recv().await.unwrap().0 != 1 {}
    })
    .await
    .unwrap();
    gate.add_permits(1);
    let turns = settled(&host, &connection.caller(), &root, 1).await;
    let result = host
        .turn_result_snapshot(
            &connection.caller(),
            &SessionTarget::from(&root),
            &turns[0].id,
        )
        .await
        .unwrap();
    let outputs = result
        .history()
        .into_iter()
        .filter_map(|row| match &row.item {
            HistoryItemData::ToolResult {
                tool_call_id,
                result,
                ..
            } => Some((
                tool_call_id.as_str().to_owned(),
                serde_json::from_str::<Value>(result.output.content().as_str()).unwrap(),
            )),
            _ => None,
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(outputs.len(), 5);
    assert_eq!(outputs["action-0"]["member"], "worker");
    assert!(outputs["action-0"]["session_id"].is_string());
    assert!(
        matches!(
            outputs["action-1"]["status"].as_str(),
            Some("child_settled" | "input_available")
        ),
        "unexpected wait status: {:?}",
        outputs["action-1"]
    );
    assert!(
        outputs["action-2"]["history"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item.to_string().contains("actual child result"))
    );
    assert!(outputs["action-3"]["message_id"].is_string());
    assert_eq!(outputs["action-3"]["result"]["delivery"], "accepted");
    assert!(outputs["action-4"]["session_id"].is_string());
    let child = model.child.lock().unwrap().clone().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if host
                .session_info(&connection.caller(), &SessionTarget::from(&child))
                .is_err()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        host.session_info(&connection.caller(), &SessionTarget::from(&root))
            .unwrap()
            .title
            .is_none()
    );
}

#[tokio::test]
async fn actual_factory_binding_failure_keeps_input_queued_without_a_turn() {
    let (calls, mut requests) = mpsc::unbounded_channel();
    let model = Arc::new(FixtureModel {
        descriptor: ModelDescriptor::new(
            "fixture/model".parse().unwrap(),
            128000,
            BTreeSet::from([RuntimeReasoning::Auto]),
            true,
        )
        .unwrap(),
        agent: Mutex::new(None),
        round: AtomicUsize::new(0),
        five_actions: false,
        close_gate: None,
        child_mode: StorageMode::Memory,
        child: Mutex::new(None),
        child_gate: Arc::new(Semaphore::new(0)),
        calls,
    });
    let host = Host::memory(Arc::new(Resources {
        model,
        scopes: TeamManager::new(),
    }))
    .unwrap();
    let connection = host.connect().unwrap();
    let mut config = AgentConfig::default();
    config.session_defaults.model = "fixture/model".parse().unwrap();
    config.session_defaults.tools = vec![ToolBinding {
        name: "missing".into(),
    }];
    let created = host
        .create_agent_async(
            &connection.caller(),
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "binding failure".into(),
                mode: StorageMode::Memory,
                config,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    let input = MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::FollowUp,
        text: "must remain queued".into(),
        in_reply_to: None,
    };
    host.send(
        &connection.caller(),
        SendMessage::new(input, target.clone()),
    )
    .unwrap();
    let mut states = host
        .session_states(&connection.caller(), &SessionTarget::from(&target))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if states.snapshot().unwrap().data.block_reason.is_some() {
                break;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(
        crate::support::all_history(&host, &connection.caller(), &target)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        requests.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    let state = host
        .session_state(&connection.caller(), &SessionTarget::from(&target))
        .unwrap();
    assert_eq!(state.data.next_turn.len(), 1);
    assert!(state.data.active_turn_id.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_close_scope_preserves_current_turn_queued_input_and_next_team() {
    let (calls, mut requests) = mpsc::unbounded_channel();
    let model = Arc::new(FixtureModel {
        descriptor: ModelDescriptor::new(
            "fixture/model".parse().unwrap(),
            128000,
            BTreeSet::from([RuntimeReasoning::Auto]),
            true,
        )
        .unwrap(),
        agent: Mutex::new(None),
        round: AtomicUsize::new(0),
        five_actions: false,
        close_gate: Some(Arc::new(Semaphore::new(0))),
        child_mode: StorageMode::Memory,
        child: Mutex::new(None),
        child_gate: Arc::new(Semaphore::new(0)),
        calls,
    });
    let directory = tempfile::tempdir().unwrap();
    let host = Host::open_persistent(
        directory.path(),
        minicore_host_core::HostSettings {
            name: "close scope fixture".into(),
        },
        Arc::new(Resources {
            model: Arc::clone(&model),
            scopes: TeamManager::new(),
        }),
    )
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let mut config = AgentConfig::default();
    config.session_defaults.model = "fixture/model".parse().unwrap();
    config.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    // Super-agent project Workers are separate persistent roots, not team members.
    let independent = host
        .create_agent_async(
            &connection.caller(),
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "independent-worker".into(),
                mode: StorageMode::Persistent,
                config: config.clone(),
                initial_message: None,
            },
        )
        .await
        .unwrap()
        .session_id
        .unwrap();
    let created = host
        .create_agent_async(
            &connection.caller(),
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "root".into(),
                mode: StorageMode::Memory,
                config,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let root = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    *model.agent.lock().unwrap() = Some(AgentRef {
        host_id: created.host_id,
        agent_id: root.agent_id.clone(),
    });
    host.send(
        &connection.caller(),
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: "root work".into(),
                in_reply_to: None,
            },
            root.clone(),
        ),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut first_child = None;
        loop {
            let (round, request) = requests.recv().await.unwrap();
            if !matches!(round, 1 | 2 | 4) {
                continue;
            }
            let json = request
                .messages()
                .iter()
                .rev()
                .find_map(|msg| match msg {
                    ModelMessage::Tool { output, .. } => {
                        serde_json::from_str::<Value>(output.content().as_str()).ok()
                    }
                    _ => None,
                })
                .expect("root received a team tool result");
            match round {
                1 => {
                    // Queue another input while the first root Turn is awaiting its team tool.
                    host.send(
                        &connection.caller(),
                        SendMessage::new(
                            MessageInput {
                                message_id: MessageId::new().unwrap(),
                                mode: MessageMode::FollowUp,
                                text: "start another team".into(),
                                in_reply_to: None,
                            },
                            root.clone(),
                        ),
                    )
                    .unwrap();
                    model.close_gate.as_ref().unwrap().add_permits(1);
                    first_child = Some(
                        serde_json::from_value::<SessionId>(json["session_id"].clone()).unwrap(),
                    );
                }
                2 => {
                    assert_eq!(json["accepted"], true, "first Turn survived close");
                }
                _ => {
                    let second_child: SessionId =
                        serde_json::from_value(json["session_id"].clone()).unwrap();
                    let first_child = first_child.unwrap();
                    assert_ne!(second_child, first_child);
                    assert!(
                        host.session_info(
                            &connection.caller(),
                            &SessionTarget {
                                session_id: first_child
                            }
                        )
                        .is_err()
                    );
                    assert!(
                        host.session_info(
                            &connection.caller(),
                            &SessionTarget {
                                session_id: second_child
                            }
                        )
                        .is_ok()
                    );
                    break;
                }
            }
        }
        // Real, user-issued session.close still closes the root and its *new* team.
        host.session_close(
            &connection.caller(),
            SessionCloseRequest {
                target: (&root).into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
        while host
            .agents(&connection.caller())
            .unwrap()
            .iter()
            .any(|a| a.id == root.agent_id)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("close team, continue root turn, consume queued input and explicitly close root");
    assert!(
        host.session_info(
            &connection.caller(),
            &SessionTarget {
                session_id: independent
            }
        )
        .is_ok()
    );
    assert_eq!(model.child_gate.available_permits(), 0);
}

#[tokio::test]
async fn task051_session_deletion_preserves_received_launch_and_completion_history() {
    run_host_delegation(true, false).await;
}

#[tokio::test]
async fn task051_root_delete_closes_real_scope_without_deleting_independent_child_data() {
    run_host_delegation(true, true).await;
}

#[tokio::test]
async fn task051_agent_cascade_and_root_scope_share_real_memory_child_cleanup() {
    run_host_delegation(false, true).await;
}

#[tokio::test]
async fn immediate_followup_on_handoff_reinstalls_hook_and_auto_reports_second_result() {
    struct ChainModel {
        descriptor: ModelDescriptor,
        parent_round: AtomicUsize,
        child_round: AtomicUsize,
        second_result_seen: Arc<Semaphore>,
    }
    impl Model for ChainModel {
        fn descriptor(&self) -> &ModelDescriptor {
            &self.descriptor
        }
        fn start<'a>(&'a self, request: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
            let texts: Vec<String> = request
                .messages()
                .iter()
                .filter_map(|m| match m {
                    ModelMessage::User(t) => Some(t.to_string()),
                    _ => None,
                })
                .collect();
            let is_child = texts
                .first()
                .is_some_and(|t| t.contains("child-task-alpha"));
            let events = if is_child {
                let r = self.child_round.fetch_add(1, Ordering::AcqRel);
                let reply = if r == 0 {
                    "alpha-finished"
                } else {
                    "beta-finished"
                };
                vec![
                    ModelEvent::text_delta(reply),
                    ModelEvent::Finish {
                        reason: ModelFinishReason::Stop,
                    },
                ]
            } else if texts.iter().any(|t| t.contains("beta-finished")) {
                self.second_result_seen.add_permits(1);
                vec![
                    ModelEvent::text_delta("parent got phase 2"),
                    ModelEvent::Finish {
                        reason: ModelFinishReason::Stop,
                    },
                ]
            } else {
                let r = self.parent_round.fetch_add(1, Ordering::AcqRel);
                match r {
                    0 => {
                        let call = "create-worker".parse().unwrap();
                        vec![
                            ModelEvent::ToolCallStart {
                                tool_call_id: call,
                                tool_name: "agent".parse().unwrap(),
                            },
                            ModelEvent::tool_call_arguments_delta(
                                "create-worker".parse().unwrap(),
                                json!({"action":"create","member":"worker","mode":"memory","text":"child-task-alpha"}).to_string(),
                            ),
                            ModelEvent::ToolCallEnd {
                                tool_call_id: "create-worker".parse().unwrap(),
                            },
                            ModelEvent::Finish {
                                reason: ModelFinishReason::ToolCalls,
                            },
                        ]
                    }
                    1 => {
                        // Immediately wait for worker; will wake as soon as handoff lands.
                        let call = "wait-1".parse().unwrap();
                        vec![
                            ModelEvent::ToolCallStart {
                                tool_call_id: call,
                                tool_name: "agent".parse().unwrap(),
                            },
                            ModelEvent::tool_call_arguments_delta(
                                "wait-1".parse().unwrap(),
                                json!({"action":"wait","members":["worker"]}).to_string(),
                            ),
                            ModelEvent::ToolCallEnd {
                                tool_call_id: "wait-1".parse().unwrap(),
                            },
                            ModelEvent::Finish {
                                reason: ModelFinishReason::ToolCalls,
                            },
                        ]
                    }
                    2 => {
                        // Immediately send follow-up task upon waking!
                        let call = "send-phase-2".parse().unwrap();
                        vec![
                            ModelEvent::ToolCallStart {
                                tool_call_id: call,
                                tool_name: "agent".parse().unwrap(),
                            },
                            ModelEvent::tool_call_arguments_delta(
                                "send-phase-2".parse().unwrap(),
                                json!({"action":"send","member":"worker","text":"child-task-beta"})
                                    .to_string(),
                            ),
                            ModelEvent::ToolCallEnd {
                                tool_call_id: "send-phase-2".parse().unwrap(),
                            },
                            ModelEvent::Finish {
                                reason: ModelFinishReason::ToolCalls,
                            },
                        ]
                    }
                    _ => vec![
                        ModelEvent::text_delta("parent waiting for auto report"),
                        ModelEvent::Finish {
                            reason: ModelFinishReason::Stop,
                        },
                    ],
                }
            };
            Box::pin(async move {
                Ok(Box::pin(stream::iter(events.into_iter().map(Ok))) as ModelStream)
            })
        }
    }

    struct ChainResources {
        model: Arc<ChainModel>,
        scopes: Arc<TeamManager>,
    }
    impl ResourceResolver for ChainResources {
        fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
            config
                .validate()
                .map_err(|e| Fault::new(FaultKind::SessionConfigInvalid, e.to_string()))
        }
        fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
            unreachable!()
        }
        fn resolve_for_turn<'a>(
            &'a self,
            _: &'a SessionConfig,
            binding: PreparedTurnBinding,
        ) -> ResourceFuture<'a> {
            let model = Arc::clone(&self.model);
            let scopes = Arc::clone(&self.scopes);
            Box::pin(async move {
                let mut builder = ToolSet::builder();
                builder.register(AgentTool::new(binding.capability(), scopes));
                Ok(BoundResources {
                    replay_origin: None,
                    execution: ExecutionConfig::new(
                        model,
                        RuntimeReasoning::Auto,
                        builder.build().unwrap(),
                        None,
                        Arc::new(DefaultPromptProvider::new(None)),
                    )
                    .unwrap(),
                    options: ExecutionOptions::default(),
                })
            })
        }
    }

    let second_result_seen = Arc::new(Semaphore::new(0));
    let model = Arc::new(ChainModel {
        descriptor: ModelDescriptor::new(
            "test/model".parse().unwrap(),
            128_000,
            BTreeSet::from([RuntimeReasoning::Auto]),
            true,
        )
        .unwrap(),
        parent_round: AtomicUsize::new(0),
        child_round: AtomicUsize::new(0),
        second_result_seen: second_result_seen.clone(),
    });
    let host = Host::memory(Arc::new(ChainResources {
        model,
        scopes: TeamManager::new(),
    }))
    .unwrap();
    let conn = host.connect().unwrap();
    let caller = conn.caller();
    let mut cfg = AgentConfig::default();
    cfg.session_defaults.model = "test/model".parse().unwrap();
    cfg.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "root".into(),
                mode: StorageMode::Memory,
                config: cfg,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let root = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    host.send(
        &caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: "start chain".into(),
                in_reply_to: None,
            },
            root,
        ),
    )
    .unwrap();

    tokio::time::timeout(Duration::from_secs(5), second_result_seen.acquire())
        .await
        .expect("follow-up task sent immediately upon handoff must still auto-report to parent")
        .unwrap()
        .forget();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn lru_eviction_skips_retained_member_actively_running_peer_message() {
    struct PeerLruModel {
        descriptor: ModelDescriptor,
        root_round: AtomicUsize,
        a_peer_entered: Arc<Semaphore>,
        a_peer_release: Arc<Semaphore>,
        b_round: AtomicUsize,
    }
    impl Model for PeerLruModel {
        fn descriptor(&self) -> &ModelDescriptor {
            &self.descriptor
        }
        fn start<'a>(&'a self, request: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
            let texts: Vec<String> = request
                .messages()
                .iter()
                .filter_map(|m| match m {
                    ModelMessage::User(t) => Some(t.to_string()),
                    _ => None,
                })
                .collect();
            if texts.iter().any(|t| t.contains("peer-work-for-a")) {
                let entered = self.a_peer_entered.clone();
                let release = self.a_peer_release.clone();
                return Box::pin(async move {
                    let events = stream::once(async move {
                        entered.add_permits(1);
                        release.acquire().await.unwrap().forget();
                        stream::iter([
                            Ok(ModelEvent::text_delta("a-finished-peer-work")),
                            Ok(ModelEvent::Finish {
                                reason: ModelFinishReason::Stop,
                            }),
                        ])
                    })
                    .flatten();
                    Ok(Box::pin(events) as ModelStream)
                });
            }
            if texts.iter().any(|t| t.contains("task-a-initial")) {
                let events = vec![
                    ModelEvent::text_delta("a-initial-done"),
                    ModelEvent::Finish {
                        reason: ModelFinishReason::Stop,
                    },
                ];
                return Box::pin(async move {
                    Ok(Box::pin(stream::iter(events.into_iter().map(Ok))) as ModelStream)
                });
            }
            if texts.iter().any(|t| t.contains("task-b-peer")) {
                let r = self.b_round.fetch_add(1, Ordering::AcqRel);
                let events = if r == 0 {
                    let call = "peer-send-a".parse().unwrap();
                    vec![
                        ModelEvent::ToolCallStart {
                            tool_call_id: call,
                            tool_name: "agent".parse().unwrap(),
                        },
                        ModelEvent::tool_call_arguments_delta(
                            "peer-send-a".parse().unwrap(),
                            json!({"action":"send","member":"worker-a","text":"peer-work-for-a"})
                                .to_string(),
                        ),
                        ModelEvent::ToolCallEnd {
                            tool_call_id: "peer-send-a".parse().unwrap(),
                        },
                        ModelEvent::Finish {
                            reason: ModelFinishReason::ToolCalls,
                        },
                    ]
                } else {
                    vec![
                        ModelEvent::text_delta("b-done-triggering-lru"),
                        ModelEvent::Finish {
                            reason: ModelFinishReason::Stop,
                        },
                    ]
                };
                return Box::pin(async move {
                    Ok(Box::pin(stream::iter(events.into_iter().map(Ok))) as ModelStream)
                });
            }
            // Root session
            let r = self.root_round.fetch_add(1, Ordering::AcqRel);
            let events = match r {
                0 => {
                    let call = "spawn-a".parse().unwrap();
                    vec![
                        ModelEvent::ToolCallStart {
                            tool_call_id: call,
                            tool_name: "agent".parse().unwrap(),
                        },
                        ModelEvent::tool_call_arguments_delta(
                            "spawn-a".parse().unwrap(),
                            json!({"action":"create","member":"worker-a","mode":"memory","text":"task-a-initial"}).to_string(),
                        ),
                        ModelEvent::ToolCallEnd {
                            tool_call_id: "spawn-a".parse().unwrap(),
                        },
                        ModelEvent::Finish {
                            reason: ModelFinishReason::ToolCalls,
                        },
                    ]
                }
                1 => {
                    let call = "wait-a".parse().unwrap();
                    vec![
                        ModelEvent::ToolCallStart {
                            tool_call_id: call,
                            tool_name: "agent".parse().unwrap(),
                        },
                        ModelEvent::tool_call_arguments_delta(
                            "wait-a".parse().unwrap(),
                            json!({"action":"wait","members":["worker-a"]}).to_string(),
                        ),
                        ModelEvent::ToolCallEnd {
                            tool_call_id: "wait-a".parse().unwrap(),
                        },
                        ModelEvent::Finish {
                            reason: ModelFinishReason::ToolCalls,
                        },
                    ]
                }
                2 => {
                    let call = "spawn-b".parse().unwrap();
                    vec![
                        ModelEvent::ToolCallStart {
                            tool_call_id: call,
                            tool_name: "agent".parse().unwrap(),
                        },
                        ModelEvent::tool_call_arguments_delta(
                            "spawn-b".parse().unwrap(),
                            json!({"action":"create","member":"worker-b","mode":"memory","text":"task-b-peer"}).to_string(),
                        ),
                        ModelEvent::ToolCallEnd {
                            tool_call_id: "spawn-b".parse().unwrap(),
                        },
                        ModelEvent::Finish {
                            reason: ModelFinishReason::ToolCalls,
                        },
                    ]
                }
                _ => vec![
                    ModelEvent::text_delta("root-done"),
                    ModelEvent::Finish {
                        reason: ModelFinishReason::Stop,
                    },
                ],
            };
            Box::pin(async move {
                Ok(Box::pin(stream::iter(events.into_iter().map(Ok))) as ModelStream)
            })
        }
    }

    struct PeerLruResources {
        model: Arc<PeerLruModel>,
        scopes: Arc<TeamManager>,
    }
    impl ResourceResolver for PeerLruResources {
        fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
            config
                .validate()
                .map_err(|e| Fault::new(FaultKind::SessionConfigInvalid, e.to_string()))
        }
        fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
            unreachable!()
        }
        fn resolve_for_turn<'a>(
            &'a self,
            _: &'a SessionConfig,
            binding: PreparedTurnBinding,
        ) -> ResourceFuture<'a> {
            let model = Arc::clone(&self.model);
            let scopes = Arc::clone(&self.scopes);
            Box::pin(async move {
                let mut builder = ToolSet::builder();
                builder.register(AgentTool::new(binding.capability(), scopes));
                Ok(BoundResources {
                    replay_origin: None,
                    execution: ExecutionConfig::new(
                        model,
                        RuntimeReasoning::Auto,
                        builder.build().unwrap(),
                        None,
                        Arc::new(DefaultPromptProvider::new(None)),
                    )
                    .unwrap(),
                    options: ExecutionOptions::default(),
                })
            })
        }
    }

    let a_peer_entered = Arc::new(Semaphore::new(0));
    let a_peer_release = Arc::new(Semaphore::new(0));
    let model = Arc::new(PeerLruModel {
        descriptor: ModelDescriptor::new(
            "test/model".parse().unwrap(),
            128_000,
            BTreeSet::from([RuntimeReasoning::Auto]),
            true,
        )
        .unwrap(),
        root_round: AtomicUsize::new(0),
        a_peer_entered: a_peer_entered.clone(),
        a_peer_release: a_peer_release.clone(),
        b_round: AtomicUsize::new(0),
    });
    // Retain at most 1 completed temporary child: when worker-b settles while
    // worker-a is running its peer message, LRU overflows (2 > 1) and must NOT
    // cancel or evict worker-a.
    let scopes = TeamManager::with_retained_temporary_limit(1);
    let host = Host::memory(Arc::new(PeerLruResources { model, scopes })).unwrap();
    let conn = host.connect().unwrap();
    let caller = conn.caller();
    let mut cfg = AgentConfig::default();
    cfg.session_defaults.model = "test/model".parse().unwrap();
    cfg.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "root".into(),
                mode: StorageMode::Memory,
                config: cfg,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let root = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    host.send(
        &caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: "start lru test".into(),
                in_reply_to: None,
            },
            root.clone(),
        ),
    )
    .unwrap();

    // Wait until worker-a is actively running the peer message from worker-b.
    tokio::time::timeout(Duration::from_secs(5), a_peer_entered.acquire())
        .await
        .expect("worker-a must start running peer message")
        .unwrap()
        .forget();
    // Wait until worker-b finishes and settles (triggering LRU overflow with limit=1),
    // evidenced by root receiving worker-b's result.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let page = host
                .history_read(
                    &caller,
                    &SessionTarget::from(&root),
                    &HistoryReadRequest {
                        direction: HistoryDirection::Backward,
                        cursor: None,
                        limit: 20,
                    },
                )
                .await
                .unwrap();
            if page
                .data
                .items
                .iter()
                .any(|r| format!("{:?}", r.item).contains("b-done-triggering-lru"))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("worker-b must settle and trigger LRU check");

    let agent = AgentRef {
        host_id: host.info(&caller).unwrap().host_id,
        agent_id: root.agent_id.clone(),
    };
    let active = host
        .sessions(&caller, &agent)
        .unwrap()
        .into_iter()
        .find(|s| s.delegated_by.is_some() && s.active_turn_id.is_some())
        .expect("worker-a remains active while its model gate is held");
    let a = SessionRef {
        agent_id: active.agent_id,
        session_id: active.id,
    };
    let peer_turn = active.active_turn_id.unwrap();
    // Prove the eviction pass actually ran before releasing A: B must be
    // reclaimed once its handoff is idle, leaving only the root and busy A.
    tokio::time::timeout(Duration::from_secs(5), async {
        while host.sessions(&caller, &agent).unwrap().len() != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("LRU must retry after handoff becomes idle");
    assert_eq!(
        host.session_state(&caller, &SessionTarget::from(&a))
            .unwrap()
            .data
            .active_turn_id,
        Some(peer_turn.clone())
    );

    a_peer_release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = host
                .session_state(&caller, &SessionTarget::from(&a))
                .unwrap()
                .data;
            if state.active_turn_id.is_none()
                && state
                    .last_result
                    .as_ref()
                    .is_some_and(|r| r.turn_id == peer_turn)
            {
                assert_eq!(state.last_outcome, Some(TurnOutcome::Completed));
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("worker-a's peer Turn must complete without cancellation or eviction");
}
