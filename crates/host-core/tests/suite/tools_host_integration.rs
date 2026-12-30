//! Production Host owners and Runtime. Only the model is a scripted fixture.
use crate::support::{gated_host::Fixture, input_context, retirement::until};
use futures_util::{StreamExt, stream};
use minicore_host_core::{AgentTool, DEFAULT_MAX_RETAINED_MEMORY_SESSIONS};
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
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc};

struct FixtureModel {
    descriptor: ModelDescriptor,
    round: AtomicUsize,
    child_mode: StorageMode,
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
        self.calls.send((round, request)).unwrap();
        let events = if round == 0 {
            let call_id = "upstream-delegate";
            let call = call_id.parse().unwrap();
            let arguments = json!({"action":"create","alias":"child-work","mode":self.child_mode,"text":"child work"});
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
                ModelEvent::Usage {
                    usage: minicore_host_runtime::model::Usage::new(10, 2, 0),
                },
                ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                },
            ]
        };
        Box::pin(
            async move { Ok(Box::pin(stream::iter(events.into_iter().map(Ok))) as ModelStream) },
        )
    }
}
struct Resources {
    model: Arc<FixtureModel>,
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
                        binding.collaboration()?,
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
        round: AtomicUsize::new(0),
        child_mode: if delete_persistent {
            StorageMode::Persistent
        } else {
            StorageMode::Memory
        },
        child_gate: Arc::clone(&gate),
        calls,
    });
    let resources = Arc::new(Resources { model });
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
    let agent = AgentRef {
        host_id: created.host_id,
        agent_id: root.agent_id.clone(),
    };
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
    assert_eq!(context.sender.as_ref(), Some(&root));
    let delegation = context.delegation.as_ref().unwrap();
    assert_eq!(delegation.depth, 1);
    assert!(!delegation.allow_delegation);
    assert_eq!(json!(delegation.task_message_id), launch["task_message_id"]);
    assert_eq!(launch["snapshot"]["caller"], json!(root));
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
        // Deleting a caller does not close or cancel its independent target.
        let child_state = host
            .session_state(&connection.caller(), &(&child).into())
            .unwrap();
        assert_eq!(child_state.data.lifecycle, SessionLifecycle::Open);
        assert!(child_state.data.deletion.is_none());
        let turn_id = child_state.data.active_turn_id.unwrap();
        gate.add_permits(1);
        let result = crate::support::wait_turn(&host, &connection.caller(), &child, &turn_id)
            .await
            .unwrap();
        assert_eq!(result.info().unwrap().outcome, Some(TurnOutcome::Completed));
        let task_message_id: MessageId =
            serde_json::from_value(launch["task_message_id"].clone()).unwrap();
        let snapshot = until(|| {
            let result = host
                .session_delegations(
                    &connection.caller(),
                    SessionDelegationsRequest {
                        target: Some((&child).into()),
                        task_message_id: Some(task_message_id.clone()),
                        operation_id: None,
                    },
                )
                .unwrap();
            let Some(DelegationLookupStatus::Found { delegation }) = result.lookup else {
                panic!("retained task missing")
            };
            (delegation.execution.is_terminal() && delegation.delivery.is_settled())
                .then_some(delegation)
        })
        .await;
        assert_eq!(
            snapshot.execution,
            DelegationExecutionStatus::Completed { turn_id }
        );
        assert!(matches!(
            snapshot.delivery,
            DelegationDeliveryStatus::Failed { .. }
        ));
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
    let is_launch = |row: &minicore_host_core::HistoryRecordData| matches!(&row.item, HistoryItemData::ToolResult { tool_call_id, .. } if tool_call_id == &tool.0);
    let original_launch = crate::support::all_history(&host, &connection.caller(), &root)
        .await
        .unwrap()
        .into_iter()
        .find(is_launch)
        .unwrap();
    assert_eq!(original_launch.delegations.len(), 1);
    assert!(original_launch.delegations[0].terminal.is_none());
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
            && notification.contains("outcome=\"completed\"")
            && notification.contains("label=\"child-work\"")
            && notification.contains(&format!("session_id=\"{}\"", child.session_id)),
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
                anchor_turn_id: None,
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
    assert_eq!(terminal.outcome(), Some(TurnOutcome::Completed));
    assert_eq!(
        terminal.terminal,
        Some(DelegationTerminal::Executed {
            turn_id: terminal.terminal_turn_id().unwrap().clone(),
            outcome: TurnOutcome::Completed,
        })
    );
    let usage = host
        .usage_query(
            &replacement.caller(),
            UsageQueryRequest {
                session: Some(root.session_id.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(usage.top_sessions.len(), 1);
    assert_eq!(usage.top_sessions[0].delegated_tasks, 1);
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
                    anchor_turn_id: None,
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
                    anchor_turn_id: None,
                    cursor: None,
                    limit: 100,
                    direction: HistoryDirection::Forward,
                },
            )
            .await
            .unwrap()
            .data
            .items;
        // A later notification is durable; the launch ToolResult was already
        // persisted before the child ran. Compare the immutable launch and
        // the independent terminal notification separately from live overlays.
        let cold_launch = cold.iter().find(|row| is_launch(row)).unwrap();
        assert_eq!(cold_launch.delegations.len(), 1);
        let cold_assoc = &cold_launch.delegations[0];
        assert_eq!(cold_assoc.task_message_id, terminal.task_message_id);
        assert_eq!(cold_assoc.origin, terminal.origin);
        assert_eq!(cold_assoc.parent, root);
        assert_eq!(cold_assoc.child, child);
        assert_eq!(cold_assoc.name, terminal.name);
        let mut expected = rows;
        let launch = expected.iter_mut().find(|row| is_launch(row)).unwrap();
        assert_eq!(cold_launch.delegations, original_launch.delegations);
        *launch = original_launch;
        assert_eq!(
            serde_json::to_value(&cold).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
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
async fn all_six_actions_execute_through_real_owners_and_one_runtime_turn() {
    let mut f = Fixture::new();
    let root = f.agent().await;
    f.send(&root, "coordinate");
    let start = f.next(&root).await;
    start.tool(
        "action-0",
        json!({"action":"create","alias":"worker","mode":"memory"}),
    );
    let parent = f.next(&root).await;
    let created = parent.last_tool_result();
    assert!(created.get("task_message_id").is_none());
    assert!(created["result"].get("accepted").is_none());
    let child = SessionRef {
        agent_id: root.agent_id.clone(),
        session_id: serde_json::from_value(created["session_id"].clone()).unwrap(),
    };
    assert_eq!(
        parent
            .capability
            .session_state_by_id(&child.session_id)
            .unwrap()
            .data
            .status,
        SessionStatus::Idle
    );
    parent.tool(
        "action-1",
        json!({"action":"delegate","target":"worker","text":"child work"}),
    );
    let (parent, worker) = f.delegated_calls(&root).await;
    assert_eq!(worker.source.session, child);
    let task = parent.last_tool_result()["task_message_id"].clone();
    assert_eq!(
        json!(
            worker
                .capability
                .active_delegation_context()
                .unwrap()
                .task_message_id
        ),
        task
    );
    parent.tool("action-2", json!({"action":"wait","targets":["worker"]}));
    worker.complete("actual child result");
    let parent = f.next(&root).await;
    assert!(matches!(
        parent.last_tool_result()["status"].as_str(),
        Some("input_available" | "delegation_settled" | "session_idle")
    ));
    parent.tool("action-3", json!({"action":"inspect","target":"worker"}));
    let parent = f.next(&root).await;
    assert!(
        parent.last_tool_result()["history"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item.to_string().contains("actual child result"))
    );
    parent.tool(
        "action-4",
        json!({"action":"send","target":"worker","text":"follow up after inspect"}),
    );
    let (parent, ordinary) = f.delegated_calls(&root).await;
    assert_eq!(ordinary.source.session, child);
    assert!(ordinary.capability.active_delegation_context().is_none());
    assert_eq!(parent.last_tool_result()["result"]["delivery"], "accepted");
    ordinary.complete("ordinary answer");
    f.finished(&ordinary.source).await;
    parent.tool(
        "action-5",
        json!({"action":"control","command":"close","target":"worker"}),
    );
    let parent = f.next(&root).await;
    assert_eq!(
        parent.last_tool_result()["session_id"],
        json!(child.session_id)
    );
    assert_eq!(parent.source.turn, start.source.turn);
    parent.complete("done");
    let result = crate::support::wait_turn(
        &f.host,
        &f.connection.caller(),
        &root,
        &start.source.turn.turn_id,
    )
    .await
    .unwrap();
    let mut actions = Vec::new();
    for row in result.history() {
        if let HistoryItemData::ToolResult {
            tool_call_id,
            result,
            ..
        } = &row.item
        {
            assert_eq!(
                result.outcome,
                minicore_host_runtime::tools::ToolResultOutcome::Success
            );
            if tool_call_id.as_str() == "action-1" {
                assert_eq!(row.delegations.len(), 1);
                assert_eq!(json!(row.delegations[0].task_message_id), task);
            } else {
                assert!(row.delegations.is_empty());
            }
            actions.push(tool_call_id.as_str().to_owned());
        }
    }
    assert_eq!(
        actions,
        [
            "action-0", "action-1", "action-2", "action-3", "action-4", "action-5"
        ]
    );
    until(|| {
        f.host
            .session_info(&f.connection.caller(), &(&child).into())
            .err()
    })
    .await;
    assert!(
        f.host
            .session_info(&f.connection.caller(), &(&root).into())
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
        round: AtomicUsize::new(0),
        child_mode: StorageMode::Memory,
        child_gate: Arc::new(Semaphore::new(0)),
        calls,
    });
    let host = Host::memory(Arc::new(Resources { model })).unwrap();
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
async fn targeted_close_preserves_current_turn_queued_input_and_other_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let (calls, called) = mpsc::unbounded_channel();
    let host = Host::open_persistent(
        dir.path(),
        minicore_host_core::HostSettings {
            name: "targeted close".into(),
        },
        Arc::new(crate::support::gated_host::Resources { calls }),
    )
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let mut f = Fixture {
        host,
        connection,
        calls: called,
    };
    let caller = f.connection.caller();
    let independent =
        crate::support::retirement::create(&f.host, &caller, StorageMode::Persistent).await;
    let root = f.agent().await;
    f.send(&root, "close one Session");
    let start = f.next(&root).await;
    start.tool(
        "create-first",
        json!({"action":"create","alias":"first","text":"work until explicitly closed"}),
    );
    let (parent, active) = f.delegated_calls(&root).await;
    let first = active.source.session.session_id.clone();
    let first_task = active
        .capability
        .active_delegation_context()
        .unwrap()
        .task_message_id;
    let queued = f.send(&root, "start another task");
    parent.tool(
        "close-first",
        json!({"action":"control","command":"close","target":"first"}),
    );
    let parent = f.next(&root).await;
    assert_eq!(parent.source.turn, start.source.turn);
    assert_eq!(parent.last_tool_result()["session_id"], json!(first));
    let state = parent
        .capability
        .session_state_by_id(&root.session_id)
        .unwrap()
        .data;
    assert_eq!(state.next_turn.len(), 1);
    assert_eq!(state.next_turn[0].message_id, queued);
    until(|| f.host.session_info(&caller, &(&first).into()).err()).await;
    let cancelled = parent.collaboration.task_snapshot(&first_task).unwrap();
    assert_eq!(
        cancelled.execution,
        DelegationExecutionStatus::Cancelled {
            turn_id: active.source.turn.turn_id.clone()
        }
    );
    assert!(matches!(
        cancelled.delivery,
        DelegationDeliveryStatus::Accepted { .. }
    ));
    parent.tool(
        "deny-unrelated-close",
        json!({"action":"control","command":"close","target":independent.session_id}),
    );
    let parent = f.next(&root).await;
    assert_eq!(
        parent.last_tool_result()["error"]["code"],
        FaultKind::HostAccessForbidden.code()
    );
    assert!(parent.request.messages().iter().any(|message| matches!(message, ModelMessage::User(text) if {
        let (context,body) = input_context::decode(text);
        context.in_reply_to.as_ref()==Some(&first_task) && body.contains("outcome=\"cancelled\"")
    })));
    parent.complete("first closed");
    let queued_call = f.next(&root).await;
    assert_ne!(queued_call.source.turn, start.source.turn);
    assert!(queued_call.request.messages().iter().any(
        |m| matches!(m,ModelMessage::User(t) if input_context::decode(t).0.message_id==queued)
    ));
    queued_call.tool(
        "create-second",
        json!({"action":"create","alias":"second","text":"independent work"}),
    );
    let (parent, second) = f.delegated_calls(&root).await;
    assert_ne!(second.source.session.session_id, first);
    let task: MessageId =
        serde_json::from_value(parent.last_tool_result()["task_message_id"].clone()).unwrap();
    parent.complete("second started");
    f.finished(&parent.source).await;
    f.host
        .session_close(
            &caller,
            SessionCloseRequest {
                target: (&root).into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    until(|| f.host.session_info(&caller, &(&root).into()).err()).await;
    assert_eq!(
        second
            .capability
            .session_state_by_id(&second.source.session.session_id)
            .unwrap()
            .data
            .active_turn_id
            .as_ref(),
        Some(&second.source.turn.turn_id)
    );
    second.complete("continued after caller close");
    f.finished(&second.source).await;
    let settled = until(|| {
        let s = second.collaboration.task_snapshot(&task).unwrap();
        (s.execution.is_terminal() && s.delivery.is_settled()).then_some(s)
    })
    .await;
    assert_eq!(settled.execution.outcome(), Some(TurnOutcome::Completed));
    assert!(matches!(
        settled.delivery,
        DelegationDeliveryStatus::Failed { .. }
    ));
    assert_eq!(
        f.host
            .session_state(&caller, &(&independent).into())
            .unwrap()
            .data
            .lifecycle,
        SessionLifecycle::Open
    );
    f.host
        .shutdown(
            &caller,
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Graceful,
            },
        )
        .unwrap();
    until(|| (f.host.info(&caller).unwrap().lifecycle == HostLifecycle::Stopped).then_some(()))
        .await;
}

#[tokio::test]
async fn task051_session_deletion_preserves_received_launch_and_completion_history() {
    run_host_delegation(true, false).await;
}

#[tokio::test]
async fn caller_deletion_preserves_independent_child_execution_and_data() {
    run_host_delegation(true, true).await;
}

#[tokio::test]
async fn agent_cascade_closes_both_explicitly_selected_memory_sessions() {
    run_host_delegation(false, true).await;
}

#[tokio::test]
async fn immediate_redelegation_on_handoff_reports_a_distinct_second_result() {
    let mut f = Fixture::new();
    let root = f.agent().await;
    f.send(&root, "start chain");
    f.next(&root).await.tool(
        "create-worker",
        json!({"action":"create","alias":"worker","text":"child-task-alpha"}),
    );
    let (parent, first) = f.delegated_calls(&root).await;
    let first_task = first
        .capability
        .active_delegation_context()
        .unwrap()
        .task_message_id;
    parent.tool("wait-1", json!({"action":"wait","targets":["worker"]}));
    first.complete("alpha-finished");
    let parent = f.next(&root).await;
    assert!(
        parent
            .request
            .messages()
            .iter()
            .any(|m| matches!(m,ModelMessage::User(t) if t.contains("alpha-finished")))
    );
    parent.tool(
        "delegate-phase-2",
        json!({"action":"delegate","target":"worker","text":"child-task-beta"}),
    );
    let (parent, second) = f.delegated_calls(&root).await;
    assert_eq!(first.source.session, second.source.session);
    assert_ne!(first.source.turn, second.source.turn);
    let second_task = second
        .capability
        .active_delegation_context()
        .unwrap()
        .task_message_id;
    assert_ne!(first_task, second_task);
    parent.complete("parent waiting for second report");
    f.finished(&parent.source).await;
    second.complete("beta-finished");
    let notice = f.next(&root).await;
    let (context, body) = notice
        .request
        .messages()
        .iter()
        .rev()
        .find_map(|m| match m {
            ModelMessage::User(t) => Some(input_context::decode(t)),
            _ => None,
        })
        .unwrap();
    assert_eq!(context.in_reply_to, Some(second_task));
    assert!(body.contains("beta-finished"));
    assert!(!body.contains("alpha-finished"));
    notice.complete("both results handled");
    f.finished(&notice.source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn lru_eviction_skips_a_retained_session_actively_running_a_peer_message() {
    let mut f = Fixture::new();
    let root = f.agent().await;
    let peer = f.agent().await;
    let caller = f.connection.caller();
    f.send(&root, "prepare worker");
    f.next(&root).await.tool(
        "spawn-worker",
        json!({"action":"create","alias":"worker","text":"initial work"}),
    );
    let (parent, first) = f.delegated_calls(&root).await;
    let worker = first.source.session.clone();
    parent.complete("waiting");
    f.finished(&parent.source).await;
    first.complete("initial result");
    let parent = f.next(&root).await;
    f.send(&peer, "ask retained worker");
    f.next(&peer).await.tool(
        "peer-send",
        json!({"action":"send","target":worker.session_id,"text":"peer-work"}),
    );
    let (peer_call, held) = f.delegated_calls(&peer).await;
    assert_eq!(held.source.session, worker);
    assert!(held.capability.active_delegation_context().is_none());
    assert!(
        held.request
            .messages()
            .iter()
            .any(|m| matches!(m,ModelMessage::User(t) if input_context::decode(t).1=="peer-work"))
    );
    peer_call.complete("message accepted");
    f.finished(&peer_call.source).await;
    // Fill the actual Host budget using real idle creations. A held ordinary
    // Turn is not represented by an active delegation edge in the registry.
    let mut idle = Vec::new();
    for i in 0..=DEFAULT_MAX_RETAINED_MEMORY_SESSIONS {
        let (receipt, task) = parent
            .capability
            .create_session_for_collaboration(
                SessionCreate {
                    target: AgentRef {
                        host_id: parent.source.host_id.clone(),
                        agent_id: root.agent_id.clone(),
                    },
                    operation_id: OperationId::new().unwrap(),
                    mode: Some(StorageMode::Memory),
                    overrides: None,
                    initial_message: None,
                },
                None,
                None,
                None,
                ToolCallRef {
                    turn_id: parent.source.turn.turn_id.clone(),
                    tool_call_id: format!("idle-{i}").parse().unwrap(),
                },
            )
            .await
            .unwrap();
        assert!(task.is_none());
        idle.push(receipt.session_id.unwrap());
    }
    until(|| f.host.session_info(&caller, &(&idle[0]).into()).err()).await;
    until(|| (parent.collaboration.inflight_work() == 0).then_some(())).await;
    let state = f.host.session_state(&caller, &(&worker).into()).unwrap();
    assert_eq!(
        state.data.active_turn_id.as_ref(),
        Some(&held.source.turn.turn_id)
    );
    assert_eq!(state.data.status, SessionStatus::Running);
    held.complete("peer work completed");
    f.finished(&held.source).await;
    until(|| f.host.session_info(&caller, &(&idle[1]).into()).err()).await;
    let state = f.host.session_state(&caller, &(&worker).into()).unwrap();
    assert_eq!(
        state.data.last_result.unwrap().turn_id,
        held.source.turn.turn_id
    );
    assert_eq!(state.data.last_outcome, Some(TurnOutcome::Completed));
    assert_eq!(
        parent
            .collaboration
            .resolve_alias(&root.session_id, "worker"),
        Some(worker.session_id)
    );
    parent.complete("retained worker checked");
    f.finished(&parent.source).await;
}
