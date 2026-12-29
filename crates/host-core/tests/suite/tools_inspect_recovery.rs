//! Cold recovery probes using real Host/Runtime and agent-tool execution.
//! The model stream is an explicit test fixture. No capability or owner is faked.
use crate::support::gated_host::{Fixture, Resources};
use crate::support::input_context;
use minicore_host_core::{Host, TurnSource};
use minicore_host_protocol::*;
use minicore_host_runtime::model::ModelMessage;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;

impl Fixture {
    async fn open(path: &std::path::Path) -> Self {
        let (calls, called) = mpsc::unbounded_channel();
        let host = Host::open_persistent(
            path,
            minicore_host_core::HostSettings {
                name: "persistent inspect fixture".into(),
            },
            Arc::new(Resources { calls }),
        )
        .await
        .unwrap();
        let connection = host.connect().unwrap();
        Self {
            host,
            connection,
            calls: called,
        }
    }
    async fn persistent_agent(&self) -> SessionRef {
        let mut config = AgentConfig::default();
        config.role.instructions = "original bound instructions".into();
        config.session_defaults.tools = vec![ToolBinding {
            name: "agent".into(),
        }];
        config.session_defaults.execution.compaction.enabled = false;
        let receipt = self
            .host
            .create_agent_async(
                &self.connection.caller(),
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: "persistent inspect fixture".into(),
                    mode: StorageMode::Persistent,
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
    async fn stop(&self) {
        self.host
            .shutdown(
                &self.connection.caller(),
                HostShutdownRequest {
                    operation_id: OperationId::new().unwrap(),
                    strategy: HostShutdownStrategy::Graceful,
                },
            )
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while self.host.info(&self.connection.caller()).unwrap().lifecycle
                != HostLifecycle::Stopped
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        self.connection.close();
    }
}

fn input_row(message: &MessageInput, source: MessageSource) -> Value {
    let mut row = json!({
        "kind": "user",
        "text": message.text,
        "message_id": message.message_id,
        "source": source,
        "mode": message.mode,
    });
    if let Some(in_reply_to) = &message.in_reply_to {
        row["in_reply_to"] = json!(in_reply_to);
    }
    row
}

fn with_history_identity(mut expected: Value, actual: &Value, executor: &AgentId) -> Value {
    expected["execution"] = json!(HistoryExecutionOrigin {
        agent_id: executor.clone(),
        source: AgentSource::Native,
        usage_scope: UsageScope::SingleRequest,
    });
    expected["position"] = actual["position"].clone();
    expected["recorded_at"] = actual["recorded_at"].clone();
    expected["received_at"] = actual["received_at"].clone();
    expected["turn_id"] = actual["turn_id"].clone();
    expected
}

fn with_result_identity(mut expected: Value) -> Value {
    if let Some(map) = expected.as_object_mut() {
        map.remove("turn_id");
        map.remove("execution");
    }
    expected
}

fn user_rows(items: Value) -> Vec<Value> {
    items
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "user")
        .cloned()
        .collect()
}

async fn history_rows(f: &Fixture, target: &SessionRef) -> Vec<Value> {
    let page = f
        .host
        .history_read(
            &f.connection.caller(),
            &SessionTarget::from(target),
            &HistoryReadRequest {
                direction: HistoryDirection::Forward,
                cursor: None,
                limit: 100,
            },
        )
        .await
        .unwrap()
        .data;
    user_rows(serde_json::to_value(page.items).unwrap())
}

async fn result_rows(f: &Fixture, source: &TurnSource) -> Vec<Value> {
    let result = f
        .host
        .turn_result_snapshot(
            &f.connection.caller(),
            &SessionTarget::from(&source.session),
            &source.turn.turn_id,
        )
        .await
        .unwrap();
    user_rows(serde_json::to_value(result.history()).unwrap())
}

#[tokio::test]
async fn actual_child_input_and_completion_notification_keep_sources_after_restart() {
    let path = std::env::temp_dir().join(format!(
        "minicore-agent-history-{}",
        OperationId::new().unwrap()
    ));
    let mut f = Fixture::open(&path).await;
    let parent = f.persistent_agent().await;
    f.send(&parent, "delegate actual persistent work");
    let start = f.next(&parent).await;
    start.tool(
        "delegate-persistent",
        json!({
            "action":"create",
            "alias":"persistent-child", "mode":"persistent", "text":"actual child input\n完整任务原文",
        }),
    );
    let a = tokio::time::timeout(Duration::from_secs(5), f.calls.recv())
        .await
        .unwrap()
        .unwrap();
    let b = tokio::time::timeout(Duration::from_secs(5), f.calls.recv())
        .await
        .unwrap()
        .unwrap();
    let (parent_call, child_call) = if a.source.session == parent {
        (a, b)
    } else {
        (b, a)
    };
    assert_eq!(parent_call.source.session, parent);
    let launch = parent_call.last_tool_result();
    assert_eq!(launch["result"]["accepted"]["delivery"], "accepted");
    let child = child_call.source.session.clone();
    assert_eq!(launch["session_id"], json!(child.session_id));
    assert_eq!(launch["task_message_id"], launch["message_id"]);
    assert_eq!(launch["snapshot"]["label"], "persistent-child");
    let child_input = MessageInput {
        message_id: serde_json::from_value(launch["message_id"].clone()).unwrap(),
        mode: MessageMode::FollowUp,
        text: "actual child input\n完整任务原文".into(),
        in_reply_to: None,
    };
    parent_call.complete("delegation launched");
    f.finished(&parent_call.source).await;
    child_call.complete("actual child answer — 完整结果");
    f.finished(&child_call.source).await;
    let notification = f.next(&parent).await;
    let text = notification
        .request
        .messages()
        .iter()
        .rev()
        .find_map(|message| match message {
            ModelMessage::User(text) => Some(text.as_ref()),
            _ => None,
        })
        .unwrap();
    let (context, body) = input_context::decode(text);
    assert!(matches!(
        &context.source,
        MessageSource::Agent {
            source,
            member: None,
            relation: Some(AgentMessageRelation::Child),
            message_kind: Some(AgentMessageKind::Result),
            ..
        } if source == &child
    ));
    let notification_source = context.source.clone();
    assert_eq!(context.in_reply_to, Some(child_input.message_id.clone()));
    assert!(body.contains("actual child answer — 完整结果"));
    let notification_input = MessageInput {
        message_id: context.message_id,
        mode: context.mode.unwrap(),
        text: body.to_owned(),
        in_reply_to: context.in_reply_to,
    };
    notification.complete("notification consumed");
    f.finished(&notification.source).await;
    let child_history = history_rows(&f, &child).await;
    let child_task_source: MessageSource =
        serde_json::from_value(child_history[0]["source"].clone()).unwrap();
    assert!(matches!(
        &child_task_source,
        MessageSource::Agent {
            source,
            relation: Some(AgentMessageRelation::Parent),
            message_kind: Some(AgentMessageKind::Task),
            ..
        } if source == &parent
    ));
    let child_expected = with_history_identity(
        input_row(&child_input, child_task_source),
        &child_history[0],
        &child.agent_id,
    );
    let parent_history = history_rows(&f, &parent).await;
    let mut notification_expected = with_history_identity(
        input_row(&notification_input, notification_source),
        parent_history.last().unwrap(),
        &parent.agent_id,
    );
    notification_expected["delegations"] = json!([DelegationAssociation {
        root: None,
        parent: parent.clone(),
        origin: ToolCallRef {
            turn_id: start.source.turn.turn_id.clone(),
            tool_call_id: ToolCallId::new("delegate-persistent").unwrap(),
        },
        child: child.clone(),
        name: Some("persistent-child".into()),
        task_message_id: child_input.message_id.clone(),
        outcome: Some(TurnOutcome::Completed),
        terminal_turn_id: Some(child_call.source.turn.turn_id.clone()),
        terminal: Some(DelegationTerminal::Executed {
            turn_id: child_call.source.turn.turn_id.clone(),
            outcome: TurnOutcome::Completed,
        }),
    }]);
    let child_result_expected = with_result_identity(child_expected.clone());
    let notification_result_expected = with_result_identity(notification_expected.clone());
    assert_eq!(child_history, vec![child_expected.clone()]);
    assert_eq!(
        result_rows(&f, &child_call.source).await,
        vec![child_result_expected.clone()]
    );
    assert_eq!(parent_history.last(), Some(&notification_expected));
    assert_eq!(
        result_rows(&f, &notification.source).await,
        vec![notification_result_expected.clone()]
    );
    f.stop().await;
    drop(f);

    let f = Fixture::open(&path).await;
    assert_eq!(
        f.host
            .session_info(&f.connection.caller(), &(&child).into())
            .unwrap()
            .created_by_session_id
            .as_ref(),
        Some(&parent.session_id)
    );
    let lookup = f
        .host
        .session_delegations(
            &f.connection.caller(),
            SessionDelegationsRequest {
                target: Some((&parent).into()),
                task_message_id: Some(child_input.message_id),
                operation_id: None,
            },
        )
        .unwrap();
    assert!(matches!(
        lookup.lookup,
        Some(DelegationLookupStatus::NotRetained {})
    ));
    assert_eq!(history_rows(&f, &child).await, vec![child_expected]);
    assert_eq!(
        result_rows(&f, &child_call.source).await,
        vec![child_result_expected]
    );
    assert_eq!(history_rows(&f, &parent).await, parent_history);
    assert_eq!(
        result_rows(&f, &notification.source).await,
        vec![notification_result_expected]
    );
    f.stop().await;
    drop(f);
    std::fs::remove_dir_all(path).unwrap();
}
