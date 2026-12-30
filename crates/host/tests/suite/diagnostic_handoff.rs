//! Real `agent` tool delegation and handoff, including a caller that closes first.
use crate::diagnostic_support::*;
use minicore_host::HostClient;
use minicore_host_core::{
    BoundResources, HistoryItemData, Host, PreparedTurnBinding, ResourceFuture, ResourceResolver,
    collaboration::AgentTool,
};
use minicore_host_protocol::*;
use minicore_host_provider::{OpenAiChatConfig, OpenAiChatModel, SecretApiKey};
use minicore_host_runtime::diagnostics::{Options, Output, ShutdownOutcome};
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{Model, ModelDescriptor, ReasoningPreference as RuntimeReasoning},
    prompt::DefaultPromptProvider,
    tools::ToolSet,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Semaphore;

struct Resources {
    parent: Arc<dyn Model>,
    child: Arc<dyn Model>,
}
impl ResourceResolver for Resources {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        config.validate().map_err(|_| {
            Fault::new(
                FaultKind::SessionConfigInvalid,
                "invalid test configuration",
            )
        })
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        panic!("test uses actual Turn binding")
    }
    fn resolve_for_turn<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> ResourceFuture<'a> {
        Box::pin(async move {
            let parent = config.model.as_str() == "diagnostic/parent";
            let mut tools = ToolSet::builder();
            if parent && config.tools.iter().any(|t| t.name == "agent") {
                tools.register(AgentTool::new(
                    binding.capability(),
                    binding.collaboration()?,
                ));
            }
            Ok(BoundResources {
                replay_origin: None,
                execution: ExecutionConfig::new(
                    if parent {
                        self.parent.clone()
                    } else {
                        self.child.clone()
                    },
                    RuntimeReasoning::Auto,
                    tools.build().unwrap(),
                    None,
                    Arc::new(DefaultPromptProvider::new(None)),
                )
                .unwrap(),
                options: ExecutionOptions::default(),
            })
        })
    }
}
fn model(id: &str, endpoint: &str) -> Arc<dyn Model> {
    Arc::new(
        OpenAiChatModel::new(
            OpenAiChatConfig::new(
                endpoint,
                PROVIDER_MODEL,
                ModelDescriptor::new(
                    id.parse().unwrap(),
                    128_000,
                    BTreeSet::from([RuntimeReasoning::Auto]),
                    true,
                )
                .unwrap(),
            ),
            SecretApiKey::new(KEY).unwrap(),
        )
        .unwrap(),
    )
}
fn delegate_reply() -> Reply {
    let args = json!({
        "action": "create",
        "alias": "worker",
        "model": "diagnostic/child",
        "text": "PRIVATE_CHILD_TASK"
    })
    .to_string();
    Reply {
        status: 200,
        gate: None,
        body: format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"original-delegation-call","type":"function","function":{"name":"agent","arguments":args}}]},"finish_reason":null}]}),
            json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]})
        ),
    }
}

#[derive(Debug)]
struct CaseResult {
    parent: SessionRef,
    child: SessionRef,
    origin_turn_id: TurnId,
    task_message_id: MessageId,
    close_root: bool,
}

async fn run_handoff_case(close_root: bool) -> CaseResult {
    let child_gate = Arc::new(Semaphore::new(0));
    let child_http = Http::start(vec![Reply {
        gate: Some(child_gate.clone()),
        ..Reply::success()
    }])
    .await;
    let parent_http = if close_root {
        Http::start(vec![delegate_reply(), Reply::success()]).await
    } else {
        Http::start(vec![delegate_reply(), Reply::success(), Reply::success()]).await
    };
    let host = Host::memory(Arc::new(Resources {
        parent: model("diagnostic/parent", &parent_http.endpoint),
        child: model("diagnostic/child", &child_http.endpoint),
    }))
    .unwrap();
    let client = HostClient::in_process(host.clone()).unwrap();
    let mut creation = create(None);
    creation.config.session_defaults.model = "diagnostic/parent".parse().unwrap();
    creation.config.session_defaults.execution.approval = ApprovalMode::Auto;
    creation.config.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    let parent = target(&client.create_agent(creation, options()).await.unwrap());
    let parent_client = client.session(parent.clone());

    parent_client
        .send(BindingExpectation::Current {}, input(), options())
        .await
        .unwrap();
    let turn1 = active_turn(&parent_client).await;
    let turn1_result = wait_turn(&parent_client, &turn1).await;
    assert_eq!(
        turn1_result.info().unwrap().outcome,
        Some(TurnOutcome::Completed)
    );

    // Inspect recorded DelegationAssociation on Turn 1's tool result.
    let mut associations = Vec::new();
    for item in &turn1_result.history() {
        associations.extend(item.delegations.iter().cloned());
    }
    assert_eq!(associations.len(), 1);
    let assoc = &associations[0];
    assert!(assoc.parent_task_message_id.is_none());
    assert!(assoc.terminal.is_none());
    assert_eq!(assoc.parent, parent);
    assert_eq!(assoc.origin.turn_id, turn1);
    assert_eq!(
        assoc.origin.tool_call_id.as_str(),
        "original-delegation-call"
    );
    assert_eq!(assoc.name.as_deref(), Some("worker"));
    let child = assoc.child.clone();

    tokio::time::timeout(WAIT, child_http.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();

    if close_root {
        parent_client
            .close(
                BindingExpectation::Current {},
                OperationId::new().unwrap(),
                options(),
            )
            .await
            .unwrap();
        tokio::time::timeout(WAIT, async {
            loop {
                match parent_client.state(options()).await {
                    Ok(state) if state.data.lifecycle == SessionLifecycle::Closed => break,
                    Err(CallError::Business(f))
                        if matches!(
                            f.kind(),
                            Some(FaultKind::AgentSessionNotFound | FaultKind::HostAgentNotFound)
                        ) =>
                    {
                        // Closing the last memory Session may reclaim its Agent
                        // before this observation; both ownership levels are terminal.
                        break;
                    }
                    Ok(_) => tokio::task::yield_now().await,
                    Err(other) => panic!("unexpected parent close state error: {other:?}"),
                }
            }
        })
        .await
        .unwrap();
        // Closing the caller cannot cancel an accepted Turn in another Session.
        let child_client = client.session(&child);
        let state = child_client.state(options()).await.unwrap();
        assert!(state.data.active_turn_id.is_some());
        child_gate.add_permits(1);
        let completed = child_client.wait_idle(options()).await.unwrap();
        assert_eq!(completed.data.last_outcome, Some(TurnOutcome::Completed));
        let tasks = child_client.delegations(options()).await.unwrap();
        assert_eq!(tasks.incoming.len(), 1);
        let task = &tasks.incoming[0];
        assert_eq!(task.task_message_id, assoc.task_message_id);
        assert_eq!(task.execution.outcome(), Some(TurnOutcome::Completed));
        assert!(
            matches!(&task.delivery, DelegationDeliveryStatus::Failed { fault } if fault.diagnostic_id().is_some())
        );
        stop(&host).await;
        assert_eq!(child_http.finish().await.len(), 1);
        assert_eq!(parent_http.finish().await.len(), 2);
    } else {
        child_gate.add_permits(1);
        let turn2 = latest_result(&parent_client, 1).await;
        assert_eq!(turn2.info().unwrap().outcome, Some(TurnOutcome::Completed));
        let page = parent_client
            .history(
                HistoryReadRequest {
                    anchor_turn_id: None,
                    direction: HistoryDirection::Forward,
                    cursor: None,
                    limit: 50,
                },
                options(),
            )
            .await
            .unwrap();
        let handoff_user = page
            .data
            .items
            .iter()
            .find_map(|row| match &row.item {
                HistoryItemData::User { text, .. } if text.contains("<delegation-result") => {
                    Some((text.clone(), &row.delegations))
                }
                _ => None,
            })
            .expect("parent must receive <delegation-result> handoff");
        assert!(handoff_user.0.contains("label=\"worker\""));
        assert!(
            handoff_user
                .0
                .contains(&format!("session_id=\"{}\"", child.session_id))
        );
        assert_eq!(handoff_user.1.len(), 1);
        assert_eq!(handoff_user.1[0].outcome(), Some(TurnOutcome::Completed));
        assert_eq!(handoff_user.1[0].child, child);
        assert_eq!(handoff_user.1[0].task_message_id, assoc.task_message_id);
        assert!(matches!(
            handoff_user.1[0].terminal,
            Some(DelegationTerminal::Executed {
                outcome: TurnOutcome::Completed,
                ..
            })
        ));

        parent_client
            .close(
                BindingExpectation::Current {},
                OperationId::new().unwrap(),
                options(),
            )
            .await
            .unwrap();
        stop(&host).await;
        assert_eq!(child_http.finish().await.len(), 1);
        assert_eq!(parent_http.finish().await.len(), 3);
    }

    CaseResult {
        parent,
        child,
        origin_turn_id: turn1,
        task_message_id: assoc.task_message_id.clone(),
        close_root,
    }
}

#[test]
fn handoff_records_execution_and_delivery_independently_without_body() {
    let _lock = blocking_lock();
    let directory = tempfile::tempdir().unwrap();
    let log = directory.path().join("diagnostic.jsonl");

    // Same business path without any diagnostics subscriber.
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(3)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let _ = run_handoff_case(false).await;
        });

    let mut logging = Options::new("diagnostic-handoff");
    logging.level = tracing::Level::TRACE;
    logging.output = Output::File(log.clone());
    let (dispatch, guard) = minicore_host_runtime::diagnostics::prepare(logging).unwrap();
    let expected = Arc::new(Mutex::new(Vec::new()));
    let captured = expected.clone();
    run_with_multi_thread_subscriber(dispatch, move || async move {
        for close_root in [false, true] {
            let entry = run_handoff_case(close_root).await;
            captured.lock().unwrap().push(entry);
        }
    });

    assert_eq!(
        guard.shutdown(Duration::from_secs(2)),
        ShutdownOutcome::Flushed
    );
    let expected = Arc::try_unwrap(expected).unwrap().into_inner().unwrap();
    let text = std::fs::read_to_string(&log).unwrap();
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for case in expected {
        let started: Vec<_> = rows
            .iter()
            .filter(|row| {
                row["event"] == "delegation.started"
                    && row["session_id"] == case.child.session_id.as_str()
            })
            .collect();
        assert_eq!(started.len(), 1);
        let s = started[0];
        assert_eq!(s["component"], "agent.delegation");
        assert_eq!(s["level"], "INFO");
        assert_eq!(s["agent_id"], case.child.agent_id.as_str());
        assert_eq!(s["attributes"]["delegation_name"], "worker");
        assert_eq!(
            s["attributes"]["delegated_by"],
            case.parent.session_id.as_str()
        );
        assert_eq!(
            s["attributes"]["delegated_by_agent"],
            case.parent.agent_id.as_str()
        );
        assert_eq!(s["message_id"], case.task_message_id.as_str());
        assert_eq!(
            s["attributes"]["origin_turn_id"],
            case.origin_turn_id.as_str()
        );
        assert_eq!(
            s["attributes"]["origin_tool_call_id"],
            "original-delegation-call"
        );
        assert_eq!(s["attributes"]["depth"], 1);
        assert_eq!(s["attributes"]["allow_delegation"], false);
        assert_eq!(s["attributes"]["active_delegations"], 1);

        let settled: Vec<_> = rows
            .iter()
            .filter(|row| {
                matches!(
                    row["event"].as_str(),
                    Some("delegation.settled" | "delegation.settle_failed")
                ) && row["session_id"] == case.child.session_id.as_str()
            })
            .collect();
        assert_eq!(settled.len(), 1);
        let d = settled[0];
        assert_eq!(d["component"], "agent.delegation");
        if case.close_root {
            assert_eq!(d["event"], "delegation.settle_failed");
            assert_eq!(d["level"], "ERROR");
        } else {
            assert_eq!(d["event"], "delegation.settled");
            assert_eq!(d["level"], "INFO");
        }
        assert_eq!(d["attributes"]["delegation_name"], "worker");
        assert_eq!(d["attributes"]["delivered"], !case.close_root);
        assert_eq!(d["message_id"], case.task_message_id.as_str());
        assert_eq!(d["attributes"]["outcome"], "completed");
        assert_eq!(
            rows.iter()
                .filter(|row| row["event"] == "message.send_error"
                    && row["attributes"]["phase"] == "delegation_notify"
                    && row["attributes"]["task_message_id"] == case.task_message_id.as_str()
                    && row["attributes"]["target_session_id"] == case.parent.session_id.as_str())
                .count(),
            usize::from(case.close_root)
        );
        assert!(d["attributes"]["duration_ms"].is_u64());
        assert_eq!(
            rows.iter()
                .filter(|row| row["level"] == "ERROR"
                    && row["session_id"] == case.child.session_id.as_str())
                .count(),
            usize::from(case.close_root)
        );
    }
    for private in [
        KEY,
        ROLE,
        BODY,
        ANSWER,
        FRAMEWORK,
        PROVIDER_MODEL,
        "PRIVATE_CHILD_TASK",
        directory.path().to_str().unwrap(),
    ] {
        assert!(!text.contains(private));
    }
}
