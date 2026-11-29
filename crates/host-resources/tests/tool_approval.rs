//! Explicit local HTTP/SSE model fixture, real production resources + Host +
//! Runtime. The registered external fixture records actual execute invocations.
#[allow(dead_code)]
#[path = "support/production.rs"]
mod support;

use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_resources::HostResourceBuilder;
use minicore_host_runtime::{
    HistoryItem,
    tools::{
        Tool, ToolContext, ToolExecutionOutcome, ToolFuture, ToolInvocation, ToolOutput,
        ToolResultOutcome, ToolSpec,
    },
};
use minicore_host_tools::{ToolFactory, ToolRegistry, TurnPort};
use minicore_host_workspace::{ChangeScope, ChangesListRequest, EditOutcome, FileSnapshot};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use support::*;

#[derive(Clone)]
struct RegisteredExternalFixture {
    spec: ToolSpec,
    executions: Arc<AtomicUsize>,
    side_effect: std::path::PathBuf,
}
impl ToolFactory for RegisteredExternalFixture {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    fn bind(&self, _: Arc<dyn TurnPort>) -> Result<Arc<dyn Tool>, Fault> {
        Ok(Arc::new(self.clone()))
    }
}
impl Tool for RegisteredExternalFixture {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    fn execute(&self, _: ToolInvocation, _: ToolContext) -> ToolFuture<'_> {
        std::fs::write(&self.side_effect, "actual external tool side effect").unwrap();
        self.executions.fetch_add(1, Ordering::AcqRel);
        Box::pin(async {
            Ok(ToolExecutionOutcome::Completed(
                ToolOutput::new("actual external fixture execution").unwrap(),
            ))
        })
    }
}

async fn pending(host: &Host, caller: &CallerContext, target: &SessionRef) -> SessionSnapshot {
    let mut changes = host.session_states(caller, target).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = host.session_state(caller, target).unwrap();
            if !snapshot.data.pending_interactions.is_empty() {
                return snapshot;
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .expect("actual Runtime approval waiting point")
}

async fn external_scenario(name: &str, mode: ApprovalMode, decision: ApprovalAnswer) {
    let directory = tempfile::tempdir().unwrap();
    let side_effect = directory.path().join("external-effect");
    let executions = Arc::new(AtomicUsize::new(0));
    let mut registry = ToolRegistry::new();
    registry
        .register(Arc::new(RegisteredExternalFixture {
            spec: ToolSpec::new(
                name.parse().unwrap(),
                "Registered external test fixture with an execution counter",
                json!({"type":"object","additionalProperties":true}),
            )
            .unwrap(),
            executions: executions.clone(),
            side_effect: side_effect.clone(),
        }))
        .unwrap();
    let builder = HostResourceBuilder::new(Arc::new(registry));
    let arguments = if name == "agent" {
        json!({"action":"wait","timeout_ms":0})
    } else {
        json!({})
    };
    let final_gate = Arc::new(tokio::sync::Semaphore::new(0));
    let mut server = Server::start(vec![
        (tool_answer("external-call", name, arguments), None),
        (answer("external call settled"), Some(final_gate.clone())),
    ])
    .await;
    let mut host_config = config(&server.endpoint);
    host_config.tools = selection(&[name]);
    let host = Host::memory_configured(prepare(&builder, host_config).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut create = request(selection(&[name]), None);
    create.config.session_defaults.execution.approval = mode;
    let receipt = host.create_agent_async(&caller, create).await.unwrap();
    let target = SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    };
    send(&host, &caller, &target, "call registered fixture");
    let first = server.request().await;
    assert_eq!(first["tools"][0]["function"]["name"], name);
    assert!(
        !first
            .to_string()
            .contains("Current session context (data for explicit agent targets")
    );
    if mode == ApprovalMode::Ask {
        let snapshot = pending(&host, &caller, &target).await;
        assert_eq!(executions.load(Ordering::Acquire), 0);
        let waiting = &snapshot.data.pending_interactions[0];
        assert_eq!(waiting.tool_call_id.0, "external-call");
        assert_eq!(waiting.name, name);
        assert!(!side_effect.exists());
        assert!(matches!(
            waiting.request,
            InteractionRequestData::Approval { .. }
        ));
        let request = InteractionAnswerRequest {
            operation_id: OperationId::new().unwrap(),
            turn_id: snapshot.data.active_turn_id.clone().unwrap(),
            load_id: snapshot.data.load_id.clone().unwrap(),
            interaction_id: waiting.interaction_id.clone(),
            answer: InteractionAnswerData::Approval { decision },
        };
        let observer = host.connect().unwrap();
        assert_eq!(
            host.answer_interaction(&observer.caller(), &target, request.clone())
                .unwrap_err()
                .kind(),
            Some(FaultKind::HostAccessReadOnly)
        );
        let mut wrong = request.clone();
        wrong.load_id = LoadId::new().unwrap();
        assert_eq!(
            host.answer_interaction(&caller, &target, wrong)
                .unwrap_err()
                .kind(),
            Some(FaultKind::SessionOwnershipMismatch)
        );
        let mut wrong = request.clone();
        wrong.turn_id = TurnId::new().unwrap();
        assert_eq!(
            host.answer_interaction(&caller, &target, wrong)
                .unwrap_err()
                .kind(),
            Some(FaultKind::SessionTurnNotFound)
        );
        let mut wrong = request.clone();
        wrong.interaction_id = InteractionId::new().unwrap();
        assert_eq!(
            host.answer_interaction(&caller, &target, wrong)
                .unwrap_err()
                .kind(),
            Some(FaultKind::SessionInteractionNotPending)
        );
        assert_eq!(executions.load(Ordering::Acquire), 0);
        let accepted = host
            .answer_interaction(&caller, &target, request.clone())
            .unwrap();
        assert_eq!(accepted.turn_id, request.turn_id);
        assert_eq!(accepted.load_id, request.load_id);
        assert_eq!(accepted.interaction_id, request.interaction_id);
        assert_eq!(accepted.result.status, InteractionAnswerStatus::Answered);
        assert_eq!(
            host.answer_interaction(&caller, &target, request)
                .unwrap_err()
                .kind(),
            Some(FaultKind::SessionInteractionNotPending)
        );
    }
    server.request().await;
    final_gate.add_permits(1);
    let turns = settled(&host, &caller, &target, 1).await;
    assert_eq!(turns[0].outcome, Some(TurnOutcome::Completed));
    let allowed = mode == ApprovalMode::Auto
        || (mode == ApprovalMode::Ask && decision == ApprovalAnswer::AllowOnce);
    assert_eq!(executions.load(Ordering::Acquire), usize::from(allowed));
    assert_eq!(side_effect.exists(), allowed);
    if allowed {
        assert_eq!(
            std::fs::read(&side_effect).unwrap(),
            b"actual external tool side effect"
        );
    }
    let history = host.history(&caller, &target).unwrap();
    let result = history
        .iter()
        .find_map(|item| match item {
            HistoryItem::ToolResult(result) if result.call_id.as_str() == "external-call" => {
                Some(result)
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(
        result.outcome,
        if allowed {
            ToolResultOutcome::Success
        } else {
            ToolResultOutcome::Denied
        }
    );
    assert!(
        host.session_state(&caller, &target)
            .unwrap()
            .data
            .pending_interactions
            .is_empty()
    );
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
}

#[tokio::test]
async fn registered_external_ask_preserves_original_identity_and_waits_for_allow_once() {
    external_scenario(
        "registered_external",
        ApprovalMode::Ask,
        ApprovalAnswer::AllowOnce,
    )
    .await;
}
#[tokio::test]
async fn registered_external_ask_deny_does_not_execute() {
    external_scenario(
        "registered_external",
        ApprovalMode::Ask,
        ApprovalAnswer::Deny,
    )
    .await;
}
#[tokio::test]
async fn registered_external_explicit_auto_executes() {
    external_scenario(
        "registered_external",
        ApprovalMode::Auto,
        ApprovalAnswer::AllowOnce,
    )
    .await;
}

#[tokio::test]
async fn outside_workspace_writes_are_recorded_only_after_ask_approval() {
    for decision in [ApprovalAnswer::Deny, ApprovalAnswer::AllowOnce] {
        let workspace_root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let file = outside.path().join("file");
        std::fs::write(&file, "before\n").unwrap();
        let mut server = Server::start(vec![
            (
                tool_answer(
                    "outside-write",
                    "write",
                    json!({"path": file, "content": "after\n"}),
                ),
                None,
            ),
            (answer("write settled"), None),
        ])
        .await;
        let builder = HostResourceBuilder::builtins().unwrap();
        let host =
            Host::memory_configured(prepare(&builder, config(&server.endpoint)).await).unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let mut creation = request(selection(&["write"]), workspace(workspace_root.path()));
        creation.config.session_defaults.execution.approval = ApprovalMode::Ask;
        let created = host.create_agent_async(&caller, creation).await.unwrap();
        let target = SessionRef {
            agent_id: created.agent_id.unwrap(),
            session_id: created.session_id.unwrap(),
        };
        let changes = || {
            host.session_changes(
                &caller,
                &target,
                ChangesListRequest {
                    scope: ChangeScope::Session,
                    limit: 10,
                    cursor: None,
                },
            )
            .unwrap()
            .records
        };
        send(&host, &caller, &target, "write outside workspace");
        server.request().await;
        let snapshot = pending(&host, &caller, &target).await;
        assert_eq!(std::fs::read(&file).unwrap(), b"before\n");
        assert!(changes().is_empty());
        let waiting = &snapshot.data.pending_interactions[0];
        let InteractionRequestData::Approval { prompt, .. } = &waiting.request else {
            panic!("outside write must ask for approval");
        };
        assert!(prompt.contains("outside workspace"));
        assert!(prompt.contains(std::fs::canonicalize(&file).unwrap().to_str().unwrap()));
        host.answer_interaction(
            &caller,
            &target,
            InteractionAnswerRequest {
                operation_id: OperationId::new().unwrap(),
                turn_id: snapshot.data.active_turn_id.unwrap(),
                load_id: snapshot.data.load_id.unwrap(),
                interaction_id: waiting.interaction_id.clone(),
                answer: InteractionAnswerData::Approval { decision },
            },
        )
        .unwrap();
        server.request().await;
        settled(&host, &caller, &target, 1).await;
        let allowed = decision == ApprovalAnswer::AllowOnce;
        assert_eq!(
            std::fs::read(&file).unwrap(),
            if allowed {
                b"after\n".as_slice()
            } else {
                b"before\n".as_slice()
            }
        );
        let records = changes();
        assert_eq!(records.len(), usize::from(allowed));
        if allowed {
            assert_eq!(
                records[0].path,
                std::fs::canonicalize(&file).unwrap().to_str().unwrap()
            );
            let retained = host
                .session_change_record(&caller, &target, &records[0].change_ref)
                .unwrap();
            assert_eq!(retained.before, FileSnapshot::Content(b"before\n".to_vec()));
            assert_eq!(retained.after, FileSnapshot::Content(b"after\n".to_vec()));
            assert_eq!(retained.outcome, EditOutcome::Applied);
        }
        let history = host.history(&caller, &target).unwrap();
        let result = history
            .iter()
            .find_map(|item| match item {
                HistoryItem::ToolResult(result) if result.call_id.as_str() == "outside-write" => {
                    Some(result)
                }
                _ => None,
            })
            .unwrap();
        assert_eq!(
            result.outcome,
            if allowed {
                ToolResultOutcome::Success
            } else {
                ToolResultOutcome::Denied
            }
        );
        host.shutdown(
            &caller,
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Force,
            },
        )
        .unwrap();
    }
}

#[tokio::test]
async fn external_factory_named_read_keeps_mutating_semantics_in_every_mode() {
    for mode in [ApprovalMode::Ask, ApprovalMode::Auto] {
        external_scenario("read", mode, ApprovalAnswer::AllowOnce).await;
    }
}
#[tokio::test]
async fn external_factory_named_agent_keeps_mutating_semantics_in_every_mode() {
    for mode in [ApprovalMode::Ask, ApprovalMode::Auto] {
        external_scenario("agent", mode, ApprovalAnswer::AllowOnce).await;
    }
}

#[tokio::test]
async fn malformed_builtin_agent_arguments_return_failed_details_without_approval_or_child_creation()
 {
    for mode in [ApprovalMode::Ask, ApprovalMode::Auto] {
        let mut server = Server::start(vec![
            (
                tool_answer(
                    "invalid-agent",
                    "agent",
                    json!({"action":"create","resource":"agent","mode":"memory"}),
                ),
                None,
            ),
            (answer("invalid arguments recorded"), None),
        ])
        .await;
        let builder = HostResourceBuilder::builtins().unwrap();
        let mut configured = config(&server.endpoint);
        configured.tools = selection(&["agent"]);
        let host = Host::memory_configured(prepare(&builder, configured).await).unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let mut creation = request(selection(&["agent"]), None);
        creation.config.session_defaults.execution.approval = mode;
        let created = host.create_agent_async(&caller, creation).await.unwrap();
        let target = SessionRef {
            agent_id: created.agent_id.unwrap(),
            session_id: created.session_id.unwrap(),
        };
        send(&host, &caller, &target, "exercise invalid arguments");
        server.request().await;
        let followup = server.request().await;
        let output = followup["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|message| message["role"] == "tool")
            .unwrap();
        assert_eq!(output["tool_call_id"], "invalid-agent");
        assert_eq!(
            output["content"],
            "invalid agent arguments: missing field `name`"
        );
        settled(&host, &caller, &target, 1).await;
        let history = host.history(&caller, &target).unwrap();
        let result = history
            .iter()
            .find_map(|item| match item {
                HistoryItem::ToolResult(result) => Some(result),
                _ => None,
            })
            .unwrap();
        assert_eq!(result.outcome, ToolResultOutcome::Failed);
        assert!(
            host.session_state(&caller, &target)
                .unwrap()
                .data
                .pending_interactions
                .is_empty()
        );
        let sessions = host
            .sessions(
                &caller,
                &AgentRef {
                    host_id: created.host_id,
                    agent_id: target.agent_id.clone(),
                },
            )
            .unwrap();
        assert_eq!(sessions.len(), 1);
        host.shutdown(
            &caller,
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Force,
            },
        )
        .unwrap();
    }
}
