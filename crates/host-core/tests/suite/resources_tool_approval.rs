//! Explicit local HTTP/SSE model fixture, real production resources + Host +
//! Runtime with built-in tools (`bash`, `write`, `agent`).
use crate::support::resources as support;

use crate::support::pending;
use minicore_host_core::runtime_resources::HostResourceBuilder;
use minicore_host_core::workspace::{ChangeScope, ChangesListRequest, EditOutcome, FileSnapshot};
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_runtime::tools::ToolResultOutcome;
use serde_json::json;
use support::*;

async fn bash_approval_scenario(mode: ApprovalMode, decision: ApprovalDecision) {
    let directory = tempfile::tempdir().unwrap();
    let side_effect = directory.path().join("bash-effect");
    let builder = HostResourceBuilder::builtins().unwrap();
    let arguments = json!({
        "command": format!("printf 'actual bash side effect' > '{}'", side_effect.display())
    });
    let final_gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let mut server = Server::start(vec![
        (tool_answer("bash-call", "bash", arguments), None),
        (answer("bash call settled"), Some(final_gate.clone())),
    ])
    .await;
    let mut host_config = config(&server.endpoint);
    host_config.tools = selection(&["bash"]);
    let host = Host::memory_configured(prepare(&builder, host_config).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut create = request(selection(&["bash"]), workspace(directory.path()));
    create.config.session_defaults.execution.approval = mode;
    let receipt = host.create_agent_async(&caller, create).await.unwrap();
    let target = SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    };
    send(&host, &caller, &target, "run bash inside workspace");
    let first = server.request().await;
    assert_eq!(first["tools"][0]["function"]["name"], "bash");
    assert!(!first.to_string().contains("<session_context>"));
    if mode == ApprovalMode::Ask {
        let snapshot = pending(&host, &caller, &target).await;
        let waiting = &snapshot.data.pending_interactions[0];
        assert_eq!(waiting.tool_call_id.as_str(), "bash-call");
        assert_eq!(waiting.name, "bash");
        assert!(!side_effect.exists());
        assert!(matches!(
            waiting.request,
            InteractionRequestData::Approval { .. }
        ));
        let request = InteractionAnswerRequest {
            target: target.session_id.clone().into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            interaction_id: waiting.interaction_id.clone(),
            decision,
        };
        let observer = host.connect().unwrap();
        assert_eq!(
            host.answer_interaction(&observer.caller(), request.clone())
                .unwrap_err()
                .kind(),
            Some(FaultKind::HostAccessReadOnly)
        );
        let mut wrong = request.clone();
        wrong.interaction_id = InteractionId::new().unwrap();
        assert_eq!(
            host.answer_interaction(&caller, wrong).unwrap_err().kind(),
            Some(FaultKind::SessionInteractionNotPending)
        );
        assert!(!side_effect.exists());
        let accepted = host.answer_interaction(&caller, request.clone()).unwrap();
        assert_eq!(accepted.interaction_id, request.interaction_id);
        assert_eq!(accepted.result.status, InteractionAnswerStatus::Answered);
        assert_eq!(
            host.answer_interaction(&caller, request)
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
        || (mode == ApprovalMode::Ask && decision == ApprovalDecision::AllowOnce);
    assert_eq!(side_effect.exists(), allowed);
    if allowed {
        assert_eq!(
            std::fs::read(&side_effect).unwrap(),
            b"actual bash side effect"
        );
    }
    let history = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    let result = history
        .iter()
        .find_map(|row| match &row.item {
            HistoryItemData::ToolResult {
                tool_call_id,
                result,
                ..
            } if tool_call_id.as_str() == "bash-call" => Some(result),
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
        host.session_state(&caller, &SessionTarget::from(&target))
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
async fn bash_ask_preserves_original_identity_and_waits_for_allow_once() {
    bash_approval_scenario(ApprovalMode::Ask, ApprovalDecision::AllowOnce).await;
}

#[tokio::test]
async fn bash_ask_deny_does_not_execute() {
    bash_approval_scenario(ApprovalMode::Ask, ApprovalDecision::Deny).await;
}

#[tokio::test]
async fn bash_explicit_auto_executes() {
    bash_approval_scenario(ApprovalMode::Auto, ApprovalDecision::AllowOnce).await;
}

#[tokio::test]
async fn outside_workspace_writes_are_recorded_only_after_ask_approval() {
    for decision in [ApprovalDecision::Deny, ApprovalDecision::AllowOnce] {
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
                &SessionTarget::from(&target),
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
        let InteractionRequestData::Approval { prompt, .. } = &waiting.request;
        assert!(prompt.contains("outside workspace"));
        assert!(prompt.contains(std::fs::canonicalize(&file).unwrap().to_str().unwrap()));
        host.answer_interaction(
            &caller,
            InteractionAnswerRequest {
                target: target.session_id.clone().into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                interaction_id: waiting.interaction_id.clone(),
                decision,
            },
        )
        .unwrap();
        server.request().await;
        settled(&host, &caller, &target, 1).await;
        let allowed = decision == ApprovalDecision::AllowOnce;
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
                .session_change_record(
                    &caller,
                    &SessionTarget::from(&target),
                    &records[0].change_ref,
                )
                .unwrap();
            assert_eq!(retained.before, FileSnapshot::Content(b"before\n".to_vec()));
            assert_eq!(retained.after, FileSnapshot::Content(b"after\n".to_vec()));
            assert_eq!(retained.outcome, EditOutcome::Applied);
        }
        let history = crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap();
        let result = history
            .iter()
            .find_map(|row| match &row.item {
                HistoryItemData::ToolResult {
                    tool_call_id,
                    result,
                    ..
                } if tool_call_id.as_str() == "outside-write" => Some(result),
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
async fn auto_agent_without_hooks_reports_original_target_lookup_faults() {
    let absent = SessionId::new().unwrap();
    let cases = [
        ("send", absent.as_str(), FaultKind::AgentSessionNotFound),
        ("delegate", absent.as_str(), FaultKind::AgentSessionNotFound),
        ("send", "unknown-worker", FaultKind::SessionInputInvalid),
        ("delegate", "unknown-worker", FaultKind::SessionInputInvalid),
        ("send", "parent", FaultKind::SessionInputInvalid),
    ];
    let mut replies = Vec::new();
    for (index, (action, target, _)) in cases.iter().enumerate() {
        let arguments = json!({"action":action,"target":target,"text":"private"});
        replies.push((
            tool_answer(&format!("lookup-{index}"), "agent", arguments),
            None,
        ));
    }
    replies.push((answer("lookups settled"), None));
    let server = Server::start(replies).await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut configured = config(&server.endpoint);
    configured.tools = selection(&["agent"]);
    let host = Host::memory_configured(prepare(&builder, configured).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let source = create(&host, &caller, selection(&["agent"]), None).await;
    send(&host, &caller, &source, "exercise unresolved targets");
    assert_eq!(
        settled(&host, &caller, &source, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );
    let history = crate::support::all_history(&host, &caller, &source)
        .await
        .unwrap();
    let results: Vec<_> = history
        .iter()
        .filter_map(|row| match &row.item {
            HistoryItemData::ToolResult { result, .. } => Some(result),
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), cases.len());
    for (result, (_, target, kind)) in results.into_iter().zip(cases) {
        assert_eq!(result.outcome, ToolResultOutcome::Failed);
        let body: serde_json::Value =
            serde_json::from_str(result.output.content().as_str()).unwrap();
        let error = &body["error"];
        assert_eq!(error["code"], kind.code());
        let message = match target {
            "parent" => "no parent for this Turn",
            "unknown-worker" => "unknown local Session alias",
            _ => "Session is not retained",
        };
        assert_eq!(error["message"], message);
    }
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
        assert!(
            output["content"]
                .as_str()
                .unwrap()
                .starts_with("invalid agent arguments: ")
        );
        settled(&host, &caller, &target, 1).await;
        let history = crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap();
        let result = history
            .iter()
            .find_map(|row| match &row.item {
                HistoryItemData::ToolResult { result, .. } => Some(result),
                _ => None,
            })
            .unwrap();
        assert_eq!(result.outcome, ToolResultOutcome::Failed);
        assert!(
            host.session_state(&caller, &SessionTarget::from(&target))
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
