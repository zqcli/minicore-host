//! Runtime tools plus explicit owner-port fixtures, not real Host integration.
mod support;
use minicore_host_protocol::*;
use minicore_host_runtime::tools::{Tool, ToolError, ToolExecutionOutcome, ToolInvocation};
use minicore_host_tools::*;
use serde_json::json;
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::*;

#[tokio::test]
async fn malformed_arguments_return_failed_diagnostics_without_entering_an_owner() {
    let port = FixtureTurn::new();
    let tool = AgentTool::new(port.port(), ScopeManager::new());
    let result = tool
        .execute(
            ToolInvocation::new(
                "invalid-agent-call".parse().unwrap(),
                "agent".parse().unwrap(),
                json!({"action":"create","resource":"agent","mode":"memory"}),
            )
            .unwrap(),
            context(),
        )
        .await
        .unwrap();
    let ToolExecutionOutcome::Failed(output) = result else {
        panic!("invalid arguments cannot produce successful tool execution")
    };
    assert_eq!(
        output.content().as_str(),
        "invalid agent arguments: missing field `name`"
    );
    assert!(port.state.events.lock().unwrap().is_empty());
}

#[tokio::test]
async fn create_without_text_only_creates_and_never_registers_delegation() {
    let port = FixtureTurn::new();
    let tool = AgentTool::new(port.port(), ScopeManager::new());
    let output=invoke(&tool,json!({"action":"create","resource":"agent","target":{"host_id":port.source.host_id},"name":"empty","mode":"memory"})).await;
    assert_eq!(output["kind"], "agent.create");
    assert!(output.get("message_id").is_none());
    assert_eq!(*port.state.events.lock().unwrap(), vec!["create_agent"]);
}
#[tokio::test]
async fn send_preserves_requested_queue_for_plain_delegated_and_appended_messages() {
    for (mode, queue) in [
        (None, "next-step"),
        (Some("steer"), "next-step"),
        (Some("follow_up"), "next-turn"),
    ] {
        let port = FixtureTurn::new();
        let tool = AgentTool::new(port.port(), ScopeManager::new());
        let child = session();
        let mut args = json!({"action":"send","target":{"kind":"session","agent_id":child.agent_id,"session_id":child.session_id},"text":"work"});
        if let Some(mode) = mode {
            args["mode"] = json!(mode);
        }
        // First ordinary, then enrolled, then an append to the existing relation.
        for delegate in [false, true, false] {
            args["delegate"] = json!(delegate);
            let receipt = invoke(&tool, args.clone()).await;
            assert_eq!(receipt["result"]["queue"], queue);
        }
    }
}
#[tokio::test]
async fn sessions_default_to_the_callers_agent_and_inherit_its_session_settings() {
    let port = FixtureTurn::new();
    let tool = AgentTool::new(port.port(), ScopeManager::new());
    invoke(&tool, json!({"action":"create","resource":"session"})).await;
    let explicit = json!({"action":"create","resource":"session","settings":{"reasoning":"high"}});
    invoke(&tool, explicit).await;
    let creates = port.state.session_creates.lock().unwrap().clone();
    let caller = SessionConfig::default();
    for (request, reasoning) in creates
        .iter()
        .zip([caller.reasoning, ReasoningPreference::High])
    {
        assert_eq!(request.target.host_id, port.source.host_id);
        assert_eq!(request.target.agent_id, port.source.session.agent_id);
        let settings = &request.overrides.as_ref().unwrap().0;
        assert_eq!(settings.model.as_ref(), Some(&caller.model));
        assert_eq!(settings.reasoning, Some(reasoning));
        assert_eq!(settings.execution.as_ref(), Some(&caller.execution));
    }
}

#[tokio::test]
async fn create_registers_receiver_before_acceptance_and_returns_real_facts() {
    let port = FixtureTurn::new();
    let tool = AgentTool::new(port.port(), ScopeManager::new());
    let output=invoke(&tool,json!({"action":"create","resource":"session","target":{"host_id":port.source.host_id,"agent_id":port.source.session.agent_id},"text":"work"})).await;
    assert_eq!(output["kind"], "session.create");
    assert_eq!(output["result"]["delivery"], "accepted");
    assert_eq!(output["result"]["steps"]["message"]["status"], "succeeded");
    assert_eq!(
        *port.state.events.lock().unwrap(),
        vec![
            "create_session",
            "register_scope",
            "register_sink",
            "accept_task",
            "project_relation"
        ]
    );
    let relation = port
        .state
        .relations
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    assert_eq!(
        relation.registration.task_message_id.as_str(),
        output["message_id"].as_str().unwrap()
    );
    assert_eq!(
        relation.registration.origin.tool_call_id.as_str(),
        "fixture-call"
    );
    assert!(relation.registration.temporary);
}
#[tokio::test]
async fn delegated_session_defaults_to_memory_and_propagates_name() {
    let port = FixtureTurn::new();
    let tool = AgentTool::new(port.port(), ScopeManager::new());
    let output = invoke(
        &tool,
        json!({"action":"create","name":"css-audit","text":"audit styles"}),
    )
    .await;
    assert_eq!(output["result"]["delivery"], "accepted");
    let created = port.state.session_creates.lock().unwrap().clone();
    assert_eq!(created[0].mode, Some(StorageMode::Memory));
    let relation = port
        .state
        .relations
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    assert_eq!(relation.registration.name.as_deref(), Some("css-audit"));
    assert!(relation.registration.temporary);
}
#[tokio::test]
async fn failed_preparation_preserves_creation_and_does_not_accept_task() {
    let port = FixtureTurn::new();
    port.state.prepare_fails.store(true, Ordering::Release);
    let tool = AgentTool::new(port.port(), ScopeManager::new());
    let output=invoke(&tool,json!({"action":"create","resource":"agent","target":{"host_id":port.source.host_id},"name":"reviewer","mode":"memory","text":"work"})).await;
    assert_eq!(output["result"]["steps"]["agent"]["status"], "succeeded");
    assert_eq!(output["result"]["steps"]["session"]["status"], "succeeded");
    assert_eq!(output["result"]["steps"]["message"]["status"], "failed");
    assert!(output.get("agent_id").is_some());
    assert!(output.get("message_id").is_some());
    assert!(
        !port
            .state
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == "accept_task")
    );
}
#[tokio::test]
async fn update_uses_one_snapshot_and_never_retries_a_conflict() {
    let port = FixtureTurn::new();
    port.state.update_conflict.store(true, Ordering::Release);
    let tool = AgentTool::new(port.port(), ScopeManager::new());
    let result = tool.execute(ToolInvocation::new(
        "fixture-call".parse().unwrap(), "agent".parse().unwrap(),
        json!({"action":"update","resource":"agent","target":{"host_id":port.source.host_id,"agent_id":port.source.session.agent_id},"changes":{"model":"new-model","name":"renamed"}}),
    ).unwrap(), context()).await.unwrap();
    let ToolExecutionOutcome::Failed(output) = result else {
        panic!("a business Fault must retain the native failed tool outcome");
    };
    let expected =
        json!({"error":Fault::new(FaultKind::AgentConfigConflict, "fixture revision changed")});
    assert_eq!(
        output.content().as_str(),
        serde_json::to_string(&expected).unwrap()
    );
    assert_eq!(port.state.snapshot_reads.load(Ordering::Acquire), 1);
    let writes = port.state.writes.lock().unwrap();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].expected_revision, 7);
    assert_eq!(
        writes[0].config.session_defaults.model.as_str(),
        "new-model"
    );
    assert_eq!(writes[0].name.as_str(), "renamed");
}
#[tokio::test]
async fn expired_turn_is_business_fault_and_cannot_use_owner_ports() {
    let port = FixtureTurn::new();
    port.active.store(false, Ordering::Release);
    let tool = AgentTool::new(port.port(), ScopeManager::new());
    let output=invoke(&tool,json!({"action":"create","resource":"agent","target":{"host_id":port.source.host_id},"name":"empty","mode":"memory"})).await;
    assert!(output.get("error").is_some());
    assert!(port.state.events.lock().unwrap().is_empty());
}
#[tokio::test]
async fn waiting_respects_pause_cancellation_and_business_timeout() {
    let port = FixtureTurn::new();
    let tool = AgentTool::new(port.port(), ScopeManager::new());
    port.state.ready.store(true, Ordering::Release);
    port.state.paused.store(true, Ordering::Release);
    let output = invoke(&tool, json!({"action":"wait","timeout_ms":1})).await;
    assert_eq!(output["status"], "timed_out");
    port.state.paused.store(false, Ordering::Release);
    let output = invoke(&tool, json!({"action":"wait"})).await;
    assert_eq!(output["status"], "input_available");
    let context = context();
    context.cancellation.cancel();
    let result = tool
        .execute(
            ToolInvocation::new(
                "c".parse().unwrap(),
                "agent".parse().unwrap(),
                json!({"action":"wait"}),
            )
            .unwrap(),
            context,
        )
        .await;
    assert_eq!(result.unwrap_err(), ToolError::Cancelled);
    assert!(
        port.state.ready.load(Ordering::Acquire),
        "wait did not consume the input"
    );
}
#[tokio::test]
async fn registry_freezes_exact_selected_specs_and_implementations() {
    let port = FixtureTurn::new();
    let mut registry = ToolRegistry::new();
    registry
        .register(Arc::new(AgentToolFactory::new(ScopeManager::new())))
        .unwrap();
    assert!(
        registry
            .register(Arc::new(AgentToolFactory::new(ScopeManager::new())))
            .is_err()
    );
    let empty = registry.bind(&[], port.port()).unwrap();
    assert!(empty.specs().is_empty());
    let selected = [ToolBinding {
        name: "agent".into(),
    }];
    let actual = registry.bind(&selected, port.port()).unwrap();
    assert_eq!(
        actual.get(&"agent".parse().unwrap()).unwrap().spec(),
        &registry.specs()[0]
    );
    assert!(
        registry
            .bind(&[selected[0].clone(), selected[0].clone()], port.port())
            .is_err()
    );
    assert!(
        registry
            .bind(
                &[ToolBinding {
                    name: "missing".into()
                }],
                port.port()
            )
            .is_err()
    );
}
#[tokio::test]
async fn next_step_wait_registers_before_checking_and_has_no_lost_wake_in_fixture() {
    let port = FixtureTurn::new();
    let tool = Arc::new(AgentTool::new(port.port(), ScopeManager::new()));
    let task = tokio::spawn({
        let tool = Arc::clone(&tool);
        async move { invoke(tool.as_ref(), json!({"action":"wait"})).await }
    });
    tokio::task::yield_now().await;
    port.state.ready.store(true, Ordering::Release);
    port.state.changed.notify_waiters();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()["status"],
        "input_available"
    );
}

#[tokio::test]
async fn pending_creation_reserves_shared_quota_until_failed_preparation_releases_it() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let lead_ref = session();
    let accepted = invoke(
        &AgentTool::new(root.port(), Arc::clone(&scopes)),
        json!({"action":"send","target":{"kind":"session","agent_id":lead_ref.agent_id,"session_id":lead_ref.session_id},"text":"lead","delegate":true,"allow_delegation":true,"max_children":1}),
    ).await;
    assert_eq!(accepted["result"]["delivery"], "accepted");

    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *root.state.creation_gate.lock().unwrap() = Some(Arc::clone(&gate));
    let lead = Arc::new(AgentTool::new(root.for_session(lead_ref).port(), scopes));
    let pending = tokio::spawn({
        let lead = Arc::clone(&lead);
        async move {
            invoke(
                lead.as_ref(),
                json!({"action":"create","text":"pending start"}),
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while root.state.session_creates.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let spare = session();
    let send = json!({"action":"send","target":{"kind":"session","agent_id":spare.agent_id,"session_id":spare.session_id},"text":"another task","delegate":true});
    let (create, delegated_send) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(
            invoke(
                lead.as_ref(),
                json!({"action":"create","mode":"persistent","text":"extra work"})
            ),
            invoke(lead.as_ref(), send.clone()),
        )
    })
    .await
    .expect("over-quota starts must not enter creation or wait on its I/O");
    for result in [create, delegated_send] {
        assert_eq!(
            result["error"]["message"],
            "active direct child limit (1) reached"
        );
    }
    assert_eq!(root.state.session_creates.lock().unwrap().len(), 1);

    root.state.prepare_fails.store(true, Ordering::Release);
    gate.add_permits(1);
    let failed = pending.await.unwrap();
    assert_eq!(failed["result"]["steps"]["message"]["status"], "failed");
    root.state.prepare_fails.store(false, Ordering::Release);
    assert_eq!(
        invoke(lead.as_ref(), send).await["result"]["delivery"],
        "accepted"
    );
}

#[tokio::test]
async fn dropped_startup_wait_still_cleans_a_created_temporary_session() {
    let port = FixtureTurn::new();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *port.state.creation_gate.lock().unwrap() = Some(Arc::clone(&gate));
    let tool = Arc::new(AgentTool::new(port.port(), ScopeManager::new()));
    let context = context();
    let cancellation = context.cancellation.clone();
    let args = json!({"action":"create","resource":"session","target":{"host_id":port.source.host_id,"agent_id":port.source.session.agent_id},"text":"work"});
    let caller = tokio::spawn({
        let tool = Arc::clone(&tool);
        async move {
            tool.execute(
                ToolInvocation::new(
                    "fixture-call".parse().unwrap(),
                    "agent".parse().unwrap(),
                    args,
                )
                .unwrap(),
                context,
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if port
                .state
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|event| event == "create_session")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    cancellation.cancel();
    caller.abort();
    gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let changed = port.state.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if port
                .state
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|event| event == "cleanup_created")
            {
                break;
            }
            changed.await;
        }
    })
    .await
    .unwrap();
    assert!(
        !port
            .state
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == "accept_task")
    );
}

#[tokio::test]
async fn f1_delegated_child_uses_parent_target_and_blocks_cross_scope_and_agent_default() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let root_tool = AgentTool::new(root.port(), Arc::clone(&scopes));
    let created = invoke(
        &root_tool,
        json!({"action":"create","name":"worker-1","text":"audit module"}),
    )
    .await;
    let child_ref = SessionRef {
        agent_id: created["agent_id"].as_str().unwrap().parse().unwrap(),
        session_id: created["session_id"].as_str().unwrap().parse().unwrap(),
    };
    let child_port = root.for_session(child_ref.clone());
    let child_tool = AgentTool::new(child_port.port(), Arc::clone(&scopes));

    // H7: `kind:parent` resolves directly to the exact parent session.
    let sent = invoke(
        &child_tool,
        json!({"action":"send","target":{"kind":"parent"},"text":"50% done"}),
    )
    .await;
    assert_eq!(sent["agent_id"], root.source.session.agent_id.as_str());
    assert_eq!(sent["session_id"], root.source.session.session_id.as_str());

    // H7: delegated child is forbidden from sending to `agent_default`.
    let failed_default = child_tool
        .execute(
            ToolInvocation::new(
                "send-default".parse().unwrap(),
                "agent".parse().unwrap(),
                json!({
                    "action":"send",
                    "target":{"kind":"agent_default","host_id":root.source.host_id,"agent_id":root.source.session.agent_id},
                    "text":"misrouted"
                }),
            )
            .unwrap(),
            context(),
        )
        .await
        .unwrap();
    let ToolExecutionOutcome::Failed(out) = failed_default else {
        panic!("delegated child send to agent_default must be rejected");
    };
    assert!(
        out.content().as_str().contains("agent_default"),
        "{}",
        out.content().as_str()
    );

    // H7: delegated child cannot send to an unrelated session outside its scope.
    let outsider = session();
    let failed_outside = child_tool
        .execute(
            ToolInvocation::new(
                "send-outside".parse().unwrap(),
                "agent".parse().unwrap(),
                json!({
                    "action":"send",
                    "target":{"kind":"session","agent_id":outsider.agent_id,"session_id":outsider.session_id},
                    "text":"cross-scope"
                }),
            )
            .unwrap(),
            context(),
        )
        .await
        .unwrap();
    let ToolExecutionOutcome::Failed(out) = failed_outside else {
        panic!("delegated child cross-scope send must be rejected");
    };
    assert!(
        out.content()
            .as_str()
            .contains("outside their delegation scope"),
        "{}",
        out.content().as_str()
    );
}

#[tokio::test]
async fn f1_inspect_children_and_released_memory_terminal_receipt() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let root_tool = AgentTool::new(root.port(), Arc::clone(&scopes));

    let created = invoke(
        &root_tool,
        json!({"action":"create","name":"fast-worker","text":"check tests"}),
    )
    .await;
    let child_ref = SessionRef {
        agent_id: created["agent_id"].as_str().unwrap().parse().unwrap(),
        session_id: created["session_id"].as_str().unwrap().parse().unwrap(),
    };

    // H3: batch `inspect(target: {kind: "children"})` shows the active child in one call.
    let active_summary = invoke(
        &root_tool,
        json!({"action":"inspect","target":{"kind":"children"}}),
    )
    .await;
    assert_eq!(active_summary["active_count"], 1);
    assert_eq!(active_summary["active"][0]["name"], "fast-worker");
    assert_eq!(active_summary["active"][0]["state"], "running");

    // Settle the memory child; it stays open in memory until Host exits or explicit close.
    let relation = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child_ref)
        .cloned()
        .unwrap();
    relation
        .sink
        .handoff(completion(&relation.registration, TurnOutcome::Completed))
        .unwrap();
    released(&root.state, 1).await;

    // H3: `inspect(target: {kind: "children"})` reports 0 active and 1 settled still open in memory.
    let settled_summary = invoke(
        &root_tool,
        json!({"action":"inspect","target":{"kind":"children"}}),
    )
    .await;
    assert_eq!(settled_summary["active_count"], 0);
    assert_eq!(settled_summary["settled_count"], 1);
    assert_eq!(settled_summary["settled"][0]["ephemeral_released"], false);
    assert_eq!(settled_summary["settled"][0]["lifecycle"], "open");

    // H2: if Host later removes the session (e.g. explicit close/delete), inspect falls back to
    // the semantic settled receipt instead of failing with 2202 AGENT_SESSION_NOT_FOUND.
    root.state.inspect_not_found.store(true, Ordering::Release);
    let receipt = invoke(
        &root_tool,
        json!({
            "action":"inspect",
            "target":{"kind":"session","agent_id":child_ref.agent_id,"session_id":child_ref.session_id}
        }),
    )
    .await;
    assert_eq!(receipt["data"]["lifecycle"], "open");
    assert_eq!(receipt["data"]["ephemeral_released"], false);
    assert_eq!(receipt["data"]["outcome"], "completed");
    assert_eq!(receipt["data"]["delivered"], true);
}

#[tokio::test]
async fn f1_wait_mode_all_settles_with_summary_and_wakes_immediately_on_user_steer() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let root_tool = Arc::new(AgentTool::new(root.port(), Arc::clone(&scopes)));

    let c1 = invoke(
        &root_tool,
        json!({"action":"create","name":"w1","text":"part 1"}),
    )
    .await;
    let c2 = invoke(
        &root_tool,
        json!({"action":"create","name":"w2","text":"part 2"}),
    )
    .await;
    let r1 = SessionRef {
        agent_id: c1["agent_id"].as_str().unwrap().parse().unwrap(),
        session_id: c1["session_id"].as_str().unwrap().parse().unwrap(),
    };
    let r2 = SessionRef {
        agent_id: c2["agent_id"].as_str().unwrap().parse().unwrap(),
        session_id: c2["session_id"].as_str().unwrap().parse().unwrap(),
    };

    // H10: user steer wakes `wait(mode: "all")` immediately with children summary.
    let waiter = tokio::spawn({
        let tool = Arc::clone(&root_tool);
        async move {
            invoke(
                &tool,
                json!({"action":"wait","mode":"all","timeout_ms":5000}),
            )
            .await
        }
    });
    tokio::task::yield_now().await;
    root.state.ready.store(true, Ordering::Release);
    root.state.changed.notify_waiters();
    let steer_wake = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(steer_wake["status"], "input_available");
    assert_eq!(steer_wake["children"]["active_count"], 2);

    // Clear steer and test `wait(mode: "all")` settling once both children finish.
    root.state.ready.store(false, Ordering::Release);
    let waiter_all = tokio::spawn({
        let tool = Arc::clone(&root_tool);
        async move {
            invoke(
                &tool,
                json!({"action":"wait","mode":"all","timeout_ms":5000}),
            )
            .await
        }
    });
    tokio::task::yield_now().await;
    for child in [&r1, &r2] {
        let rel = root
            .state
            .relations
            .lock()
            .unwrap()
            .get(child)
            .cloned()
            .unwrap();
        rel.sink
            .handoff(completion(&rel.registration, TurnOutcome::Completed))
            .unwrap();
    }
    released(&root.state, 2).await;
    let all_done = tokio::time::timeout(Duration::from_secs(1), waiter_all)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(all_done["status"], "all_settled");
    assert_eq!(all_done["children"]["active_count"], 0);
    assert_eq!(all_done["children"]["settled_count"], 2);
}
