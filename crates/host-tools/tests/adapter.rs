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

fn limited_turn(limit: usize) -> Arc<FixtureTurn> {
    let mut turn = FixtureTurn::new();
    Arc::get_mut(&mut turn).unwrap().max_active_team_members = limit.try_into().unwrap();
    turn
}

async fn capacity(tool: &AgentTool) -> serde_json::Value {
    invoke(tool, json!({"action":"inspect","target":{"kind":"team"}})).await["delegation_capacity"]
        .clone()
}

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
    let output = invoke(
        &tool,
        json!({"action":"create","resource":"agent","name":"empty","mode":"memory"}),
    )
    .await;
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
    let output=invoke(&tool,json!({"action":"create","resource":"session","agent":port.source.session.agent_id,"member":"worker-1","text":"work"})).await;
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
async fn delegated_session_defaults_to_memory_and_propagates_member() {
    let port = FixtureTurn::new();
    let tool = AgentTool::new(port.port(), ScopeManager::new());
    let output = invoke(
        &tool,
        json!({"action":"create","member":"css-audit","text":"audit styles"}),
    )
    .await;
    assert_eq!(output["result"]["delivery"], "accepted");
    assert_eq!(output["member"], "css-audit");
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
    let output=invoke(&tool,json!({"action":"create","resource":"agent","name":"reviewer","mode":"memory","text":"work"})).await;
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
    let output = invoke(
        &tool,
        json!({"action":"create","resource":"agent","name":"empty","mode":"memory"}),
    )
    .await;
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
async fn pending_creation_reserves_the_shared_team_pool_until_failure_releases_it() {
    let root = limited_turn(2);
    let scopes = ScopeManager::new();
    let root_tool = AgentTool::new(root.port(), Arc::clone(&scopes));
    let lead_ref = session();
    let accepted = invoke(
        &root_tool,
        json!({"action":"send","target":{"kind":"session","agent_id":lead_ref.agent_id,"session_id":lead_ref.session_id},"text":"lead","delegate":true,"allow_delegation":true}),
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
                json!({"action":"create","member":"pending-worker","text":"pending start"}),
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
    assert_eq!(capacity(&root_tool).await, json!({"used":2,"limit":2}));
    assert_eq!(capacity(&lead).await, json!({"used":2,"limit":2}));
    let spare = session();
    let send = json!({"action":"send","target":{"kind":"session","agent_id":spare.agent_id,"session_id":spare.session_id},"member":"pending-worker","text":"another task","delegate":true});
    let (create, delegated_send) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(
            invoke(
                &root_tool,
                json!({"action":"create","member":"extra-worker","mode":"persistent","text":"extra work"})
            ),
            invoke(lead.as_ref(), send.clone()),
        )
    })
    .await
    .expect("a full team must reject before entering owner creation I/O");
    for result in [create, delegated_send] {
        assert_eq!(
            result["error"]["message"],
            "active team member limit (2) reached"
        );
    }
    assert_eq!(root.state.session_creates.lock().unwrap().len(), 1);

    root.state.prepare_fails.store(true, Ordering::Release);
    gate.add_permits(1);
    let failed = pending.await.unwrap();
    assert_eq!(failed["result"]["steps"]["message"]["status"], "failed");
    root.state.prepare_fails.store(false, Ordering::Release);
    assert_eq!(capacity(&root_tool).await, json!({"used":1,"limit":2}));
    assert_eq!(
        invoke(lead.as_ref(), send).await["result"]["delivery"],
        "accepted"
    );
}

#[tokio::test]
async fn dropped_startup_wait_still_cleans_a_created_temporary_session() {
    let port = limited_turn(1);
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *port.state.creation_gate.lock().unwrap() = Some(Arc::clone(&gate));
    let tool = Arc::new(AgentTool::new(port.port(), ScopeManager::new()));
    let context = context();
    let cancellation = context.cancellation.clone();
    let args = json!({"action":"create","resource":"session","agent":port.source.session.agent_id,"member":"dropped-worker","text":"work"});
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
    assert_eq!(capacity(&tool).await, json!({"used":1,"limit":1}));
    let rejected = invoke(
        tool.as_ref(),
        json!({"action":"create","member":"other-worker","text":"no slot"}),
    )
    .await;
    assert_eq!(
        rejected["error"]["message"],
        "active team member limit (1) reached"
    );
    assert_eq!(port.state.session_creates.lock().unwrap().len(), 1);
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
    assert_eq!(capacity(&tool).await, json!({"used":0,"limit":1}));
}

#[tokio::test]
async fn f1_delegated_child_uses_parent_target_and_blocks_cross_scope() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let root_tool = AgentTool::new(root.port(), Arc::clone(&scopes));
    let created = invoke(
        &root_tool,
        json!({"action":"create","member":"worker-1","text":"audit module"}),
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
async fn inspect_team_and_released_memory_terminal_receipt() {
    let root = limited_turn(1);
    let scopes = ScopeManager::new();
    let root_tool = AgentTool::new(root.port(), Arc::clone(&scopes));

    let created = invoke(
        &root_tool,
        json!({"action":"create","member":"fast-worker","text":"check tests"}),
    )
    .await;
    let child_ref = SessionRef {
        agent_id: created["agent_id"].as_str().unwrap().parse().unwrap(),
        session_id: created["session_id"].as_str().unwrap().parse().unwrap(),
    };

    // Team inspection only reads the Agent catalog once and one small Session
    // projection per member, including the self/parent headers.
    root.state.agent_catalog_reads.store(0, Ordering::Relaxed);
    root.state.session_summary_reads.store(0, Ordering::Relaxed);
    root.state
        .session_snapshot_reads
        .store(0, Ordering::Relaxed);
    let active_summary = invoke(
        &root_tool,
        json!({"action":"inspect","target":{"kind":"team"}}),
    )
    .await;
    assert_eq!(active_summary["running_count"], 2);
    assert_eq!(
        active_summary["delegation_capacity"],
        json!({"used":1,"limit":1})
    );
    assert_eq!(active_summary["idle_count"], 0);
    assert_eq!(active_summary["closed_count"], 0);
    let active_members = active_summary["members"].as_array().unwrap();
    assert_eq!(active_members.len(), 2);
    assert_eq!(active_members[0]["member"], "root");
    assert_eq!(active_members[0]["depth"], 0);
    assert_eq!(active_members[0]["state"], "running");
    assert_eq!(active_members[1]["name"], "fast-worker");
    assert_eq!(active_members[1]["state"], "running");
    assert_eq!(active_members[1]["can_send"], true);
    assert_eq!(root.state.agent_catalog_reads.load(Ordering::Relaxed), 1);
    assert_eq!(root.state.session_summary_reads.load(Ordering::Relaxed), 2);
    assert_eq!(root.state.session_snapshot_reads.load(Ordering::Relaxed), 0);
    root.state.agent_catalog_reads.store(0, Ordering::Relaxed);
    root.state.session_summary_reads.store(0, Ordering::Relaxed);
    let child_tool = AgentTool::new(root.for_session(child_ref.clone()).port(), scopes.clone());
    let child_summary = invoke(
        &child_tool,
        json!({"action":"inspect","target":{"kind":"team"}}),
    )
    .await;
    assert_eq!(child_summary["self"]["member"], "fast-worker");
    assert_eq!(child_summary["parent"]["member"], "root");
    assert_eq!(root.state.agent_catalog_reads.load(Ordering::Relaxed), 1);
    assert_eq!(root.state.session_summary_reads.load(Ordering::Relaxed), 2);
    assert_eq!(root.state.session_snapshot_reads.load(Ordering::Relaxed), 0);

    // Settle the memory child; it transitions to `idle` and stays open for follow-up sends.
    let relation = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child_ref)
        .cloned()
        .unwrap();
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    *root.state.release_gate.lock().unwrap() = Some(release.clone());
    relation
        .sink
        .handoff(completion(&relation.registration, TurnOutcome::Completed))
        .unwrap();
    let finishing = invoke(
        &root_tool,
        json!({"action":"inspect","target":{"kind":"team"}}),
    )
    .await;
    assert_eq!(
        finishing["delegation_capacity"],
        json!({"used":1,"limit":1})
    );
    assert_eq!(finishing["members"][1]["state"], "finishing");
    release.add_permits(1);
    released(&root.state, 1).await;
    *root.state.release_gate.lock().unwrap() = None;

    // The same team snapshot reports the settled member as `idle` with `last_outcome: "completed"`.
    let settled_summary = invoke(
        &root_tool,
        json!({"action":"inspect","target":{"kind":"team"}}),
    )
    .await;
    assert_eq!(settled_summary["running_count"], 1);
    assert_eq!(
        settled_summary["delegation_capacity"],
        json!({"used":0,"limit":1})
    );
    assert_eq!(settled_summary["idle_count"], 1);
    assert_eq!(settled_summary["closed_count"], 0);
    let worker_entry = settled_summary["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["member"] == "fast-worker")
        .expect("fast-worker in unified team members");
    assert_eq!(worker_entry["state"], "idle");
    assert_eq!(worker_entry["last_outcome"], "completed");
    assert_eq!(worker_entry["can_send"], true);
    assert_eq!(worker_entry["ephemeral_released"], false);
    assert_eq!(worker_entry["lifecycle"], "open");

    // H2: if Host later removes the session (e.g. explicit close/delete), inspect falls back to
    // the semantic settled receipt instead of failing with 2202 AGENT_SESSION_NOT_FOUND.
    let targets = [
        json!({"kind":"session","agent_id":child_ref.agent_id,"session_id":child_ref.session_id}),
        json!({"kind":"member","member":"fast-worker"}),
    ];
    for kind in [
        FaultKind::AgentSessionNotFound,
        FaultKind::HostAgentNotFound,
    ] {
        *root.state.inspect_fault.lock().unwrap() = Some(Fault::new(kind, "removed"));
        let mut receipts = Vec::new();
        for target in &targets {
            let receipt = invoke(&root_tool, json!({"action":"inspect","target":target})).await;
            assert_eq!(receipt["member"], "fast-worker");
            assert_eq!(receipt["data"]["lifecycle"], "open");
            assert_eq!(receipt["data"]["ephemeral_released"], false);
            assert_eq!(receipt["data"]["outcome"], "completed");
            assert_eq!(receipt["data"]["delivered"], true);
            receipts.push(receipt);
        }
        assert_eq!(receipts[0], receipts[1]);
        let current = invoke(&root_tool, json!({"action":"inspect"})).await;
        assert_eq!(current["error"]["message"], "removed");
    }
    *root.state.inspect_fault.lock().unwrap() = Some(Fault::new(
        FaultKind::SessionOwnershipMismatch,
        "inspection denied",
    ));
    for target in targets {
        let denied = invoke(&root_tool, json!({"action":"inspect","target":target})).await;
        assert_eq!(denied["error"]["message"], "inspection denied");
        assert!(denied.get("data").is_none());
    }
}

#[tokio::test]
async fn f1_wait_mode_all_settles_with_summary_and_wakes_immediately_on_user_steer() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let root_tool = Arc::new(AgentTool::new(root.port(), Arc::clone(&scopes)));

    let c1 = invoke(
        &root_tool,
        json!({"action":"create","member":"w1","text":"part 1"}),
    )
    .await;
    let c2 = invoke(
        &root_tool,
        json!({"action":"create","member":"w2","text":"part 2"}),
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

    // H10: user steer wakes `wait` immediately with children summary.
    let waiter = tokio::spawn({
        let tool = Arc::clone(&root_tool);
        async move { invoke(&tool, json!({"action":"wait","timeout_ms":5000})).await }
    });
    tokio::task::yield_now().await;
    root.state.ready.store(true, Ordering::Release);
    root.state.changed.notify_waiters();
    let steer_wake = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(steer_wake["status"], "input_available");
    assert_eq!(steer_wake["children"]["running_count"], 2);
    assert_eq!(steer_wake["children"]["idle_count"], 0);
    assert_eq!(steer_wake["children"]["closed_count"], 0);

    // Clear steer: first child settlement wakes `wait` with `child_settled`,
    // and resuming `wait` finishes with `all_settled` once the last child settles.
    root.state.ready.store(false, Ordering::Release);
    let waiter_first = tokio::spawn({
        let tool = Arc::clone(&root_tool);
        async move { invoke(&tool, json!({"action":"wait","timeout_ms":5000})).await }
    });
    tokio::task::yield_now().await;
    let rel1 = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&r1)
        .cloned()
        .unwrap();
    rel1.sink
        .handoff(completion(&rel1.registration, TurnOutcome::Completed))
        .unwrap();
    released(&root.state, 1).await;
    let first_done = tokio::time::timeout(Duration::from_secs(1), waiter_first)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first_done["status"], "child_settled");
    assert_eq!(first_done["children"]["running_count"], 1);
    assert_eq!(first_done["children"]["idle_count"], 1);

    let waiter_all = tokio::spawn({
        let tool = Arc::clone(&root_tool);
        async move { invoke(&tool, json!({"action":"wait","timeout_ms":5000})).await }
    });
    tokio::task::yield_now().await;
    let rel2 = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&r2)
        .cloned()
        .unwrap();
    rel2.sink
        .handoff(completion(&rel2.registration, TurnOutcome::Completed))
        .unwrap();
    released(&root.state, 2).await;
    let all_done = tokio::time::timeout(Duration::from_secs(1), waiter_all)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(all_done["status"], "all_settled");
    assert_eq!(all_done["children"]["running_count"], 0);
    assert_eq!(all_done["children"]["idle_count"], 2);
    assert_eq!(all_done["children"]["closed_count"], 0);
}

#[tokio::test]
async fn v01311_agent_selector_member_uniqueness_symmetry_and_cross_root_isolation() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let reviewer_agent_id = AgentId::new().unwrap();
    let coder_agent_id = AgentId::new().unwrap();
    *root.state.available_agents.lock().unwrap() = vec![
        AvailableAgentEntry {
            agent: "coder".into(),
            agent_id: coder_agent_id.clone(),
            role: "Engineer".into(),
            description: "Implements features".into(),
            default_model: "fixture/model".parse().unwrap(),
            tools: vec!["read".into(), "agent".into()],
            is_self: false,
        },
        AvailableAgentEntry {
            agent: "reviewer".into(),
            agent_id: reviewer_agent_id.clone(),
            role: "Code Reviewer".into(),
            description: "Reviews changes".into(),
            default_model: "fixture/model".parse().unwrap(),
            tools: vec!["read".into(), "agent".into()],
            is_self: false,
        },
    ];
    root.state
        .agent_instructions
        .lock()
        .unwrap()
        .insert(coder_agent_id.clone(), "BASE CODER INSTRUCTIONS".into());

    let root_tool = Arc::new(AgentTool::new(root.port(), Arc::clone(&scopes)));

    // 1. Display names with spaces fail syntax validation before dispatch; unknown valid
    //    selectors fail cleanly at dispatch with the available agents list.
    assert!(
        AgentAction::parse(
            json!({"action":"create","agent":"Code Reviewer","member":"bad","text":"nope"})
        )
        .is_err()
    );
    let unknown_agent = invoke(
        root_tool.as_ref(),
        json!({"action":"create","agent":"nonexistent","member":"bad","text":"nope"}),
    )
    .await;
    assert!(
        unknown_agent["error"]["message"]
            .as_str()
            .unwrap()
            .contains("coder, reviewer"),
        "{unknown_agent}"
    );

    // 2. Create by `agent` key appends `settings.instructions` rather than overwriting.
    let api_created = invoke(
        root_tool.as_ref(),
        json!({
            "action":"create",
            "agent":"coder",
            "member":"auth-api",
            "settings":{"instructions":"Focus on token refresh"},
            "text":"build auth api"
        }),
    )
    .await;
    assert_eq!(api_created["result"]["delivery"], "accepted");
    assert_eq!(api_created["agent_id"], coder_agent_id.as_str());
    assert_eq!(api_created["member"], "auth-api");
    let created_overrides = root
        .state
        .session_creates
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .overrides
        .clone()
        .unwrap();
    assert_eq!(
        created_overrides.0.instructions.as_deref(),
        Some("BASE CODER INSTRUCTIONS\n\nFocus on token refresh")
    );

    // 3. Duplicate active `member` in the same scope is rejected before creating a session.
    let before_count = root.state.session_creates.lock().unwrap().len();
    let dup = invoke(
        root_tool.as_ref(),
        json!({"action":"create","agent":"coder","member":"auth-api","text":"duplicate"}),
    )
    .await;
    assert!(
        dup["error"]["message"]
            .as_str()
            .unwrap()
            .contains("already active"),
        "{dup}"
    );
    assert_eq!(
        root.state.session_creates.lock().unwrap().len(),
        before_count
    );

    // 4. Different root session on the same Host can reuse the exact same `member` name ("auth-api") with zero collision.
    let other_root = root.for_session(session());
    let other_tool = AgentTool::new(other_root.port(), Arc::clone(&scopes));
    let other_created = invoke(
        &other_tool,
        json!({"action":"create","agent":"reviewer","member":"auth-api","text":"isolated scope"}),
    )
    .await;
    assert_eq!(other_created["result"]["delivery"], "accepted");
    assert_eq!(other_created["member"], "auth-api");

    // 5. Spawn a second peer in root scope (`auth-ui`), then verify send/inspect symmetry.
    let ui_created = invoke(
        root_tool.as_ref(),
        json!({"action":"create","agent":"reviewer","member":"auth-ui","text":"review ui"}),
    )
    .await;
    assert_eq!(ui_created["result"]["delivery"], "accepted");

    let api_ref = SessionRef {
        agent_id: api_created["agent_id"].as_str().unwrap().parse().unwrap(),
        session_id: api_created["session_id"].as_str().unwrap().parse().unwrap(),
    };
    let ui_ref = SessionRef {
        agent_id: ui_created["agent_id"].as_str().unwrap().parse().unwrap(),
        session_id: ui_created["session_id"].as_str().unwrap().parse().unwrap(),
    };
    let api_tool = AgentTool::new(
        root.for_session(api_ref.clone()).port(),
        Arc::clone(&scopes),
    );

    // Peer-to-peer send (`kind: "member"`): auth-api -> auth-ui works; self-send rejected.
    let peer_sent = invoke(
        &api_tool,
        json!({"action":"send","target":{"kind":"member","member":"auth-ui"},"text":"schema ready"}),
    )
    .await;
    assert_eq!(peer_sent["session_id"], ui_ref.session_id.as_str());
    let self_send = invoke(
        &api_tool,
        json!({"action":"send","target":{"kind":"member","member":"auth-api"},"text":"self"}),
    )
    .await;
    assert!(
        self_send["error"]["message"]
            .as_str()
            .unwrap()
            .contains("yourself"),
        "{self_send}"
    );
    let missing_peer = invoke(
        &api_tool,
        json!({"action":"send","target":{"kind":"member","member":"ghost"},"text":"hi"}),
    )
    .await;
    assert!(
        missing_peer["error"]["message"]
            .as_str()
            .unwrap()
            .contains("auth-ui"),
        "{missing_peer}"
    );

    // Broadcast send (`kind: "children"`): root broadcasts to both auth-api and auth-ui.
    let broadcast = invoke(
        root_tool.as_ref(),
        json!({"action":"send","target":{"kind":"children"},"text":"switch prefix to /v2"}),
    )
    .await;
    assert_eq!(broadcast["kind"], "children.send");
    assert_eq!(broadcast["delivered_count"], 2);
    assert_eq!(broadcast["failed_count"], 0);
    let members_delivered: Vec<&str> = broadcast["deliveries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["member"].as_str().unwrap())
        .collect();
    assert!(members_delivered.contains(&"auth-api"));
    assert!(members_delivered.contains(&"auth-ui"));
    {
        let sent = root.state.sent_messages.lock().unwrap();
        let messages: Vec<_> = sent
            .iter()
            .filter(|(_, input)| input.text == "switch prefix to /v2")
            .collect();
        assert_eq!(messages.len(), 2);
        assert_ne!(messages[0].1.message_id, messages[1].1.message_id);
        for (index, (target, input)) in messages.into_iter().enumerate() {
            let delivery = &broadcast["deliveries"][index];
            assert_eq!(delivery["session_id"], target.session_id.as_str());
            assert_eq!(delivery["message_id"], input.message_id.as_str());
            assert_eq!(input.mode, MessageMode::Steer);
            assert!(input.in_reply_to.is_none());
        }
    }

    // Symmetric inspect: child inspects parent, peer inspects peer, root inspects member.
    let parent_inspect = invoke(
        &api_tool,
        json!({"action":"inspect","target":{"kind":"parent"}}),
    )
    .await;
    assert_eq!(
        parent_inspect["fixture_target"]["session_id"],
        root.source.session.session_id.as_str()
    );
    let peer_inspect = invoke(
        &api_tool,
        json!({"action":"inspect","target":{"kind":"member","member":"auth-ui"}}),
    )
    .await;
    assert_eq!(peer_inspect["member"], "auth-ui");
    assert_eq!(
        peer_inspect["fixture_target"]["session_id"],
        ui_ref.session_id.as_str()
    );

    // Control by `member`: cancel_session and close_session resolve to exact SessionRef.
    let cancelled = invoke(
        root_tool.as_ref(),
        json!({"action":"control","operation":"cancel_session","target":{"member":"auth-ui"}}),
    )
    .await;
    assert_eq!(cancelled["session_id"], ui_ref.session_id.as_str());
    let closed = invoke(
        root_tool.as_ref(),
        json!({"action":"control","operation":"close_session","target":{"member":"auth-ui"}}),
    )
    .await;
    assert_eq!(closed["session_id"], ui_ref.session_id.as_str());
    assert_eq!(
        root.state.cancelled_sessions.lock().unwrap().as_slice(),
        std::slice::from_ref(&ui_ref)
    );
    assert_eq!(
        root.state.closed_sessions.lock().unwrap().as_slice(),
        std::slice::from_ref(&ui_ref)
    );

    // Wait by `members` wakes when auth-api settles; settled member inspect falls back cleanly
    // when removed; and settled `member` name can be reused in a later dispatch!
    let wait_task = tokio::spawn({
        let tool = Arc::clone(&root_tool);
        async move {
            invoke(
                tool.as_ref(),
                json!({"action":"wait","members":["auth-api"],"timeout_ms":5000}),
            )
            .await
        }
    });
    tokio::task::yield_now().await;
    let api_rel = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&api_ref)
        .cloned()
        .unwrap();
    api_rel
        .sink
        .handoff(completion(&api_rel.registration, TurnOutcome::Completed))
        .unwrap();
    released(&root.state, 1).await;
    let waited = tokio::time::timeout(Duration::from_secs(1), wait_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(waited["status"], "all_settled");
    let api_member = waited["children"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["member"] == "auth-api")
        .expect("auth-api in unified children members");
    assert_eq!(api_member["state"], "idle");
    assert_eq!(api_member["last_outcome"], "completed");

    *root.state.inspect_fault.lock().unwrap() = Some(Fault::new(
        FaultKind::AgentSessionNotFound,
        "Session does not belong to this Agent",
    ));
    let settled_inspect = invoke(
        root_tool.as_ref(),
        json!({"action":"inspect","target":{"kind":"member","member":"auth-api"}}),
    )
    .await;
    assert_eq!(settled_inspect["member"], "auth-api");
    assert_eq!(settled_inspect["data"]["outcome"], "completed");

    // Reusing settled member name "auth-api" in the same scope succeeds cleanly.
    let reused = invoke(
        root_tool.as_ref(),
        json!({"action":"create","agent":"coder","member":"auth-api","text":"second round"}),
    )
    .await;
    assert_eq!(reused["result"]["delivery"], "accepted");
    assert_eq!(reused["member"], "auth-api");
}

#[tokio::test]
async fn stale_retained_member_cannot_route_into_another_root_scope() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let root_tool = AgentTool::new(root.port(), Arc::clone(&scopes));
    let a = session();
    let b = session();
    for (target, name) in [(&a, "a"), (&b, "old-b")] {
        let reply = invoke(
            &root_tool,
            json!({"action":"send","target":{"kind":"session","agent_id":target.agent_id,"session_id":target.session_id},"member":name,"text":"work","delegate":true}),
        )
        .await;
        assert_eq!(reply["result"]["delivery"], "accepted");
    }
    let relation = root.state.relations.lock().unwrap()[&b].clone();
    relation
        .sink
        .handoff(completion(&relation.registration, TurnOutcome::Completed))
        .unwrap();
    released(&root.state, 1).await;
    let another = AgentTool::new(root.for_session(session()).port(), Arc::clone(&scopes));
    let entered = invoke(
        &another,
        json!({"action":"send","target":{"kind":"session","agent_id":b.agent_id,"session_id":b.session_id},"member":"new-b","text":"other scope","delegate":true}),
    ).await;
    assert_eq!(entered["result"]["delivery"], "accepted");
    let a_tool = AgentTool::new(root.for_session(a).port(), scopes);
    let before = root.state.sent_messages.lock().unwrap().len();
    let reply = invoke(
        &a_tool,
        json!({"action":"send","target":{"kind":"member","member":"old-b"},"text":"stale"}),
    )
    .await;
    assert_eq!(
        reply["error"]["message"],
        "target member now belongs to another delegation scope"
    );
    assert_eq!(root.state.sent_messages.lock().unwrap().len(), before);
}

#[tokio::test]
async fn member_inspect_reports_state_and_send_continues_settled_member_seamlessly() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::with_retained_temporary_limit(1);
    let root_tool = Arc::new(AgentTool::new(root.port(), Arc::clone(&scopes)));

    // 1. Create and inspect active member.
    let created = invoke(
        root_tool.as_ref(),
        json!({"action":"create","member":"reviewer","text":"first review"}),
    )
    .await;
    let reviewer_ref = SessionRef {
        agent_id: created["agent_id"].as_str().unwrap().parse().unwrap(),
        session_id: created["session_id"].as_str().unwrap().parse().unwrap(),
    };
    let active_inspect = invoke(
        root_tool.as_ref(),
        json!({"action":"inspect","target":{"kind":"member","member":"reviewer"}}),
    )
    .await;
    assert_eq!(active_inspect["member"], "reviewer");
    assert_eq!(active_inspect["state"], "running");
    assert_eq!(active_inspect["can_send"], true);

    // 2. Settle reviewer; inspect(member) & inspect(team) both report state:"idle"
    //    with last_outcome:"completed" and can_send:true.
    let rel1 = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&reviewer_ref)
        .cloned()
        .unwrap();
    rel1.sink
        .handoff(completion(&rel1.registration, TurnOutcome::Completed))
        .unwrap();
    released(&root.state, 1).await;

    let settled_inspect = invoke(
        root_tool.as_ref(),
        json!({"action":"inspect","target":{"kind":"member","member":"reviewer"}}),
    )
    .await;
    assert_eq!(settled_inspect["member"], "reviewer");
    assert_eq!(settled_inspect["state"], "idle");
    assert_eq!(settled_inspect["last_outcome"], "completed");
    assert_eq!(settled_inspect["can_send"], true);

    let settled_team = invoke(
        root_tool.as_ref(),
        json!({"action":"inspect","target":{"kind":"team"}}),
    )
    .await;
    assert_eq!(settled_team["running_count"], 1);
    assert_eq!(settled_team["idle_count"], 1);
    assert_eq!(settled_team["closed_count"], 0);
    let reviewer_entry = settled_team["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["member"] == "reviewer")
        .expect("reviewer in unified team members");
    assert_eq!(reviewer_entry["state"], "idle");
    assert_eq!(reviewer_entry["last_outcome"], "completed");
    assert_eq!(reviewer_entry["can_send"], true);

    // 3. Direct send(member) without session_id or delegate:true continues the same Session!
    let continued = invoke(
        root_tool.as_ref(),
        json!({
            "action":"send",
            "target":{"kind":"member","member":"reviewer"},
            "text":"follow-up review"
        }),
    )
    .await;
    assert_eq!(continued["result"]["delivery"], "accepted");
    assert_eq!(continued["session_id"], reviewer_ref.session_id.as_str());

    // Team snapshot shows reviewer running again (no duplicate member row).
    let resumed_team = invoke(
        root_tool.as_ref(),
        json!({"action":"inspect","target":{"kind":"team"}}),
    )
    .await;
    assert_eq!(resumed_team["running_count"], 2);
    assert_eq!(resumed_team["idle_count"], 0);
    assert_eq!(resumed_team["closed_count"], 0);
    let resumed_members = resumed_team["members"].as_array().unwrap();
    assert_eq!(resumed_members.len(), 2);
    let resumed_reviewer = resumed_members
        .iter()
        .find(|entry| entry["member"] == "reviewer")
        .expect("reviewer running in team members");
    assert_eq!(resumed_reviewer["state"], "running");
    assert_eq!(resumed_reviewer["can_send"], true);

    let resumed_inspect = invoke(
        root_tool.as_ref(),
        json!({"action":"inspect","target":{"kind":"member","member":"reviewer"}}),
    )
    .await;
    assert_eq!(resumed_inspect["state"], "running");
    assert_eq!(resumed_inspect["can_send"], true);

    // 4. Wait(members:["reviewer"]) wakes cleanly when the continued
    //    run settles a second time.
    let wait_task = tokio::spawn({
        let tool = Arc::clone(&root_tool);
        async move {
            invoke(
                tool.as_ref(),
                json!({"action":"wait","members":["reviewer"],"timeout_ms":5000}),
            )
            .await
        }
    });
    tokio::task::yield_now().await;
    let rel2 = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&reviewer_ref)
        .cloned()
        .unwrap();
    assert_ne!(
        rel1.registration.task_message_id, rel2.registration.task_message_id,
        "continued delegation gets a fresh task_message_id"
    );
    rel2.sink
        .handoff(completion(&rel2.registration, TurnOutcome::Completed))
        .unwrap();
    released(&root.state, 2).await;

    let waited = tokio::time::timeout(Duration::from_secs(1), wait_task)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            waited["status"].as_str(),
            Some("child_settled" | "all_settled")
        ),
        "unexpected wait status: {waited}"
    );
    assert_eq!(waited["children"]["running_count"], 0);
    assert_eq!(waited["children"]["idle_count"], 1);
    assert_eq!(waited["children"]["closed_count"], 0);

    // 5. Evict reviewer via retained_temporary_limit=1 by creating & settling another child.
    let created2 = invoke(
        root_tool.as_ref(),
        json!({"action":"create","member":"other","text":"evict reviewer"}),
    )
    .await;
    let other_ref = SessionRef {
        agent_id: created2["agent_id"].as_str().unwrap().parse().unwrap(),
        session_id: created2["session_id"].as_str().unwrap().parse().unwrap(),
    };
    let other_rel = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&other_ref)
        .cloned()
        .unwrap();
    other_rel
        .sink
        .handoff(completion(&other_rel.registration, TurnOutcome::Completed))
        .unwrap();
    released(&root.state, 3).await;

    // Released member reports state:"released" and can_send:false, refusing send cleanly.
    let released_team = invoke(
        root_tool.as_ref(),
        json!({"action":"inspect","target":{"kind":"team"}}),
    )
    .await;
    let released_entry = released_team["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["member"] == "reviewer")
        .expect("reviewer in unified team members");
    assert_eq!(released_entry["state"], "released");
    assert_eq!(released_entry["can_send"], false);

    let send_released = invoke(
        root_tool.as_ref(),
        json!({
            "action":"send",
            "target":{"kind":"member","member":"reviewer"},
            "text":"too late"
        }),
    )
    .await;
    assert!(
        send_released["error"]["message"]
            .as_str()
            .unwrap()
            .contains("released or closed"),
        "expected released error, got: {send_released}"
    );

    // 6. Explicit close_session marks an idle member state:"closed" and can_send:false.
    let closed_resp = invoke(
        root_tool.as_ref(),
        json!({"action":"control","operation":"close_session","target":{"member":"other"}}),
    )
    .await;
    assert!(
        closed_resp.get("error").is_none(),
        "close_session failed: {closed_resp}"
    );
    let closed_team = invoke(
        root_tool.as_ref(),
        json!({"action":"inspect","target":{"kind":"team"}}),
    )
    .await;
    assert_eq!(closed_team["running_count"], 1);
    assert_eq!(closed_team["idle_count"], 0);
    assert_eq!(closed_team["closed_count"], 2);
    let closed_entry = closed_team["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["member"] == "other")
        .expect("other in unified team members");
    assert_eq!(closed_entry["state"], "closed");
    assert_eq!(closed_entry["can_send"], false);

    let send_closed = invoke(
        root_tool.as_ref(),
        json!({
            "action":"send",
            "target":{"kind":"member","member":"other"},
            "text":"after close"
        }),
    )
    .await;
    assert!(
        send_closed["error"]["message"]
            .as_str()
            .unwrap()
            .contains("released or closed"),
        "expected closed error, got: {send_closed}"
    );

    // 7. Unknown member lists known members.
    let send_unknown = invoke(
        root_tool.as_ref(),
        json!({
            "action":"send",
            "target":{"kind":"member","member":"ghost"},
            "text":"hello"
        }),
    )
    .await;
    let msg = send_unknown["error"]["message"].as_str().unwrap();
    assert!(msg.contains("does not exist"), "{msg}");
    assert!(msg.contains("reviewer"), "{msg}");
}
