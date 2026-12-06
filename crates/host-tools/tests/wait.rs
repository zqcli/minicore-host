//! Wait routing through the real agent tool, with explicit owner-port fixtures.
mod support;

use minicore_host_protocol::*;
use minicore_host_tools::*;
use serde_json::{Value, json};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::*;

fn created_session(created: &Value) -> SessionRef {
    SessionRef {
        agent_id: created["agent_id"].as_str().unwrap().parse().unwrap(),
        session_id: created["session_id"].as_str().unwrap().parse().unwrap(),
    }
}

#[tokio::test]
async fn delegated_wait_rejects_self_and_preserves_unscoped_wait() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let root_tool = AgentTool::new(root.port(), Arc::clone(&scopes));
    let created = invoke(
        &root_tool,
        json!({"action":"create","member":"lead","text":"coordinate the workers"}),
    )
    .await;
    let lead = created_session(&created);
    let lead_tool = AgentTool::new(root.for_session(lead.clone()).port(), scopes);

    // Validation must happen before even an already-pending steer can wake wait.
    root.state.ready.store(true, Ordering::Release);
    let rejected = invoke(
        &lead_tool,
        json!({"action":"wait","members":["lead"],"timeout_ms":0}),
    )
    .await;
    assert_eq!(
        rejected["error"]["message"],
        "wait targets must not include the calling session"
    );

    // Delegated member calling bare wait waits for input cleanly.
    let woke = invoke(&lead_tool, json!({"action":"wait"})).await;
    assert_eq!(woke, json!({"status":"input_available"}));
    assert!(root.state.ready.load(Ordering::Acquire));
}

#[tokio::test]
async fn lead_waits_for_named_peers_and_root_waits_for_scope() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let root_tool = AgentTool::new(root.port(), Arc::clone(&scopes));
    let mut sessions = Vec::new();
    for member in ["lead", "worker-1", "worker-2"] {
        sessions.push(created_session(
            &invoke(
                &root_tool,
                json!({"action":"create","member":member,"text":"work"}),
            )
            .await,
        ));
    }
    let lead_tool = AgentTool::new(root.for_session(sessions[0].clone()).port(), scopes);

    // First wait on two running peers wakes on worker-1 with child_settled.
    let wait1 = invoke(
        &lead_tool,
        json!({"action":"wait","members":["worker-1","worker-2"]}),
    );
    tokio::pin!(wait1);
    assert!(futures_util::poll!(&mut wait1).is_pending());
    let rel1 = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&sessions[1])
        .cloned()
        .unwrap();
    rel1.sink
        .handoff(completion(&rel1.registration, TurnOutcome::Completed))
        .unwrap();
    released(&root.state, 1).await;
    let first = tokio::time::timeout(Duration::from_secs(1), wait1)
        .await
        .unwrap();
    assert_eq!(first["status"], "child_settled");
    assert_eq!(first["children"]["running_count"], 2);
    assert_eq!(first["children"]["idle_count"], 1);

    // Waiting on the same list again does NOT spin-loop on already-settled worker-1,
    // and resolves with all_settled once worker-2 finishes.
    let wait2 = invoke(
        &lead_tool,
        json!({"action":"wait","members":["worker-1","worker-2"]}),
    );
    tokio::pin!(wait2);
    assert!(futures_util::poll!(&mut wait2).is_pending());
    let rel2 = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&sessions[2])
        .cloned()
        .unwrap();
    rel2.sink
        .handoff(completion(&rel2.registration, TurnOutcome::Completed))
        .unwrap();
    released(&root.state, 2).await;
    let settled = tokio::time::timeout(Duration::from_secs(1), wait2)
        .await
        .unwrap();
    assert_eq!(settled["status"], "all_settled");
    assert_eq!(settled["children"]["running_count"], 1);
    assert_eq!(settled["children"]["idle_count"], 2);

    // Calling wait again after both peers settled returns all_settled immediately.
    let already_settled = invoke(
        &lead_tool,
        json!({"action":"wait","members":["worker-1","worker-2"]}),
    )
    .await;
    assert_eq!(already_settled["status"], "all_settled");

    // Root's bare wait watches the remaining active lead and settles with all_settled.
    let root_wait = invoke(&root_tool, json!({"action":"wait"}));
    tokio::pin!(root_wait);
    assert!(futures_util::poll!(&mut root_wait).is_pending());
    let rel0 = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&sessions[0])
        .cloned()
        .unwrap();
    rel0.sink
        .handoff(completion(&rel0.registration, TurnOutcome::Completed))
        .unwrap();
    released(&root.state, 3).await;
    let settled = tokio::time::timeout(Duration::from_secs(1), root_wait)
        .await
        .unwrap();
    assert_eq!(settled["status"], "all_settled");
    assert_eq!(settled["children"]["running_count"], 0);
    assert_eq!(settled["children"]["idle_count"], 3);
}

#[tokio::test]
async fn explicit_wait_members_require_known_scope_membership_and_report_failed_outcomes() {
    let scopes = ScopeManager::new();
    let root_a = FixtureTurn::new();
    let root_a_tool = AgentTool::new(root_a.port(), Arc::clone(&scopes));

    // 1. Without any delegation scope, explicit members must fail instead of returning all_settled.
    let rejected = invoke(
        &root_a_tool,
        json!({"action":"wait","members":["ghost"],"timeout_ms":0}),
    )
    .await;
    assert_eq!(
        rejected["error"]["message"],
        "no delegation scope exists for this session"
    );

    // 2. Establish two independent teams under the same ScopeManager.
    let worker_a = created_session(
        &invoke(
            &root_a_tool,
            json!({"action":"create","member":"alpha","text":"work a"}),
        )
        .await,
    );
    let root_b = root_a.for_session(session());
    let root_b_tool = AgentTool::new(root_b.port(), Arc::clone(&scopes));
    let _worker_b = created_session(
        &invoke(
            &root_b_tool,
            json!({"action":"create","member":"beta","text":"work b"}),
        )
        .await,
    );

    // Unknown member and foreign-team member must both be rejected.
    for (label, bad_member) in [("unknown member", "ghost"), ("foreign team member", "beta")] {
        let rejected = invoke(
            &root_a_tool,
            json!({"action":"wait","members":[bad_member],"timeout_ms":0}),
        )
        .await;
        let message = rejected["error"]["message"]
            .as_str()
            .unwrap_or_else(|| panic!("{label} must fail, got {rejected}"));
        assert!(
            message.contains("does not exist in this delegation scope"),
            "{label}: unexpected error {message}"
        );
    }

    // 3. Settling with Failed still reports all_settled, while children carries last_outcome=failed.
    let relation = root_a
        .state
        .relations
        .lock()
        .unwrap()
        .get(&worker_a)
        .cloned()
        .unwrap();
    relation
        .sink
        .handoff(completion(&relation.registration, TurnOutcome::Failed))
        .unwrap();
    released(&root_a.state, 1).await;

    let settled = invoke(
        &root_a_tool,
        json!({"action":"wait","members":["alpha"],"timeout_ms":0}),
    )
    .await;
    assert_eq!(settled["status"], "all_settled");
    let member = settled["children"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["member"] == "alpha")
        .unwrap();
    assert_eq!(member["last_outcome"], "failed");
}
