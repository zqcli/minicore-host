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
async fn delegated_wait_rejects_self_but_preserves_unscoped_any() {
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
    let unscoped = invoke(
        &lead_tool,
        json!({"action":"wait","mode":"all","timeout_ms":0}),
    )
    .await;
    assert_eq!(
        unscoped["error"]["message"],
        "delegated members must specify members or targets for wait(mode:all)"
    );
    for mode in ["any", "all"] {
        for selector in [json!({"members":["lead"]}), json!({"targets":[lead]})] {
            let mut args = json!({"action":"wait","mode":mode,"timeout_ms":0});
            args.as_object_mut()
                .unwrap()
                .extend(selector.as_object().unwrap().clone());
            let rejected = invoke(&lead_tool, args).await;
            assert_eq!(
                rejected["error"]["message"],
                "wait targets must not include the calling session"
            );
        }
    }
    let any = invoke(&lead_tool, json!({"action":"wait"})).await;
    assert_eq!(any, json!({"status":"input_available"}));
    assert!(root.state.ready.load(Ordering::Acquire));
}

#[tokio::test]
async fn lead_waits_for_named_peers_without_waiting_for_itself() {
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
    let wait = invoke(
        &lead_tool,
        json!({"action":"wait","mode":"all","members":["worker-1","worker-2"]}),
    );
    tokio::pin!(wait);
    assert!(futures_util::poll!(&mut wait).is_pending());
    for (index, worker) in sessions[1..].iter().enumerate() {
        let relation = root
            .state
            .relations
            .lock()
            .unwrap()
            .get(worker)
            .cloned()
            .unwrap();
        relation
            .sink
            .handoff(completion(&relation.registration, TurnOutcome::Completed))
            .unwrap();
        released(&root.state, index + 1).await;
        if index == 0 {
            assert!(futures_util::poll!(&mut wait).is_pending());
        }
    }
    let settled = tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .unwrap();
    assert_eq!(settled["status"], "all_settled");
    assert_eq!(settled["children"]["running_count"], 1);
    assert_eq!(settled["children"]["idle_count"], 2);

    // Explicit SessionRefs use the same wait path, including already-settled peers.
    let settled_targets = invoke(
        &lead_tool,
        json!({"action":"wait","mode":"all","targets":sessions[1..]}),
    )
    .await;
    assert_eq!(settled_targets["status"], "all_settled");

    // Root's unscoped all still waits for Lead as well as the workers.
    let root_wait = invoke(&root_tool, json!({"action":"wait","mode":"all"}));
    tokio::pin!(root_wait);
    assert!(futures_util::poll!(&mut root_wait).is_pending());
    let relation = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&sessions[0])
        .cloned()
        .unwrap();
    relation
        .sink
        .handoff(completion(&relation.registration, TurnOutcome::Completed))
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
async fn explicit_wait_targets_require_known_scope_membership_and_report_failed_outcomes() {
    let scopes = ScopeManager::new();
    let root_a = FixtureTurn::new();
    let root_a_tool = AgentTool::new(root_a.port(), Arc::clone(&scopes));
    let bogus = SessionRef {
        agent_id: AgentId::new().unwrap(),
        session_id: SessionId::new().unwrap(),
    };

    // 1. Without any delegation scope, explicit targets must fail instead of returning all_settled.
    for mode in ["any", "all"] {
        let rejected = invoke(
            &root_a_tool,
            json!({"action":"wait","mode":mode,"targets":[bogus],"timeout_ms":0}),
        )
        .await;
        assert_eq!(
            rejected["error"]["message"],
            "no delegation scope exists for this session"
        );
    }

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
    let worker_b = created_session(
        &invoke(
            &root_b_tool,
            json!({"action":"create","member":"beta","text":"work b"}),
        )
        .await,
    );
    let alpha_tool = AgentTool::new(
        root_a.for_session(worker_a.clone()).port(),
        Arc::clone(&scopes),
    );

    // Typo ID, foreign-team member ID, and scope root ID must all be rejected.
    for (label, tool, bad_target) in [
        ("unknown id", &root_a_tool, &bogus),
        ("foreign team id", &root_a_tool, &worker_b),
        ("root session id", &alpha_tool, &root_a.source.session),
    ] {
        for mode in ["any", "all"] {
            let rejected = invoke(
                tool,
                json!({"action":"wait","mode":mode,"targets":[bad_target],"timeout_ms":0}),
            )
            .await;
            let message = rejected["error"]["message"]
                .as_str()
                .unwrap_or_else(|| panic!("{label} ({mode}) must fail, got {rejected}"));
            assert!(
                message.contains("does not exist in this delegation scope"),
                "{label} ({mode}): unexpected error {message}"
            );
        }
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

    for selector in [json!({"members":["alpha"]}), json!({"targets":[worker_a]})] {
        let mut args = json!({"action":"wait","mode":"all","timeout_ms":0});
        args.as_object_mut()
            .unwrap()
            .extend(selector.as_object().unwrap().clone());
        let settled = invoke(&root_a_tool, args).await;
        assert_eq!(settled["status"], "all_settled");
        let member = settled["children"]["members"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["member"] == "alpha")
            .unwrap();
        assert_eq!(member["last_outcome"], "failed");
    }
}
