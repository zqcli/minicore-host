//! Scope semantics are tested with explicit narrow owner fixtures.
mod support;
use minicore_host_protocol::*;
use minicore_host_tools::*;
use serde_json::json;
use std::sync::{Arc, atomic::Ordering};
use support::*;

#[tokio::test]
async fn instant_completion_is_owned_before_start_call_returns_and_delivered_once() {
    let port = FixtureTurn::new();
    port.state.finish_inline.store(true, Ordering::Release);
    let scopes = ScopeManager::new();
    let child = session();
    let accepted = scopes
        .send(
            port.port(),
            origin(&port),
            child.clone(),
            input(),
            true,
            true,
        )
        .await
        .unwrap();
    released(&port.state, 1).await;
    let notifications = port.state.notifications.lock().unwrap();
    assert_eq!(notifications.len(), 1);
    assert_eq!(notifications[0].0, port.source.session);
    assert_ne!(notifications[0].1.message_id, accepted.message_id);
    assert_eq!(
        notifications[0].1.in_reply_to.as_ref(),
        Some(&accepted.message_id)
    );
    let text = &notifications[0].1.text;
    assert!(
        text.starts_with(&format!(
            "<delegation-result outcome=\"completed\" session=\"{}\">",
            child.session_id
        )),
        "unexpected XML delegation notification: {text}"
    );
    assert!(!text.contains("\"history\""));
    drop(notifications);
    let relation = port
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child)
        .cloned()
        .unwrap();
    assert!(
        relation
            .sink
            .handoff(completion(&relation.registration, TurnOutcome::Completed))
            .is_err()
    );
}
#[tokio::test]
async fn old_turn_without_task_input_cannot_deliver_a_result() {
    let port = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let child = session();
    scopes
        .send(
            port.port(),
            origin(&port),
            child.clone(),
            input(),
            true,
            false,
        )
        .await
        .unwrap();
    let relation = port
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child)
        .cloned()
        .unwrap();
    let mut old = completion(&relation.registration, TurnOutcome::Completed);
    old.inputs[0].message_ids = vec![MessageId::new().unwrap()];
    old.inputs[0].delegated_message_ids.clear();
    assert!(relation.sink.handoff(old).is_err());
    assert!(port.state.notifications.lock().unwrap().is_empty());
    relation
        .sink
        .handoff(completion(&relation.registration, TurnOutcome::Failed))
        .unwrap();
    released(&port.state, 1).await;
    let notifications = port.state.notifications.lock().unwrap();
    let text = &notifications[0].1.text;
    assert!(
        text.starts_with(&format!(
            "<delegation-result outcome=\"failed\" session=\"{}\">",
            child.session_id
        )),
        "unexpected XML delegation notification: {text}"
    );
}
#[tokio::test]
async fn append_keeps_original_parent_task_and_single_receiver() {
    let port = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let child = session();
    let first = input();
    scopes
        .send(
            port.port(),
            origin(&port),
            child.clone(),
            first.clone(),
            true,
            false,
        )
        .await
        .unwrap();
    scopes
        .send(
            port.port(),
            ToolCallRef {
                turn_id: port.source.turn.turn_id.clone(),
                tool_call_id: ToolCallId("second".into()),
            },
            child.clone(),
            input(),
            false,
            false,
        )
        .await
        .unwrap();
    let relation = port
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child)
        .cloned()
        .unwrap();
    assert_eq!(relation.accepted.lock().unwrap().len(), 2);
    assert_eq!(relation.registration.task_message_id, first.message_id);
    assert_eq!(
        relation.registration.origin.tool_call_id.as_str(),
        "fixture-call"
    );
    assert_eq!(
        port.state
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.as_str() == "register_sink")
            .count(),
        1
    );
}
#[tokio::test]
async fn another_scope_cannot_replace_a_receiver_but_plain_send_does_not_reassign() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let child = session();
    scopes
        .send(
            root.port(),
            origin(&root),
            child.clone(),
            input(),
            true,
            false,
        )
        .await
        .unwrap();
    let outsider = root.for_session(session());
    assert!(
        scopes
            .send(
                outsider.port(),
                origin(&outsider),
                child.clone(),
                input(),
                true,
                false
            )
            .await
            .is_err()
    );
    scopes
        .send(
            outsider.port(),
            origin(&outsider),
            child.clone(),
            input(),
            false,
            false,
        )
        .await
        .unwrap();
    let relation = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child)
        .cloned()
        .unwrap();
    assert_eq!(relation.registration.parent, root.source.session);
}
#[tokio::test]
async fn parent_turn_ending_does_not_revoke_child_notification() {
    let port = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let child = session();
    scopes
        .send(
            port.port(),
            origin(&port),
            child.clone(),
            input(),
            true,
            false,
        )
        .await
        .unwrap();
    port.active.store(false, Ordering::Release);
    let relation = port
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child)
        .cloned()
        .unwrap();
    relation
        .sink
        .handoff(completion(&relation.registration, TurnOutcome::Cancelled))
        .unwrap();
    released(&port.state, 1).await;
    assert_eq!(port.state.notifications.lock().unwrap().len(), 1);
    assert!(
        scopes
            .send(port.port(), origin(&port), child, input(), false, false)
            .await
            .is_err()
    );
}
#[tokio::test]
async fn failed_notification_is_recorded_once_without_retry_or_retarget() {
    let port = FixtureTurn::new();
    port.state.notify_fails.store(true, Ordering::Release);
    let scopes = ScopeManager::new();
    let child = session();
    scopes
        .send(
            port.port(),
            origin(&port),
            child.clone(),
            input(),
            true,
            true,
        )
        .await
        .unwrap();
    let relation = port
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child)
        .cloned()
        .unwrap();
    relation
        .sink
        .handoff(completion(&relation.registration, TurnOutcome::Completed))
        .unwrap();
    released(&port.state, 1).await;
    assert!(matches!(
        &port.state.releases.lock().unwrap()[0],
        DelegationDisposition::NotificationFailed(_)
    ));
    assert_eq!(
        port.state
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.as_str() == "notify")
            .count(),
        1
    );
}
#[tokio::test]
async fn close_scope_returns_before_root_join_and_seals_new_work() {
    let port = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let child = session();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *port.state.root_close_gate.lock().unwrap() = Some(Arc::clone(&gate));
    scopes
        .send(
            port.port(),
            origin(&port),
            child.clone(),
            input(),
            true,
            false,
        )
        .await
        .unwrap();
    let accepted = scopes.close_scope(port.as_ref()).unwrap();
    assert!(accepted.accepted);
    assert!(
        scopes
            .send(port.port(), origin(&port), session(), input(), true, false)
            .await
            .is_err()
    );
    released(&port.state, 1).await;
    assert!(
        !port
            .state
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == "close_root")
    );
    gate.add_permits(1);
}
#[tokio::test]
async fn member_cannot_close_root_scope_and_intermediate_completion_does_not_close_grandchild() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let child = session();
    let grandchild = session();
    let accepted = invoke(
        &AgentTool::new(root.port(), Arc::clone(&scopes)),
        json!({"action":"send","target":{"kind":"session","agent_id":child.agent_id,"session_id":child.session_id},"text":"lead","delegate":true,"allow_delegation":true}),
    ).await;
    assert_eq!(accepted["result"]["delivery"], "accepted");
    let intermediate = root.for_session(child.clone());
    scopes
        .send(
            intermediate.port(),
            origin(&intermediate),
            grandchild.clone(),
            input(),
            true,
            true,
        )
        .await
        .unwrap();
    assert!(scopes.close_scope(intermediate.as_ref()).is_err());
    let relation = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child)
        .cloned()
        .unwrap();
    relation
        .sink
        .handoff(completion(&relation.registration, TurnOutcome::Completed))
        .unwrap();
    released(&root.state, 1).await;
    assert!(
        !root
            .state
            .events
            .lock()
            .unwrap()
            .contains(&format!("close:{}", grandchild.session_id))
    );
    let grand = root
        .state
        .relations
        .lock()
        .unwrap()
        .get(&grandchild)
        .cloned()
        .unwrap();
    assert_eq!(grand.registration.parent, child);
    assert_eq!(grand.registration.root, root.source.session);
}
#[tokio::test]
async fn the_default_team_limit_is_twelve_per_root() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    for _ in 0..12 {
        scopes
            .send(root.port(), origin(&root), session(), input(), true, false)
            .await
            .unwrap();
    }
    assert_eq!(
        scopes
            .send(root.port(), origin(&root), session(), input(), true, false)
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionBusy),
    );
    let independent = root.for_session(session());
    scopes
        .send(
            independent.port(),
            origin(&independent),
            session(),
            input(),
            true,
            false,
        )
        .await
        .unwrap();
    assert_eq!(root.state.relations.lock().unwrap().len(), 13);
}
#[tokio::test]
async fn draining_rejects_new_delegation_to_an_existing_session() {
    let port = FixtureTurn::new();
    port.state.draining.store(true, Ordering::Release);
    let scopes = ScopeManager::new();
    assert!(
        scopes
            .send(port.port(), origin(&port), session(), input(), true, false)
            .await
            .is_err()
    );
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
async fn self_and_root_delegation_are_rejected_without_a_cycle() {
    let root = FixtureTurn::new();
    let scopes = ScopeManager::new();
    assert!(
        scopes
            .send(
                root.port(),
                origin(&root),
                root.source.session.clone(),
                input(),
                true,
                false
            )
            .await
            .is_err()
    );
    let child = session();
    scopes
        .send(
            root.port(),
            origin(&root),
            child.clone(),
            input(),
            true,
            false,
        )
        .await
        .unwrap();
    let member = root.for_session(child.clone());
    assert!(
        scopes
            .send(member.port(), origin(&member), child, input(), true, false)
            .await
            .is_err()
    );
    assert!(
        scopes
            .send(
                member.port(),
                origin(&member),
                root.source.session.clone(),
                input(),
                true,
                false
            )
            .await
            .is_err()
    );
    assert_eq!(root.state.relations.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn explicitly_discarded_unconsumed_task_never_fabricates_a_turn_result() {
    let port = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let child = session();
    scopes
        .send(
            port.port(),
            origin(&port),
            child.clone(),
            input(),
            true,
            true,
        )
        .await
        .unwrap();
    let relation = port
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child)
        .cloned()
        .unwrap();
    relation
        .sink
        .handoff(DelegationCompletion {
            results: vec![],
            inputs: vec![],
            discarded_inputs: vec![relation.registration.task_message_id.clone()],
        })
        .unwrap();
    released(&port.state, 1).await;
    let messages = port.state.notifications.lock().unwrap();
    let body = &messages[0].1.text;
    assert!(
        body.starts_with(&format!(
            "<delegation-result status=\"not_executed\" session=\"{}\">",
            child.session_id
        )),
        "unexpected not_executed notification: {body}"
    );
    assert!(
        body.contains(&format!(
            "discarded_inputs: {}",
            relation.registration.task_message_id.as_str()
        )),
        "missing discarded_inputs line: {body}"
    );
}

#[tokio::test]
async fn cleanup_failure_is_not_retried_until_an_explicit_later_close() {
    let port = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let child = session();
    scopes
        .send(
            port.port(),
            origin(&port),
            child.clone(),
            input(),
            true,
            false,
        )
        .await
        .unwrap();
    port.state.close_fails.store(true, Ordering::Release);
    scopes.close_scope(port.as_ref()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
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
                .any(|event| event == &format!("close:{}", child.session_id))
            {
                break;
            }
            changed.await;
        }
    })
    .await
    .unwrap();
    tokio::task::yield_now().await;
    assert_eq!(
        port.state
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| *event == &format!("close:{}", child.session_id))
            .count(),
        1
    );
    port.state.close_fails.store(false, Ordering::Release);
    scopes.close_scope(port.as_ref()).unwrap();
    released(&port.state, 1).await;
    assert_eq!(
        port.state
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| *event == &format!("close:{}", child.session_id))
            .count(),
        2
    );
}

#[tokio::test]
async fn cancellation_after_real_input_binding_does_not_report_not_executed() {
    let port = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let child = session();
    scopes
        .send(
            port.port(),
            origin(&port),
            child.clone(),
            input(),
            true,
            false,
        )
        .await
        .unwrap();
    let relation = port
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child)
        .cloned()
        .unwrap();
    let mut actual = completion(&relation.registration, TurnOutcome::Cancelled);
    actual.results[0].info.requests = 0;
    actual.results[0].info.model_attempts.clear();
    relation.sink.handoff(actual).unwrap();
    released(&port.state, 1).await;
    let notifications = port.state.notifications.lock().unwrap();
    let text = &notifications[0].1.text;
    assert!(
        text.starts_with(&format!(
            "<delegation-result outcome=\"cancelled\" session=\"{}\">",
            child.session_id
        )),
        "unexpected cancelled notification: {text}"
    );
    assert!(!text.contains("not_executed"));
    assert!(!text.contains("discarded_inputs:"));
}

#[tokio::test]
async fn completion_rejects_another_child_and_unbound_input_facts_before_handoff() {
    let port = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let child = session();
    scopes
        .send(
            port.port(),
            origin(&port),
            child.clone(),
            input(),
            true,
            false,
        )
        .await
        .unwrap();
    let relation = port
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child)
        .cloned()
        .unwrap();
    let mut wrong_child = completion(&relation.registration, TurnOutcome::Completed);
    let another = SessionId::new().unwrap();
    wrong_child.inputs[0].turn.session_id = another.clone();
    wrong_child.results[0].info.session_id = another;
    assert!(relation.sink.handoff(wrong_child).is_err());
    let mut unbound = completion(&relation.registration, TurnOutcome::Completed);
    unbound.inputs[0].delegated_message_ids = vec![MessageId::new().unwrap()];
    assert!(relation.sink.handoff(unbound).is_err());
    assert!(port.state.notifications.lock().unwrap().is_empty());
    relation
        .sink
        .handoff(completion(&relation.registration, TurnOutcome::Completed))
        .unwrap();
    released(&port.state, 1).await;
    assert_eq!(port.state.notifications.lock().unwrap().len(), 1);
    assert!(
        relation
            .sink
            .handoff(completion(&relation.registration, TurnOutcome::Completed))
            .is_err()
    );
}

#[tokio::test]
async fn settled_temporary_children_cascade_close_when_root_scope_closes() {
    let port = FixtureTurn::new();
    port.state.finish_inline.store(true, Ordering::Release);
    let scopes = ScopeManager::new();
    let child = session();
    scopes
        .send(
            port.port(),
            origin(&port),
            child.clone(),
            input(),
            true,
            true,
        )
        .await
        .unwrap();
    released(&port.state, 1).await;

    let close_tag = format!("close:{}", child.session_id);
    assert!(
        !port.state.events.lock().unwrap().contains(&close_tag),
        "settled temporary child must stay open while root scope stays open"
    );

    let hooks = port
        .state
        .hooks
        .lock()
        .unwrap()
        .get(&port.source.session)
        .cloned()
        .unwrap();
    hooks.close_members().await.unwrap();
    assert!(
        port.state.events.lock().unwrap().contains(&close_tag),
        "closing root scope must cascade-close settled temporary children"
    );
}

#[tokio::test]
async fn global_lru_evicts_oldest_idle_temporary_child_respecting_touch_and_active() {
    assert_eq!(MAX_RETAINED_TEMPORARY_CHILDREN, 64);

    let port = FixtureTurn::new();
    port.state.finish_inline.store(true, Ordering::Release);
    let scopes = ScopeManager::with_retained_temporary_limit(2);

    let child_a = session();
    let child_b = session();
    let child_c = session();
    let child_d = session();

    for (idx, child) in [&child_a, &child_b].into_iter().enumerate() {
        scopes
            .send(
                port.port(),
                ToolCallRef {
                    turn_id: port.source.turn.turn_id.clone(),
                    tool_call_id: ToolCallId(format!("call-{idx}")),
                },
                child.clone(),
                input(),
                true,
                true,
            )
            .await
            .unwrap();
        released(&port.state, idx + 1).await;
    }

    // Touch child_a so child_b becomes the least-recently-used settled child.
    scopes.touch_retained(&child_a);

    scopes
        .send(
            port.port(),
            ToolCallRef {
                turn_id: port.source.turn.turn_id.clone(),
                tool_call_id: ToolCallId("call-2".into()),
            },
            child_c.clone(),
            input(),
            true,
            true,
        )
        .await
        .unwrap();
    released(&port.state, 3).await;
    let close_b = format!("close:{}", child_b.session_id);
    wait_for_event(&port.state, &close_b).await;
    {
        let events = port.state.events.lock().unwrap();
        assert!(events.contains(&close_b), "LRU child_b must be evicted");
        assert!(
            !events.contains(&format!("close:{}", child_a.session_id)),
            "recently touched child_a must remain retained"
        );
        assert!(
            !events.contains(&format!("close:{}", child_c.session_id)),
            "newest child_c must remain retained"
        );
    }

    // Mark child_a active (simulating a direct follow-up turn); completing child_d
    // must skip active child_a and evict idle child_c instead.
    port.state
        .relations
        .lock()
        .unwrap()
        .get(&child_a)
        .unwrap()
        .active
        .store(true, Ordering::Release);

    scopes
        .send(
            port.port(),
            ToolCallRef {
                turn_id: port.source.turn.turn_id.clone(),
                tool_call_id: ToolCallId("call-3".into()),
            },
            child_d.clone(),
            input(),
            true,
            true,
        )
        .await
        .unwrap();
    released(&port.state, 4).await;
    let close_c = format!("close:{}", child_c.session_id);
    wait_for_event(&port.state, &close_c).await;
    {
        let events = port.state.events.lock().unwrap();
        assert!(
            events.contains(&close_c),
            "idle child_c must be evicted when oldest child_a is active"
        );
        assert!(
            !events.contains(&format!("close:{}", child_a.session_id)),
            "active child_a must never be evicted"
        );
        assert!(
            !events.contains(&format!("close:{}", child_d.session_id)),
            "newest child_d must remain retained"
        );
    }
}

#[tokio::test]
async fn render_current_team_block_activates_only_after_delegation_and_tracks_all_states() {
    let port = FixtureTurn::new();
    let scopes = ScopeManager::new();
    let caller = port.source.session.clone();
    // Single-agent session before any delegation -> None (zero overhead).
    assert!(
        scopes
            .render_current_team_block(&caller, port.as_ref())
            .is_none()
    );

    let child = session();
    scopes
        .send(
            port.port(),
            origin(&port),
            child.clone(),
            input(),
            true,
            false,
        )
        .await
        .unwrap();
    let running_block = scopes
        .render_current_team_block(&caller, port.as_ref())
        .expect("block activates once a subagent is spawned");
    assert!(running_block.starts_with("<current-team>\n"));
    assert!(running_block.contains("running=1, idle=0, closed=0"));
    assert!(running_block.contains("state=running"));
    assert!(running_block.ends_with("\n</current-team>"));

    // Settle the child -> still listed with its final outcome & updated counts.
    let relation = port
        .state
        .relations
        .lock()
        .unwrap()
        .get(&child)
        .cloned()
        .unwrap();
    relation
        .sink
        .handoff(completion(&relation.registration, TurnOutcome::Completed))
        .unwrap();
    released(&port.state, 1).await;
    let settled_block = scopes
        .render_current_team_block(&caller, port.as_ref())
        .expect("settled subagents remain visible in <current-team>");
    assert_ne!(settled_block, running_block);
    assert!(settled_block.contains("last_outcome=completed"));
}

async fn wait_for_event(state: &FixtureState, expected: &str) {
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            let notified = state.changed.notified();
            if state.events.lock().unwrap().iter().any(|e| e == expected) {
                return;
            }
            notified.await;
        }
    })
    .await
    .expect("expected event within timeout");
}
