//! Production Host, Runtime, agent tool, owner ports and sink; gated model only.
use crate::support::gated_host;
use crate::support::input_context;
use gated_host::{Fixture, ModelCall};
use minicore_host_core::{HostConfig, PreparedHostConfiguration};
use minicore_host_protocol::*;
use minicore_host_runtime::model::{ModelEvent, ModelMessage};
use serde_json::json;

impl Fixture {
    pub(super) async fn agent(&self) -> SessionRef {
        let mut config = AgentConfig::default();
        config.session_defaults.tools = vec![ToolBinding {
            name: "agent".into(),
        }];
        let receipt = self
            .host
            .create_agent_async(
                &self.connection.caller(),
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: "fence fixture".into(),
                    mode: StorageMode::Memory,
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
}

#[tokio::test]
async fn shorthand_create_and_inspect_use_the_calling_session_defaults() {
    let mut f = Fixture::new();
    let root = f.agent().await;
    f.send(&root, "coordinate review");
    let started = f.next(&root).await;
    started.tool(
        "start-review",
        json!({"action":"create","text":"review changes","member":"review"}),
    );
    let (accepted, child_call) = f.delegated_calls(&root).await;
    let child = child_call.source.session.clone();
    assert_eq!(child.agent_id, root.agent_id);
    assert_eq!(
        accepted.last_tool_result()["session_id"],
        json!(child.session_id)
    );
    assert_eq!(
        accepted.last_tool_result()["result"]["accepted"]["delivery"],
        "accepted"
    );
    let info = f
        .host
        .session_info(&f.connection.caller(), &SessionTarget::from(&child))
        .unwrap();
    assert_eq!(info.mode, StorageMode::Memory);
    assert_eq!(info.title.as_deref(), Some("review"));
    assert!(child_call.request.messages().iter().any(|message| {
        matches!(message, ModelMessage::User(text) if input_context::decode(text).1 == "review changes")
    }));
    accepted.complete("work accepted before child completion");
    f.finished(&accepted.source).await;

    child_call.tool("self-overview", json!({"action":"inspect","target":"self"}));
    let overview = f.next(&child).await;
    let result = overview.last_tool_result();
    assert_eq!(result["agent_id"], json!(child.agent_id));
    assert_eq!(result["session_id"], json!(child.session_id));
    assert!(result["history"]["items"].is_array());
    overview.tool(
        "self-detail",
        json!({"action":"inspect","target":"self","limit":2}),
    );
    let detailed = f.next(&child).await;
    let result = detailed.last_tool_result();
    assert!(result["history"]["items"].is_array());
    detailed.complete("review complete");
    let notified = f.next(&root).await;
    notified.complete("review result received");
    f.finished(&notified.source).await;
}

#[tokio::test]
async fn ungranted_member_cannot_start_new_delegations_but_can_send() {
    let mut f = Fixture::new();
    let root = f.agent().await;
    f.send(&root, "coordinate review");
    f.next(&root).await.tool(
        "launch",
        json!({"action":"create","member":"review","text":"review changes"}),
    );
    let (accepted, mut child) = f.delegated_calls(&root).await;
    let child_ref = child.source.session.clone();
    accepted.complete("waiting for review");
    f.finished(&accepted.source).await;

    let agent = AgentRef {
        host_id: child.source.host_id.clone(),
        agent_id: child_ref.agent_id.clone(),
    };
    let count = f
        .host
        .sessions(&f.connection.caller(), &agent)
        .unwrap()
        .len();
    child.tool(
        "blocked-create",
        json!({"action":"create","member":"sub","text":"new task"}),
    );
    child = f.next(&child_ref).await;
    assert_eq!(
        child.last_tool_result()["error"]["message"],
        "this delegated Session is not allowed to start new delegated work"
    );
    assert_eq!(
        f.host
            .sessions(&f.connection.caller(), &agent)
            .unwrap()
            .len(),
        count
    );

    // Delegated children cannot send outside their delegation scope.
    child.tool(
        "blocked-outside",
        json!({"action":"send","target":"outsider","text":"question for outsider"}),
    );
    let child = f.next(&child_ref).await;
    assert!(
        child.last_tool_result()["error"].is_object(),
        "{}",
        child.last_tool_result()
    );

    // Ordinary messages within the delegation scope (via `"parent"`) remain allowed.
    child.tool(
        "ordinary-message",
        json!({"action":"send","target":"parent","text":"question for parent"}),
    );
    let (child, parent_reply) = f.delegated_calls(&child_ref).await;
    assert_eq!(parent_reply.source.session, root);
    assert_eq!(child.last_tool_result()["result"]["delivery"], "accepted");
    parent_reply.complete("parent answered ordinary message");
    child.complete("review done");
    let notified = f.next(&root).await;
    notified.complete("review received");
    f.finished(&notified.source).await;
}

#[tokio::test]
async fn retained_peer_send_keeps_the_exact_session_and_sender_without_new_delegation() {
    let mut f = Fixture::new();
    let caller = f.connection.caller();
    let root = f.agent().await;
    f.send(&root, "coordinate");
    f.next(&root).await.tool(
        "create-a",
        json!({"action":"create","member":"a","text":"coordinate with b"}),
    );
    let (root_call, a_call) = f.delegated_calls(&root).await;
    let a = a_call.source.session.clone();
    root_call.tool(
        "create-b",
        json!({"action":"create","member":"b","text":"first owned task"}),
    );
    let (root_call, b_call) = f.delegated_calls(&root).await;
    let b = b_call.source.session.clone();
    root_call.complete("waiting for results");
    f.finished(&root_call.source).await;

    b_call.complete("first result");
    let notified = f.next(&root).await;
    notified.complete("first result received");
    f.finished(&notified.source).await;
    let mut states = f
        .host
        .session_states(&caller, &SessionTarget::from(&b))
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while states.snapshot().unwrap().data.delegation.is_some() {
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();

    a_call.tool(
        "idle-peer-question",
        json!({"action":"send","target":"b","text":"idle question"}),
    );
    let (a_call, b_call) = f.delegated_calls(&a).await;
    assert_eq!(b_call.source.session, b);
    assert_eq!(a_call.last_tool_result()["result"]["delivery"], "accepted");
    assert!(b_call.request.messages().iter().any(|m| {
        let ModelMessage::User(text) = m else {
            return false;
        };
        let (context, text) = input_context::decode(text);
        text == "idle question"
            && matches!(context.source, MessageSource::Agent {
            source, relation: Some(AgentMessageRelation::Peer),
            message_kind: Some(AgentMessageKind::Message), ..
        } if source == a)
    }));
    assert!(states.snapshot().unwrap().data.delegation.is_none());
    assert_eq!(
        f.host
            .session_info(&caller, &SessionTarget::from(&b))
            .unwrap()
            .delegated_by,
        Some(root.clone())
    );

    b_call.tool(
        "peer-reply",
        json!({"action":"send","target":"a","text":"peer answer"}),
    );
    let b_call = f.next(&b).await;
    assert_eq!(b_call.last_tool_result()["result"]["delivery"], "accepted");
    b_call.complete("peer exchange finished");
    f.finished(&b_call.source).await;
    assert!(
        f.calls.try_recv().is_err(),
        "peer chat must not auto-notify root"
    );
    a_call.complete("consume reply");
    let a_call = f.next(&a).await;
    assert!(a_call.request.messages().iter().any(|m| {
        let ModelMessage::User(text) = m else {
            return false;
        };
        let (context, text) = input_context::decode(text);
        text == "peer answer"
            && matches!(context.source, MessageSource::Agent {
            source, message_kind: Some(AgentMessageKind::Message), ..
        } if source == b)
    }));
    a_call.complete("A completed");
    let notified = f.next(&root).await;
    notified.complete("A result received");
    f.finished(&notified.source).await;
}

#[tokio::test]
async fn draining_fences_new_work_but_delivers_active_replies_and_handoff() {
    let mut f = Fixture::new();
    let caller = f.connection.caller();
    let root = f.agent().await;
    f.send(&root, "coordinate");
    f.next(&root).await.tool(
        "create-live",
        json!({"action":"create","member":"live","text":"review"}),
    );
    let (root_call, live_call) = f.delegated_calls(&root).await;
    let live = live_call.source.session.clone();
    root_call.tool(
        "create-peer",
        json!({"action":"create","member":"peer","text":"check"}),
    );
    let (root_call, peer_call) = f.delegated_calls(&root).await;
    let peer_task = root_call.last_tool_result()["message_id"].clone();
    assert!(peer_task.is_string());
    root_call.complete("waiting");
    f.finished(&root_call.source).await;
    peer_call.complete("checked");
    let notified = f.next(&root).await;
    f.host
        .shutdown(
            &caller,
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Graceful,
            },
        )
        .unwrap();
    assert_eq!(
        f.host.info(&caller).unwrap().lifecycle,
        HostLifecycle::Draining
    );

    notified.tool(
        "new",
        json!({"action":"create","member":"extra","text":"more work"}),
    );
    let rejected = f.next(&root).await;
    assert_eq!(
        rejected.last_tool_result()["error"]["code"],
        FaultKind::HostLifecycleUnavailable.code()
    );
    rejected.tool(
        "continue",
        json!({"action":"send","target":"peer","text":"restart","in_reply_to":peer_task}),
    );
    let rejected = f.next(&root).await;
    assert_eq!(
        rejected.last_tool_result()["error"]["code"],
        FaultKind::HostLifecycleUnavailable.code()
    );
    rejected.tool(
        "broadcast",
        json!({"action":"send","target":"children","text":"finish review"}),
    );
    let broadcast = f.next(&root).await;
    assert_eq!(broadcast.last_tool_result()["delivered_count"], 1);
    assert_eq!(
        broadcast.last_tool_result()["deliveries"][0]["member"],
        "live"
    );
    broadcast.complete("waiting for live");
    f.finished(&broadcast.source).await;

    let mut live_call = live_call;
    for (id, reply) in [
        ("forged", json!(MessageId::new().unwrap())),
        ("settled", peer_task),
    ] {
        live_call.tool(
            id,
            json!({"action":"send","target":"peer","text":"wake up","in_reply_to":reply}),
        );
        live_call = f.next(&live).await;
        assert_eq!(
            live_call.last_tool_result()["error"]["code"],
            FaultKind::HostLifecycleUnavailable.code()
        );
    }
    live_call.tool(
        "progress",
        json!({"action":"send","target":"parent","text":"review in progress"}),
    );
    let (live_call, parent) = f.delegated_calls(&live).await;
    assert_eq!(
        live_call.last_tool_result()["result"]["delivery"],
        "accepted"
    );
    assert_eq!(parent.source.session, root);
    assert!(
        parent
            .request
            .messages()
            .iter()
            .any(|m| matches!(m, ModelMessage::User(text) if text.contains("review in progress")))
    );
    parent.complete("progress noted");
    f.finished(&parent.source).await;
    live_call.complete("final review delivered");
    let handoff = f.next(&root).await;
    assert!(
        handoff.request.messages().iter().any(
            |m| matches!(m, ModelMessage::User(text) if text.contains("final review delivered"))
        )
    );
    handoff.complete("all reviews complete");
    crate::support::retirement::until(|| {
        (f.host.info(&caller).unwrap().lifecycle == HostLifecycle::Stopped).then_some(())
    })
    .await;
}

#[tokio::test]
async fn rejected_continuation_can_be_retried_and_closed_while_paused() {
    let mut f = Fixture::new();
    let caller = f.connection.caller();
    let parent = f.agent().await;
    let worker = f.agent().await;
    f.send(&parent, "coordinate");
    f.next(&parent).await.tool(
        "launch",
        json!({"action":"create","agent":worker.agent_id,"member":"worker","text":"review"}),
    );
    let (started, first) = f.delegated_calls(&parent).await;
    let child = first.source.session.clone();
    let agent = AgentRef {
        host_id: first.source.host_id.clone(),
        agent_id: worker.agent_id,
    };
    started.complete("waiting");
    f.finished(&started.source).await;
    first.complete("reviewed");
    let notified = f.next(&parent).await;

    f.host
        .agent_stop(
            &caller,
            AgentStopRequest {
                target: agent.clone(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    crate::support::retirement::until(|| {
        (f.host.agent_info(&caller, &agent).unwrap().lifecycle == AgentLifecycle::Stopped)
            .then_some(())
    })
    .await;
    let follow_up = json!({"action":"send","target":"worker","text":"check again"});
    notified.tool("rejected", follow_up.clone());
    let rejected = f.next(&parent).await;
    assert_eq!(
        rejected.last_tool_result()["error"]["code"],
        FaultKind::AgentLifecycleUnavailable.code()
    );
    f.host
        .agent_start(
            &caller,
            AgentStartRequest {
                target: agent,
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    let state = f
        .host
        .session_state(&caller, &SessionTarget::from(&child))
        .unwrap()
        .data;
    assert!(state.delegation.is_none() && state.agent_next_step.is_empty());

    f.host
        .session_pause(
            &caller,
            SessionControlRequest {
                target: child.session_id.clone().into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    rejected.tool("retry", follow_up);
    let accepted = f.next(&parent).await;
    assert_eq!(
        accepted.last_tool_result()["result"]["delivery"],
        "accepted"
    );
    assert_eq!(
        accepted.last_tool_result()["session_id"],
        json!(child.session_id)
    );
    accepted.complete("waiting");
    f.finished(&accepted.source).await;

    // The close must return without holding the admission gate during parent notification.
    let host = f.host.clone();
    let close = std::thread::spawn(move || {
        host.session_close(
            &caller,
            SessionCloseRequest {
                target: child.session_id.clone().into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
            },
        )
    });
    let notice = f.next(&parent).await;
    close.join().unwrap().unwrap();
    assert!(
        notice
            .request
            .messages()
            .iter()
            .any(|m| matches!(m, ModelMessage::User(s) if s.contains("status=\"not_executed\"")))
    );
    notice.complete("closed");
    f.finished(&notice.source).await;
}

#[tokio::test]
async fn failed_last_turn_does_not_notify_with_earlier_complete_or_partial_text() {
    let mut f = Fixture::new();
    let root = f.agent().await;
    f.send(&root, "coordinate");
    f.next(&root).await.tool(
        "launch",
        json!({"action":"create","member":"worker","text":"test"}),
    );
    let (started, first) = f.delegated_calls(&root).await;
    let child = &first.source.session;
    started.complete("waiting");
    f.finished(&started.source).await;
    f.send(child, "check integration");
    f.send(child, "check full suite");
    first.complete("old success");
    let second = f.next(child).await;
    second
        .events
        .send(ModelEvent::text_delta("old partial"))
        .unwrap();
    drop(second);
    drop(f.next(child).await); // Last stream ends without any text or Finish.
    let notice = f.next(&root).await;
    assert!(notice.request.messages().iter().any(|m| matches!(m, ModelMessage::User(s)
        if s.contains("outcome=\"failed\"") && !s.contains("old success") && !s.contains("old partial"))));
    notice.complete("failure received");
    f.finished(&notice.source).await;
}

#[tokio::test]
async fn root_and_lead_share_the_live_team_limit_without_a_direct_child_limit() {
    let config = |limit: usize| HostConfig {
        max_active_team_members: limit.try_into().unwrap(),
        ..HostConfig::default()
    };
    let (mut f, resources) = Fixture::with_configuration(config(4));
    let prepared = |limit| {
        PreparedHostConfiguration::new(config(limit), resources.clone(), Vec::new(), None).unwrap()
    };
    let caller = f.connection.caller();
    let root = f.agent().await;
    f.send(&root, "hand off coordination");
    f.next(&root).await.tool(
        "enroll-lead",
        json!({"action":"create","member":"lead","text":"coordinate two workers","allow_delegation":true}),
    );
    let (root_call, coordinating) = f.delegated_calls(&root).await;
    let lead = coordinating.source.session.clone();
    let original_turn = root_call.source.turn.turn_id.clone();

    coordinating.tool(
        "blocked-subgrant",
        json!({"action":"create","member":"sub-lead","text":"work","allow_delegation":true}),
    );
    let coordinating = f.next(&lead).await;
    assert_eq!(
        coordinating.last_tool_result()["error"]["message"],
        "only a root Session can grant delegation"
    );
    coordinating.tool(
        "enroll-worker",
        json!({"action":"create","member":"worker-1","text":"work","allow_delegation":false}),
    );
    let (coordinating, worker_call) = f.delegated_calls(&lead).await;
    let worker = worker_call.source.session.clone();
    coordinating.tool(
        "create-worker",
        json!({"action":"create","member":"worker-2","text":"independent work"}),
    );
    let (coordinating, created_worker) = f.delegated_calls(&lead).await;
    assert_eq!(created_worker.source.session.agent_id, lead.agent_id);
    assert_eq!(
        coordinating.last_tool_result()["result"]["accepted"]["delivery"],
        "accepted"
    );

    coordinating.tool(
        "create-third-worker",
        json!({"action":"create","member":"worker-3","text":"third direct worker"}),
    );
    let (coordinating, third_worker) = f.delegated_calls(&lead).await;
    assert_eq!(
        coordinating.last_tool_result()["result"]["accepted"]["delivery"],
        "accepted"
    );

    f.host
        .reload_configuration(&caller, 0, prepared(3))
        .await
        .unwrap();
    assert_eq!(
        f.host
            .reload_configuration(&caller, 0, prepared(5))
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostConfigConflict),
    );
    let inspect = json!({"action":"inspect","target":"team"});
    root_call.tool("root-capacity", inspect.clone());
    let root_call = f.next(&root).await;
    coordinating.tool("lead-capacity", inspect);
    let coordinating = f.next(&lead).await;
    assert_eq!(root_call.source.turn.turn_id, original_turn);
    for call in [&root_call, &coordinating] {
        assert_eq!(
            call.last_tool_result()["delegation_capacity"],
            json!({"used":4,"limit":3}),
        );
    }
    root_call.tool(
        "over-capacity-create",
        json!({"action":"create","member":"extra","mode":"persistent","text":"another task"}),
    );
    let root_call = f.next(&root).await;
    coordinating.tool(
        "over-capacity-send",
        json!({"action":"create","member":"reserve-early","text":"another task"}),
    );
    let coordinating = f.next(&lead).await;
    for call in [&root_call, &coordinating] {
        assert_eq!(
            call.last_tool_result()["error"]["message"],
            "active team member limit (3) reached"
        );
    }
    root_call.complete("lead accepted");
    f.finished(&root_call.source).await;
    coordinating.tool(
        "append-at-capacity",
        json!({"action":"send","target":"worker-1","text":"supplemental steer"}),
    );
    let coordinating = f.next(&lead).await;
    assert_eq!(
        coordinating.last_tool_result()["result"]["delivery"],
        "accepted"
    );
    worker_call.tool(
        "no-inherited-grant",
        json!({"action":"create","member":"descendant","text":"new descendant"}),
    );
    let worker_call = f.next(&worker).await;
    assert_eq!(
        worker_call.last_tool_result()["error"]["message"],
        "this delegated Session is not allowed to start new delegated work"
    );
    assert!(worker_call.request.messages().iter().any(|message| {
        matches!(message, ModelMessage::User(text) if input_context::decode(text).1 == "supplemental steer")
    }));
    worker_call.complete("one slot released");
    let mut states = f
        .host
        .session_states(&f.connection.caller(), &SessionTarget::from(&worker))
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while states.snapshot().unwrap().data.delegation.is_some() {
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();

    f.host
        .reload_configuration(&caller, 1, prepared(4))
        .await
        .unwrap();
    coordinating.tool(
        "fill-released-slot",
        json!({"action":"create","member":"reserve","text":"now admitted"}),
    );
    let (coordinating, reserve_call) = f.delegated_calls(&lead).await;
    assert_eq!(
        coordinating.last_tool_result()["result"]["accepted"]["delivery"],
        "accepted"
    );
    created_worker.complete("created worker done");
    third_worker.complete("third worker done");
    reserve_call.complete("reserve worker done");
    coordinating.complete("coordination done");
}

#[tokio::test]
async fn nested_child_accepts_scope_followup_after_temporary_parent_is_reclaimed() {
    let mut f = Fixture::new();
    let root = f.agent().await;
    f.send(&root, "coordinate nested delegation");
    let started = f.next(&root).await;
    started.tool(
        "temporary-parent",
        json!({
            "action":"create",
            "member":"intermediate",
            "mode":"memory", "text":"delegate independent work", "allow_delegation":true
        }),
    );
    let (root_call, intermediate_call) = f.delegated_calls(&root).await;
    let intermediate = intermediate_call.source.session.clone();
    let created = root_call.last_tool_result();
    assert_eq!(created["session_id"], json!(intermediate.session_id));
    assert_eq!(created["result"]["accepted"]["delivery"], "accepted");
    intermediate_call.tool(
        "nested-start",
        json!({"action":"create", "member":"leaf", "text":"independent child task"}),
    );
    let (intermediate_call, child_call) = f.delegated_calls(&intermediate).await;
    let child = child_call.source.session.clone();
    let first: MessageId =
        serde_json::from_value(intermediate_call.last_tool_result()["message_id"].clone()).unwrap();
    let origin = ToolCallRef {
        turn_id: intermediate_call.source.turn.turn_id.clone(),
        tool_call_id: ToolCallId::new("nested-start").unwrap(),
    };
    let mut root_states = f
        .host
        .session_states(&f.connection.caller(), &SessionTarget::from(&root))
        .unwrap();
    intermediate_call.complete("intermediate finished before its child");
    // Memory child remains open and readable after completion until Host exits or explicit close.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while root_states
            .snapshot()
            .unwrap()
            .data
            .agent_next_step
            .is_empty()
        {
            root_states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(root_states.snapshot().unwrap().data.next_step.is_empty());
    assert!(
        f.host
            .session_info(&f.connection.caller(), &SessionTarget::from(&intermediate))
            .is_ok()
    );
    // Explicitly close and reclaim the intermediate memory parent to verify nested
    // children still accept scope follow-ups even after parent reclamation.
    f.host
        .session_close(
            &f.connection.caller(),
            SessionCloseRequest {
                target: intermediate.session_id.clone().into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while f
            .host
            .session_info(&f.connection.caller(), &SessionTarget::from(&intermediate))
            .is_ok()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let active = f
        .host
        .session_state(&f.connection.caller(), &SessionTarget::from(&child))
        .unwrap()
        .data
        .delegation
        .unwrap();
    assert_eq!(active.parent, intermediate);
    assert_eq!(active.origin, origin);
    assert!(active.outcome.is_none());

    root_call.tool(
        "supplement-after-retirement",
        json!({"action":"send", "target":"leaf", "text":"root supplemental steer", "mode":"steer"}),
    );
    let root_call = f.next(&root).await;
    let accepted = root_call.last_tool_result();
    assert_eq!(accepted["result"]["delivery"], "accepted");
    let supplemental: MessageId = serde_json::from_value(accepted["message_id"].clone()).unwrap();
    let current = f
        .host
        .session_state(&f.connection.caller(), &SessionTarget::from(&child))
        .unwrap()
        .data
        .delegation
        .unwrap();
    assert_eq!(current.origin, origin);
    assert_eq!(current.parent, intermediate);
    assert_eq!(current.child, child);
    assert_eq!(current.task_message_id, first);

    child_call.tool(
        "consume-supplement",
        json!({"action":"inspect", "target":"self"}),
    );
    let continued = f.next(&child).await;
    let child_rows = crate::support::all_history(&f.host, &f.connection.caller(), &child)
        .await
        .unwrap();
    let received_row = child_rows
        .iter()
        .find(|row| matches!(&row.item, minicore_host_core::HistoryItemData::User { message_id: Some(id), .. } if id == &supplemental))
        .unwrap();
    let minicore_host_core::HistoryItemData::User { text, source, .. } = &received_row.item else {
        unreachable!()
    };
    assert_eq!(text, "root supplemental steer");
    assert!(matches!(
        source.as_ref().unwrap(),
        MessageSource::Agent {
            source,
            relation: Some(AgentMessageRelation::Parent),
            message_kind: Some(AgentMessageKind::Message),
            ..
        } if source == &root
    ));
    root_call.complete("supplement accepted without replacing the original parent");
    f.finished(&root_call.source).await;
    let history = f
        .host
        .history_read(
            &f.connection.caller(),
            &SessionTarget::from(&root),
            &HistoryReadRequest {
                cursor: None,
                limit: 100,
                direction: HistoryDirection::Forward,
            },
        )
        .await
        .unwrap();
    let saved = history
        .data
        .items
        .iter()
        .find(|record| {
            matches!(&record.item,
        minicore_host_core::HistoryItemData::ToolResult { tool_call_id, .. }
            if tool_call_id.as_str() == "supplement-after-retirement")
        })
        .unwrap();
    assert!(saved.delegations.is_empty());
    continued.complete("actual child result after original parent retirement");
    f.finished(&continued.source).await;
    let mut child_states = f
        .host
        .session_states(&f.connection.caller(), &SessionTarget::from(&child))
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while child_states.snapshot().unwrap().data.delegation.is_some() {
            child_states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(
        f.host
            .session_info(&f.connection.caller(), &SessionTarget::from(&intermediate))
            .is_err()
    );
    assert!(
        f.calls.try_recv().is_err(),
        "final notification must not be redirected to the root"
    );
    assert_eq!(
        f.host
            .turn_result_snapshot(
                &f.connection.caller(),
                &SessionTarget::from(&child),
                &continued.source.turn.turn_id
            )
            .await
            .unwrap()
            .info()
            .unwrap()
            .outcome,
        Some(TurnOutcome::Completed)
    );
}

#[tokio::test]
async fn rejected_agent_send_is_failed_tool_without_failing_parent_turn() {
    let mut f = Fixture::new();
    let parent = f.agent().await;
    f.send(&parent, "attempt missing child");
    let root = f.next(&parent).await;
    root.tool(
        "rejected-send",
        json!({"action":"send", "target":"missing-member", "text":"cannot be accepted"}),
    );
    let continued = f.next(&parent).await;
    let failed = f
        .host
        .toolcall_get(
            &f.connection.caller(),
            &SessionTarget::from(&parent),
            &ToolCallRef {
                turn_id: root.source.turn.turn_id.clone(),
                tool_call_id: ToolCallId::new("rejected-send").unwrap(),
            },
        )
        .unwrap();
    assert_eq!(
        failed.data.result.as_ref().unwrap().outcome,
        minicore_host_runtime::tools::ToolResultOutcome::Failed
    );
    assert!(failed.data.state.delegations.is_empty());
    assert!(continued.last_tool_result().get("error").is_some());
    continued.complete("ordinary tool failure handled");
    f.finished(&root.source).await;
    assert_eq!(
        f.host
            .turn_result_snapshot(
                &f.connection.caller(),
                &SessionTarget::from(&parent),
                &root.source.turn.turn_id
            )
            .await
            .unwrap()
            .info()
            .unwrap()
            .outcome,
        Some(TurnOutcome::Completed)
    );
}

async fn next_pair(
    f: &mut Fixture,
    first_session: &SessionRef,
    second_session: &SessionRef,
) -> (ModelCall, ModelCall) {
    let mut first = None;
    let mut second = None;
    for _ in 0..2 {
        let call = tokio::time::timeout(std::time::Duration::from_secs(5), f.calls.recv())
            .await
            .expect("actual owner must progress")
            .unwrap();
        if &call.source.session == first_session && first.is_none() {
            first = Some(call);
        } else if &call.source.session == second_session && second.is_none() {
            second = Some(call);
        } else {
            panic!(
                "unexpected concurrent call session: {:?}",
                call.source.session
            );
        }
    }
    (first.unwrap(), second.unwrap())
}

#[tokio::test]
async fn child_send_defaults_to_steer_while_explicit_follow_up_waits_for_next_turn() {
    let mut f = Fixture::new();
    let parent = f.agent().await;
    f.send(&parent, "coordinate child");
    let root = f.next(&parent).await;
    root.tool(
        "delegate-child",
        json!({"action":"create", "member":"worker", "text":"do work"}),
    );
    let (parent_waiting, child_turn) = f.delegated_calls(&parent).await;
    let child = child_turn.source.session.clone();
    // Parent calls agent(wait) while child is running.
    parent_waiting.tool("wait-child", json!({"action":"wait", "timeout_ms":5000}));

    // Child sends without specifying `mode`: must deliver via `steer` (`next_step`),
    // wake `agent(wait)` immediately, and never sit stranded in `parent.next_turn`.
    child_turn.tool(
        "report-default",
        json!({"action":"send", "target":"parent", "text":"mid-turn coordination note"}),
    );
    let (parent_woke, child_after_first) = next_pair(&mut f, &parent, &child).await;
    assert_eq!(
        child_after_first.last_tool_result()["result"]["delivery"],
        "accepted"
    );
    assert_eq!(
        child_after_first.last_tool_result()["result"]["queue"],
        "next-step"
    );
    assert_eq!(parent_woke.source.turn, root.source.turn);
    assert_eq!(parent_woke.last_tool_result()["status"], "input_available");
    assert_eq!(
        parent_woke.last_tool_result()["children"]["running_count"],
        1
    );
    assert!(
        parent_woke
            .request
            .messages()
            .iter()
            .any(|msg| matches!(msg, ModelMessage::User(text) if text.contains("mid-turn coordination note"))),
        "steered child message must be bound into the running parent Turn immediately"
    );

    // An explicit follow-up to the direct parent (`"parent"`) stays out of this Turn.
    child_after_first.tool(
        "report-follow-up",
        json!({"action":"send", "target":"parent", "mode":"follow_up", "text":"next-turn note"}),
    );
    let child_after_second = f.next(&child).await;
    assert_eq!(
        child_after_second.last_tool_result()["result"]["queue"],
        "next-turn"
    );
    child_after_second.complete("child done");
    f.finished(&child_turn.source).await;
    // Wait until the child's completion notification has also been delivered to parent.
    let mut parent_states = f
        .host
        .session_states(&f.connection.caller(), &SessionTarget::from(&parent))
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while parent_states
            .snapshot()
            .unwrap()
            .data
            .agent_next_step
            .is_empty()
        {
            parent_states.changed().await.unwrap();
        }
    })
    .await
    .expect("completion notification must arrive in agent_next_step");
    let snap = parent_states.snapshot().unwrap().data;
    assert_eq!(snap.agent_next_turn.len(), 1);
    assert!(snap.next_step.is_empty());
    assert!(snap.next_turn.is_empty());

    // A terminal Stop answer completes the current Turn cleanly instead of being
    // hijacked by queued agent_next_step inputs; the queued completion notification
    // runs in the next Turn ahead of the explicit agent follow-up.
    parent_woke.complete("parent initial answer");
    f.finished(&root.source).await;
    let parent_agent_turn = f.next(&parent).await;
    assert_ne!(parent_agent_turn.source.turn, root.source.turn);
    assert!(
        !parent_agent_turn
            .request
            .messages()
            .iter()
            .any(|msg| matches!(msg, ModelMessage::User(text) if text.contains("next-turn note")))
    );
    assert!(
        parent_agent_turn
            .request
            .messages()
            .iter()
            .any(|msg| matches!(msg, ModelMessage::User(text) if text.contains("child done")))
    );
    parent_agent_turn.complete("parent final answer");
    f.finished(&parent_agent_turn.source).await;
    let parent_followup = f.next(&parent).await;
    assert_ne!(parent_followup.source.turn, root.source.turn);
    assert_ne!(parent_followup.source.turn, parent_agent_turn.source.turn);
    assert!(
        parent_followup
            .request
            .messages()
            .iter()
            .any(|msg| matches!(msg, ModelMessage::User(text) if text.contains("next-turn note")))
    );
    parent_followup.complete("follow-up handled in its own Turn");
    f.finished(&parent_followup.source).await;
    assert!(
        f.host
            .session_state(&f.connection.caller(), &SessionTarget::from(&parent))
            .unwrap()
            .data
            .agent_next_turn
            .is_empty(),
        "the explicitly queued follow-up must be consumed by the new Turn"
    );
}

#[tokio::test]
async fn agent_inbox_separates_from_user_queue_and_batches_blocked_steers_before_follow_up() {
    let mut f = Fixture::new();
    let caller = f.connection.caller();
    let mut parent_cfg = AgentConfig::default();
    parent_cfg.role.name = "Orchestrator".into();
    parent_cfg.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    let parent_rc = f
        .host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "main-orch".into(),
                mode: StorageMode::Memory,
                config: parent_cfg,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let parent = SessionRef {
        agent_id: parent_rc.agent_id.unwrap(),
        session_id: parent_rc.session_id.unwrap(),
    };
    let mut child_cfg = AgentConfig::default();
    child_cfg.role.name = "Backend".into();
    child_cfg.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    let child_rc = f
        .host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "auth-worker".into(),
                mode: StorageMode::Memory,
                config: child_cfg,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let backend_agent = SessionRef {
        agent_id: child_rc.agent_id.unwrap(),
        session_id: child_rc.session_id.unwrap(),
    };

    // Verify AgentSummary.role and SessionSummary.role expose effective role names.
    let agents = f.host.agents(&caller).unwrap();
    let child_agent_summary = agents
        .iter()
        .find(|agent| agent.id == backend_agent.agent_id)
        .unwrap();
    assert_eq!(child_agent_summary.role, "Backend");
    assert_eq!(child_agent_summary.sessions[0].role, "Backend");

    // Delegate initial work from parent to a named backend member, holding child inside its first model call.
    f.send(&parent, "delegate work");
    let root = f.next(&parent).await;
    root.tool(
        "delegate-child",
        json!({"action":"create", "agent": backend_agent.agent_id, "member":"auth-worker", "text":"initial task"}),
    );
    let (parent_after_delegate, child_call) = f.delegated_calls(&parent).await;
    let child = child_call.source.session.clone();

    // Queue 2 agent steers, 1 agent follow-up, and 1 user steer + 1 user follow-up while child is busy.
    parent_after_delegate.tool(
        "send-steer-1",
        json!({"action":"send", "target":"auth-worker", "mode":"steer", "text":"agent steer 1"}),
    );
    let parent_turn = f.next(&parent).await;
    parent_turn.tool(
        "send-steer-2",
        json!({"action":"send", "target":"auth-worker", "mode":"steer", "text":"agent steer 2"}),
    );
    let parent_turn = f.next(&parent).await;
    let steer2_id: MessageId =
        serde_json::from_value(parent_turn.last_tool_result()["message_id"].clone()).unwrap();
    parent_turn.tool(
        "send-steer-3",
        json!({"action":"send", "target":"auth-worker", "mode":"steer", "text":"agent steer 3"}),
    );
    let parent_turn = f.next(&parent).await;
    parent_turn.tool(
        "send-followup",
        json!({"action":"send", "target":"auth-worker", "mode":"follow_up", "text":"agent follow-up 1"}),
    );
    let parent_turn = f.next(&parent).await;

    // Also enqueue one User steer and one User follow-up directly on child.
    let user_steer_id = MessageId::new().unwrap();
    f.host
        .send(
            &caller,
            SendMessage::new(
                MessageInput {
                    message_id: user_steer_id.clone(),
                    mode: MessageMode::Steer,
                    text: "human steer".into(),
                    in_reply_to: None,
                },
                child.clone(),
            ),
        )
        .unwrap();
    let user_follow_id = MessageId::new().unwrap();
    f.host
        .send(
            &caller,
            SendMessage::new(
                MessageInput {
                    message_id: user_follow_id.clone(),
                    mode: MessageMode::FollowUp,
                    text: "human follow-up".into(),
                    in_reply_to: None,
                },
                child.clone(),
            ),
        )
        .unwrap();

    // Verify independent User vs Agent inbox lanes in both InputList and SessionStateData.
    let list = f
        .host
        .input_list(&caller, &SessionTarget::from(&child))
        .unwrap();
    assert_eq!(list.next_step.len(), 1);
    assert_eq!(list.next_turn.len(), 1);
    assert_eq!(list.agent_next_step.len(), 3);
    assert_eq!(list.agent_next_turn.len(), 1);
    assert!(list.next_step[0].received_at.is_some());
    assert!(list.agent_next_step[0].received_at.is_some());
    assert!(matches!(
        &list.agent_next_step[0].source,
        MessageSource::Agent {
            source,
            agent_name: Some(name),
            role: Some(role),
            relation: Some(AgentMessageRelation::Parent),
            message_kind: Some(AgentMessageKind::Message),
            ..
        } if *source == parent && name == "main-orch" && role == "Orchestrator"
    ));

    // Remove the middle agent steer and verify channel attribution in the receipt.
    let removed = f
        .host
        .input_remove(
            &caller,
            InputRemoveRequest {
                target: child.session_id.clone().into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                message_id: steer2_id,
                expected_controller_revision: Some(list.controller_revision),
            },
        )
        .unwrap();
    assert_eq!(removed.result.channel, Some(InputChannel::Agent));
    assert_eq!(removed.result.queue, InputQueue::NextStep);

    let snap = f
        .host
        .session_state(&caller, &SessionTarget::from(&child))
        .unwrap()
        .data;
    assert_eq!(snap.next_step.len(), 1);
    assert_eq!(snap.next_turn.len(), 1);
    assert_eq!(snap.agent_next_step.len(), 2);
    assert_eq!(snap.agent_next_turn.len(), 1);

    parent_turn.tool(
        "inspect-inboxes",
        json!({"action":"inspect","target":"team"}),
    );
    let parent_turn = f.next(&parent).await;
    let team = parent_turn.last_tool_result();
    let child_entry = team["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["session_id"] == child.session_id.as_str())
        .unwrap();
    assert_eq!(
        child_entry["pending_inbox"],
        json!({"steer":3,"follow_up":2})
    );
    assert_eq!(child_entry["role"], "Backend");

    // Finish child's first response: Turn 1 must continue immediately with
    // [human steer, agent steer 1, agent steer 3] in FIFO order (human first),
    // while both follow-ups wait for later turns.
    child_call.complete("step 1 done");
    let child_steered = f.next(&child).await;
    assert_eq!(child_steered.source.turn, child_call.source.turn);
    let user_msgs: Vec<(input_context::Context, &str)> = child_steered
        .request
        .messages()
        .iter()
        .filter_map(|msg| match msg {
            ModelMessage::User(text) => Some(input_context::decode(text)),
            _ => None,
        })
        .collect();
    let texts: Vec<&str> = user_msgs.iter().map(|(_, body)| *body).collect();
    assert_eq!(
        texts,
        vec![
            "initial task",
            "human steer",
            "agent steer 1",
            "agent steer 3"
        ]
    );
    // Verify model context perception: user steer omits mode/received_at, agent steers carry both + role/name.
    assert!(user_msgs[1].0.mode.is_none());
    assert!(user_msgs[1].0.received_at.is_none());
    assert_eq!(user_msgs[2].0.mode, Some(MessageMode::Steer));
    assert!(user_msgs[2].0.received_at.is_some());

    // End Turn 1 -> Turn 2 starts with human follow-up first, then Turn 3 runs agent follow-up!
    child_steered.complete("steered done");
    let child_turn2 = f.next(&child).await;
    assert_ne!(child_turn2.source.turn, child_call.source.turn);
    assert!(
        child_turn2
            .request
            .messages()
            .iter()
            .any(|m| matches!(m, ModelMessage::User(t) if t.contains("human follow-up")))
    );
    assert!(
        !child_turn2
            .request
            .messages()
            .iter()
            .any(|m| matches!(m, ModelMessage::User(t) if t.contains("agent follow-up 1")))
    );
    child_turn2.complete("human follow-up done");

    let child_turn3 = f.next(&child).await;
    assert_ne!(child_turn3.source.turn, child_turn2.source.turn);
    assert!(
        child_turn3
            .request
            .messages()
            .iter()
            .any(|m| matches!(m, ModelMessage::User(t) if t.contains("agent follow-up 1")))
    );
    child_turn3.complete("agent follow-up done");
    parent_turn.complete("parent done");
    f.finished(&root.source).await;
    let notification = f.next(&parent).await;
    let delegation = f
        .host
        .toolcall_get(
            &caller,
            &SessionTarget::from(&parent),
            &ToolCallRef {
                turn_id: root.source.turn.turn_id.clone(),
                tool_call_id: "delegate-child".parse().unwrap(),
            },
        )
        .unwrap();
    assert_eq!(
        delegation.data.state.delegations[0]
            .terminal_turn_id
            .as_ref(),
        Some(&child_turn3.source.turn.turn_id),
        "the task endpoint must include both accepted follow-up Turns"
    );
    notification.complete("task result received");
    f.finished(&notification.source).await;
}

#[tokio::test]
async fn team_inspect_uses_live_session_roles_for_root_child_and_parent() {
    let mut f = Fixture::new();
    let root = f.agent().await;
    let caller = f.connection.caller();
    f.host
        .session_update(
            &caller,
            SessionUpdateRequest {
                target: root.session_id.clone().into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: 0,
                changes: SessionUpdateChanges {
                    config: SessionConfigPatch {
                        role: Some(Role {
                            name: "Coordinator".into(),
                            ..Role::default()
                        }),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();
    let mut reviewer_cfg = AgentConfig {
        role: Role {
            name: "Reviewer".into(),
            ..Role::default()
        },
        ..Default::default()
    };
    reviewer_cfg.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    let reviewer_rc = f
        .host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "reviewer".into(),
                mode: StorageMode::Memory,
                config: reviewer_cfg,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let reviewer_id = reviewer_rc.agent_id.unwrap();
    f.send(&root, "coordinate the review");
    let inspect = json!({"action":"inspect","target":"team"});
    f.next(&root).await.tool("standalone-team", inspect.clone());
    let standalone = f.next(&root).await;
    let team = standalone.last_tool_result();
    assert_eq!(team["self"]["role"], "Coordinator");
    assert_eq!(team["members"][0]["role"], "Coordinator");
    assert!(team["parent"].is_null());
    standalone.tool(
        "reviewer",
        json!({
            "action":"create", "agent": reviewer_id, "member":"review", "text":"review changes",
        }),
    );
    let (parent, child) = f.delegated_calls(&root).await;
    let child_ref = child.source.session.clone();
    child.tool("child-team", inspect.clone());
    let child = f.next(&child_ref).await;
    let team = child.last_tool_result();
    assert_eq!(team["self"]["role"], "Reviewer");
    assert_eq!(team["parent"]["role"], "Coordinator");
    assert_eq!(team["parent"]["agent_id"], root.agent_id.as_str());
    for (session, role) in [(&root, "Coordinator"), (&child_ref, "Reviewer")] {
        let entry = team["members"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["session_id"] == session.session_id.as_str())
            .unwrap();
        assert_eq!(entry["role"], role);
        assert_eq!(entry["state"], "running");
    }

    // Editing the live Session must not substitute the Agent declaration or
    // the old role bound to this still-running Turn.
    f.host
        .session_update(
            &caller,
            SessionUpdateRequest {
                target: child_ref.session_id.clone().into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: f
                    .host
                    .session_info(&caller, &SessionTarget::from(&child_ref))
                    .unwrap()
                    .config_revision,
                changes: SessionUpdateChanges {
                    config: SessionConfigPatch {
                        role: Some(Role {
                            name: "Security reviewer".into(),
                            ..Role::default()
                        }),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();
    parent.tool("updated-team", inspect);
    let parent = f.next(&root).await;
    let team = parent.last_tool_result();
    let entry = team["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["session_id"] == child_ref.session_id.as_str())
        .unwrap();
    assert_eq!(entry["role"], "Security reviewer");
    assert_eq!(team["self"]["role"], "Coordinator");
    parent.complete("review delegated");
    f.finished(&parent.source).await;
    child.complete("review done");
    let notified = f.next(&root).await;
    notified.complete("review received");
    f.finished(&notified.source).await;
}

#[tokio::test]
async fn wait_stays_wakeable_by_agent_steer_and_settles_all_when_parent_resumes_waiting() {
    let mut f = Fixture::new();
    let parent = f.agent().await;

    f.send(&parent, "run two workers in parallel");
    let root = f.next(&parent).await;
    root.tool(
        "spawn-a",
        json!({"action":"create", "member":"worker-a", "text":"task A"}),
    );
    let (parent_call, worker_a) = f.delegated_calls(&parent).await;
    let worker_a_ref = worker_a.source.session.clone();

    parent_call.tool(
        "spawn-b",
        json!({"action":"create", "member":"worker-b", "text":"task B"}),
    );
    let (parent_call, worker_b) = f.delegated_calls(&parent).await;

    // Parent waits for all children; wait stays wakeable immediately on any steer
    // so the parent can judge whether to answer a question or keep waiting.
    parent_call.tool("wait-all-1", json!({"action":"wait", "timeout_ms":5000}));

    worker_a.tool(
        "ask-parent",
        json!({"action":"send", "target":"parent", "text":"need decision on schema"}),
    );
    let (parent_woke, worker_a) = next_pair(&mut f, &parent, &worker_a_ref).await;
    assert_eq!(parent_woke.source.turn, root.source.turn);
    assert_eq!(parent_woke.last_tool_result()["status"], "input_available");
    assert!(
        parent_woke.request.messages().iter().any(
            |msg| matches!(msg, ModelMessage::User(t) if t.contains("need decision on schema"))
        )
    );

    // Worker A waits for parent reply; parent answers and resumes waiting for all children.
    worker_a.tool("worker-a-wait", json!({"action":"wait", "timeout_ms":5000}));
    parent_woke.tool(
        "reply-a",
        json!({"action":"send", "target":"worker-a", "text":"use schema v2"}),
    );
    let (parent_after_reply, worker_a_woke) = next_pair(&mut f, &parent, &worker_a_ref).await;
    assert_eq!(
        worker_a_woke.last_tool_result()["status"],
        "input_available"
    );
    assert!(
        worker_a_woke
            .request
            .messages()
            .iter()
            .any(|msg| matches!(msg, ModelMessage::User(t) if t.contains("use schema v2")))
    );

    parent_after_reply.tool("wait-all-2", json!({"action":"wait", "timeout_ms":5000}));
    worker_a_woke.complete("worker A final");
    f.finished(&worker_a_woke.source).await;
    let parent_after_a = f.next(&parent).await;
    assert_eq!(parent_after_a.source.turn, root.source.turn);
    assert!(matches!(
        parent_after_a.last_tool_result()["status"].as_str(),
        Some("input_available" | "child_settled")
    ));

    // Parent observes worker B is still running and resumes wait until all settle.
    parent_after_a.tool("wait-all-3", json!({"action":"wait", "timeout_ms":5000}));
    worker_b.complete("worker B final");
    f.finished(&worker_b.source).await;
    let parent_after_all = f.next(&parent).await;
    assert_eq!(parent_after_all.source.turn, root.source.turn);
    assert!(matches!(
        parent_after_all.last_tool_result()["status"].as_str(),
        Some("all_settled" | "input_available")
    ));
    assert!(
        parent_after_all
            .request
            .messages()
            .iter()
            .any(|msg| matches!(msg, ModelMessage::User(t) if t.contains("worker B final")))
    );
    parent_after_all.complete("both workers integrated");
    f.finished(&root.source).await;
}
