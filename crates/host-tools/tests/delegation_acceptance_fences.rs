//! Production Host, Runtime, agent tool, owner ports and sink; gated model only.
#[path = "support/gated_host.rs"]
mod gated_host;
#[path = "../../../tests/support/input_context.rs"]
mod input_context;
use gated_host::{Fixture, ModelCall};
use minicore_host_core::{HostConfig, MessageBinding, PreparedHostConfiguration};
use minicore_host_protocol::*;
use minicore_host_runtime::{
    HistoryItem,
    model::{ModelEvent, ModelMessage},
};
use serde_json::{Value, json};

impl Fixture {
    async fn delegated_calls(&mut self, parent: &SessionRef) -> (ModelCall, ModelCall) {
        let (first, second) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            (
                self.calls.recv().await.unwrap(),
                self.calls.recv().await.unwrap(),
            )
        })
        .await
        .expect("accepted startup and child must both reach their model");
        let (parent_call, child_call) = if first.source.session == *parent {
            (first, second)
        } else {
            (second, first)
        };
        assert_eq!(parent_call.source.session, *parent);
        assert_ne!(child_call.source.session, *parent);
        (parent_call, child_call)
    }

    async fn agent(&self) -> SessionRef {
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
                    default_session: None,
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
        accepted.last_tool_result()["result"]["delivery"],
        "accepted"
    );
    let info = f.host.session_info(&f.connection.caller(), &child).unwrap();
    assert_eq!(info.mode, StorageMode::Memory);
    assert_eq!(info.title.as_deref(), Some("review"));
    assert!(child_call.request.messages().iter().any(|message| {
        matches!(message, ModelMessage::User(text) if input_context::decode(text).1 == "review changes")
    }));
    accepted.complete("work accepted before child completion");
    f.finished(&accepted.source).await;

    child_call.tool("self-overview", json!({"action":"inspect"}));
    let overview = f.next(&child).await;
    let result = overview.last_tool_result();
    assert_eq!(result["agent_id"], json!(child.agent_id));
    assert_eq!(result["session_id"], json!(child.session_id));
    assert!(result["data"].get("config").is_none());
    assert!(result["data"].get("history").is_none());
    overview.tool("self-detail", json!({"action":"inspect","include_config":true,"include_output":true,"history_page":{"limit":2}}));
    let detailed = f.next(&child).await;
    let result = detailed.last_tool_result();
    assert!(result["data"]["config"].is_object());
    assert!(result["data"]["history"]["items"].is_array());
    detailed.complete("review complete");
    let notified = f.next(&root).await;
    notified.complete("review result received");
    f.finished(&notified.source).await;
}

#[tokio::test]
async fn ungranted_member_cannot_start_new_delegations_but_can_send() {
    let mut f = Fixture::new();
    let root = f.agent().await;
    let peer = f.agent().await;
    f.send(&root, "coordinate review");
    f.next(&root).await.tool(
        "launch",
        json!({"action":"create","member":"review","text":"review changes"}),
    );
    let (accepted, mut child) = f.delegated_calls(&root).await;
    let child_ref = child.source.session.clone();
    accepted.tool("change-grant-on-append", json!({"action":"send","target":target(&child_ref),"text":"more work","delegate":true,"allow_delegation":false}));
    let rejected_append = f.next(&root).await;
    assert_eq!(
        rejected_append.last_tool_result()["error"]["message"],
        "delegation grant fields cannot change an existing relationship"
    );
    rejected_append.complete("waiting for review");
    f.finished(&rejected_append.source).await;

    let agent = AgentRef {
        host_id: child.source.host_id.clone(),
        agent_id: child_ref.agent_id.clone(),
    };
    let count = f
        .host
        .sessions(&f.connection.caller(), &agent)
        .unwrap()
        .len();
    for (id, args) in [
        (
            "blocked-create",
            json!({"action":"create","member":"sub","text":"new task"}),
        ),
        (
            "blocked-send",
            json!({"action":"send","target":target(&peer),"text":"new task","delegate":true}),
        ),
    ] {
        child.tool(id, args);
        child = f.next(&child_ref).await;
        assert_eq!(
            child.last_tool_result()["error"]["message"],
            "this delegated Session is not allowed to start new delegated work"
        );
    }
    assert_eq!(
        f.host
            .sessions(&f.connection.caller(), &agent)
            .unwrap()
            .len(),
        count
    );

    // H7: delegated children cannot send outside their delegation scope.
    child.tool(
        "blocked-outside",
        json!({"action":"send","target":target(&peer),"text":"question for outsider"}),
    );
    let child = f.next(&child_ref).await;
    assert!(
        child.last_tool_result()["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("outside their delegation scope")),
        "{}",
        child.last_tool_result()
    );

    // Ordinary messages within the delegation scope (via `kind:parent`) remain allowed.
    child.tool(
        "ordinary-message",
        json!({"action":"send","target":{"kind":"parent"},"text":"question for parent"}),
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
    let mut states = f.host.session_states(&caller, &b).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while states.snapshot().unwrap().data.delegation.is_some() {
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();

    a_call.tool(
        "idle-peer-question",
        json!({"action":"send","target":{"kind":"member","member":"b"},"text":"idle question"}),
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
        f.host.session_info(&caller, &b).unwrap().delegated_by,
        Some(root.clone())
    );

    b_call.tool(
        "peer-reply",
        json!({"action":"send","target":target(&a),"text":"peer answer"}),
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
    let lead = f.agent().await;
    let worker = f.agent().await;
    let reserve = f.agent().await;
    f.send(&root, "hand off coordination");
    f.next(&root).await.tool("enroll-lead", json!({"action":"send","target":target(&lead),"text":"coordinate two workers","delegate":true,"allow_delegation":true}));
    let (root_call, coordinating) = f.delegated_calls(&root).await;
    let original_turn = root_call.source.turn.turn_id.clone();

    coordinating.tool("blocked-subgrant", json!({"action":"send","target":target(&worker),"text":"work","delegate":true,"allow_delegation":true}));
    let coordinating = f.next(&lead).await;
    assert_eq!(
        coordinating.last_tool_result()["error"]["message"],
        "only a root Session can grant delegation"
    );
    coordinating.tool("enroll-worker", json!({"action":"send","target":target(&worker),"text":"work","delegate":true,"allow_delegation":false}));
    let (coordinating, worker_call) = f.delegated_calls(&lead).await;
    assert_eq!(worker_call.source.session, worker);
    coordinating.tool(
        "create-worker",
        json!({"action":"create","member":"worker-2","text":"independent work"}),
    );
    let (coordinating, created_worker) = f.delegated_calls(&lead).await;
    assert_eq!(created_worker.source.session.agent_id, lead.agent_id);
    assert_eq!(
        coordinating.last_tool_result()["result"]["delivery"],
        "accepted"
    );

    coordinating.tool(
        "create-third-worker",
        json!({"action":"create","member":"worker-3","text":"third direct worker"}),
    );
    let (coordinating, third_worker) = f.delegated_calls(&lead).await;
    assert_eq!(
        coordinating.last_tool_result()["result"]["delivery"],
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
    let inspect = json!({"action":"inspect","target":{"kind":"team"}});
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
    root_call.tool("over-capacity-create", json!({"action":"create","resource":"agent","name":"extra","mode":"persistent","text":"another task"}));
    let root_call = f.next(&root).await;
    coordinating.tool(
        "over-capacity-send",
        json!({"action":"send","target":target(&reserve),"text":"another task","delegate":true}),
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
    assert_eq!(f.host.agents(&f.connection.caller()).unwrap().len(), 4);
    coordinating.tool("append-at-capacity", json!({"action":"send","target":target(&worker),"text":"supplemental steer","delegate":true}));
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
        .session_states(&f.connection.caller(), &worker)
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
        json!({"action":"send","target":target(&reserve),"text":"now admitted","delegate":true}),
    );
    let (coordinating, reserve_call) = f.delegated_calls(&lead).await;
    assert_eq!(reserve_call.source.session, reserve);
    assert_eq!(
        coordinating.last_tool_result()["result"]["delivery"],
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
    let child = f.agent().await;
    f.send(&root, "coordinate nested delegation");
    let started = f.next(&root).await;
    started.tool(
        "temporary-parent",
        json!({
            "action":"create", "resource":"session",
            "agent":root.agent_id,
            "member":"intermediate",
            "mode":"memory", "text":"delegate independent work", "allow_delegation":true
        }),
    );
    let (root_call, intermediate_call) = f.delegated_calls(&root).await;
    let intermediate = intermediate_call.source.session.clone();
    let created = root_call.last_tool_result();
    assert_eq!(created["session_id"], json!(intermediate.session_id));
    assert_eq!(created["result"]["delivery"], "accepted");
    intermediate_call.tool(
        "nested-start",
        json!({"action":"send", "target":target(&child), "text":"independent child task", "delegate":true}),
    );
    let (intermediate_call, child_call) = f.delegated_calls(&intermediate).await;
    assert_eq!(child_call.source.session, child);
    let first: MessageId =
        serde_json::from_value(intermediate_call.last_tool_result()["message_id"].clone()).unwrap();
    let origin = ToolCallRef {
        turn_id: intermediate_call.source.turn.turn_id.clone(),
        tool_call_id: ToolCallId("nested-start".into()),
    };
    let mut root_states = f
        .host
        .session_states(&f.connection.caller(), &root)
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
            .session_info(&f.connection.caller(), &intermediate)
            .is_ok()
    );
    // Explicitly close and reclaim the intermediate memory parent to verify nested
    // children still accept scope follow-ups even after parent reclamation.
    f.host
        .close_session(&f.connection.caller(), &intermediate)
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while f
            .host
            .session_info(&f.connection.caller(), &intermediate)
            .is_ok()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let active = f
        .host
        .session_state(&f.connection.caller(), &child)
        .unwrap()
        .data
        .delegation
        .unwrap();
    assert_eq!(active.parent, intermediate);
    assert_eq!(active.origin, origin);
    assert!(active.completion.is_none());

    root_call.tool(
        "supplement-after-retirement",
        json!({"action":"send", "target":target(&child), "text":"root supplemental steer", "mode":"steer"}),
    );
    let root_call = f.next(&root).await;
    let accepted = root_call.last_tool_result();
    assert_eq!(accepted["result"]["delivery"], "accepted");
    let supplemental: MessageId = serde_json::from_value(accepted["message_id"].clone()).unwrap();
    let projected = f
        .host
        .toolcall_get(
            &f.connection.caller(),
            &root,
            &ToolCallRef {
                turn_id: root_call.source.turn.turn_id.clone(),
                tool_call_id: ToolCallId("supplement-after-retirement".into()),
            },
        )
        .unwrap();
    let association = &projected.data.state.delegations[0];
    assert_eq!(association.parent, intermediate);
    assert_eq!(association.origin, origin);
    assert_eq!(association.child, child);
    assert_eq!(association.task_message_id, first);
    assert_eq!(association.accepted_message_ids.len(), 2);
    assert!(association.accepted_message_ids.contains(&supplemental));

    child_call.tool(
        "consume-supplement",
        json!({"action":"inspect", "target":target(&child)}),
    );
    let continued = f.next(&child).await;
    let received = f
        .host
        .message(&f.connection.caller(), &child, &supplemental)
        .unwrap();
    assert_eq!(received.input.text, "root supplemental steer");
    assert!(matches!(
        &received.source,
        MessageSource::Agent {
            source,
            relation: Some(AgentMessageRelation::Parent),
            message_kind: Some(AgentMessageKind::Message),
            ..
        } if source == &root
    ));
    assert!(
        matches!(received.binding, MessageBinding::Bound { turn_id } if turn_id == child_call.source.turn.turn_id)
    );
    root_call.complete("supplement accepted without replacing the original parent");
    f.finished(&root_call.source).await;
    let history = f
        .host
        .history_read(
            &f.connection.caller(),
            &root,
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
    assert_eq!(
        saved.delegations.as_slice(),
        std::slice::from_ref(association)
    );
    continued.complete("actual child result after original parent retirement");
    f.finished(&continued.source).await;
    let mut child_states = f
        .host
        .session_states(&f.connection.caller(), &child)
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
            .session_info(&f.connection.caller(), &intermediate)
            .is_err()
    );
    assert!(
        f.calls.try_recv().is_err(),
        "final notification must not be redirected to the root"
    );
    assert_eq!(
        f.host
            .turn_result(
                &f.connection.caller(),
                &child,
                &continued.source.turn.turn_id
            )
            .unwrap()
            .info
            .outcome,
        Some(TurnOutcome::Completed)
    );
}

fn target(session: &SessionRef) -> Value {
    json!({"kind":"session", "agent_id":session.agent_id, "session_id":session.session_id})
}
#[derive(Clone, Copy)]
enum End {
    Complete,
    RemoveFirst,
    Cancel,
    Fail,
}
async fn shared_range_with_real_tools(end: End) {
    let mut f = Fixture::new();
    let parent = f.agent().await;
    let child = f.agent().await;
    f.send(&parent, "parent task");
    let root = f.next(&parent).await;
    let unrelated = f.send(&child, "older ordinary task");
    let old = f.next(&child).await;
    root.tool("delegate-first", json!({"action":"send", "target":target(&child), "text":"first delegated task", "delegate":true}));
    let after_first = f.next(&parent).await;
    let first_receipt = after_first.last_tool_result();
    assert_eq!(first_receipt["result"]["delivery"], "accepted");
    let first: MessageId = serde_json::from_value(first_receipt["message_id"].clone()).unwrap();
    let original_tool = ToolCallRef {
        turn_id: root.source.turn.turn_id.clone(),
        tool_call_id: ToolCallId("delegate-first".into()),
    };
    let startup = f
        .host
        .toolcall_get(&f.connection.caller(), &parent, &original_tool)
        .unwrap();
    let initial = &startup.data.state.delegations[0];
    assert_eq!(initial.parent, parent);
    assert_eq!(initial.origin, original_tool);
    assert_eq!(
        initial.accepted_message_ids.as_slice(),
        std::slice::from_ref(&first)
    );
    assert!(
        initial.inputs.is_empty(),
        "the busy child's unrelated Turn is not yet delegated"
    );
    assert!(initial.completion.is_none());
    after_first.tool("delegate-steer", json!({"action":"send", "target":target(&child), "text":"supplemental steer", "mode":"steer"}));
    let after_second = f.next(&parent).await;
    let supplemental_receipt = after_second.last_tool_result();
    assert_eq!(supplemental_receipt["result"]["delivery"], "accepted");
    let supplemental: MessageId =
        serde_json::from_value(supplemental_receipt["message_id"].clone()).unwrap();
    let appended = f
        .host
        .toolcall_get(
            &f.connection.caller(),
            &parent,
            &ToolCallRef {
                turn_id: root.source.turn.turn_id.clone(),
                tool_call_id: ToolCallId("delegate-steer".into()),
            },
        )
        .unwrap();
    assert_eq!(appended.data.state.delegations[0].origin, original_tool);
    assert_eq!(appended.data.state.delegations[0].task_message_id, first);
    after_second.complete("launches accepted");
    f.finished(&root.source).await;

    if matches!(end, End::RemoveFirst) {
        f.host
            .remove_input(&f.connection.caller(), &child, &first)
            .unwrap();
    }

    // Default and explicit steer messages share the next step of the busy Turn.
    old.tool(
        "inspect-shared-child",
        json!({"action":"inspect", "target":target(&child)}),
    );
    let continuation = f.next(&child).await;
    assert_eq!(continuation.source.turn, old.source.turn);
    assert_eq!(
        continuation.last_tool_result()["session_id"],
        json!(child.session_id)
    );
    assert!(
        matches!(f.host.message(&f.connection.caller(), &child, &supplemental).unwrap().binding,
        MessageBinding::Bound { turn_id } if turn_id == old.source.turn.turn_id)
    );
    if matches!(end, End::RemoveFirst) {
        assert!(matches!(
            f.host
                .message(&f.connection.caller(), &child, &first)
                .unwrap()
                .binding,
            MessageBinding::Removed
        ));
    } else {
        assert!(
            matches!(f.host.message(&f.connection.caller(), &child, &first).unwrap().binding,
            MessageBinding::Bound { turn_id } if turn_id == old.source.turn.turn_id)
        );
    }
    let expected_all: Vec<MessageId> = if matches!(end, End::RemoveFirst) {
        vec![unrelated.clone(), supplemental.clone()]
    } else {
        vec![unrelated.clone(), first.clone(), supplemental.clone()]
    };
    let expected_delegated: Vec<MessageId> = if matches!(end, End::RemoveFirst) {
        vec![supplemental.clone()]
    } else {
        vec![first.clone(), supplemental.clone()]
    };
    let child_state = f
        .host
        .session_state(&f.connection.caller(), &child)
        .unwrap();
    let binding = child_state.data.delegation.unwrap();
    assert_eq!(binding.inputs.len(), 1);
    assert_eq!(binding.inputs[0].turn, old.source.turn);
    assert_eq!(binding.inputs[0].message_ids, expected_all);
    assert_eq!(binding.inputs[0].delegated_message_ids, expected_delegated);
    assert!(binding.completion.is_none());
    match end {
        End::RemoveFirst | End::Complete => continuation.complete("actual supplemental answer"),
        End::Cancel | End::Fail => {
            continuation
                .events
                .send(ModelEvent::text_delta(
                    "actual unfinished supplemental text",
                ))
                .unwrap();
            if matches!(end, End::Cancel) {
                f.host
                    .cancel_session(&f.connection.caller(), &child, true)
                    .unwrap();
            }
            // EOF without Finish is a real Runtime model failure, not a
            // manufactured owner result. Cancellation uses the actual handle.
            drop(continuation);
            f.finished(&old.source).await;
            let result = f
                .host
                .turn_result(&f.connection.caller(), &child, &old.source.turn.turn_id)
                .unwrap();
            assert_eq!(
                result.info.outcome,
                Some(if matches!(end, End::Cancel) {
                    TurnOutcome::Cancelled
                } else {
                    TurnOutcome::Failed
                })
            );
        }
    }
    let notified = f.next(&parent).await;
    assert_ne!(notified.source.turn, root.source.turn);
    let notice = notified
        .request
        .messages()
        .iter()
        .filter_map(|message| {
            if let ModelMessage::User(text) = message {
                let (context, original) = input_context::decode(text);
                if original.starts_with("<delegation-result ") {
                    assert!(matches!(
                        &context.source,
                        MessageSource::Agent {
                            source,
                            relation: Some(AgentMessageRelation::Child),
                            message_kind: Some(AgentMessageKind::Result),
                            ..
                        } if source == &child
                    ));
                    assert_eq!(context.in_reply_to.as_ref(), Some(&first));
                    Some(original.to_owned())
                } else {
                    None
                }
            } else {
                None
            }
        })
        .next()
        .expect("one actual final notification");
    assert!(
        notice.contains(&format!("session=\"{}\"", child.session_id)),
        "missing session header: {notice}"
    );
    let completed = f
        .host
        .toolcall_get(&f.connection.caller(), &parent, &original_tool)
        .unwrap();
    let settled = &completed.data.state.delegations[0];
    assert_eq!(settled.origin, original_tool);
    assert_eq!(settled.inputs.len(), 1);
    assert_eq!(settled.inputs[0].turn, old.source.turn);
    assert_eq!(settled.inputs[0].message_ids, expected_all);
    assert_eq!(settled.inputs[0].delegated_message_ids, expected_delegated);
    assert_eq!(settled.completion.as_ref().unwrap().turns.len(), 1);
    assert_eq!(
        settled.completion.as_ref().unwrap().turns[0].turn.turn_id,
        old.source.turn.turn_id
    );
    assert!(completed.data.state.runner_revision > startup.data.state.runner_revision);
    assert_eq!(
        completed.data.state.state,
        minicore_host_core::ToolCallState::Finished
    );
    match end {
        End::Complete | End::RemoveFirst => {
            assert!(
                notice.starts_with(&format!(
                    "<delegation-result outcome=\"completed\" session=\"{}\">",
                    child.session_id
                )),
                "unexpected header: {notice}"
            );
            assert!(
                notice.ends_with("\nactual supplemental answer\n</delegation-result>"),
                "expected raw answer body: {notice}"
            );
        }
        End::Cancel => assert!(
            notice.starts_with(&format!(
                "<delegation-result outcome=\"cancelled\" session=\"{}\">",
                child.session_id
            )),
            "unexpected cancelled header: {notice}"
        ),
        End::Fail => assert!(
            notice.starts_with(&format!(
                "<delegation-result outcome=\"failed\" session=\"{}\">",
                child.session_id
            )),
            "unexpected failed header: {notice}"
        ),
    }
    if matches!(end, End::RemoveFirst) {
        assert_eq!(
            settled.completion.as_ref().unwrap().discarded_inputs,
            vec![first.clone()]
        );
        assert!(
            notice.contains(&format!("discarded_inputs: {}", first.as_str())),
            "missing discarded_inputs line: {notice}"
        );
    } else {
        assert!(
            settled
                .completion
                .as_ref()
                .unwrap()
                .discarded_inputs
                .is_empty()
        );
        assert!(!notice.contains("discarded_inputs:"));
    }
    let child_result = f
        .host
        .turn_result(&f.connection.caller(), &child, &old.source.turn.turn_id)
        .unwrap();
    assert!(child_result.history.iter().any(|item| matches!(item, HistoryItem::ToolResult(result) if result.call_id.as_str() == "inspect-shared-child")));
    let original = f
        .host
        .turn_result(&f.connection.caller(), &parent, &root.source.turn.turn_id)
        .unwrap();
    let saved_launch = original
        .history
        .iter()
        .find_map(|item| match item {
            HistoryItem::ToolResult(result) if result.call_id.as_str() == "delegate-first" => {
                Some(serde_json::from_str::<Value>(result.output.content().as_str()).unwrap())
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(saved_launch, first_receipt);
    notified.complete("received one real notification");
    f.finished(&notified.source).await;
    let rows = f
        .host
        .history_read(
            &f.connection.caller(),
            &parent,
            &HistoryReadRequest {
                cursor: None,
                limit: 100,
                direction: HistoryDirection::Forward,
            },
        )
        .await
        .unwrap()
        .data
        .items;
    let saved_start = rows.iter().find(|row| matches!(&row.item,
        minicore_host_core::HistoryItemData::ToolResult { tool_call_id, .. } if tool_call_id == &original_tool.tool_call_id)).unwrap();
    assert_eq!(saved_start.delegations[0].origin, original_tool);
    assert!(
        saved_start.delegations[0].completion.is_none(),
        "startup history stays an acceptance fact"
    );
    let saved_notice = rows
        .iter()
        .find(|row| {
            matches!(&row.item,
        minicore_host_core::HistoryItemData::User { in_reply_to: Some(id), .. } if id == &first)
        })
        .unwrap();
    assert_eq!(saved_notice.delegations, completed.data.state.delegations);
    assert!(f.calls.try_recv().is_err());
    assert_eq!(
        f.host.turns(&f.connection.caller(), &parent).unwrap().len(),
        2
    );
    // Reused ordinary memory children remain available until explicitly closed.
    assert!(f.host.session_info(&f.connection.caller(), &child).is_ok());
    f.host
        .close_session(&f.connection.caller(), &child)
        .unwrap();
    assert!(f.host.session_info(&f.connection.caller(), &child).is_err());
}
#[tokio::test]
async fn real_agent_tool_notifies_both_shared_turns_in_actual_order() {
    shared_range_with_real_tools(End::Complete).await;
}
#[tokio::test]
async fn real_agent_tool_accepts_supplemental_result_after_first_input_removed() {
    shared_range_with_real_tools(End::RemoveFirst).await;
}
#[tokio::test]
async fn real_agent_tool_retains_failed_shared_turn_until_preserved_inbox_settles() {
    shared_range_with_real_tools(End::Fail).await;
}
#[tokio::test]
async fn real_agent_tool_retains_cancelled_shared_turn_until_preserved_inbox_settles() {
    shared_range_with_real_tools(End::Cancel).await;
}

#[tokio::test]
async fn reused_child_has_new_anchor_and_cannot_extend_old_delegation() {
    let mut f = Fixture::new();
    let parent = f.agent().await;
    let child = f.agent().await;
    let mut originals = Vec::new();
    for number in 0..2 {
        f.send(&parent, &format!("parent task {number}"));
        let root = f.next(&parent).await;
        f.send(&child, &format!("unrelated child task {number}"));
        let unrelated = f.next(&child).await;
        let mut enrollment = json!({"action":"send", "target":target(&child), "text":format!("delegated task {number}"), "mode":"follow_up", "delegate":true});
        if number == 0 {
            enrollment["allow_delegation"] = json!(true);
        }
        root.tool("start", enrollment);
        let accepted = f.next(&parent).await;
        assert_eq!(accepted.last_tool_result()["result"]["queue"], "next-turn");
        let origin = ToolCallRef {
            turn_id: root.source.turn.turn_id.clone(),
            tool_call_id: ToolCallId("start".into()),
        };
        let initial = f
            .host
            .toolcall_get(&f.connection.caller(), &parent, &origin)
            .unwrap()
            .data
            .state
            .delegations[0]
            .clone();
        assert!(initial.inputs.is_empty());
        accepted.complete("accepted while child runs");
        f.finished(&root.source).await;
        unrelated.complete("unrelated finished");
        let mut delegated = f.next(&child).await;
        assert_ne!(delegated.source.turn, unrelated.source.turn);
        if number == 1 {
            delegated.tool(
                "no-prior-grant",
                json!({"action":"create","member":"subtask","text":"unexpected subtask"}),
            );
            delegated = f.next(&child).await;
            assert_eq!(
                delegated.last_tool_result()["error"]["message"],
                "this delegated Session is not allowed to start new delegated work"
            );
        }
        delegated.complete("actual delegated result");
        let notified = f.next(&parent).await;
        notified.complete("notification consumed");
        f.finished(&notified.source).await;
        let mut states = f
            .host
            .session_states(&f.connection.caller(), &child)
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while states.snapshot().unwrap().data.delegation.is_some() {
                states.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        let terminal = f
            .host
            .toolcall_get(&f.connection.caller(), &parent, &origin)
            .unwrap()
            .data
            .state
            .delegations[0]
            .clone();
        assert_eq!(terminal.inputs.len(), 1);
        assert_eq!(terminal.inputs[0].turn, delegated.source.turn);
        assert_eq!(
            terminal.completion.as_ref().unwrap().turns[0].outcome,
            TurnOutcome::Completed
        );
        originals.push((origin, terminal));
    }
    assert_ne!(
        originals[0].1.task_message_id,
        originals[1].1.task_message_id
    );
    assert_ne!(originals[0].0.turn_id, originals[1].0.turn_id);
    assert_eq!(
        originals[0].0.tool_call_id, originals[1].0.tool_call_id,
        "ToolCallId alone is not a card identity"
    );
    let first = f
        .host
        .toolcall_get(&f.connection.caller(), &parent, &originals[0].0)
        .unwrap();
    assert_eq!(first.data.state.delegations[0], originals[0].1);
    assert!(
        !first.data.state.delegations[0]
            .accepted_message_ids
            .contains(&originals[1].1.task_message_id)
    );
}

#[tokio::test]
async fn rejected_agent_send_is_failed_tool_without_failing_parent_turn() {
    let mut f = Fixture::new();
    let parent = f.agent().await;
    f.send(&parent, "attempt missing child");
    let root = f.next(&parent).await;
    let missing = SessionRef {
        agent_id: parent.agent_id.clone(),
        session_id: SessionId::new().unwrap(),
    };
    root.tool("rejected-send", json!({"action":"send", "target":target(&missing), "text":"cannot be accepted", "delegate":true}));
    let continued = f.next(&parent).await;
    let failed = f
        .host
        .toolcall_get(
            &f.connection.caller(),
            &parent,
            &ToolCallRef {
                turn_id: root.source.turn.turn_id.clone(),
                tool_call_id: ToolCallId("rejected-send".into()),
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
            .turn_result(&f.connection.caller(), &parent, &root.source.turn.turn_id)
            .unwrap()
            .info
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
    let child = f.agent().await;
    f.send(&parent, "coordinate child");
    let root = f.next(&parent).await;
    root.tool(
        "delegate-child",
        json!({"action":"send", "target":target(&child), "text":"do work", "delegate":true}),
    );
    let (parent_waiting, child_turn) = next_pair(&mut f, &parent, &child).await;
    // Parent calls agent(wait) while child is running.
    parent_waiting.tool("wait-child", json!({"action":"wait", "timeout_ms":5000}));

    // Child sends without specifying `mode`: must deliver via `steer` (`next_step`),
    // wake `agent(wait)` immediately, and never sit stranded in `parent.next_turn`.
    child_turn.tool(
        "report-default",
        json!({"action":"send", "target":target(&parent), "text":"mid-turn coordination note"}),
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

    // An explicit follow-up to the direct parent (`kind:parent`) stays out of this Turn.
    child_after_first.tool(
        "report-follow-up",
        json!({"action":"send", "target":{"kind":"parent"}, "mode":"follow_up", "text":"next-turn note"}),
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
        .session_states(&f.connection.caller(), &parent)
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
            .session_state(&f.connection.caller(), &parent)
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
                default_session: None,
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
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let child = SessionRef {
        agent_id: child_rc.agent_id.unwrap(),
        session_id: child_rc.session_id.unwrap(),
    };

    // Verify AgentSummary.role and SessionSummary.role expose effective role names.
    let agents = f.host.agents(&caller).unwrap();
    let child_agent_summary = agents
        .iter()
        .find(|agent| agent.id == child.agent_id)
        .unwrap();
    assert_eq!(child_agent_summary.role, "Backend");
    assert_eq!(child_agent_summary.sessions[0].role, "Backend");

    // Delegate initial work from parent to child, holding child inside its first model call.
    f.send(&parent, "delegate work");
    let root = f.next(&parent).await;
    root.tool(
        "delegate-child",
        json!({"action":"send", "target":target(&child), "text":"initial task", "delegate":true}),
    );
    let (parent_after_delegate, child_call) = f.delegated_calls(&parent).await;

    // Queue 2 agent steers, 1 agent follow-up, and 1 user steer + 1 user follow-up while child is busy.
    parent_after_delegate.tool(
        "send-steer-1",
        json!({"action":"send", "target":target(&child), "mode":"steer", "text":"agent steer 1"}),
    );
    let parent_turn = f.next(&parent).await;
    parent_turn.tool(
        "send-steer-2",
        json!({"action":"send", "target":target(&child), "mode":"steer", "text":"agent steer 2"}),
    );
    let parent_turn = f.next(&parent).await;
    let steer2_id: MessageId =
        serde_json::from_value(parent_turn.last_tool_result()["message_id"].clone()).unwrap();
    parent_turn.tool(
        "send-steer-3",
        json!({"action":"send", "target":target(&child), "mode":"steer", "text":"agent steer 3"}),
    );
    let parent_turn = f.next(&parent).await;
    parent_turn.tool(
        "send-followup",
        json!({"action":"send", "target":target(&child), "mode":"follow_up", "text":"agent follow-up 1"}),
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
    let list = f.host.input_list(&caller, &child).unwrap();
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
            &child,
            InputRemoveRequest {
                operation_id: OperationId::new().unwrap(),
                message_id: steer2_id,
                expected_controller_revision: Some(list.controller_revision),
            },
        )
        .unwrap();
    assert_eq!(removed.result.channel, Some(InputChannel::Agent));
    assert_eq!(removed.result.queue, InputQueue::NextStep);

    let snap = f.host.session_state(&caller, &child).unwrap().data;
    assert_eq!(snap.next_step.len(), 1);
    assert_eq!(snap.next_turn.len(), 1);
    assert_eq!(snap.agent_next_step.len(), 2);
    assert_eq!(snap.agent_next_turn.len(), 1);

    parent_turn.tool(
        "inspect-inboxes",
        json!({"action":"inspect","target":{"kind":"team"}}),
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
}

#[tokio::test]
async fn team_inspect_uses_live_session_roles_for_root_child_and_parent() {
    let mut f = Fixture::new();
    let root = f.agent().await;
    let caller = f.connection.caller();
    f.host
        .session_update(
            &caller,
            &root,
            SessionUpdateRequest {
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
    f.send(&root, "coordinate the review");
    let inspect = json!({"action":"inspect","target":{"kind":"team"}});
    f.next(&root).await.tool("standalone-team", inspect.clone());
    let standalone = f.next(&root).await;
    let team = standalone.last_tool_result();
    assert_eq!(team["self"]["role"], "Coordinator");
    assert_eq!(team["members"][0]["role"], "Coordinator");
    assert!(team["parent"].is_null());
    standalone.tool(
        "reviewer",
        json!({
            "action":"create", "member":"review", "text":"review changes",
            "settings":{"role":Role { name:"Reviewer".into(), ..Role::default() }},
        }),
    );
    let (parent, child) = f.delegated_calls(&root).await;
    let child_ref = child.source.session.clone();
    assert_eq!(
        root.agent_id, child_ref.agent_id,
        "same Agent, different Session roles"
    );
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
            &child_ref,
            SessionUpdateRequest {
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: f
                    .host
                    .session_info(&caller, &child_ref)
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
        json!({"action":"send", "target":{"kind":"parent"}, "text":"need decision on schema"}),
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
        json!({"action":"send", "target":{"kind":"member", "member":"worker-a"}, "text":"use schema v2"}),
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
