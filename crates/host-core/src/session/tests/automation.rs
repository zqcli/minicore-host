use super::*;
use crate::storage::testing::JournalTestExt as _;

const REVISION: BindingExpectation = BindingExpectation::Revision {
    binding_revision: 0,
};

fn fixture(origin: SessionOrigin) -> Fixture {
    setup_with_origin(
        Arc::new(Resources {
            model: model(Vec::new()),
            tools: ToolSet::default(),
        }),
        |inner| inner,
        origin,
    )
}

fn message(text: impl Into<String>) -> MessageInput {
    MessageInput {
        message_id: MessageId::new().unwrap(),
        text: text.into(),
        mode: MessageMode::FollowUp,
        in_reply_to: None,
    }
}

struct ListFixture {
    host: Arc<crate::Host>,
    agent: AgentRef,
    human: crate::ConnectionHandle,
    automation: crate::ConnectionHandle,
    ids: [SessionId; 2],
    _dir: tempfile::TempDir,
}

async fn oversized_list() -> ListFixture {
    let dir = tempfile::tempdir().unwrap();
    let host = crate::Host::open_persistent(
        dir.path(),
        crate::HostSettings {
            name: "list budget".into(),
        },
        Arc::new(crate::UnusedResources("discovery must not execute a model")),
    )
    .await
    .unwrap();
    let human = host.connect().unwrap();
    let caller = human.caller();
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "list fixture".into(),
                mode: StorageMode::Persistent,
                config: AgentConfig::default(),
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let agent = AgentRef {
        host_id: created.host_id,
        agent_id: created.agent_id.unwrap(),
    };
    let second = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: agent.clone(),
                mode: None,
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let mut ids = [created.session_id.unwrap(), second.session_id.unwrap()];
    ids.sort();
    for id in &ids {
        // Escaped quotes cost two JSON bytes each: either summary fits, both exceed 768 KiB.
        host.session_update(
            &caller,
            SessionUpdateRequest {
                target: id.into(),
                binding: REVISION,
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: 0,
                changes: SessionUpdateChanges {
                    title: NullablePatch::Set("\"".repeat(200 * 1024)),
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();
    }
    let automation = host
        .lookup_session(&ids[0])
        .unwrap()
        .access
        .connect_automation(
            Arc::new(AutomationPolicy {
                id: "fixture".parse().unwrap(),
                agents: BTreeSet::from([agent.agent_id.clone()]),
                allow_steer: false,
                allow_delegate: false,
                allow_root_delegate: false,
                allow_message_events: false,
                allow_output_events: false,
            }),
            0,
            crate::extensions::ExtensionInstanceId(1),
        )
        .unwrap();
    ListFixture {
        host,
        agent,
        human,
        automation,
        ids,
        _dir: dir,
    }
}

#[tokio::test]
async fn automation_unpaginated_discovery_never_returns_a_partial_list() {
    let f = oversized_list().await;
    let caller = f.automation.caller();
    let fault = f.host.sessions(&caller, &f.agent).unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::HostObservationInvalid));
    let fault = f.host.agent_details(&caller, &f.agent).unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::HostObservationInvalid));
}

#[tokio::test]
async fn automation_explicit_page_limit_allows_byte_bounded_continuation() {
    let f = oversized_list().await;
    let caller = f.automation.caller();
    let mut request = crate::SessionListRequest {
        limit: Some(2),
        ..Default::default()
    };
    let first = f.host.list_sessions(&caller, &f.agent, &request).unwrap();
    assert_eq!(first.items.len(), 1);
    assert_eq!(first.items[0].id, f.ids[0]);
    assert_eq!(first.next_cursor.as_ref(), Some(&f.ids[0]));
    request.cursor = first.next_cursor;
    let last = f.host.list_sessions(&caller, &f.agent, &request).unwrap();
    assert_eq!(last.items.len(), 1);
    assert_eq!(last.items[0].id, f.ids[1]);
    assert!(last.next_cursor.is_none());
}

#[tokio::test]
async fn human_unpaginated_discovery_ignores_automation_byte_budget() {
    let f = oversized_list().await;
    let sessions = f.host.sessions(&f.human.caller(), &f.agent).unwrap();
    assert!(serde_json::to_vec(&sessions).unwrap().len() > 768 * 1024);
    assert!(sessions.iter().map(|s| &s.id).eq(f.ids.iter()));
}

#[tokio::test]
async fn agent_origin_preserves_visibility_guards_and_hides_creator() {
    let fixture = fixture(SessionOrigin::Agent {});
    let session = &fixture.session;
    let creator = SessionRef {
        agent_id: AgentId::new().unwrap(),
        session_id: SessionId::new().unwrap(),
    };
    session.set_creation_facts_owned(Some(creator.session_id.clone()), None);
    let connection = automation_connection(&fixture);
    let caller = connection.caller();
    let human = session.info(&fixture.connection.caller()).unwrap();
    assert!(human.origin.is_agent());
    assert_eq!(
        human.created_by_session_id.as_ref(),
        Some(&creator.session_id)
    );
    let info = session.info(&caller).unwrap();
    assert!(info.origin.is_agent() && info.created_by_session_id.is_none());
    session.snapshot(&caller).unwrap();
    for method in [AutomationMethod::AgentGet, AutomationMethod::SessionList] {
        let summary = session.summary_for(&caller, method).unwrap().unwrap();
        assert!(summary.origin.is_agent() && summary.created_by_session_id.is_none());
    }
    {
        let mut s = session.lock();
        s.binding.binding_revision = 1;
        assert!(!SessionController::is_automation_visible_locked(&s));
        s.binding.binding_revision = 0;
        s.info.forked_from = Some(SessionForkOrigin {
            session: creator.clone(),
            anchor: None,
        });
        assert!(!SessionController::is_automation_visible_locked(&s));
        s.info.forked_from = None;
        s.transcript.inherited_len = 1;
        assert!(!SessionController::is_automation_visible_locked(&s));
        s.transcript.inherited_len = 0;
        s.pending_reconcile_op = Some(OperationId::new().unwrap());
        assert!(!SessionController::is_automation_visible_locked(&s));
        s.pending_reconcile_op = None;
        s.lifecycle.reclaimed = true;
        assert!(!SessionController::is_automation_visible_locked(&s));
        s.lifecycle.reclaimed = false;
        assert!(SessionController::is_automation_visible_locked(&s));
    }
    let other = fixture
        .access
        .connect_automation(
            Arc::new(AutomationPolicy {
                id: "other".parse().unwrap(),
                agents: [creator.agent_id].into(),
                allow_steer: false,
                allow_delegate: false,
                allow_root_delegate: false,
                allow_message_events: true,
                allow_output_events: true,
            }),
            1,
            crate::extensions::ExtensionInstanceId(2),
        )
        .unwrap();
    let caller = other.caller();
    for method in [AutomationMethod::AgentGet, AutomationMethod::SessionList] {
        assert!(session.summary_for(&caller, method).unwrap().is_none());
    }
    let denied = Some(FaultKind::HostAccessForbidden);
    assert_eq!(session.info(&caller).unwrap_err().kind(), denied);
    assert_eq!(session.snapshot(&caller).unwrap_err().kind(), denied);
    assert_eq!(session.context(&caller).await.unwrap_err().kind(), denied);
    assert_eq!(
        session
            .send_with_source(&caller, message("hidden"), caller.source(), REVISION, None)
            .unwrap_err()
            .kind(),
        denied
    );
    assert_eq!(
        session
            .history_read(
                &caller,
                &HistoryReadRequest {
                    anchor_turn_id: None,
                    direction: HistoryDirection::Forward,
                    cursor: None,
                    limit: 1
                }
            )
            .await
            .unwrap_err()
            .kind(),
        denied
    );
    assert_eq!(
        session
            .turn_result_snapshot(&caller, &TurnId::new().unwrap())
            .await
            .unwrap_err()
            .kind(),
        denied
    );
    assert!(
        session
            .input_list(&fixture.connection.caller())
            .unwrap()
            .next_turn
            .is_empty()
    );
}

#[tokio::test]
async fn initial_task_acceptance_is_published_once_at_session_publication() {
    use crate::observation::{
        ActivityEvent, ObservationEvent, ObservationNotification, StateEvent,
    };

    let f = fixture(SessionOrigin::Agent {});
    let session = &f.session;
    let mut sub = f
        .access
        .observation
        .register(
            &f.connection.caller(),
            &f.access,
            SubscribeRequest {
                push_kinds: None,
                scope: SubscriptionScope::Host {
                    host_id: session.host_id.clone(),
                },
                categories: [EventCategory::State, EventCategory::Message].into(),
            },
        )
        .unwrap();
    let parent = SessionRef {
        agent_id: session.agent_id(),
        session_id: SessionId::new().unwrap(),
    };
    let task = message("initial task");
    let id = task.message_id.clone();
    session.set_initial_delivery_pending(true);
    let (accepted, _, record) = session
        .enqueue_delegation_owned(
            REVISION,
            task,
            MessageSource::agent(parent.clone()),
            crate::QueuedDelegation {
                context: crate::DelegationContext {
                    task_message_id: id.clone(),
                    caller: Some(parent),
                    operation_id: None,
                    automation_id: None,
                    origin: None,
                    label: None,
                    ancestor_tasks: vec![],
                    depth: 1,
                    allow_delegation: false,
                },
                turn_override: None,
            },
            true,
            None,
        )
        .unwrap();
    assert_eq!(accepted.message_id, id);
    assert!(sub.recv().now_or_never().is_none());
    session.publish_created(crate::SessionCreateReason::Created);
    record.emit();
    let Some(ObservationNotification::Event(push)) = sub.recv().now_or_never().unwrap().unwrap()
    else {
        panic!("missing first acceptance")
    };
    assert!(matches!(push.event,
        ObservationEvent::Activity(ActivityEvent::MessageAccepted { source, message_id, data })
        if source.session_id == session.id && message_id == id
            && data.controller_revision == accepted.result.controller_revision));
    assert!(matches!(sub.recv().now_or_never().unwrap().unwrap(),
        Some(ObservationNotification::Event(push)) if matches!(push.event, ObservationEvent::State(StateEvent::Session { .. }))));
    assert!(sub.recv().now_or_never().is_none());
}

#[tokio::test]
async fn pending_reconcile_invalidates_host_and_agent_subscriptions() {
    let f = fixture(SessionOrigin::Agent {});
    install_metadata_owner(&f);
    let connection = automation_connection(&f);
    let session = &f.session;
    let mut streams = [
        SubscriptionScope::Host {
            host_id: session.host_id.clone(),
        },
        SubscriptionScope::Agent {
            host_id: session.host_id.clone(),
            agent_id: session.agent_id(),
        },
    ]
    .map(|scope| {
        f.access
            .observation
            .register(
                &connection.caller(),
                &f.access,
                SubscribeRequest {
                    push_kinds: None,
                    scope,
                    categories: [EventCategory::State].into(),
                },
            )
            .unwrap()
    });
    session.try_acquire_rebind_barrier(1, REVISION).unwrap();
    session.promote_rebind_barrier(1).unwrap();
    session.mark_reconcile_required(
        1,
        OperationId::new().unwrap(),
        Fault::new(
            FaultKind::SessionHistoryWriteFailed,
            "uncertain publication",
        ),
    );
    for sub in &mut streams {
        assert_eq!(
            sub.try_pop_terminated().unwrap().fault.kind(),
            Some(FaultKind::HostObservationResyncRequired)
        );
        assert!(sub.recv().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn automation_limits_follow_the_actual_inbox_and_preserve_order() {
    let fixture = fixture(SessionOrigin::User {});
    let session = &fixture.session;
    let human = fixture.connection.caller();
    session.pause(&human).unwrap();
    let connection = automation_connection(&fixture);
    let caller = connection.caller();
    let enqueue = |msg| session.send_with_source(&caller, msg, caller.source(), REVISION, None);
    let first = message("x");
    assert_eq!(
        session.send(&caller, first.clone()).unwrap_err().kind(),
        Some(FaultKind::HostAccessForbidden)
    );
    let mut steer = first.clone();
    steer.mode = MessageMode::Steer;
    assert_eq!(
        enqueue(steer).unwrap_err().kind(),
        Some(FaultKind::HostAccessForbidden)
    );
    session.set_initial_delivery_pending(true);
    assert_eq!(
        enqueue(first.clone()).unwrap_err().kind(),
        Some(FaultKind::SessionBusy)
    );
    session.set_initial_delivery_pending(false);
    enqueue(first.clone()).unwrap();
    assert_eq!(
        enqueue(first.clone()).unwrap_err().kind(),
        Some(FaultKind::SessionInputInvalid)
    );
    assert_eq!(
        enqueue(message("x".repeat(256 * 1024))).unwrap_err().kind(),
        Some(FaultKind::SessionBusy)
    );
    for _ in 1..32 {
        enqueue(message("x")).unwrap();
    }
    assert_eq!(
        enqueue(message("full")).unwrap_err().kind(),
        Some(FaultKind::SessionBusy)
    );
    assert!(session.info(&caller).unwrap().first_user_preview.is_none());
    session
        .remove_control(
            &human,
            InputRemoveRequest {
                target: (&session.id).into(),
                binding: REVISION,
                operation_id: OperationId::new().unwrap(),
                message_id: first.message_id,
                expected_controller_revision: None,
            },
        )
        .unwrap();
    enqueue(message("replacement")).unwrap();
    let queue = session.input_list(&human).unwrap().next_turn;
    assert!(queue.iter().all(|record| record.source == caller.source()));
    assert!(queue.iter().map(|r| r.order).eq(1..=32));
}

#[tokio::test]
async fn automation_turn_result_rejects_aggregate_encoded_size_without_truncating() {
    use minicore_host_runtime::{UserHistory, UserMessageKind};

    let fixture = fixture(SessionOrigin::User {});
    let id = TurnId::new().unwrap();
    let loop_id = LoopId::new().unwrap();
    let mut entries = Vec::new();
    for kind in [UserMessageKind::Prompt, UserMessageKind::Steering] {
        entries.push(HistoryEntry::Input {
            turn_id: id.clone(),
            message_id: MessageId::new().unwrap(),
            mode: if kind == UserMessageKind::Prompt {
                MessageMode::FollowUp
            } else {
                MessageMode::Steer
            },
            received_at: Timestamp::now(),
            source: MessageSource::User {},
            in_reply_to: None,
            user: UserHistory {
                loop_id,
                kind,
                input: UserInput::text(format!("input{}", "\n".repeat(270 * 1024))).unwrap(),
            },
        });
    }
    entries.push(HistoryEntry::TurnFinished {
        turn_id: id.clone(),
        finished_at: Timestamp::now(),
        requests: 0,
        tool_rounds: 0,
        model_attempts: Vec::new(),
        outcome: TurnOutcome::Cancelled,
        reason: None,
        remote_delivery: None,
    });
    fixture
        .store
        .open_journal()
        .unwrap()
        .append_entries(entries)
        .unwrap();
    let connection = automation_connection(&fixture);
    let fault = fixture
        .session
        .turn_result_snapshot(&connection.caller(), &id)
        .await
        .unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::HostObservationInvalid));
    let full = fixture
        .session
        .turn_result_snapshot(&fixture.connection.caller(), &id)
        .await
        .unwrap();
    assert_eq!(full.records().len(), 2);
    assert!(serde_json::to_vec(&full).unwrap().len() > 1024 * 1024);
}

#[tokio::test]
async fn automation_close_rejects_pending_initial_delivery() {
    let fixture = fixture(SessionOrigin::User {});
    let session = &fixture.session;
    let connection = automation_connection(&fixture);
    let caller = connection.caller();
    session.set_initial_delivery_pending(true);
    let fault = session
        .begin_close_owned(
            OperationId::new().unwrap(),
            REVISION,
            caller.automation_policy().map(AsRef::as_ref),
        )
        .err()
        .unwrap();
    assert_eq!(fault.kind(), Some(FaultKind::SessionBusy));
    assert_eq!(
        session.snapshot(&caller).unwrap().data.lifecycle,
        SessionLifecycle::Open
    );
    session.set_initial_delivery_pending(false);
}
