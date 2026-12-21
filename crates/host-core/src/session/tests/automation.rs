use super::*;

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
async fn agent_origin_is_hidden_even_before_delegation() {
    let fixture = fixture(SessionOrigin::Agent {});
    let session = &fixture.session;
    let connection = automation_connection(&fixture);
    let caller = connection.caller();
    let human = session.info(&fixture.connection.caller()).unwrap();
    assert!(human.origin.is_agent() && human.delegated_by.is_none());
    for method in [AutomationMethod::AgentGet, AutomationMethod::SessionList] {
        assert!(session.summary_for(&caller, method).unwrap().is_none());
    }
    let denied = Some(FaultKind::HostAccessForbidden);
    assert_eq!(session.info(&caller).unwrap_err().kind(), denied);
    assert_eq!(session.snapshot(&caller).unwrap_err().kind(), denied);
    assert_eq!(session.context(&caller).await.unwrap_err().kind(), denied);
    assert_eq!(
        session
            .send_with_source(
                &caller,
                message("hidden"),
                caller.source(),
                REVISION,
                None,
                None
            )
            .unwrap_err()
            .kind(),
        denied
    );
    assert_eq!(
        session
            .history_read(
                &caller,
                &HistoryReadRequest {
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
async fn automation_limits_follow_the_actual_inbox_and_preserve_order() {
    let fixture = fixture(SessionOrigin::User {});
    let session = &fixture.session;
    let human = fixture.connection.caller();
    session.pause(&human).unwrap();
    let connection = automation_connection(&fixture);
    let caller = connection.caller();
    let enqueue =
        |msg| session.send_with_source(&caller, msg, caller.source(), REVISION, None, None);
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
async fn automation_close_rejects_an_idle_root_with_attached_team() {
    let fixture = fixture(SessionOrigin::User {});
    let session = &fixture.session;
    let connection = automation_connection(&fixture);
    let caller = connection.caller();
    session.bind_root_scope_owned(Arc::new(|| {})).unwrap();
    let fault = session
        .begin_close_owned(
            OperationId::new().unwrap(),
            REVISION,
            caller.automation_policy().map(AsRef::as_ref),
        )
        .err()
        .unwrap();
    assert_eq!(fault.kind(), Some(FaultKind::HostAccessForbidden));
    assert_eq!(
        session.snapshot(&caller).unwrap().data.lifecycle,
        SessionLifecycle::Open
    );
    session.ensure_root_scope_open_local().unwrap();
}
