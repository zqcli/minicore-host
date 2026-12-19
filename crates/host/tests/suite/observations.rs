//! Actual Host/Runtime owners over typed calls, OS pipes and loopback TLS.
use crate::common::*;
use crate::observation_common::*;
use crate::wss_common;
use minicore_host::*;
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_runtime::model::ModelEvent;
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn stdio_rebind_preserves_session_address_and_notifies_new_agent() {
    let (host, _) = fixture();
    let (client, server) = stdio(host).await;
    let session = create(&client).await;
    let before = session.info(options(2000)).await.unwrap();
    let destination = create(&client)
        .await
        .info(options(2000))
        .await
        .unwrap()
        .agent_id;
    let (binding, after) = rebind_and_observe(&client, &session, before, destination.clone()).await;
    // The fixture resolver has no team manager. Preserve the owner's fault.
    let unavailable = session
        .retire_team_scope(binding, op_id(), false, options(2000))
        .await
        .unwrap_err();
    assert!(
        matches!(unavailable, CallError::Business(f) if f.kind() == Some(FaultKind::HostMethodUnavailable))
    );
    let updated = session
        .update(
            binding,
            op_id(),
            after.config_revision,
            SessionUpdateChanges {
                reset_remote: true,
                ..Default::default()
            },
            options(2000),
        )
        .await
        .unwrap();
    assert_eq!(
        updated.result,
        MetadataUpdateResult::Committed {
            config_revision: after.config_revision + 1
        }
    );
    let selected = session
        .tree_select(
            SessionTreeSelectRequest {
                binding,
                reset_remote: true,
                turn_id: None,
                edit_prompt: false,
            },
            options(2000),
        )
        .await
        .unwrap();
    assert_eq!(selected.source.agent_id, destination);
    assert_eq!(selected.data.selected, None);
    assert!(
        !selected.data.remote_reset,
        "a native Session has no remote to reset"
    );
    client.close();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_wss_rebind_observations_and_scope_controls_enforce_operation_rights() {
    use crate::compaction_common as configured;
    let http = configured::HttpFixture::start(vec![]).await;
    let server = wss_common::tls_server(configured::host(&http).await).await;
    let operator = server.client(configured::KEY).await.unwrap();
    let reader = server.client(configured::KEY).await.unwrap();
    assert!(operator.initial_info().can_operate);
    assert!(!reader.initial_info().can_operate);
    let session = configured::create(&operator).await;
    let before = session.info(options(2000)).await.unwrap();
    let destination = configured::create(&operator)
        .await
        .info(options(2000))
        .await
        .unwrap()
        .agent_id;
    let readonly = reader.session(session.session_id());
    let preview = readonly
        .rebind_preview(
            destination.clone(),
            RebindOverrides::default(),
            options(2000),
        )
        .await
        .unwrap();
    assert_eq!(preview.binding_revision, before.binding_revision);
    for denied in [
        readonly
            .rebind(op_id(), preview, options(2000))
            .await
            .unwrap_err(),
        readonly
            .reconcile(
                reader.initial_info().host_incarnation.clone(),
                op_id(),
                op_id(),
                options(2000),
            )
            .await
            .unwrap_err(),
        readonly
            .retire_team_scope(
                BindingExpectation::Current {},
                op_id(),
                false,
                options(2000),
            )
            .await
            .unwrap_err(),
    ] {
        assert_eq!(
            configured::fault(denied).kind(),
            Some(FaultKind::HostAccessReadOnly)
        );
    }
    let (binding, _) = rebind_and_observe(&operator, &session, before, destination).await;
    let receipt = session
        .retire_team_scope(binding, op_id(), false, options(2000))
        .await
        .unwrap();
    assert_eq!(&receipt.session_id, session.session_id());
    assert!(!receipt.result.retired, "no team scope was created");
    reader.close();
    operator.close();
}

async fn rebind_and_observe(
    client: &HostClient,
    session: &SessionClient,
    before: SessionInfo,
    destination: AgentId,
) -> (BindingExpectation, SessionInfo) {
    let mut events = client
        .subscribe(
            request(
                SubscriptionScope::Agent {
                    host_id: client.initial_info().host_id.clone(),
                    agent_id: destination.clone(),
                },
                &[EventCategory::State],
            ),
            options(2000),
        )
        .await
        .unwrap();
    let preview = session
        .rebind_preview(
            destination.clone(),
            RebindOverrides::default(),
            options(2000),
        )
        .await
        .unwrap();
    assert_eq!(preview.source_agent_id, before.agent_id);
    assert_eq!(preview.binding_revision, before.binding_revision);
    let changed = session
        .rebind(op_id(), preview.clone(), options(2000))
        .await
        .unwrap();
    assert_eq!(&changed.session_id, session.session_id());
    assert_eq!(changed.result.agent_id, destination);
    assert!(changed.result.binding_revision > before.binding_revision);
    let after = session.info(options(2000)).await.unwrap();
    assert_eq!(after.id, before.id);
    assert_eq!(after.agent_id, destination);
    assert_eq!(after.binding_revision, changed.result.binding_revision);
    loop {
        if let ObservationEvent::State(StateEvent::Membership(change)) = next(&mut events).await {
            assert_eq!(change.session_id, before.id);
            assert_eq!(change.agent_id, destination);
            assert_eq!(change.binding_revision, after.binding_revision);
            assert_eq!(
                change.change,
                SessionMembershipChangeKind::Entered {
                    from_agent_id: before.agent_id
                }
            );
            break;
        }
    }
    let error = session
        .rebind(op_id(), preview, options(2000))
        .await
        .unwrap_err();
    assert!(
        matches!(error, CallError::Business(f) if f.kind() == Some(FaultKind::SessionBindingConflict))
    );
    let stale = BindingExpectation::Revision {
        binding_revision: before.binding_revision,
    };
    let error = session
        .send(stale, input("stale"), options(2000))
        .await
        .unwrap_err();
    assert!(
        matches!(error, CallError::Business(f) if f.kind() == Some(FaultKind::SessionBindingConflict))
    );
    let error = session
        .reconcile(
            changed.host_incarnation,
            op_id(),
            changed.operation_id,
            options(2000),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, CallError::Business(f) if f.kind() == Some(FaultKind::SessionRebindPreviewStale))
    );
    let binding = BindingExpectation::Revision {
        binding_revision: after.binding_revision,
    };
    (binding, after)
}

enum ServerGuard {
    Local,
    Pipes(tokio::task::JoinHandle<std::io::Result<()>>),
    Wss { _server: wss_common::Server },
}
impl Drop for ServerGuard {
    fn drop(&mut self) {
        if let Self::Pipes(task) = self {
            task.abort();
        }
    }
}
async fn dial(host: Arc<Host>, kind: u8) -> (HostClient, ServerGuard) {
    match kind {
        0 => (HostClient::in_process(host).unwrap(), ServerGuard::Local),
        1 => {
            let (client, task) = stdio_pipes(host).await;
            (client, ServerGuard::Pipes(task))
        }
        _ => {
            let server = wss_common::Server::start(host).await;
            let client = server.client(wss_common::FIRST).await.unwrap();
            (client, ServerGuard::Wss { _server: server })
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typed_pipes_and_tls_share_real_scoped_push_snapshots_and_history() {
    for kind in 0..3 {
        let (host, events, mut started) = setup(2, None);
        let (client, guard) = dial(host.clone(), kind).await;
        let mut all = client
            .subscribe(
                request(
                    SubscriptionScope::Host {
                        host_id: client.initial_info().host_id.clone(),
                    },
                    &[
                        EventCategory::State,
                        EventCategory::Output,
                        EventCategory::Completion,
                    ],
                ),
                options(2000),
            )
            .await
            .unwrap();
        let session = create(&client).await;
        let mut selected = client
            .subscribe(
                request(
                    scope(&session.target()),
                    &[EventCategory::Output, EventCategory::Completion],
                ),
                options(2000),
            )
            .await
            .unwrap();
        assert!(selected.result().initial_states.is_empty());
        session
            .send(
                BindingExpectation::Current {},
                input("真实输入"),
                options(2000),
            )
            .await
            .unwrap();
        started.recv().await.unwrap();
        events[0].send(ModelEvent::text_delta("你a🙂tail")).unwrap();
        finish(&events[0]);
        let source = match model_output(&mut selected).await {
            ObservationEvent::Activity(ActivityEvent::ModelOutput { source, data }) => {
                assert_eq!(data.text, "你a🙂tail");
                source
            }
            _ => unreachable!(),
        };
        let mut model_finished = None;
        let (end, terminal_event) = loop {
            match next(&mut selected).await {
                ObservationEvent::Activity(ActivityEvent::ModelFinished { source, data }) => {
                    model_finished = Some((source, data));
                }
                ObservationEvent::Activity(ActivityEvent::TurnFinished { source, data }) => {
                    break (source, data);
                }
                _ => {}
            }
        };
        let (model_source, model_event) = model_finished.expect("actual model completion event");
        assert_eq!(source, model_source);
        assert_eq!(source.turn, end);
        let snapshot = wait_turn(&session, &end.turn_id, options(2000))
            .await
            .unwrap();
        assert_eq!(snapshot.identity(), end);
        let snapshot_state = snapshot.info().unwrap();
        assert_eq!(snapshot_state.state, TurnState::Finished);
        let baseline = client
            .subscribe(
                request(
                    SubscriptionScope::Turn {
                        session_id: session.session_id().clone(),
                        turn_id: end.turn_id.clone(),
                    },
                    &[EventCategory::State, EventCategory::Output],
                ),
                options(2000),
            )
            .await
            .unwrap();
        let state = baseline
            .result()
            .initial_states
            .iter()
            .find_map(|s| {
                if let StateEvent::Turn { source, data } = s {
                    Some((source, data))
                } else {
                    None
                }
            })
            .unwrap();
        assert!(state.1.runner_revision >= snapshot_state.runner_revision);
        let mut expected = snapshot_state.clone();
        expected.runner_revision = state.1.runner_revision;
        assert_eq!(
            serde_json::to_value(state.1).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
        assert_eq!(state.0, &snapshot.identity());
        let mut buffer = OutputBuffer::new(OutputSource::Model { source }, "text".into());
        assert!(
            buffer.position(
                baseline
                    .result()
                    .output_positions
                    .iter()
                    .find(|position| position.channel == "text")
                    .unwrap()
            )
        );
        while let Some(read) = buffer.next_read(2) {
            let text = session
                .turn_output(end.turn_id.clone(), 0, read, options(2000))
                .await
                .unwrap();
            buffer.model_read(&text).unwrap();
        }
        assert_eq!(buffer.text(), "你a🙂tail");
        let page = session
            .history(
                HistoryReadRequest {
                    direction: minicore_host_protocol::HistoryDirection::Forward,
                    cursor: None,
                    limit: 1,
                },
                options(2000),
            )
            .await
            .unwrap();
        assert!(
            matches!(&page.data.items[0].item, HistoryItemData::User { text, received_at: Some(_), .. } if text == "真实输入")
        );
        assert_eq!(page.data.items[0].position, 0);
        assert_eq!(page.data.items[0].turn_id.as_ref(), Some(&end.turn_id));
        assert_eq!(page.data.upper_bound, 3);
        let page = session
            .history(
                HistoryReadRequest {
                    direction: minicore_host_protocol::HistoryDirection::Forward,
                    cursor: page.data.next_cursor,
                    limit: 1,
                },
                options(2000),
            )
            .await
            .unwrap();
        assert!(matches!(
            page.data.items[0].item,
            HistoryItemData::Assistant { .. }
        ));
        assert_eq!(page.data.items[0].position, model_event.history_position);
        assert_eq!(page.data.items[0].recorded_at, model_event.recorded_at);
        assert_eq!(page.data.items[0].turn_id.as_ref(), Some(&end.turn_id));
        assert_eq!(page.data.items[0].response_index, Some(0));
        assert_eq!(page.data.upper_bound, 3);
        let page = session
            .history(
                HistoryReadRequest {
                    direction: HistoryDirection::Forward,
                    cursor: page.data.next_cursor,
                    limit: 1,
                },
                options(2000),
            )
            .await
            .unwrap();
        let row = &page.data.items[0];
        let HistoryItemData::TurnFinished { terminal, .. } = &row.item else {
            panic!("actual terminal history fact")
        };
        assert_eq!(row.position, 2);
        assert_eq!(row.turn_id.as_ref(), Some(&end.turn_id));
        assert_eq!(terminal.outcome, TurnOutcome::Completed);
        assert_eq!(terminal.requests, 1);
        assert_eq!(terminal.tool_rounds, 0);
        assert_eq!(terminal.model_attempts, [1]);
        assert_eq!(terminal_event.history_position, Some(row.position));
        assert_eq!(terminal_event.recorded_at, Some(row.recorded_at));
        assert_eq!(terminal_event.finished_at, Some(terminal.finished_at));
        assert_eq!(snapshot_state.recorded_at, terminal_event.recorded_at);
        assert_eq!(snapshot_state.finished_at, terminal_event.finished_at);
        assert_eq!(page.data.upper_bound, 3);
        assert!(page.data.next_cursor.is_none());
        let old_id = selected.result().subscription_id.clone();
        drop(selected);
        let _ = client
            .unsubscribe(
                UnsubscribeRequest {
                    subscription_id: old_id,
                },
                options(2000),
            )
            .await
            .unwrap();
        // The existing Host stream includes a Session created after setup.
        let new_session = client
            .create_session(
                SessionCreate {
                    operation_id: OperationId::new().unwrap(),
                    target: AgentRef {
                        host_id: client.initial_info().host_id.clone(),
                        agent_id: session.info(CallOptions::default()).await.unwrap().agent_id,
                    },
                    mode: None,
                    overrides: None,
                    initial_message: None,
                },
                options(2000),
            )
            .await
            .unwrap();
        let newer = client.session(new_session.session_id.unwrap());
        newer
            .send(
                BindingExpectation::Current {},
                input("next turn"),
                options(2000),
            )
            .await
            .unwrap();
        started.recv().await.unwrap();
        events[1].send(ModelEvent::text_delta("second")).unwrap();
        finish(&events[1]);
        let first_global = model_output(&mut all).await;
        assert!(
            matches!(first_global, ObservationEvent::Activity(ActivityEvent::ModelOutput {source, ..}) if source.turn == end)
        );
        let second_global = model_output(&mut all).await;
        assert!(
            matches!(second_global, ObservationEvent::Activity(ActivityEvent::ModelOutput {source, data}) if source.turn.turn_id != end.turn_id && data.text == "second")
        );
        turn_finished(&mut all).await;
        assert!(client.info(options(2000)).await.is_ok());
        client.close();
        drop(guard);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readonly_observers_only_cancel_their_own_stream_and_source_can_be_reclaimed() {
    for kind in 0..3 {
        let (host, events, mut started) = setup(1, None);
        let owner = HostClient::in_process(host.clone()).unwrap();
        let session = create(&owner).await;
        let (reader, _guard) = dial(host.clone(), kind).await;
        assert!(!reader.initial_info().can_operate);
        let observer = reader.session(session.target());
        let mut first = reader
            .subscribe(
                request(scope(&session.target()), &[EventCategory::Completion]),
                options(2000),
            )
            .await
            .unwrap();
        let id = first.result().subscription_id.clone();
        let denied = owner
            .unsubscribe(
                UnsubscribeRequest {
                    subscription_id: id.clone(),
                },
                options(2000),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(denied, CallError::Business(f) if f.kind() == Some(FaultKind::HostAccessInvalid))
        );
        assert!(
            reader
                .unsubscribe(
                    UnsubscribeRequest {
                        subscription_id: id.clone()
                    },
                    options(2000)
                )
                .await
                .unwrap()
                .ended
        );
        assert!(first.recv().await.unwrap().is_none());
        let mut second = reader
            .subscribe(
                request(scope(&session.target()), &[EventCategory::Completion]),
                options(2000),
            )
            .await
            .unwrap();
        assert!(
            !reader
                .unsubscribe(
                    UnsubscribeRequest {
                        subscription_id: id
                    },
                    options(2000)
                )
                .await
                .unwrap()
                .ended
        );
        drop(first);
        session
            .send(
                BindingExpectation::Current {},
                input("survive observer"),
                options(2000),
            )
            .await
            .unwrap();
        started.recv().await.unwrap();
        events[0].send(ModelEvent::text_delta("kept")).unwrap();
        finish(&events[0]);
        let turn = turn_finished(&mut second).await;
        let read = TextReadRequest {
            channel: "text".into(),
            start: 0,
            end: 4,
            max_bytes: 4,
        };
        assert_eq!(
            observer
                .turn_output(turn.turn_id.clone(), 0, read.clone(), options(2000))
                .await
                .unwrap()
                .data
                .text,
            "kept"
        );
        let keep_observing = reader
            .subscribe(
                request(scope(&session.target()), &[EventCategory::Output]),
                options(2000),
            )
            .await
            .unwrap();
        session
            .close(BindingExpectation::Current {}, op_id(), options(2000))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if observer.info(options(2000)).await.is_err() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            observer
                .turn_output(turn.turn_id, 0, read, options(2000))
                .await
                .is_err()
        );
        drop(keep_observing);
        assert!(reader.info(options(2000)).await.is_ok());
        reader.close();
    }
}

#[tokio::test]
async fn established_stream_has_no_thirty_second_deadline() {
    let (host, events, mut started) = setup(1, None);
    let (client, _server) = stdio_pipes(host).await;
    let session = create(&client).await;
    let mut sub = client
        .subscribe(
            request(scope(&session.target()), &[EventCategory::Output]),
            CallOptions::default(),
        )
        .await
        .unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    session
        .send(
            BindingExpectation::Current {},
            input("after thirty seconds"),
            options(2000),
        )
        .await
        .unwrap();
    started.recv().await.unwrap();
    events[0]
        .send(ModelEvent::text_delta("still live"))
        .unwrap();
    assert!(
        matches!(model_output(&mut sub).await, ObservationEvent::Activity(ActivityEvent::ModelOutput { data, .. }) if data.text == "still live")
    );
    finish(&events[0]);
    client.close();
}

async fn control(subscription: &mut ClientSubscription, occupied: bool) -> ControlStateData {
    loop {
        if let ObservationEvent::State(StateEvent::Host { data, .. }) = next(subscription).await
            && data.control.occupied == occupied
        {
            return data.control;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn actual_disconnect_and_key_rotation_publish_control_without_promoting_readers_or_stopping_work()
 {
    let (host, events, mut started) = setup(1, None);
    let server = wss_common::Server::start(host.clone()).await;
    let operator = server.client(wss_common::FIRST).await.unwrap();
    let network_reader = server.client(wss_common::FIRST).await.unwrap();
    let local_reader = HostClient::in_process(host.clone()).unwrap();
    assert!(!network_reader.initial_info().can_operate && !local_reader.initial_info().can_operate);
    let scope = SubscriptionScope::Host {
        host_id: local_reader.initial_info().host_id.clone(),
    };
    let mut local = local_reader
        .subscribe(
            request(
                scope.clone(),
                &[EventCategory::State, EventCategory::Completion],
            ),
            options(2000),
        )
        .await
        .unwrap();
    let mut network = network_reader
        .subscribe(request(scope, &[EventCategory::State]), options(2000))
        .await
        .unwrap();
    let session = create(&operator).await;
    session
        .send(
            BindingExpectation::Current {},
            input("survive rotation"),
            options(2000),
        )
        .await
        .unwrap();
    started.recv().await.unwrap();
    let turn = running(&session).await;
    let old_revision = operator.initial_info().control.revision;
    host.configure_network_access(Some(wss_common::SECOND.into()))
        .unwrap();
    let released = control(&mut local, false).await;
    assert!(released.revision > old_revision);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if network.recv().await.is_err() {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(operator.info(options(2000)).await.is_err());
    assert!(server.client(wss_common::FIRST).await.is_err());
    assert!(!local_reader.initial_info().can_operate);
    let denied = local_reader
        .create_agent(create_request(), options(2000))
        .await
        .unwrap_err();
    assert!(
        matches!(denied, CallError::Business(f) if f.kind() == Some(FaultKind::HostAccessReadOnly))
    );
    let replacement = server.client(wss_common::SECOND).await.unwrap();
    assert!(replacement.initial_info().can_operate);
    let occupied = control(&mut local, true).await;
    assert!(occupied.revision > released.revision);
    events[0]
        .send(ModelEvent::text_delta("accepted owner continues"))
        .unwrap();
    finish(&events[0]);
    let ended = turn_finished(&mut local).await;
    assert_eq!(ended.turn_id, turn);
    let result = local_reader
        .session(session.target())
        .turn_result(turn, options(2000))
        .await
        .unwrap();
    assert_eq!(result.info().unwrap().outcome, Some(TurnOutcome::Completed));
    replacement.close();
    let closed = control(&mut local, false).await;
    assert!(closed.revision > occupied.revision);
    assert!(local_reader.info(options(2000)).await.is_ok());
    let newest = HostClient::in_process(host).unwrap();
    assert!(newest.initial_info().can_operate);
    assert!(control(&mut local, true).await.revision > closed.revision);
    local_reader.close();
    newest.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_wait_option_does_not_locally_end_a_live_rpc_subscription() {
    let (host, events, mut starts) = setup(1, None);
    let (client, server) = stdio_pipes(host).await;
    let session = create(&client).await;
    let mut sub = client
        .subscribe(
            request(scope(&session.target()), &[EventCategory::Output]),
            options(3000),
        )
        .await
        .unwrap();
    let id = sub.result().subscription_id.clone();
    let error = client
        .unsubscribe(
            UnsubscribeRequest {
                subscription_id: id.clone(),
            },
            options(0),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, CallError::Protocol { .. }));
    session
        .send(
            BindingExpectation::Current {},
            input("normal execution after invalid call"),
            options(3000),
        )
        .await
        .unwrap();
    starts.recv().await.unwrap();
    events[0]
        .send(ModelEvent::text_delta("still subscribed"))
        .unwrap();
    let observed = tokio::time::timeout(Duration::from_secs(3), sub.recv())
        .await
        .unwrap()
        .unwrap();
    let host_result = client
        .unsubscribe(
            UnsubscribeRequest {
                subscription_id: id,
            },
            options(3000),
        )
        .await
        .unwrap();
    finish(&events[0]);
    client.close();
    server.await.unwrap().unwrap();
    assert!(
        host_result.ended,
        "the bad option must not have dispatched an unsubscribe"
    );
    assert!(
        observed.is_some(),
        "a rejected local option cannot close a still-live Host subscription"
    );
}
