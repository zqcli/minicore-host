//! Retained query facts across later Turns and persistent unload/reload.
use crate::common::pipes::{PipeServer, ReaderLifetime, request_relay};
use crate::common::*;
use minicore_host::{HostClient, SessionClient, serve_stdio};
use minicore_host_core::{
    ActivityEvent, Host, HostSettings, ObservationEvent, ObservationNotification, StateEvent,
    TurnSnapshot,
};
use minicore_host_protocol::*;
use serde_json::Value;
use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::{io::AsyncWrite, sync::oneshot};

fn subscription(session: &SessionClient, turn: &TurnId) -> SubscribeRequest {
    SubscribeRequest {
        scope: SubscriptionScope::Turn {
            session_id: session.session_id().clone(),
            turn_id: turn.clone(),
        },
        categories: [EventCategory::State, EventCategory::Completion]
            .into_iter()
            .collect(),
    }
}

async fn original_terminal(
    session: &SessionClient,
    client: &HostClient,
    resources: &FixtureResources,
) -> (TurnSnapshot, u64) {
    session
        .send(
            BindingExpectation::Current {},
            input("first actual Runtime Turn"),
            options(5000),
        )
        .await
        .unwrap();
    resources.model.started.acquire().await.unwrap().forget();
    let turn = running(session).await;
    let mut events = client
        .subscribe(subscription(session, &turn), options(5000))
        .await
        .unwrap();
    resources.model.finish.add_permits(1);
    let (finished, previous_revision) = tokio::time::timeout(Duration::from_secs(5), async {
        let mut previous: Option<(TurnState, u64)> = None;
        let mut finished = None;
        loop {
            let ObservationNotification::Event(push) = events.recv().await.unwrap().unwrap() else {
                panic!("original owner was unexpectedly lost")
            };
            match push.event {
                ObservationEvent::State(StateEvent::Turn { source, data }) => {
                    assert_eq!(source.turn_id, turn);
                    if data.state == TurnState::Finished {
                        assert_eq!(previous.as_ref().unwrap().0, TurnState::Finalizing);
                        finished = Some(TurnSnapshot {
                            source,
                            data: *data,
                        });
                    } else {
                        previous = Some((data.state, data.runner_revision));
                    }
                }
                ObservationEvent::Activity(ActivityEvent::TurnFinished { source, data }) => {
                    let finished = finished.unwrap();
                    assert_eq!(source, finished.source);
                    assert_eq!(value(data), value(&finished.data));
                    break (finished, previous.unwrap().1);
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    client
        .unsubscribe(
            UnsubscribeRequest {
                subscription_id: events.result().subscription_id.clone(),
            },
            options(5000),
        )
        .await
        .unwrap();
    drop(events);
    (finished, previous_revision)
}

async fn assert_retained(
    client: &HostClient,
    session: &SessionClient,
    expected: &TurnSnapshot,
    original_config: &SessionConfig,
) {
    let turn = expected.source.turn_id.clone();
    let result = session
        .turn_result(turn.clone(), options(5000))
        .await
        .unwrap();
    assert_eq!(result.identity(), expected.source);
    assert_eq!(value(result.info().unwrap()), value(&expected.data));
    assert_eq!(result.config().unwrap(), original_config);
    let baseline = client
        .subscribe(subscription(session, &turn), options(5000))
        .await
        .unwrap();
    let states: Vec<_> = baseline
        .result()
        .initial_states
        .iter()
        .filter_map(|state| match state {
            StateEvent::Turn { source, data } => Some((source, data)),
            _ => None,
        })
        .collect();
    assert_eq!(states.len(), 1);
    assert_eq!(states[0].0, &expected.source);
    assert_eq!(value(states[0].1), value(&expected.data));
    assert!(value(states[0].1).get("config").is_none());
    client
        .unsubscribe(
            UnsubscribeRequest {
                subscription_id: baseline.result().subscription_id.clone(),
            },
            options(5000),
        )
        .await
        .unwrap();
    drop(baseline);
}

async fn assert_saved(client: &HostClient, session: &SessionClient, expected: &TurnSnapshot) {
    let turn = expected.source.turn_id.clone();
    let result = session
        .turn_result(turn.clone(), options(5000))
        .await
        .unwrap();
    assert_eq!(result.session, expected.source.session);
    assert_eq!(result.turn_id, expected.source.turn_id);
    assert!(result.load_id().is_none());
    assert!(result.info().is_none());
    assert!(result.config().is_none());
    let saved = result.saved_terminal().unwrap();
    assert_eq!(Some(saved.outcome), expected.data.outcome);
    let Err(err) = client
        .subscribe(subscription(session, &turn), options(5000))
        .await
    else {
        panic!("saved-only turn subscription should fail with SessionTurnNotFound");
    };
    assert!(
        matches!(err, CallError::Business(fault) if fault.kind() == Some(FaultKind::SessionTurnNotFound))
    );
    let baseline = client
        .subscribe(
            SubscribeRequest {
                scope: SubscriptionScope::Session {
                    session_id: session.session_id().clone(),
                },
                categories: [EventCategory::State].into_iter().collect(),
            },
            options(5000),
        )
        .await
        .unwrap();
    let has_turn_state =
        baseline.result().initial_states.iter().any(
            |state| matches!(state, StateEvent::Turn { source, .. } if source.turn_id == turn),
        );
    assert!(!has_turn_state);
    client
        .unsubscribe(
            UnsubscribeRequest {
                subscription_id: baseline.result().subscription_id.clone(),
            },
            options(5000),
        )
        .await
        .unwrap();
    drop(baseline);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finished_transition_owns_a_revision_and_all_queries_keep_it_during_later_turn() {
    let (host, resources) = fixture();
    let owner = HostClient::in_process(host.clone()).unwrap();
    let session = create(&owner).await;
    let original = session.info(options(5000)).await.unwrap().config;
    let (reader, server) = crate::common::pipes::stdio(host, options(5000)).await;
    let observed = reader.session(session.target());
    let (finished, previous) = original_terminal(&session, &reader, &resources).await;
    assert!(
        finished.data.runner_revision > previous,
        "Finished must own a newer revision than its Finalizing predecessor: {} <= {previous}",
        finished.data.runner_revision
    );
    assert_retained(&owner, &session, &finished, &original).await;
    assert_retained(&reader, &observed, &finished, &original).await;
    session
        .update(
            BindingExpectation::Current {},
            op_id(),
            0,
            SessionUpdateChanges {
                reset_remote: false,
                title: NullablePatch::Unchanged,
                config: SessionConfigPatch {
                    role: Some(Role {
                        name: "next Turn only".into(),
                        ..Role::default()
                    }),
                    ..Default::default()
                },
            },
            options(5000),
        )
        .await
        .unwrap();
    session
        .send(
            BindingExpectation::Current {},
            input("second Turn"),
            options(5000),
        )
        .await
        .unwrap();
    resources.model.started.acquire().await.unwrap().forget();
    let second = running(&session).await;
    assert_ne!(second, finished.source.turn_id);
    assert_retained(&owner, &session, &finished, &original).await;
    assert_retained(&reader, &observed, &finished, &original).await;
    resources.model.finish.add_permits(1);
    let second_result = wait_turn(&session, &second, options(5000)).await.unwrap();
    assert_eq!(second_result.load_id().cloned(), finished.source.load_id);
    assert_eq!(second_result.config().unwrap().role.name, "next Turn only");
    assert_retained(&reader, &observed, &finished, &original).await;
    server.close(&reader, Some(Duration::from_secs(5))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_unload_reload_preserves_original_terminal_revision_and_load() {
    let directory = tempfile::tempdir().unwrap();
    let (_, resources) = fixture();
    let host = Host::open_persistent(
        directory.path(),
        HostSettings {
            name: "query recovery".into(),
        },
        resources.clone(),
    )
    .await
    .unwrap();
    let owner = HostClient::in_process(host.clone()).unwrap();
    let mut request = create_request();
    request.mode = StorageMode::Persistent;
    let created = owner.create_agent(request, options(5000)).await.unwrap();
    let session = owner.session(created.session_id.unwrap());
    let _original = session.info(options(5000)).await.unwrap().config;
    let (reader, server) = crate::common::pipes::stdio(host, options(5000)).await;
    let observed = reader.session(session.target());
    let (finished, _) = original_terminal(&session, &reader, &resources).await;
    assert_eq!(finished.data.outcome, Some(TurnOutcome::Completed));
    session
        .unload(BindingExpectation::Current {}, op_id(), options(5000))
        .await
        .unwrap();
    let unloaded = session.state(options(5000)).await.unwrap();
    assert_eq!(unloaded.data.residency, Residency::Unloaded);
    assert!(unloaded.data.load_id.is_none());
    session
        .load(BindingExpectation::Current {}, op_id(), options(5000))
        .await
        .unwrap();
    let loaded = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = session.state(options(5000)).await.unwrap();
            if state.data.residency == Residency::Loaded && !state.data.owned_work.preparing {
                break state;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_ne!(loaded.data.load_id, finished.source.load_id);
    assert_saved(&owner, &session, &finished).await;
    assert_saved(&reader, &observed, &finished).await;
    session
        .send(
            BindingExpectation::Current {},
            input("new residency Turn"),
            options(5000),
        )
        .await
        .unwrap();
    resources.model.started.acquire().await.unwrap().forget();
    let next = running(&session).await;
    assert_saved(&reader, &observed, &finished).await;
    resources.model.finish.add_permits(1);
    let next_result = wait_turn(&session, &next, options(5000)).await.unwrap();
    assert_eq!(next_result.load_id().cloned(), loaded.data.load_id);
    assert_saved(&reader, &observed, &finished).await;
    server.close(&reader, Some(Duration::from_secs(5))).await;
}

struct CleanupWriter<W> {
    output: W,
    entered: Option<oneshot::Sender<Vec<u8>>>,
    release: Option<oneshot::Receiver<()>>,
    holding: bool,
}
impl<W: AsyncWrite + Unpin> AsyncWrite for CleanupWriter<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.entered.is_some()
            && serde_json::from_slice::<Value>(bytes)
                .is_ok_and(|reply| reply["result"]["ended"] == false)
        {
            self.holding = true;
            self.entered.take().unwrap().send(bytes.to_vec()).unwrap();
        }
        if self.holding {
            ready!(Pin::new(self.release.as_mut().unwrap()).poll(cx))
                .expect("release the actual cleanup write");
            self.release = None;
            self.holding = false;
        }
        Pin::new(&mut self.output).poll_write(cx, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.output).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.output).poll_shutdown(cx)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_query_cleanup_proves_both_pipe_close_orders() {
    for reader_first in [true, false] {
        let (host, resources) = fixture();
        let owner = HostClient::in_process(host.clone()).unwrap();
        let session = create(&owner).await;
        let original = session.info(options(5000)).await.unwrap().config;
        let (finished, _) = original_terminal(&session, &owner, &resources).await;
        let (to_server, server_input) = crate::os_pipe::pipe().await.unwrap();
        let request_lifetime = crate::os_pipe::duplicate_writer(&to_server).unwrap();
        let (output, from_server) = crate::os_pipe::pipe().await.unwrap();
        let (writer, requests) = request_relay(to_server);
        let (entered, write_started) = oneshot::channel();
        let (release, gate) = oneshot::channel();
        let output = CleanupWriter {
            output,
            entered: Some(entered),
            release: Some(gate),
            holding: false,
        };
        let server = tokio::spawn(serve_stdio(host, server_input, output));
        let (dropped, reader_closed) = oneshot::channel();
        let client = HostClient::stdio(
            ReaderLifetime {
                reader: Some(from_server),
                dropped: Some(dropped),
            },
            writer,
            options(5000),
        )
        .await
        .unwrap();
        let observed = client.session(session.target());
        assert_retained(&client, &observed, &finished, &original).await;
        let bytes = tokio::time::timeout(Duration::from_secs(5), write_started)
            .await
            .unwrap()
            .unwrap();
        let reply: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(reply["id"].is_number());
        assert_eq!(reply["result"]["ended"], false);
        if reader_first {
            client.close();
            tokio::time::timeout(Duration::from_secs(5), reader_closed)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            release.send(()).unwrap();
            let error = tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            crate::os_pipe::assert_reader_closed_error(&error);
            drop(request_lifetime);
            requests.await.unwrap().unwrap();
        } else {
            drop(request_lifetime);
            PipeServer { requests, server }
                .close(&client, Some(Duration::from_secs(5)))
                .await;
            tokio::time::timeout(Duration::from_secs(5), reader_closed)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(
                release.send(()).is_err(),
                "request EOF must retire the held writer"
            );
        }
        assert_retained(&owner, &session, &finished, &original).await;
        session
            .send(
                BindingExpectation::Current {},
                input("work after observer teardown"),
                options(5000),
            )
            .await
            .unwrap();
        resources.model.started.acquire().await.unwrap().forget();
        let next = running(&session).await;
        resources.model.finish.add_permits(1);
        let result = wait_turn(&session, &next, options(5000)).await.unwrap();
        assert_eq!(result.info().unwrap().outcome, Some(TurnOutcome::Completed));
        assert_retained(&owner, &session, &finished, &original).await;
    }
}
