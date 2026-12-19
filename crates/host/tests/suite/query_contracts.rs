//! Independent SPEC contract probes. Real Host/Runtime owners; explicit fixture model.
use crate::common::pipes::{PipeServer, ReaderLifetime, request_relay};
use crate::common::*;
use minicore_host::{HostClient, serve_stdio};
use minicore_host_protocol::*;
use serde_json::{Value, json};
use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::{io::AsyncWrite, sync::oneshot};

fn assert_no_runtime_keys(value: &Value) {
    match value {
        Value::Object(fields) => {
            for (key, value) in fields {
                assert!(
                    !["loop_id", "request_index", "provider_replay"].contains(&key.as_str()),
                    "internal key {key}"
                );
                assert_no_runtime_keys(value);
            }
        }
        Value::Array(values) => values.iter().for_each(assert_no_runtime_keys),
        _ => {}
    }
}
fn assert_receiver(value: &Value, expected: &SessionIdentity, payload: &str) {
    assert_eq!(value["host_id"], json!(expected.host_id));
    assert_eq!(value["host_incarnation"], json!(expected.host_incarnation));
    assert_eq!(value["agent_id"], json!(expected.agent_id));
    assert_eq!(value["session_id"], json!(expected.session_id));
    let payload = value[payload].as_object().expect("query payload");
    for key in [
        "host_id",
        "host_incarnation",
        "agent_id",
        "session_id",
        "turn_id",
        "message_id",
    ] {
        assert!(!payload.contains_key(key), "duplicate outer identity {key}");
    }
    if value.get("load_id").is_some() {
        assert!(
            !payload.contains_key("load_id"),
            "duplicate outer identity load_id"
        );
    }
    assert_no_runtime_keys(value);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn turn_result_carries_original_bound_config_and_current_host_after_update() {
    let (host, resources) = fixture();
    let client = HostClient::in_process(host.clone()).unwrap();
    let session = create(&client).await;
    let original = session.info(options(2000)).await.unwrap().config;
    session
        .send(
            BindingExpectation::Current {},
            input("hold the first turn"),
            options(2000),
        )
        .await
        .unwrap();
    resources.model.started.acquire().await.unwrap().forget();
    let turn = running(&session).await;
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
                        name: "future role".into(),
                        ..Role::default()
                    }),
                    ..Default::default()
                },
            },
            options(2000),
        )
        .await
        .unwrap();
    resources.model.finish.add_permits(1);
    wait_turn(&session, &turn, options(2000)).await.unwrap();
    let completed = value(
        session
            .turn_result(turn.clone(), options(2000))
            .await
            .unwrap(),
    );
    assert_eq!(completed["info"]["config_revision"], json!(0));
    assert_eq!(completed.get("config"), Some(&value(original)));

    let (mut peer, server) = raw(host);
    peer.initialize().await;
    let target = value(session.target());
    let response = peer
        .request(
            json!("turn.result"),
            "turn.result",
            json!({"target": target, "turn_id": turn}),
        )
        .await;
    let result = response.get("result").expect("successful real query");
    for field in [
        "host_id",
        "host_incarnation",
        "agent_id",
        "session_id",
        "turn_id",
        "load_id",
        "info",
        "config",
        "records",
    ] {
        assert!(result.get(field).is_some(), "missing {field}");
    }
    assert_eq!(result["origin"], "retained");
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_identity_and_values_match_over_real_pipes_for_readonly_and_replacement_operator() {
    let (host, resources) = fixture();
    let operator = HostClient::in_process(host.clone()).unwrap();
    let session = create(&operator).await;
    let target = session.target();
    let info = operator.info(options(2000)).await.unwrap();
    let expected = SessionIdentity {
        host_id: info.host_id,
        host_incarnation: info.host_incarnation,
        agent_id: session.info(options(2000)).await.unwrap().agent_id,
        session_id: target.session_id.clone(),
    };
    let (reader, server) = stdio_pipes(host.clone()).await;
    assert!(!reader.initial_info().can_operate);
    let observed = reader.session(target.clone());
    session
        .pause(BindingExpectation::Current {}, op_id(), options(2000))
        .await
        .unwrap();
    let mut message = input("actual retained message");
    message.in_reply_to = Some(MessageId::new().unwrap());
    session
        .send(
            BindingExpectation::Current {},
            message.clone(),
            options(2000),
        )
        .await
        .unwrap();
    let inputs_list = value(observed.inputs(options(2000)).await.unwrap());
    assert_eq!(inputs_list["next_turn"].as_array().unwrap().len(), 1);
    assert_eq!(
        inputs_list["next_turn"][0]["input"]["text"],
        "actual retained message"
    );
    assert!(inputs_list["next_step"].as_array().unwrap().is_empty());
    session
        .resume(BindingExpectation::Current {}, op_id(), options(2000))
        .await
        .unwrap();
    resources.model.started.acquire().await.unwrap().forget();
    let turn = running(&session).await;
    let state = value(observed.state(options(2000)).await.unwrap());
    assert_receiver(&state, &expected, "data");
    let load = state["data"]["load_id"].clone();
    assert!(load.is_string());
    let states = reader
        .subscribe(
            SubscribeRequest {
                scope: SubscriptionScope::Session {
                    session_id: target.session_id.clone(),
                },
                categories: [EventCategory::State].into_iter().collect(),
            },
            options(2000),
        )
        .await
        .unwrap();
    for state in &states.result().initial_states {
        let state = value(state);
        assert!(state["data"].get("config").is_none());
        assert!(state["data"].get("role").is_none());
    }
    reader
        .unsubscribe(
            UnsubscribeRequest {
                subscription_id: states.result().subscription_id.clone(),
            },
            options(2000),
        )
        .await
        .unwrap();
    drop(states);
    operator.close();
    let replacement = HostClient::in_process(host.clone()).unwrap();
    assert!(replacement.initial_info().can_operate);
    let replacement_session = replacement.session(target.clone());
    resources.model.finish.add_permits(1);
    let observed_result = value(wait_turn(&observed, &turn, options(2000)).await.unwrap());
    let result = value(
        replacement_session
            .turn_result(turn.clone(), options(2000))
            .await
            .unwrap(),
    );
    assert_eq!(observed_result, result);
    assert_receiver(&result, &expected, "info");
    assert_eq!(result["turn_id"], json!(turn));
    assert_eq!(result["load_id"], load);
    assert_eq!(result["origin"], "retained");
    assert_eq!(result["info"]["outcome"], "completed");
    assert_eq!(result["records"][1]["record"], "item");
    assert_eq!(result["records"][1]["response_index"], 0);

    let other = replacement
        .create_session(
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: AgentRef {
                    host_id: expected.host_id.clone(),
                    agent_id: expected.agent_id.clone(),
                },
                mode: None,
                overrides: None,
                initial_message: None,
            },
            options(2000),
        )
        .await
        .unwrap();
    let other = reader.session(other.session_id.unwrap());
    assert!(
        matches!(other.turn_result(turn.clone(), options(2000)).await.unwrap_err(), CallError::Business(fault) if fault.kind() == Some(FaultKind::SessionTurnNotFound))
    );
    replacement_session
        .close(BindingExpectation::Current {}, op_id(), options(2000))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Err(CallError::Business(fault)) = observed.state(options(2000)).await {
                assert_eq!(fault.kind(), Some(FaultKind::AgentSessionNotFound));
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        observed.turn_result(turn, options(2000)).await.unwrap_err(),
        CallError::Business(fault) if fault.kind() == Some(FaultKind::AgentSessionNotFound)
    ));
    reader.close();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_result_keeps_complete_and_partial_indexes_within_one_turn() {
    let (host, resources) = fixture();
    let (client, server) = crate::common::pipes::stdio(host.clone(), options(2000)).await;
    let session = create(&client).await;
    let mut outputs = client
        .subscribe(
            SubscribeRequest {
                scope: SubscriptionScope::Session {
                    session_id: session.session_id().clone(),
                },
                categories: [EventCategory::Output].into_iter().collect(),
            },
            options(2000),
        )
        .await
        .unwrap();
    session
        .send(
            BindingExpectation::Current {},
            input("first complete request"),
            options(2000),
        )
        .await
        .unwrap();
    resources.model.started.acquire().await.unwrap().forget();
    let turn = running(&session).await;
    let mut identity = None;
    let mut continuation = input("next request, same Turn");
    continuation.mode = MessageMode::Steer;
    session
        .send(BindingExpectation::Current {}, continuation, options(2000))
        .await
        .unwrap();
    resources.model.finish.add_permits(1);
    resources.model.started.acquire().await.unwrap().forget();
    assert_eq!(running(&session).await, turn);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let minicore_host_core::ObservationNotification::Event(push) =
                outputs.recv().await.unwrap().unwrap()
                && let minicore_host_core::ObservationEvent::Activity(
                    minicore_host_core::ActivityEvent::ModelOutput { source, .. },
                ) = push.event
                && source.response_index == 1
            {
                identity = Some(source.turn);
                break;
            }
        }
    })
    .await
    .unwrap();
    let identity = identity.unwrap();
    session
        .cancel_turn(
            BindingExpectation::Current {},
            op_id(),
            turn.clone(),
            false,
            options(2000),
        )
        .await
        .unwrap();
    let waited = wait_turn(&session, &turn, options(2000)).await.unwrap();
    assert_eq!(waited.identity(), identity);
    assert_eq!(waited.info().unwrap().outcome, Some(TurnOutcome::Cancelled));
    assert_eq!(waited.partials().len(), 1);
    assert_eq!(waited.partials()[0].response_index, 1);
    assert_eq!(
        waited
            .history()
            .into_iter()
            .filter_map(|item| item.response_index)
            .collect::<Vec<_>>(),
        [0]
    );
    let retained_reader = host.connect().unwrap();
    let native = host
        .turn_result_snapshot(&retained_reader.caller(), &session.target(), &turn)
        .await
        .unwrap();
    assert_eq!(value(&native), value(&waited));
    let (mut peer, raw_server) = raw(host);
    peer.initialize().await;
    let response = peer
        .request(
            json!("turn.result"),
            "turn.result",
            json!({"target": session.target(), "turn_id": turn}),
        )
        .await;
    let result = response.get("result").expect("retained real result");
    assert_eq!(result, &value(&waited));
    assert_no_runtime_keys(result);
    client
        .unsubscribe(
            UnsubscribeRequest {
                subscription_id: outputs.result().subscription_id.clone(),
            },
            options(2000),
        )
        .await
        .unwrap();
    drop(peer);
    raw_server.await.unwrap().unwrap();
    server.close(&client, Some(Duration::from_secs(3))).await;
    drop(outputs);
}

struct GatedWriter<W> {
    output: W,
    armed: Arc<AtomicBool>,
    entered: Option<oneshot::Sender<Vec<u8>>>,
    release: Option<oneshot::Receiver<()>>,
}
impl<W: AsyncWrite + Unpin> AsyncWrite for GatedWriter<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.armed.load(Ordering::SeqCst) {
            if let Some(entered) = self.entered.take() {
                entered.send(bytes.to_vec()).unwrap();
            }
            if let Some(release) = &mut self.release {
                ready!(Pin::new(release).poll(cx)).expect("release the actual write");
                self.release = None;
            }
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
async fn sdk_drop_cleanup_reply_proves_both_pipe_close_orders() {
    for reader_first in [true, false] {
        let (host, resources) = fixture();
        let owner = HostClient::in_process(host.clone()).unwrap();
        let session = create(&owner).await;
        session
            .send(
                BindingExpectation::Current {},
                input("real work survives observer cleanup"),
                options(2000),
            )
            .await
            .unwrap();
        resources.model.started.acquire().await.unwrap().forget();
        let turn = running(&session).await;
        let (to_server, input) = crate::os_pipe::pipe().await.unwrap();
        let request_lifetime = crate::os_pipe::duplicate_writer(&to_server).unwrap();
        let (output, from_server) = crate::os_pipe::pipe().await.unwrap();
        let (writer, requests) = request_relay(to_server);
        let armed = Arc::new(AtomicBool::new(false));
        let (entered, write_started) = oneshot::channel();
        let (release, gate) = oneshot::channel();
        let output = GatedWriter {
            output,
            armed: armed.clone(),
            entered: Some(entered),
            release: Some(gate),
        };
        let server = tokio::spawn(serve_stdio(host, input, output));
        let (dropped, reader_closed) = oneshot::channel();
        let client = HostClient::stdio(
            ReaderLifetime {
                reader: Some(from_server),
                dropped: Some(dropped),
            },
            writer,
            options(2000),
        )
        .await
        .unwrap();
        let subscription = client
            .subscribe(
                SubscribeRequest {
                    scope: SubscriptionScope::Turn {
                        session_id: session.session_id().clone(),
                        turn_id: turn.clone(),
                    },
                    categories: [EventCategory::Completion].into_iter().collect(),
                },
                options(2000),
            )
            .await
            .unwrap();
        assert!(
            client
                .unsubscribe(
                    UnsubscribeRequest {
                        subscription_id: subscription.result().subscription_id.clone(),
                    },
                    options(2000),
                )
                .await
                .unwrap()
                .ended
        );
        armed.store(true, Ordering::SeqCst);
        drop(subscription);
        let bytes = tokio::time::timeout(Duration::from_secs(3), write_started)
            .await
            .unwrap()
            .unwrap();
        let reply: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(reply["id"].is_number());
        assert_eq!(reply["result"]["ended"], false);
        if reader_first {
            client.close();
            tokio::time::timeout(Duration::from_secs(3), reader_closed)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            release.send(()).unwrap();
            let error = tokio::time::timeout(Duration::from_secs(3), server)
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
                .close(&client, Some(Duration::from_secs(3)))
                .await;
            tokio::time::timeout(Duration::from_secs(3), reader_closed)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(release.send(()).is_err(), "EOF must retire the held writer");
        }
        resources.model.finish.add_permits(1);
        let result = wait_turn(&session, &turn, options(2000)).await.unwrap();
        assert_eq!(result.info().unwrap().outcome, Some(TurnOutcome::Completed));
        assert!(
            value(result.history())
                .to_string()
                .contains("fixture output")
        );
        assert!(owner.info(options(2000)).await.is_ok());
    }
}
