//! Canonical compaction methods use real owners, HTTP utility work, and real framing on every transport.
use crate::common::{self, RawPeer};
use crate::compaction_common::*;
use crate::wss_common;
use minicore_host::*;
use minicore_host_core::*;
use minicore_host_protocol::*;
use serde_json::{Value, json};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::{Semaphore, mpsc},
    task::JoinHandle,
};

#[tokio::test]
async fn all_transports_compact_real_history_without_turns_and_preserve_paused_queue_order() {
    for transport in 0..3 {
        let gate = Arc::new(Semaphore::new(0));
        let mut replies = seed_replies();
        replies.extend([
            gated(SUMMARY, &gate),
            reply("Independent session result"),
            reply("First resumed result"),
            reply("Second resumed result"),
        ]);
        let mut http = HttpFixture::start(replies).await;
        let peer = Connected::new(host(&http).await, transport).await;
        let session = seed(&peer.client, &mut http).await;
        session
            .pause(BindingExpectation::Current {}, common::op_id(), options())
            .await
            .unwrap();
        let before = history(&session).await;
        let accepted = session
            .compact(BindingExpectation::Current {}, common::op_id(), options())
            .await
            .unwrap();
        assert_eq!(accepted.result.state, CompactionState::Preparing {});
        assert!(!accepted.result.cancellation_requested);
        assert_eq!(accepted.host_id, peer.client.initial_info().host_id);
        assert_eq!(
            accepted.host_incarnation,
            peer.client.initial_info().host_incarnation
        );
        assert_eq!(
            accepted.agent_id,
            session.info(CallOptions::default()).await.unwrap().agent_id
        );
        assert_eq!(accepted.session_id, session.target().session_id);
        let utility = http.request().await;
        assert!(is_utility(&utility));
        assert!(utility.get("tools").is_none());
        assert_eq!(
            fault(
                session
                    .compact(BindingExpectation::Current {}, common::op_id(), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionBusy)
        );
        assert_eq!(
            fault(
                session
                    .unload(BindingExpectation::Current {}, common::op_id(), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionBusy)
        );

        let mut next_step = Vec::new();
        let mut next_turn = Vec::new();
        for (text, mode) in [
            ("follow up first", MessageMode::FollowUp),
            ("steer first", MessageMode::Steer),
            ("follow up second", MessageMode::FollowUp),
            ("steer second", MessageMode::Steer),
        ] {
            let receipt = session
                .send(BindingExpectation::Current {}, input(text, mode), options())
                .await
                .unwrap();
            if mode == MessageMode::Steer {
                next_step.push(receipt.message_id);
            } else {
                next_turn.push(receipt.message_id);
            }
        }
        let other = create(&peer.client).await;
        other
            .send(
                BindingExpectation::Current {},
                input("Independent session", MessageMode::FollowUp),
                options(),
            )
            .await
            .unwrap();
        assert!(!is_utility(&http.request().await));
        settled(&other, 1).await;
        gate.add_permits(1);
        let (state, activity) = finished(&session, &accepted.operation_id).await;
        assert!(matches!(
            activity.state,
            CompactionState::Finished {
                result: CompactionOutcome::Compacted { .. }
            }
        ));
        assert_eq!(state.data.scheduling, Scheduling::Paused);
        assert_eq!(
            state
                .data
                .next_step
                .iter()
                .map(|i| &i.message_id)
                .collect::<Vec<_>>(),
            next_step.iter().collect::<Vec<_>>()
        );
        assert_eq!(
            state
                .data
                .next_turn
                .iter()
                .map(|i| &i.message_id)
                .collect::<Vec<_>>(),
            next_turn.iter().collect::<Vec<_>>()
        );
        assert!(state.data.active_turn_id.is_none());
        let after = history(&session).await;
        let original_items = before["items"].as_array().unwrap();
        let actual_items = after["items"].as_array().unwrap();
        assert_eq!(&actual_items[..original_items.len()], original_items);
        assert_eq!(actual_items.len(), original_items.len() + 1);
        let marker = actual_items.last().unwrap();
        assert_eq!(marker["kind"], "compaction");
        assert_eq!(marker["text"], SUMMARY);
        assert_eq!(marker["position"], original_items.len() as u64);
        assert_eq!(marker["source_position"], marker["position"]);
        serde_json::from_value::<Timestamp>(marker["recorded_at"].clone()).unwrap();
        assert!(marker.get("turn_id").is_none());
        assert!(marker.get("response_index").is_none());
        let CompactionState::Finished {
            result: CompactionOutcome::Compacted { change, .. },
        } = &activity.state
        else {
            panic!("actual completed compaction")
        };
        assert_eq!(marker["source_position"], change.source_position);
        assert_eq!(marker["covered_items"], change.covered_items);
        assert!(change.covered_items > 0);
        assert_eq!(after["upper_bound"], actual_items.len() as u64);
        let already_done = session
            .cancel_compact(
                BindingExpectation::Current {},
                common::op_id(),
                accepted.operation_id.clone(),
                options(),
            )
            .await
            .unwrap();
        assert!(!already_done.result.cancel_claimed);
        assert_eq!(already_done.result.target.state, activity.state);

        session
            .resume(BindingExpectation::Current {}, common::op_id(), options())
            .await
            .unwrap();
        let first = http.request().await;
        let second = http.request().await;
        settled(&session, 4).await;
        let messages = first["messages"].as_array().unwrap();
        assert!(messages.iter().any(|message| {
            message["content"]
                .as_str()
                .is_some_and(|text| text.starts_with("<compaction-summary>"))
        }));
        let text = serde_json::to_string(messages).unwrap();
        assert!(text.find("steer first").unwrap() < text.find("steer second").unwrap());
        assert!(text.find("steer second").unwrap() < text.find("follow up first").unwrap());
        assert!(!text.contains("follow up second"));
        assert!(
            serde_json::to_string(&second["messages"])
                .unwrap()
                .contains("follow up second")
        );
        let state = session.state(options()).await.unwrap();
        assert!(state.data.next_step.is_empty() && state.data.next_turn.is_empty());
        peer.finish().await;
    }
}

#[tokio::test]
async fn all_transports_cancel_exact_original_without_clearing_queues_or_later_work() {
    for transport in 0..3 {
        let first_gate = Arc::new(Semaphore::new(0));
        let second_gate = Arc::new(Semaphore::new(0));
        let turn_gate = Arc::new(Semaphore::new(0));
        let mut replies = seed_replies();
        replies.extend([
            gated(SUMMARY, &first_gate),
            gated(SUMMARY, &second_gate),
            gated("Later turn completed", &turn_gate),
        ]);
        let mut http = HttpFixture::start(replies).await;
        let peer = Connected::new(host(&http).await, transport).await;
        let session = seed(&peer.client, &mut http).await;
        session
            .pause(BindingExpectation::Current {}, common::op_id(), options())
            .await
            .unwrap();
        let raw = history(&session).await;
        let original = session
            .compact(BindingExpectation::Current {}, common::op_id(), options())
            .await
            .unwrap();
        assert!(is_utility(&http.request().await));
        let follow_up = session
            .send(
                BindingExpectation::Current {},
                input("queued follow up", MessageMode::FollowUp),
                options(),
            )
            .await
            .unwrap();
        let steer = session
            .send(
                BindingExpectation::Current {},
                input("queued steer", MessageMode::Steer),
                options(),
            )
            .await
            .unwrap();
        let cancel_op = common::op_id();
        let cancellation = session
            .cancel_compact(
                BindingExpectation::Current {},
                cancel_op.clone(),
                original.operation_id.clone(),
                options(),
            )
            .await
            .unwrap();
        assert_eq!(cancellation.operation_id, cancel_op);
        assert_eq!(cancellation.target_operation_id, original.operation_id);
        assert_ne!(cancellation.operation_id, cancellation.target_operation_id);
        assert!(cancellation.result.cancel_claimed);
        assert!(cancellation.result.target.cancellation_requested);
        assert!(matches!(
            cancellation.result.target.state,
            CompactionState::Summarizing {} | CompactionState::Merging {}
        ));
        let (_finished_first, first_activity) = finished(&session, &original.operation_id).await;
        assert!(matches!(
            first_activity.state,
            CompactionState::Finished {
                result: CompactionOutcome::Cancelled {}
            }
        ));
        first_gate.add_permits(1);
        assert_eq!(history(&session).await, raw);
        assert!(
            !session
                .cancel_compact(
                    BindingExpectation::Current {},
                    common::op_id(),
                    original.operation_id.clone(),
                    options()
                )
                .await
                .unwrap()
                .result
                .cancel_claimed
        );

        let second = session
            .compact(BindingExpectation::Current {}, common::op_id(), options())
            .await
            .unwrap();
        assert!(is_utility(&http.request().await));
        let stale = session
            .cancel_compact(
                BindingExpectation::Current {},
                common::op_id(),
                original.operation_id.clone(),
                options(),
            )
            .await
            .unwrap();
        assert!(!stale.result.cancel_claimed);
        assert!(matches!(
            stale.result.target.state,
            CompactionState::Finished {
                result: CompactionOutcome::Cancelled {}
            }
        ));
        let state = session.state(options()).await.unwrap();
        let activity = state.data.owned_work.compaction.unwrap();
        assert!(
            matches!(activity.source, CompactionSource::Manual { operation_id } if operation_id == second.operation_id)
        );
        assert!(!activity.cancellation_requested);
        assert_eq!(state.data.next_step[0].message_id, steer.message_id);
        assert_eq!(state.data.next_turn[0].message_id, follow_up.message_id);
        let other = create(&peer.client).await;
        assert_eq!(
            fault(
                other
                    .cancel_compact(
                        BindingExpectation::Current {},
                        common::op_id(),
                        original.operation_id.clone(),
                        options()
                    )
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionCompactionNotFound)
        );
        assert_eq!(
            fault(
                session
                    .cancel_compact(
                        BindingExpectation::Current {},
                        common::op_id(),
                        OperationId::new().unwrap(),
                        options()
                    )
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionCompactionNotFound)
        );
        second_gate.add_permits(1);
        let (complete, _) = finished(&session, &second.operation_id).await;
        assert_eq!(complete.data.scheduling, Scheduling::Paused);
        assert_eq!(complete.data.next_step.len(), 1);
        assert_eq!(complete.data.next_turn.len(), 1);

        session
            .resume(BindingExpectation::Current {}, common::op_id(), options())
            .await
            .unwrap();
        assert!(!is_utility(&http.request().await));
        let running = session
            .state(options())
            .await
            .unwrap()
            .data
            .active_turn_id
            .unwrap();
        assert_eq!(
            fault(
                session
                    .compact(BindingExpectation::Current {}, common::op_id(), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionBusy)
        );
        assert!(
            !session
                .cancel_compact(
                    BindingExpectation::Current {},
                    common::op_id(),
                    original.operation_id,
                    options()
                )
                .await
                .unwrap()
                .result
                .cancel_claimed
        );
        assert_eq!(
            session.state(options()).await.unwrap().data.active_turn_id,
            Some(running)
        );
        turn_gate.add_permits(1);
        settled(&session, 3).await;
        peer.finish().await;
    }
}

#[tokio::test]
async fn all_transports_use_current_connection_rights_and_allow_new_operator_to_cancel() {
    for transport in 0..3 {
        let gate = Arc::new(Semaphore::new(0));
        let mut replies = seed_replies();
        replies.push(gated(SUMMARY, &gate));
        let mut http = HttpFixture::start(replies).await;
        let host = host(&http).await;
        let operator = Connected::new(host.clone(), transport).await;
        let session = seed(&operator.client, &mut http).await;
        let receipt = session
            .compact(BindingExpectation::Current {}, common::op_id(), options())
            .await
            .unwrap();
        assert!(is_utility(&http.request().await));
        let reader = Connected::new(host.clone(), transport).await;
        assert!(!reader.client.initial_info().can_operate);
        let readonly = reader.client.session(session.target());
        for close in [false, true] {
            if close {
                operator.client.close();
                tokio::time::timeout(Duration::from_secs(5), async {
                    while reader
                        .client
                        .info(options())
                        .await
                        .unwrap()
                        .control
                        .occupied
                    {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }
            assert_eq!(
                fault(
                    readonly
                        .compact(BindingExpectation::Current {}, common::op_id(), options())
                        .await
                        .unwrap_err()
                )
                .kind(),
                Some(FaultKind::HostAccessReadOnly)
            );
            assert_eq!(
                fault(
                    readonly
                        .cancel_compact(
                            BindingExpectation::Current {},
                            common::op_id(),
                            receipt.operation_id.clone(),
                            options()
                        )
                        .await
                        .unwrap_err()
                )
                .kind(),
                Some(FaultKind::HostAccessReadOnly)
            );
            let snapshot = readonly.state(options()).await.unwrap();
            assert!(
                !snapshot
                    .data
                    .owned_work
                    .compaction
                    .unwrap()
                    .cancellation_requested
            );
        }
        let replacement = Connected::new(host, transport).await;
        assert!(replacement.client.initial_info().can_operate);
        let adopted = replacement.client.session(session.target());
        assert!(
            adopted
                .cancel_compact(
                    BindingExpectation::Current {},
                    common::op_id(),
                    receipt.operation_id.clone(),
                    options()
                )
                .await
                .unwrap()
                .result
                .cancel_claimed
        );
        let (_done, activity) = finished(&readonly, &receipt.operation_id).await;
        assert!(matches!(
            activity.state,
            CompactionState::Finished {
                result: CompactionOutcome::Cancelled {}
            }
        ));
        gate.add_permits(1);
        reader.finish().await;
        replacement.finish().await;
        operator.finish().await;
    }
}

struct DelayedStdio {
    client: HostClient,
    held: mpsc::UnboundedReceiver<Value>,
    release: Arc<Semaphore>,
    tasks: Vec<JoinHandle<io::Result<()>>>,
}
impl DelayedStdio {
    async fn new(host: Arc<Host>, partial: bool) -> Self {
        let (client, front) = tokio::io::duplex(4096);
        let (reader, writer) = tokio::io::split(client);
        let (mut requests, mut responses) = tokio::io::split(front);
        let (back, server) = tokio::io::duplex(4096);
        let (replies, mut outgoing) = tokio::io::split(back);
        let (input, output) = tokio::io::split(server);
        let release = Arc::new(Semaphore::new(0));
        let gate = release.clone();
        let (captured, held) = mpsc::unbounded_channel();
        let tasks = vec![
            tokio::spawn(serve_stdio(host, input, output)),
            tokio::spawn(async move {
                tokio::io::copy(&mut requests, &mut outgoing).await?;
                outgoing.shutdown().await
            }),
            tokio::spawn(async move {
                let mut replies = BufReader::new(replies);
                let mut delayed = false;
                let mut held: Option<Vec<u8>> = None;
                let mut bytes = Vec::new();
                loop {
                    if partial && held.is_some() {
                        gate.acquire().await.unwrap().forget();
                        responses.write_all(&held.take().unwrap()).await?;
                    }
                    tokio::select! {
                        permit = gate.acquire(), if held.is_some() => {
                            permit.unwrap().forget();
                            responses.write_all(&held.take().unwrap()).await?;
                        }
                        count = replies.read_until(b'\n', &mut bytes) => {
                            if count? == 0 { return Ok(()); }
                            let response: Value = serde_json::from_slice(&bytes).unwrap();
                            if !delayed
                                && serde_json::from_value::<CompactReceipt>(response["result"].clone()).is_ok()
                            {
                                delayed = true;
                                if partial {
                                    assert_eq!(bytes.pop(), Some(b'\n'));
                                    responses.write_all(&bytes).await?;
                                    bytes.clear();
                                    bytes.push(b'\n');
                                }
                                held = Some(std::mem::take(&mut bytes));
                                captured.send(response).unwrap();
                            } else {
                                responses.write_all(&bytes).await?;
                                bytes.clear();
                            }
                        }
                    }
                }
            }),
        ];
        Self {
            client: HostClient::stdio(reader, writer, options()).await.unwrap(),
            held,
            release,
            tasks,
        }
    }
    async fn accepted(&mut self) -> CompactReceipt {
        let response = tokio::time::timeout(Duration::from_secs(5), self.held.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(response["id"].is_number());
        assert_ne!(response["id"], response["result"]["operation_id"]);
        serde_json::from_value(response["result"].clone()).unwrap()
    }
}
impl Drop for DelayedStdio {
    fn drop(&mut self) {
        self.client.close();
        for task in &self.tasks {
            task.abort();
        }
    }
}

#[tokio::test]
async fn delayed_and_disconnected_compact_callers_leave_owned_work_intact() {
    // 1. Completion notification can precede delayed acceptance receipt.
    let gate = Arc::new(Semaphore::new(0));
    let mut replies = seed_replies();
    replies.push(gated(SUMMARY, &gate));
    let mut http = HttpFixture::start(replies).await;
    let host = host(&http).await;
    let mut relay = DelayedStdio::new(host.clone(), false).await;
    let session = seed(&relay.client, &mut http).await;
    let mut subscription = relay
        .client
        .subscribe(subscription(&session.target()), options())
        .await
        .unwrap();
    let compact_op = common::op_id();
    let pending = {
        let session = session.clone();
        let compact_op = compact_op.clone();
        tokio::spawn(async move {
            session
                .compact(BindingExpectation::Current {}, compact_op, options())
                .await
        })
    };
    let formed = relay.accepted().await;
    assert!(is_utility(&http.request().await));
    assert_eq!(formed.result.state, CompactionState::Preparing {});
    gate.add_permits(1);
    let completed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(ObservationNotification::Event(push)) = subscription.recv().await.unwrap()
                && let ObservationEvent::State(StateEvent::Session { source, data }) = push.event
                && data.owned_work.compaction.is_none()
            {
                assert_eq!(source.session_id, session.target().session_id);
                break data;
            }
        }
    })
    .await
    .unwrap();
    let activity = session
        .context(options())
        .await
        .unwrap()
        .data
        .compaction
        .unwrap();
    assert!(
        matches!(&activity.source, CompactionSource::Manual { operation_id } if operation_id == &formed.operation_id)
    );
    assert!(matches!(
        activity.state,
        CompactionState::Finished {
            result: CompactionOutcome::Compacted { .. }
        }
    ));
    assert!(completed.controller_revision > formed.result.controller_revision);
    assert!(!pending.is_finished());
    relay.release.add_permits(1);
    assert_eq!(pending.await.unwrap().unwrap(), formed);
    http.no_request();
    drop(subscription);
    drop(relay);

    // 2. Partial response timeout & stdio/WSS disconnects do not cancel or replay compaction.
    let gate = Arc::new(Semaphore::new(0));
    let mut replies = seed_replies();
    replies.push(gated(SUMMARY, &gate));
    let mut http = HttpFixture::start(replies).await;
    let host = self::host(&http).await;
    let mut relay = DelayedStdio::new(host.clone(), true).await;
    let session = seed(&relay.client, &mut http).await;
    let observer = HostClient::in_process(host.clone()).unwrap();
    let watching = observer.session(session.target());
    let pending = {
        let session = session.clone();
        tokio::spawn(async move {
            session
                .compact(
                    BindingExpectation::Current {},
                    common::op_id(),
                    CallOptions {
                        wait_timeout_ms: Some(200),
                    },
                )
                .await
        })
    };
    let formed = relay.accepted().await;
    assert!(is_utility(&http.request().await));
    assert_eq!(
        pending.await.unwrap().unwrap_err(),
        CallError::WaitTimeout {
            wait_timeout_ms: 200
        }
    );
    gate.add_permits(1);
    finished(&watching, &formed.operation_id).await;
    relay.release.add_permits(1);
    assert!(relay.client.info(options()).await.unwrap().control.occupied);
    http.no_request();
    drop(relay);

    // 3. WSS disconnect before reading receipt completes compaction under owner.
    let gate = Arc::new(Semaphore::new(0));
    let mut replies = seed_replies();
    replies.push(gated(SUMMARY, &gate));
    let mut http = HttpFixture::start(replies).await;
    let host = self::host(&http).await;
    let operator = HostClient::in_process(host.clone()).unwrap();
    let session = seed(&operator, &mut http).await;
    let target = session.target();
    operator.close();
    let server = tls_server(host.clone()).await;
    let mut original = server.raw().await;
    assert_eq!(
        original.initialize(KEY).await["result"]["can_operate"],
        true
    );
    let observer = HostClient::in_process(host).unwrap();
    let watching = observer.session(target.clone());
    let op = common::op_id();
    original
        .write(json!({"jsonrpc":"2.0","id":811,"method":"session.compact","params":{"binding":{"mode":"current"},"target":target,"operation_id":op}}))
        .await;
    assert!(is_utility(&http.request().await));
    original.socket.close(None).await.unwrap();
    drop(original);
    gate.add_permits(1);
    let (_done, activity) = finished(&watching, &op).await;
    assert!(matches!(
        activity.state,
        CompactionState::Finished {
            result: CompactionOutcome::Compacted { .. }
        }
    ));
    http.no_request();
}

enum Raw {
    Stdio(RawPeer),
    Wss(Box<wss_common::RawPeer>),
}
impl Raw {
    async fn request(&mut self, id: i64, method: &str, params: Value) -> Value {
        let result = match self {
            Self::Stdio(peer) => peer.request(json!(id), method, params).await,
            Self::Wss(peer) => peer.request(id, method, params).await,
        };
        assert_eq!(result["id"], id);
        result
    }
}

#[tokio::test]
async fn stdio_and_tls_reject_forged_or_incomplete_params_and_keep_rpc_ids_separate() {
    for transport in 1..3 {
        let gate = Arc::new(Semaphore::new(0));
        let mut replies = seed_replies();
        replies.push(gated(SUMMARY, &gate));
        let mut http = HttpFixture::start(replies).await;
        let host = host(&http).await;
        let operator = Connected::new(host.clone(), 0).await;
        let session = seed(&operator.client, &mut http).await;
        let target = session.target();
        session
            .pause(BindingExpectation::Current {}, common::op_id(), options())
            .await
            .unwrap();
        operator.client.close();
        let mut pipe = None;
        let mut tls = None;
        let mut raw = if transport == 1 {
            let (mut peer, task) = common::raw(host);
            assert_eq!(peer.initialize().await["result"]["can_operate"], true);
            pipe = Some(task);
            Raw::Stdio(peer)
        } else {
            let server = tls_server(host).await;
            let mut peer = server.raw().await;
            assert_eq!(peer.initialize(KEY).await["result"]["can_operate"], true);
            tls = Some(server);
            Raw::Wss(Box::new(peer))
        };
        let original_op = common::op_id();
        let cancel_op = common::op_id();
        let start =
            json!({"binding":{"mode":"current"},"target": target, "operation_id": original_op});
        let stop = json!({"binding":{"mode":"current"},"target": target, "operation_id": cancel_op, "target_operation_id": original_op});
        let mut id = 10;
        for (method, valid, required) in [
            (
                "session.compact",
                &start,
                vec!["target", "binding", "operation_id"],
            ),
            (
                "session.compact.cancel",
                &stop,
                vec!["target", "binding", "operation_id", "target_operation_id"],
            ),
        ] {
            let mut invalid = vec![Value::Null, json!({"request": valid}), json!([])];
            for field in required {
                let mut params = valid.clone();
                params.as_object_mut().unwrap().remove(field);
                invalid.push(params);
                let mut params = valid.clone();
                params[field] = Value::Null;
                invalid.push(params);
            }
            for (field, value) in [
                ("wait_timeout_ms", json!(1)),
                ("caller", json!({"can_operate": true})),
                ("access_key", json!(KEY)),
                ("keep_inbox", json!(false)),
                ("operation_id", json!("invalid-operation-id")),
                ("target", json!({"agent_id": AgentId::new().unwrap()})),
                (
                    "target",
                    json!({"agent_id": AgentId::new().unwrap(), "session_id": target.session_id, "host_id": HostId::new().unwrap()}),
                ),
            ] {
                let mut params = valid.clone();
                params[field] = value;
                invalid.push(params);
            }
            if method == "session.compact.cancel" {
                let mut params = valid.clone();
                params["target_operation_id"] = json!("invalid-operation-id");
                invalid.push(params);
            } else {
                let mut params = valid.clone();
                params["target_operation_id"] = json!(original_op);
                invalid.push(params);
            }
            for params in invalid {
                let result = raw.request(id, method, params).await;
                assert_eq!(result["error"]["code"], -32602, "{result}");
                id += 1;
            }
        }
        http.no_request();
        let accepted = raw.request(700, "session.compact", start).await;
        assert_eq!(accepted["result"]["operation_id"], json!(original_op));
        assert_ne!(accepted["id"], accepted["result"]["operation_id"]);
        let receipt: CompactReceipt = serde_json::from_value(accepted["result"].clone()).unwrap();
        assert_eq!(receipt.result.state, CompactionState::Preparing {});
        assert!(is_utility(&http.request().await));
        let cancelled = raw.request(701, "session.compact.cancel", stop).await;
        let receipt: CompactCancelReceipt =
            serde_json::from_value(cancelled["result"].clone()).unwrap();
        assert_eq!(receipt.operation_id, cancel_op);
        assert_eq!(receipt.target_operation_id, original_op);
        assert!(receipt.result.cancel_claimed);
        gate.add_permits(1);
        drop(raw);
        if let Some(pipe) = pipe {
            pipe.await.unwrap().unwrap();
        }
        drop(tls);
    }
}
