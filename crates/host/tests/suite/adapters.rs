use crate::common::*;
use minicore_host::*;
use minicore_host_core::*;
use minicore_host_protocol::*;
use serde_json::json;
use std::{collections::BTreeSet, sync::atomic::Ordering, time::Duration};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typed_service_runtime_and_stdio_query_parity() {
    let (host, resources) = fixture();
    let handle = host.connect().unwrap();
    let receipt = host
        .create_agent_async(&handle.caller(), create_request())
        .await
        .unwrap();
    let target = SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    };
    let service = HostService::new(host.clone());
    let accepted = MessageService::send(
        &service,
        handle.caller(),
        SendMessage::new(input("run through the actual Runtime"), target.clone()),
    )
    .await
    .unwrap();
    assert_eq!(accepted.receiver(), target);
    resources.model.started.acquire().await.unwrap().forget();
    let local = HostClient::in_process(host.clone()).unwrap();
    let (remote, server) = stdio(host.clone()).await;
    let typed_session = local.session(target.clone());
    let rpc_session = remote.session(target);
    let turn = running(&typed_session).await;
    resources.model.finish.add_permits(1);
    let result = wait_turn(&typed_session, &turn, options(2_000))
        .await
        .unwrap();
    assert_eq!(
        result.data.info.as_ref().unwrap().outcome,
        Some(TurnOutcome::Completed)
    );
    assert!(!result.data.history.is_empty());
    assert_eq!(
        value(local.info(options(2_000)).await.unwrap()),
        value(remote.info(options(2_000)).await.unwrap())
    );
    assert_eq!(
        value(typed_session.state(options(2_000)).await.unwrap()),
        value(rpc_session.state(options(2_000)).await.unwrap())
    );
    assert_eq!(
        value(result),
        value(rpc_session.turn_result(turn, options(2_000)).await.unwrap())
    );
    assert_eq!(
        value(
            typed_session
                .history(
                    HistoryReadRequest {
                        direction: minicore_host_protocol::HistoryDirection::Forward,
                        cursor: None,
                        limit: 100
                    },
                    options(2_000)
                )
                .await
                .unwrap()
        ),
        value(
            rpc_session
                .history(
                    HistoryReadRequest {
                        direction: minicore_host_protocol::HistoryDirection::Forward,
                        cursor: None,
                        limit: 100
                    },
                    options(2_000)
                )
                .await
                .unwrap()
        )
    );
    let denied = rpc_session
        .send(input("observer"), options(2_000))
        .await
        .unwrap_err();
    assert!(
        matches!(denied, CallError::Business(f) if f.kind() == Some(FaultKind::HostAccessReadOnly))
    );
    remote.close();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn actual_os_pipes_multiplex_cancel_and_queries() {
    let (host, resources) = fixture();
    let (client, server) = stdio_pipes(host.clone()).await;
    let session = create(&client).await;
    session
        .send(input("gated Runtime"), options(2_000))
        .await
        .unwrap();
    resources.model.started.acquire().await.unwrap().forget();
    let turn = running(&session).await;
    assert_eq!(
        client.info(options(500)).await.unwrap().lifecycle,
        HostLifecycle::Running
    );
    let paused = session.pause(op_id(), options(500)).await.unwrap();
    assert_eq!(paused.result.scheduling, Scheduling::Paused);
    let cancellation = session
        .cancel_turn(op_id(), turn.clone(), true, options(500))
        .await
        .unwrap();
    assert!(cancellation.result.cancel_claimed);
    assert!(matches!(
        cancellation.result.turn_state,
        TurnState::Cancelling | TurnState::Finalizing | TurnState::Finished
    ));
    assert_eq!(
        wait_turn(&session, &turn, options(5_000))
            .await
            .unwrap()
            .data
            .info
            .as_ref()
            .unwrap()
            .outcome,
        Some(TurnOutcome::Cancelled)
    );
    assert_eq!(resources.model.calls.load(Ordering::SeqCst), 1);
    client.close();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accepted_creation_outlives_timeout_abandonment_and_disconnect() {
    for rpc in [false, true] {
        // Agent admission awaits validation first, so an arbitrary short client
        // deadline does not establish that its creation was ever accepted.
        // Exercise Agent abandonment only after its default-Session gate proves
        // acceptance. Session creation accepts before its first await and can
        // also deterministically exercise the SDK's real short wait timeout.
        accepted_creation_wait(rpc, false, true).await;
        for abandon in [false, true] {
            accepted_creation_wait(rpc, true, abandon).await;
        }
    }
}

async fn accepted_creation_wait(rpc: bool, session_creation: bool, abandon: bool) {
    let (host, resources) = fixture();
    let (client, server) = if rpc {
        let (c, s) = stdio(host.clone()).await;
        (c, Some(s))
    } else {
        (HostClient::in_process(host.clone()).unwrap(), None)
    };
    let existing = if session_creation {
        Some(create(&client).await.target().clone())
    } else {
        None
    };
    let gate = ValidationGate::new();
    let validation =
        resources.validate_calls.load(Ordering::SeqCst) + if session_creation { 1 } else { 2 };
    *resources.gate.lock().unwrap() = Some((validation, gate.clone()));
    let operation = OperationId::new().unwrap();
    let calling = {
        let client = client.clone();
        let operation_id = operation.clone();
        let existing = existing.clone();
        tokio::spawn(async move {
            let wait = options(if abandon { 5_000 } else { 30 });
            if let Some(existing) = existing {
                client
                    .create_session(
                        SessionCreate {
                            operation_id,
                            target: AgentRef {
                                host_id: client.initial_info().host_id.clone(),
                                agent_id: existing.agent_id,
                            },
                            mode: None,
                            overrides: None,
                            initial_message: Some(input("accepted creation input")),
                        },
                        wait,
                    )
                    .await
                    .map(|_| ())
            } else {
                let mut request = create_request();
                request.operation_id = operation_id;
                request.initial_message = Some(input("accepted creation input"));
                client.create_agent(request, wait).await.map(|_| ())
            }
        })
    };
    tokio::time::timeout(Duration::from_secs(3), gate.entered.acquire())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "creation acceptance gate: rpc={rpc}, session={session_creation}, abandon={abandon}, validations={}, caller_finished={}",
                resources.validate_calls.load(Ordering::SeqCst),
                calling.is_finished()
            )
        })
        .unwrap()
        .forget();
    // Slow accepted creation cannot obstruct unrelated connection traffic.
    assert_eq!(
        client.info(options(500)).await.unwrap().lifecycle,
        HostLifecycle::Running
    );
    if abandon {
        calling.abort();
        assert!(
            tokio::time::timeout(Duration::from_secs(3), calling)
                .await
                .expect("abandoned creation waiter did not stop")
                .unwrap_err()
                .is_cancelled()
        );
    } else {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), calling)
                .await
                .expect("accepted creation wait deadline did not finish")
                .unwrap()
                .unwrap_err(),
            CallError::WaitTimeout {
                wait_timeout_ms: 30
            }
        );
    }
    client.close();
    if let Some(server) = server {
        tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .expect("stdio close waited for accepted creation")
            .unwrap()
            .unwrap();
    }
    let replacement = HostClient::in_process(host.clone()).unwrap();
    assert!(replacement.initial_info().can_operate);
    gate.release();
    let expected_sessions = if session_creation { 2 } else { 1 };
    let target = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let agents = replacement.agents(options(500)).await.unwrap();
            if let Some(agent) = agents.first() {
                let agent_ref = AgentRef {
                    host_id: replacement.initial_info().host_id.clone(),
                    agent_id: agent.id.clone(),
                };
                let sessions = replacement.sessions(agent_ref, options(500)).await.unwrap();
                if sessions.len() == expected_sessions {
                    let created = sessions
                        .iter()
                        .find(|s| existing.as_ref().is_none_or(|old| s.id != old.session_id))
                        .unwrap();
                    break SessionRef {
                        agent_id: agent.id.clone(),
                        session_id: created.id.clone(),
                    };
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("accepted creation did not finish after releasing validation");
    let session = replacement.session(target.clone());
    tokio::time::timeout(Duration::from_secs(3), resources.model.started.acquire())
        .await
        .expect("accepted creation input did not start its model")
        .unwrap()
        .forget();
    let turn = running(&session).await;
    resources.model.finish.add_permits(1);
    assert_eq!(
        wait_turn(&session, &turn, options(2_000))
            .await
            .unwrap()
            .data
            .info
            .as_ref()
            .unwrap()
            .outcome,
        Some(TurnOutcome::Completed)
    );
    assert_eq!(replacement.agents(options(500)).await.unwrap().len(), 1);
    assert_eq!(resources.model.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_initialization_and_json_claims_never_acquire_authority() {
    let (host, _) = fixture();
    let (mut first, first_server) = raw(host.clone());
    assert_eq!(
        first.request(json!(1), "host.info", json!({})).await["error"]["code"],
        -32002
    );
    assert_eq!(
        first
            .request(
                json!(2),
                "initialize",
                json!({"can_operate":true,"internal":true})
            )
            .await["error"]["code"],
        -32602
    );
    first
        .write(json!({"jsonrpc":"2.0","method":"initialize","params":{}}))
        .await;
    assert_eq!(
        first.request(json!(3), "host.info", json!({})).await["error"]["code"],
        -32002
    );
    let direct = host.connect().unwrap();
    assert!(direct.initial_info().can_operate);
    drop(direct);
    assert_eq!(first.initialize().await["result"]["can_operate"], true);
    let response = first
        .request(json!(4), "agent.create", value(create_request()))
        .await;
    let created: AgentCreateReceipt = serde_json::from_value(response["result"].clone()).unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    let (observer, observer_server) = stdio(host.clone()).await;
    assert!(!observer.initial_info().can_operate);
    let request = SendMessage::new(input("forbidden claim"), target.clone());
    let mut claimed = value(request);
    claimed["internal"] = json!(true);
    assert_eq!(
        first.request(json!(5), "message.send", claimed).await["error"]["code"],
        -32602
    );
    assert!(
        matches!(observer.session(target.clone()).send(input("read only"), options(500)).await, Err(CallError::Business(f)) if f.kind() == Some(FaultKind::HostAccessReadOnly))
    );
    drop(first);
    first_server.await.unwrap().unwrap();
    assert!(
        matches!(observer.session(target.clone()).pause(op_id(), options(500)).await, Err(CallError::Business(f)) if f.kind() == Some(FaultKind::HostAccessReadOnly))
    );
    let (replacement, replacement_server) = stdio(host).await;
    assert!(replacement.initial_info().can_operate);
    // Cleanup of an already-ended connection cannot release this replacement.
    assert!(observer.info(options(500)).await.unwrap().control.occupied);
    assert!(
        replacement
            .session(target)
            .pause(op_id(), options(500))
            .await
            .is_ok()
    );
    observer.close();
    replacement.close();
    observer_server.await.unwrap().unwrap();
    replacement_server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rpc_protocol_errors_and_notifications_do_not_dispatch_messages() {
    let (host, _) = fixture();
    let (mut peer, server) = raw(host);
    peer.bytes(b"{").await;
    assert_eq!(peer.read().await["error"]["code"], -32700);
    for invalid in [
        json!([]),
        json!({"jsonrpc":"1.0","id":9,"method":"initialize","params":{}}),
        json!({"jsonrpc":"2.0","id":null,"method":"initialize","params":{}}),
    ] {
        peer.write(invalid).await;
        assert_eq!(peer.read().await["error"]["code"], -32600);
    }
    assert_eq!(peer.initialize().await["result"]["can_operate"], true);
    assert_eq!(
        peer.request(json!(1), "unknown.method", json!({})).await["error"]["code"],
        -32601
    );
    // Routed methods validate their actual required parameters.
    assert_eq!(
        peer.request(json!(2), "agent.start", json!({})).await["error"]["code"],
        -32602
    );
    assert_eq!(
        PUBLIC_METHODS
            .iter()
            .map(|method| method.as_str())
            .collect::<BTreeSet<_>>(),
        SUPPORTED_METHODS.iter().copied().collect::<BTreeSet<_>>(),
        "every canonical method must have an actual transport route",
    );
    assert_eq!(
        peer.request(json!(3), "message.send", json!({})).await["error"]["code"],
        -32602
    );
    let response = peer
        .request(json!(4), "agent.create", value(create_request()))
        .await;
    let created: AgentCreateReceipt = serde_json::from_value(response["result"].clone()).unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    peer.request(
        json!(5),
        "session.pause",
        json!({"target":target,"operation_id":OperationId::new().unwrap()}),
    )
    .await;
    let message = input("notification must not be accepted");
    peer.write(json!({"jsonrpc":"2.0","method":"message.send","params":SendMessage::new(message, target.clone())})).await;
    let state = peer
        .request(json!(6), "session.state", json!({"target":target}))
        .await;
    assert_eq!(state["result"]["data"]["next_turn"], json!([]));
    assert_eq!(state["id"], 6);
    drop(peer);
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partial_create_and_accepted_start_error_remain_full_rpc_results() {
    let (host, resources) = fixture();
    let (mut peer, server) = raw(host.clone());
    peer.initialize().await;
    let mut request = create_request();
    let mut overrides = SessionOverrides::default();
    overrides.0.model = Some("missing/model".parse().unwrap());
    request.default_session = Some(SessionOptions {
        mode: None,
        overrides: Some(overrides),
    });
    request.initial_message = Some(input("not attempted"));
    let response = peer
        .request(json!(123), "agent.create", value(request))
        .await;
    assert!(response.get("error").is_none());
    let partial: AgentCreateReceipt = serde_json::from_value(response["result"].clone()).unwrap();
    assert!(partial.agent_id.is_some());
    assert!(partial.session_id.is_none());
    assert_eq!(partial.result.steps.agent, CreateStep::Succeeded);
    assert!(matches!(
        partial.result.steps.session,
        CreateStep::Failed { .. }
    ));
    assert_eq!(partial.result.steps.message, Some(CreateStep::NotAttempted));
    let response = peer
        .request(json!(125), "agent.create", value(create_request()))
        .await;
    let created: AgentCreateReceipt = serde_json::from_value(response["result"].clone()).unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    resources.resolve_failure.store(true, Ordering::SeqCst);
    peer.request(
        json!(126),
        "message.send",
        value(SendMessage::new(input("first accepted"), target.clone())),
    )
    .await;
    let blocked = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let response = peer
                .request(json!(127), "session.state", json!({"target":target}))
                .await;
            let snapshot: SessionSnapshot =
                serde_json::from_value(response["result"].clone()).unwrap();
            if snapshot.data.block_reason.is_some() {
                break snapshot;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let message = input("accepted with known startup failure");
    let response = peer
        .request(
            json!(999),
            "message.send",
            value(SendMessage::new(message.clone(), target)),
        )
        .await;
    assert_eq!(response["id"], 999);
    assert!(response.get("error").is_none());
    let accepted: MessageAccepted = serde_json::from_value(response["result"].clone()).unwrap();
    assert_eq!(accepted.message_id, message.message_id);
    assert_eq!(accepted.result.delivery, Delivery::Accepted);
    assert_eq!(
        accepted.result.start_error,
        blocked.data.block_reason.unwrap().fault
    );
    assert!(accepted.result.start_error.is_some());
    drop(peer);
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn os_pipe_frames_have_no_added_application_size_quota_and_shutdown_is_receipt_only() {
    let (host, resources) = fixture();
    let (client, server) = stdio_pipes(host).await;
    let session = create(&client).await;
    session.pause(op_id(), options(500)).await.unwrap();
    let text = "x\n".repeat(128_000);
    let accepted = session.send(input(&text), options(5_000)).await.unwrap();
    let inputs = session.inputs(options(5_000)).await.unwrap();
    assert_eq!(inputs.next_turn.len(), 1);
    assert_eq!(inputs.next_turn[0].input.message_id, accepted.message_id);
    assert_eq!(inputs.next_turn[0].input.text, text);
    session.resume(op_id(), options(500)).await.unwrap();
    resources.model.started.acquire().await.unwrap().forget();
    let shutdown = client
        .shutdown(
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Graceful,
            },
            options(500),
        )
        .await
        .unwrap();
    assert_eq!(shutdown.result.lifecycle, HostLifecycle::Draining);
    assert_eq!(shutdown.result.strategy, HostShutdownStrategy::Graceful);
    resources.model.finish.add_permits(1);
    client.close();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn old_channel_request_cannot_borrow_replacement_authority_at_acceptance() {
    let (host, resources) = fixture();
    let gate = ValidationGate::new();
    *resources.gate.lock().unwrap() = Some((1, gate.clone()));
    let (mut original, server) = raw(host.clone());
    original.initialize().await;
    original
        .write(json!({"jsonrpc":"2.0","id":1,"method":"agent.create","params":create_request()}))
        .await;
    gate.entered.acquire().await.unwrap().forget();
    drop(original);
    server.await.unwrap().unwrap();
    let replacement = HostClient::in_process(host).unwrap();
    assert!(replacement.initial_info().can_operate);
    gate.release();
    let replacement_session = create(&replacement).await;
    assert_eq!(replacement.agents(options(500)).await.unwrap().len(), 1);
    assert!(
        replacement_session
            .pause(op_id(), options(500))
            .await
            .is_ok()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remaining_query_and_canonical_control_routes_return_real_owner_facts() {
    let (host, _) = fixture();
    let (client, server) = stdio(host.clone()).await;
    let observer = host.connect().unwrap();
    let first = create(&client).await;
    let agent = AgentRef {
        host_id: client.initial_info().host_id.clone(),
        agent_id: first.target().agent_id.clone(),
    };
    assert_eq!(client.agents(options(500)).await.unwrap().len(), 1);
    assert_eq!(
        client
            .agent(agent.clone(), options(500))
            .await
            .unwrap()
            .info
            .id,
        agent.agent_id
    );
    let created = client
        .create_session(
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: agent.clone(),
                mode: None,
                overrides: None,
                initial_message: None,
            },
            options(2_000),
        )
        .await
        .unwrap();
    let session = client.session(SessionRef {
        agent_id: created.agent_id.clone(),
        session_id: created.session_id.unwrap(),
    });
    assert_eq!(
        client
            .sessions(agent.clone(), options(500))
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        session.info(options(500)).await.unwrap().id,
        session.target().session_id
    );
    session.pause(op_id(), options(500)).await.unwrap();
    let loaded = session.load(op_id(), options(500)).await.unwrap();
    assert_eq!(loaded.agent_id, session.target().agent_id);
    tokio::time::timeout(Duration::from_secs(3), async {
        while session.state(options(500)).await.unwrap().data.residency != Residency::Loaded {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let unloaded = session.unload(op_id(), options(500)).await.unwrap();
    assert_eq!(unloaded.result.scheduling, Scheduling::Paused);
    let cancelled = session.cancel(op_id(), false, options(500)).await.unwrap();
    assert!(!cancelled.result.cancel_claimed);
    assert!(cancelled.turn_id.is_none());
    let closed = session.close(op_id(), options(500)).await.unwrap();
    assert_eq!(closed.session_id, session.target().session_id);
    assert!(matches!(
        closed.result.lifecycle,
        SessionCloseLifecycle::Closing | SessionCloseLifecycle::Closed
    ));
    let stopped = client
        .stop_agent(
            AgentStopRequest {
                target: agent.clone(),
                operation_id: OperationId::new().unwrap(),
            },
            options(500),
        )
        .await
        .unwrap();
    assert!(matches!(
        stopped.result.lifecycle,
        AgentStopLifecycle::Stopping | AgentStopLifecycle::Stopped
    ));
    assert!(matches!(
        host.agent_info(&observer.caller(), &agent)
            .unwrap()
            .lifecycle,
        AgentLifecycle::Stopping | AgentLifecycle::Stopped
    ));
    client.close();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_last_client_handle_releases_only_the_connection() {
    let (host, resources) = fixture();
    let (client, server) = stdio(host.clone()).await;
    let session = create(&client).await;
    let target = session.target().clone();
    session
        .send(input("outlive transport"), options(500))
        .await
        .unwrap();
    resources.model.started.acquire().await.unwrap().forget();
    let turn = running(&session).await;
    drop(client);
    let observer = HostClient::in_process(host.clone()).unwrap();
    assert!(!observer.initial_info().can_operate);
    assert_eq!(
        observer
            .session(target.clone())
            .state(options(500))
            .await
            .unwrap()
            .data
            .active_turn_id
            .as_ref(),
        Some(&turn)
    );
    drop(session);
    server.await.unwrap().unwrap();
    let replacement = HostClient::in_process(host).unwrap();
    assert!(replacement.initial_info().can_operate);
    resources.model.finish.add_permits(1);
    assert_eq!(
        wait_turn(&replacement.session(target), &turn, options(2_000))
            .await
            .unwrap()
            .data
            .info
            .as_ref()
            .unwrap()
            .outcome,
        Some(TurnOutcome::Completed)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_creation_timeout_before_admission_leaves_no_agent() {
    let (host, resources) = fixture();
    let gate = ValidationGate::new();
    *resources.gate.lock().unwrap() = Some((1, gate.clone()));
    let client = HostClient::in_process(host).unwrap();
    let request = create_request();
    let calling = {
        let client = client.clone();
        tokio::spawn(async move { client.create_agent(request, options(30)).await })
    };
    tokio::time::timeout(Duration::from_secs(3), gate.entered.acquire())
        .await
        .expect("pre-admission validation gate did not start")
        .unwrap()
        .forget();
    let outcome = tokio::time::timeout(Duration::from_secs(3), calling)
        .await
        .expect("pre-admission call deadline did not finish")
        .unwrap();
    // Release the pure validation worker before assertions, including failure.
    // Its awaiting creation future is already gone; it cannot accept an Agent.
    gate.release();
    assert_eq!(
        outcome.unwrap_err(),
        CallError::WaitTimeout {
            wait_timeout_ms: 30
        }
    );
    assert_eq!(resources.validate_calls.load(Ordering::SeqCst), 1);
    assert!(client.agents(options(500)).await.unwrap().is_empty());
}
