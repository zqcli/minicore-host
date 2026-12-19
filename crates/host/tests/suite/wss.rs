use crate::common::*;
use crate::wss_common::{self, FIRST, SECOND, Server};
use futures_util::{SinkExt, StreamExt};
use minicore_host::*;
use minicore_host_core::{AgentListRequest, ConnectionHandle, Host, SessionListRequest};
use minicore_host_protocol::*;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::{
    WebSocketStream, accept_async_with_config,
    tungstenite::{
        Message,
        protocol::{
            WebSocketConfig,
            frame::{
                Frame,
                coding::{Data, OpCode},
            },
        },
    },
};

#[tokio::test]
async fn network_is_opt_in_and_invalid_setup_never_falls_back_to_anonymous() {
    let (host, _) = fixture();
    let (tls, _) = wss_common::certificates();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    assert!(
        matches!(serve_wss(host.clone(), listener, tls).await, Err(CallError::Business(fault)) if fault.kind() == Some(FaultKind::HostAccessInvalid))
    );
    for key in ["", " \t\n"] {
        assert!(host.configure_network_access(Some(key.into())).is_err());
    }
    assert!(host.require_network_access().is_err());
    assert!(host.connect_network(FIRST).is_err());
}

#[tokio::test]
async fn unauthenticated_loopback_cannot_read_or_claim_authority_and_never_occupies_rights() {
    let (host, _) = fixture();
    let server = Server::start(host.clone()).await;
    let mut pending = server.raw().await;
    for method in [
        "host.info",
        "agent.list",
        "session.history.read",
        "events.subscribe",
        "message.send",
    ] {
        let reply = pending
            .request(1, method, json!({"internal":true,"can_operate":true}))
            .await;
        assert_eq!(reply["error"]["code"], -32002);
        assert!(reply.get("result").is_none());
    }
    for params in [
        json!({}),
        json!({"access_key":""}),
        json!({"access_key":"wrong-fixture-secret"}),
        json!({"access_key":FIRST,"internal":true}),
    ] {
        let reply = pending.request(2, "initialize", params).await;
        assert!(reply.get("error").is_some());
        let encoded = reply.to_string();
        assert!(!encoded.contains(FIRST));
        assert!(!encoded.contains("wrong-fixture-secret"));
    }
    // An auth notification cannot initialize or occupy the operator slot.
    pending
        .write(json!({"jsonrpc":"2.0","method":"initialize","params":{"access_key":FIRST}}))
        .await;
    assert_eq!(
        pending.request(3, "host.info", json!({})).await["error"]["code"],
        -32002
    );
    let first = server.client(FIRST).await.unwrap();
    assert!(first.initial_info().can_operate);
    let second = pending.initialize(FIRST).await;
    assert_eq!(second["result"]["can_operate"], false);
    assert_eq!(
        second["result"]["host_id"],
        value(first.initial_info().host_id.clone())
    );
    assert_eq!(
        second["result"]["host_incarnation"],
        value(first.initial_info().host_incarnation.clone())
    );
    assert_eq!(second["result"]["control"]["revision"], 1);
    assert_eq!(pending.initialize(FIRST).await["error"]["code"], -32600);
    assert!(host.info(&host.connect().unwrap().caller()).is_ok());
}

#[tokio::test]
async fn first_initialized_connection_operates_and_observers_do_not_promote() {
    let (host, _) = fixture();
    let server = Server::start(host.clone()).await;
    let first = server.client(FIRST).await.unwrap();
    let second = server.client(FIRST).await.unwrap();
    assert!(!second.initial_info().can_operate);
    assert!(second.info(options(500)).await.is_ok());
    assert!(
        matches!(second.create_agent(create_request(), options(500)).await, Err(CallError::Business(fault)) if fault.kind() == Some(FaultKind::HostAccessReadOnly))
    );
    first.close();
    tokio::time::timeout(Duration::from_secs(3), async {
        while second.info(options(500)).await.unwrap().control.occupied {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        matches!(second.create_agent(create_request(), options(500)).await, Err(CallError::Business(fault)) if fault.kind() == Some(FaultKind::HostAccessReadOnly))
    );
    let replacement = server.client(FIRST).await.unwrap();
    assert!(replacement.initial_info().can_operate);
    assert_eq!(replacement.initial_info().control.revision, 3);
    first.close(); // Delayed old cleanup cannot revoke a replacement.
    assert!(create(&replacement).await.info(options(500)).await.is_ok());
    assert_eq!(second.info(options(500)).await.unwrap().control.revision, 3);
}

#[tokio::test]
async fn simultaneous_valid_initializations_grant_exactly_one_operation_right() {
    let (host, _) = fixture();
    let server = Server::start(host).await;
    let (first, second) = tokio::join!(server.client(FIRST), server.client(FIRST));
    let first = first.unwrap();
    let second = second.unwrap();
    assert_ne!(
        first.initial_info().can_operate,
        second.initial_info().can_operate
    );
    assert_eq!(first.initial_info().control.revision, 1);
    assert_eq!(second.initial_info().control.revision, 1);
}

#[tokio::test]
async fn key_publication_closes_network_peers_but_preserves_local_stdio_operator() {
    let (host, _) = fixture();
    let (local, local_server) = stdio(host.clone()).await;
    let trusted = host.connect().unwrap();
    let server = Server::start(host.clone()).await;
    let mut old = server.raw().await;
    assert_eq!(old.initialize(FIRST).await["result"]["can_operate"], false);
    host.configure_network_access(Some(SECOND.into())).unwrap();
    old.assert_disconnected().await;
    assert!(
        matches!(server.client(FIRST).await, Err(CallError::Business(fault)) if fault.kind() == Some(FaultKind::HostAccessInvalid))
    );
    let new = server.client(SECOND).await.unwrap();
    assert!(!new.initial_info().can_operate);
    assert_eq!(local.info(options(500)).await.unwrap().control.revision, 1);
    assert!(host.info(&trusted.caller()).is_ok());
    create(&local).await;
    local.close();
    local_server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn old_network_request_blocked_before_acceptance_cannot_borrow_new_key_authority() {
    let (host, resources) = fixture();
    let server = Server::start(host.clone()).await;
    let gate = ValidationGate::new();
    *resources.gate.lock().unwrap() = Some((1, gate.clone()));
    let mut old = server.raw().await;
    old.initialize(FIRST).await;
    old.write(json!({"jsonrpc":"2.0","id":1,"method":"agent.create","params":create_request()}))
        .await;
    gate.entered.acquire().await.unwrap().forget();
    host.configure_network_access(Some(SECOND.into())).unwrap();
    old.assert_disconnected().await;
    let replacement = server.client(SECOND).await.unwrap();
    assert!(replacement.initial_info().can_operate);
    gate.release();
    let local = host.connect().unwrap();
    create(&replacement).await;
    assert_eq!(
        replacement
            .list_agents(AgentListRequest::default(), options(500))
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    assert_eq!(host.agents(&local.caller()).unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accepted_creation_survives_timeout_disconnect_and_key_rotation() {
    for rotate in [false, true] {
        let (host, resources) = fixture();
        let server = Server::start(host.clone()).await;
        let gate = ValidationGate::new();
        *resources.gate.lock().unwrap() = Some((2, gate.clone()));
        let client = server.client(FIRST).await.unwrap();
        let observer = host.connect().unwrap();
        let mut request = create_request();
        request.initial_message = Some(input("accepted WSS creation input"));
        let calling = {
            let client = client.clone();
            tokio::spawn(async move { client.create_agent(request, options(40)).await })
        };
        gate.entered.acquire().await.unwrap().forget();
        assert!(client.info(options(500)).await.is_ok());
        assert_eq!(
            calling.await.unwrap().unwrap_err(),
            CallError::WaitTimeout {
                wait_timeout_ms: 40
            }
        );
        let replacement = if rotate {
            host.configure_network_access(Some(SECOND.into())).unwrap();
            server.client(SECOND).await.unwrap()
        } else {
            client.close();
            tokio::time::timeout(Duration::from_secs(3), async {
                while host.info(&observer.caller()).unwrap().control.occupied {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            server.client(FIRST).await.unwrap()
        };
        assert!(replacement.initial_info().can_operate);
        gate.release();
        let target = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let agents = replacement
                    .list_agents(AgentListRequest::default(), options(500))
                    .await
                    .unwrap()
                    .items;
                if let Some(agent) = agents.first() {
                    let agent_ref = AgentRef {
                        host_id: replacement.initial_info().host_id.clone(),
                        agent_id: agent.id.clone(),
                    };
                    let sessions = replacement
                        .list_sessions(agent_ref, SessionListRequest::default(), options(500))
                        .await
                        .unwrap()
                        .items;
                    if let Some(session) = sessions.first() {
                        break session.id.clone();
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            replacement
                .list_agents(AgentListRequest::default(), options(500))
                .await
                .unwrap()
                .items
                .len(),
            1
        );
        let session = replacement.session(target);
        resources.model.started.acquire().await.unwrap().forget();
        let turn = running(&session).await;
        resources.model.finish.add_permits(1);
        assert_eq!(
            wait_turn(&session, &turn, options(2_000))
                .await
                .unwrap()
                .info()
                .unwrap()
                .outcome,
            Some(TurnOutcome::Completed)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wss_results_and_business_faults_match_typed_and_stdio_reads() {
    use std::sync::atomic::Ordering;

    let (host, resources) = fixture();
    let server = Server::start(host.clone()).await;
    let client = server.client(FIRST).await.unwrap();
    let typed = HostClient::in_process(host.clone()).unwrap();
    let (stdio, stdio_server) = stdio(host).await;
    let request = create_request();
    // Fail Session preparation after Agent admission.
    resources
        .fail_validation
        .store(2, std::sync::atomic::Ordering::SeqCst);

    let partial = client.create_agent(request, options(2_000)).await.unwrap();
    let agent_ref = AgentRef {
        host_id: partial.host_id.clone(),
        agent_id: partial.agent_id.clone().unwrap(),
    };
    assert!(partial.session_id.is_none());
    for peer in [&client, &typed, &stdio] {
        let missing = peer
            .agent(agent_ref.clone(), options(500))
            .await
            .unwrap_err();
        assert!(
            matches!(missing, CallError::Business(fault) if fault.kind() == Some(FaultKind::HostAgentNotFound))
        );
    }
    let session = create(&client).await;
    session
        .pause(BindingExpectation::Current {}, op_id(), options(500))
        .await
        .unwrap();
    let accepted = session
        .send(
            BindingExpectation::Current {},
            input("same owner receipt"),
            options(500),
        )
        .await
        .unwrap();
    for other in [&typed, &stdio] {
        let other_session = other.session(session.target());
        assert_eq!(
            value(other_session.state(options(500)).await.unwrap()),
            value(session.state(options(500)).await.unwrap())
        );
        let inputs = other_session.inputs(options(500)).await.unwrap();
        assert_eq!(inputs.next_turn.len(), 1);
        assert_eq!(inputs.next_turn[0].input.message_id, accepted.message_id);
        assert_eq!(inputs.next_turn[0].input.text, "same owner receipt");
        assert!(
            matches!(other_session.pause(BindingExpectation::Current {}, op_id(), options(500)).await, Err(CallError::Business(fault)) if fault.kind() == Some(FaultKind::HostAccessReadOnly))
        );
    }
    resources.resolve_failure.store(true, Ordering::SeqCst);
    session
        .resume(BindingExpectation::Current {}, op_id(), options(500))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while session
            .state(options(500))
            .await
            .unwrap()
            .data
            .block_reason
            .is_none()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let accepted = session
        .send(
            BindingExpectation::Current {},
            input("accepted with start error"),
            options(500),
        )
        .await
        .unwrap();
    assert_eq!(accepted.result.delivery, Delivery::Accepted);
    assert!(accepted.result.start_error.is_some());
    stdio.close();
    stdio_server.await.unwrap().unwrap();
}

#[tokio::test]
async fn websocket_frames_larger_than_the_library_default_are_not_rejected() {
    let (host, _) = fixture();
    let server = Server::start(host).await;
    let mut peer = server.raw().await;
    peer.initialize(FIRST).await;
    let id = "x".repeat((16 << 20) + 1);
    peer.write(json!({"jsonrpc":"2.0","id":id,"method":"host.info","params":{}}))
        .await;
    let response = peer.read().await;
    assert_eq!(response["id"].as_str().unwrap(), id);
    assert_eq!(response["result"]["lifecycle"], "running");
}

#[tokio::test]
async fn tls_verification_plaintext_rejection_and_protocol_errors_do_not_disable_listener() {
    let (host, _) = fixture();
    let server = Server::start(host).await;
    let untrusted = Arc::new(
        tls::ClientConfig::builder()
            .with_root_certificates(tls::RootCertStore::empty())
            .with_no_client_auth(),
    );
    let rejection = HostClient::wss(&server.url(), untrusted, FIRST, options(2_000))
        .await
        .err()
        .expect("a certificate without a trusted issuer must be rejected");
    assert_eq!(
        rejection,
        CallError::Connection {
            message: tls::Error::InvalidCertificate(tls::CertificateError::UnknownIssuer)
                .to_string(),
        }
    );
    let plaintext = server.url().replacen("wss://", "ws://", 1);
    assert!(matches!(
        HostClient::wss(&plaintext, server.client_tls.clone(), FIRST, options(500)).await,
        Err(CallError::Protocol { .. })
    ));
    let mut bad = server.raw().await;
    bad.socket
        .send(Message::Binary(vec![1, 2, 3].into()))
        .await
        .unwrap();
    bad.assert_disconnected().await;
    let mut malformed = server.raw().await;
    malformed
        .socket
        .send(Message::Text("{not json".into()))
        .await
        .unwrap();
    assert_eq!(malformed.read().await["error"]["code"], -32700);
    assert!(
        server
            .client(FIRST)
            .await
            .unwrap()
            .initial_info()
            .can_operate
    );
}

#[tokio::test]
async fn disabling_network_revokes_current_network_and_cannot_admit_anonymous_peers() {
    let (host, _) = fixture();
    let server = Server::start(host.clone()).await;
    let mut old = server.raw().await;
    old.initialize(FIRST).await;
    host.configure_network_access(None).unwrap();
    old.assert_disconnected().await;
    assert!(server.client(FIRST).await.is_err());
    assert!(server.client("").await.is_err());
    let local = HostClient::in_process(host).unwrap();
    assert!(local.initial_info().can_operate);
}

// Deliberately delayed TLS/WebSocket test peer for transport-clock & framing checks.
struct DelayedPeer {
    socket: WebSocketStream<tokio_rustls::server::TlsStream<TcpStream>>,
    handle: ConnectionHandle,
}
impl DelayedPeer {
    async fn read(&mut self) -> Value {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                match self.socket.next().await.unwrap().unwrap() {
                    Message::Text(text) => break serde_json::from_str(&text).unwrap(),
                    Message::Ping(_) | Message::Pong(_) => {}
                    _ => panic!("unexpected fixture frame"),
                }
            }
        })
        .await
        .unwrap()
    }
    async fn response(&mut self, value: Value) {
        self.socket
            .send(Message::Text(serde_json::to_string(&value).unwrap().into()))
            .await
            .unwrap();
    }
}
async fn delayed_peer(host: Arc<Host>) -> (HostClient, DelayedPeer) {
    host.configure_network_access(Some(FIRST.into())).unwrap();
    let (server_tls, client_tls) = wss_common::certificates();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("wss://{}/", listener.local_addr().unwrap());
    let accepting = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let tls = TlsAcceptor::from(server_tls).accept(tcp).await.unwrap();
        let config = WebSocketConfig::default()
            .max_frame_size(None)
            .max_message_size(None)
            .max_write_buffer_size(usize::MAX);
        let mut socket = accept_async_with_config(tls, Some(config)).await.unwrap();
        let Message::Text(auth) = socket.next().await.unwrap().unwrap() else {
            panic!("no initialization");
        };
        let auth: Value = serde_json::from_str(&auth).unwrap();
        assert_eq!(auth["method"], "initialize");
        let handle = host
            .connect_network(auth["params"]["access_key"].as_str().unwrap())
            .unwrap();
        let mut peer = DelayedPeer { socket, handle };
        peer.response(json!({"jsonrpc":"2.0","id":auth["id"],"result":peer.handle.initial_info()}))
            .await;
        Ok::<_, CallError>(peer)
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(
            HostClient::wss(&url, client_tls, FIRST, options(2_000)),
            accepting
        )
    })
    .await
    .expect("delayed peer initialization stalled")
    .expect("delayed peer client initialization failed")
}

#[tokio::test]
async fn complete_json_in_unfinished_websocket_message_does_not_reset_the_wait_budget() {
    let (host, _) = fixture();
    let (client, mut peer) = delayed_peer(host.clone()).await;
    let call = {
        let client = client.clone();
        tokio::spawn(async move { client.info(options(80)).await })
    };
    let request = peer.read().await;
    assert_eq!(request["method"], "host.info");
    assert!(request["params"].get("wait_timeout_ms").is_none());
    let response = json!({"jsonrpc":"2.0","id":request["id"],"result":host.info(&peer.handle.caller()).unwrap()});
    let fragment = Frame::message(
        serde_json::to_vec(&response).unwrap(),
        OpCode::Data(Data::Text),
        false,
    );
    peer.socket.send(Message::Frame(fragment)).await.unwrap();
    assert_eq!(
        call.await.unwrap().unwrap_err(),
        CallError::WaitTimeout {
            wait_timeout_ms: 80
        }
    );
    let end = Frame::message(Vec::new(), OpCode::Data(Data::Continue), true);
    peer.socket.send(Message::Frame(end)).await.unwrap();
    let next = {
        let client = client.clone();
        tokio::spawn(async move { client.info(options(1_000)).await })
    };
    let query = peer.read().await;
    assert_ne!(request["id"], query["id"]);
    peer.response(json!({"jsonrpc":"2.0","id":query["id"],"result":host.info(&peer.handle.caller()).unwrap()})).await;
    assert!(next.await.unwrap().is_ok());
    assert_eq!(
        host.info(&peer.handle.caller()).unwrap().control.revision,
        1
    );
}

#[tokio::test]
async fn slow_response_and_abandoned_waiter_do_not_block_other_calls_or_revoke_connection() {
    let (host, _) = fixture();
    let (client, mut peer) = delayed_peer(host.clone()).await;
    let slow = {
        let client = client.clone();
        tokio::spawn(async move { client.info(options(100)).await })
    };
    let slow_request = peer.read().await;
    let fast = {
        let client = client.clone();
        tokio::spawn(async move { client.info(options(1_000)).await })
    };
    let fast_request = peer.read().await;
    peer.response(json!({"jsonrpc":"2.0","id":fast_request["id"],"result":host.info(&peer.handle.caller()).unwrap()})).await;
    assert!(fast.await.unwrap().is_ok());
    assert_eq!(
        slow.await.unwrap().unwrap_err(),
        CallError::WaitTimeout {
            wait_timeout_ms: 100
        }
    );
    peer.response(json!({"jsonrpc":"2.0","id":slow_request["id"],"result":host.info(&peer.handle.caller()).unwrap()})).await;
    let abandoned = {
        let client = client.clone();
        tokio::spawn(async move { client.info(options(5_000)).await })
    };
    let abandoned_request = peer.read().await;
    abandoned.abort();
    let _ = abandoned.await;
    peer.response(json!({"jsonrpc":"2.0","id":abandoned_request["id"],"result":host.info(&peer.handle.caller()).unwrap()})).await;
    let final_call = {
        let client = client.clone();
        tokio::spawn(async move { client.info(options(1_000)).await })
    };
    let request = peer.read().await;
    peer.response(json!({"jsonrpc":"2.0","id":request["id"],"result":host.info(&peer.handle.caller()).unwrap()})).await;
    assert!(final_call.await.unwrap().is_ok());
    assert!(peer.handle.initial_info().can_operate);
}

#[tokio::test(start_paused = true)]
async fn initialization_budget_covers_tls_websocket_and_authenticated_response_once() {
    let (host, _) = fixture();
    host.configure_network_access(Some(FIRST.into())).unwrap();
    let (server_tls, client_tls) = wss_common::certificates();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("wss://{}/", listener.local_addr().unwrap());
    let started = tokio::time::Instant::now();
    let connecting = HostClient::wss(&url, client_tls, FIRST, options(200));
    tokio::pin!(connecting);
    assert!(futures_util::poll!(connecting.as_mut()).is_pending());
    let peer = async {
        let (tcp, _) = listener.accept().await.unwrap();
        tokio::time::advance(Duration::from_millis(60)).await;
        let tls = TlsAcceptor::from(server_tls).accept(tcp).await.unwrap();
        tokio::time::advance(Duration::from_millis(60)).await;
        let mut socket = accept_async_with_config(tls, None).await.unwrap();
        let Message::Text(auth) = socket.next().await.unwrap().unwrap() else {
            panic!("no initialization");
        };
        let auth: Value = serde_json::from_str(&auth).unwrap();
        assert_eq!(auth["method"], "initialize");
        let handle = host
            .connect_network(auth["params"]["access_key"].as_str().unwrap())
            .unwrap();
        (socket, handle)
    };
    tokio::pin!(peer);
    let (_socket, _handle) = loop {
        tokio::select! {
            result = &mut connecting => panic!("initialization ended before authentication: {:?}", result.err()),
            authenticated = &mut peer => break authenticated,
            () = tokio::task::yield_now() => {}
        }
    };
    assert_eq!(started.elapsed(), Duration::from_millis(120));
    tokio::time::advance(Duration::from_millis(79)).await;
    assert!(futures_util::poll!(connecting.as_mut()).is_pending());
    tokio::time::advance(Duration::from_millis(1)).await;
    let result = tokio::time::timeout_at(started + Duration::from_millis(201), connecting)
        .await
        .expect("initialization must finish at the original deadline");
    assert_eq!(
        result.err().unwrap(),
        CallError::WaitTimeout {
            wait_timeout_ms: 200
        }
    );
    assert_eq!(started.elapsed(), Duration::from_millis(200));
}

#[tokio::test]
async fn wss_preserves_unrecognized_faults_in_errors_and_accepted_results() {
    let (host, _) = fixture();
    let (client, mut peer) = delayed_peer(host.clone()).await;
    let unknown = json!({"type":"SESSION_FUTURE_WSS_FIXTURE","code":3599,"message":"retain actual receipt","details":{"future":true}});
    let failing = {
        let client = client.clone();
        tokio::spawn(async move { client.info(options(1_000)).await })
    };
    let failed_request = peer.read().await;
    let other = {
        let client = client.clone();
        tokio::spawn(async move { client.info(options(1_000)).await })
    };
    let other_request = peer.read().await;
    peer.response(json!({"jsonrpc":"2.0","id":failed_request["id"],"error":{"code":-32000,"message":"Business operation failed","data":unknown}})).await;
    peer.response(json!({"jsonrpc":"2.0","id":other_request["id"],"result":host.info(&peer.handle.caller()).unwrap()})).await;
    let CallError::Business(fault) = failing.await.unwrap().unwrap_err() else {
        panic!("wrong error provenance");
    };
    assert_eq!(value(fault), unknown);
    assert!(other.await.unwrap().is_ok());
    let created = host
        .create_agent_async(&peer.handle.caller(), create_request())
        .await
        .unwrap();
    let target = SessionTarget {
        session_id: created.session_id.unwrap(),
    };
    host.session_pause(
        &peer.handle.caller(),
        SessionControlRequest {
            binding: BindingExpectation::Current {},
            target: target.clone(),
            operation_id: op_id(),
        },
    )
    .unwrap();
    let sending = {
        let session = client.session(target.clone());
        tokio::spawn(async move {
            session
                .send(
                    BindingExpectation::Current {},
                    input("accepted WSS input"),
                    options(1_000),
                )
                .await
        })
    };
    let request = peer.read().await;
    let accepted = host
        .send(
            &peer.handle.caller(),
            serde_json::from_value(request["params"].clone()).unwrap(),
        )
        .unwrap();
    let mut receipt = value(accepted.clone());
    receipt["result"]["start_error"] = unknown.clone();
    peer.response(json!({"jsonrpc":"2.0","id":request["id"],"result":receipt}))
        .await;
    let received = sending.await.unwrap().unwrap();
    assert_eq!(received.message_id, accepted.message_id);
    assert_eq!(received.result.delivery, Delivery::Accepted);
    assert_eq!(value(received.result.start_error.unwrap()), unknown);
    assert_eq!(
        host.session_state(&peer.handle.caller(), &target)
            .unwrap()
            .data
            .next_turn
            .len(),
        1
    );
}
