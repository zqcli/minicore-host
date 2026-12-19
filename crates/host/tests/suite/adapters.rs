use crate::common::*;
use minicore_host::*;
use minicore_host_core::*;
use minicore_host_protocol::*;
use serde_json::json;
use std::{collections::BTreeSet, sync::atomic::Ordering, time::Duration};

#[path = "adapters/creation.rs"]
mod creation;

#[tokio::test]
async fn extension_commands_have_direct_and_stdio_parity_without_a_session() {
    use minicore_host_core::{extensions::*, runtime_resources::HostResourceBuilder};
    use std::sync::Arc;

    struct Demo;
    impl ExtensionPackage for Demo {
        fn id(&self) -> ExtensionId {
            "demo".parse().unwrap()
        }
        fn register(&self, registrar: &mut PackageRegistrar) -> Result<(), Fault> {
            registrar.register_command_provider(Arc::new(Demo))
        }
    }
    impl CommandProvider for Demo {
        fn extension_id(&self) -> &str {
            "demo"
        }
        fn commands(&self) -> Vec<ExtensionCommandDescription> {
            vec![ExtensionCommandDescription {
                name: "details".into(),
                description: "Details".into(),
                scope: ExtensionCommandScope::Host,
            }]
        }
        fn call(
            &self,
            ctx: CommandContext,
        ) -> futures_util::future::BoxFuture<'_, Result<CommandOutput, Fault>> {
            Box::pin(async move {
                Ok(CommandOutput {
                    data: ctx.args.unwrap(),
                })
            })
        }
    }
    let prepared = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(Demo)
        .unwrap()
        .prepare(HostConfig::default())
        .await
        .unwrap();
    let host = Host::memory_configured(prepared).unwrap();
    let direct = HostClient::in_process(host.clone()).unwrap();
    let snapshot = direct.host_extensions(options(2_000)).await.unwrap();
    assert_eq!(snapshot.packages[0].commands, Demo.commands());
    let request = || ExtensionCallRequest {
        operation_id: op_id(),
        expected_revision: Some(snapshot.config_revision),
        expected_session_revision: None,
        extension_id: Demo.id(),
        command: "details".into(),
        args: Some(json!({"greeting":"Hello"})),
        session: None,
    };
    let local = direct
        .extension_call(request(), options(2_000))
        .await
        .unwrap();
    assert_eq!(local.data, json!({"greeting":"Hello"}));
    let observer = HostClient::in_process(host.clone()).unwrap();
    assert!(
        matches!(observer.extension_call(request(), options(2_000)).await, Err(CallError::Business(f)) if f.kind()==Some(FaultKind::HostAccessReadOnly))
    );
    direct.close();
    let (remote, server) = stdio(host).await;
    assert_eq!(
        remote.host_extensions(options(2_000)).await.unwrap(),
        snapshot
    );
    let req = request();
    let result = remote
        .extension_call(req.clone(), options(2_000))
        .await
        .unwrap();
    assert_eq!(result.operation_id, req.operation_id);
    assert_eq!(result.data, local.data);
    remote.close();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typed_service_runtime_and_stdio_query_parity() {
    let (host, resources) = fixture();
    let handle = host.connect().unwrap();
    let receipt = host
        .create_agent_async(&handle.caller(), create_request())
        .await
        .unwrap();
    let target = SessionTarget {
        session_id: receipt.session_id.unwrap(),
    };
    let accepted = host
        .send(
            &handle.caller(),
            SendMessage::new(input("run through the actual Runtime"), target.clone()),
        )
        .unwrap();
    assert_eq!(accepted.session_id, target.session_id);
    assert_eq!(accepted.agent_id, receipt.agent_id.unwrap());
    resources.model.started.acquire().await.unwrap().forget();
    let local = HostClient::in_process(host.clone()).unwrap();
    let (remote, server) = stdio(host.clone()).await;
    assert!(!remote.initial_info().can_operate);
    let extensions = local.host_extensions(options(2_000)).await.unwrap();
    assert_eq!(
        extensions.host_incarnation,
        local.initial_info().host_incarnation
    );
    assert_eq!(
        extensions.config_revision,
        local.config(options(2_000)).await.unwrap().config_revision
    );
    assert!(
        extensions
            .packages
            .iter()
            .all(|p| p.external_agent.is_none())
    );
    assert!(extensions.packages.is_empty());
    assert_eq!(
        remote.host_extensions(options(2_000)).await.unwrap(),
        extensions
    );
    let typed_session = local.session(target.clone());
    let rpc_session = remote.session(target);
    let turn = running(&typed_session).await;
    resources.model.finish.add_permits(1);
    let result = wait_turn(&typed_session, &turn, options(2_000))
        .await
        .unwrap();
    assert_eq!(result.info().unwrap().outcome, Some(TurnOutcome::Completed));
    assert!(!result.history().is_empty());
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
        .send(
            BindingExpectation::Current {},
            input("observer"),
            options(2_000),
        )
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
        .send(
            BindingExpectation::Current {},
            input("gated Runtime"),
            options(2_000),
        )
        .await
        .unwrap();
    resources.model.started.acquire().await.unwrap().forget();
    let turn = running(&session).await;
    assert_eq!(
        client.info(options(500)).await.unwrap().lifecycle,
        HostLifecycle::Running
    );
    let paused = session
        .pause(BindingExpectation::Current {}, op_id(), options(500))
        .await
        .unwrap();
    assert_eq!(paused.result.scheduling, Scheduling::Paused);
    let cancellation = session
        .cancel_turn(
            BindingExpectation::Current {},
            op_id(),
            turn.clone(),
            true,
            options(500),
        )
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
            .info()
            .unwrap()
            .outcome,
        Some(TurnOutcome::Cancelled)
    );
    assert_eq!(resources.model.calls.load(Ordering::SeqCst), 1);
    client.close();
    server.await.unwrap().unwrap();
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
    let target = SessionTarget {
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
        matches!(observer.session(target.clone()).send(BindingExpectation::Current {}, input("read only"), options(500)).await, Err(CallError::Business(f)) if f.kind() == Some(FaultKind::HostAccessReadOnly))
    );
    drop(first);
    first_server.await.unwrap().unwrap();
    assert!(
        matches!(observer.session(target.clone()).pause(BindingExpectation::Current {}, op_id(), options(500)).await, Err(CallError::Business(f)) if f.kind() == Some(FaultKind::HostAccessReadOnly))
    );
    let (replacement, replacement_server) = stdio(host).await;
    assert!(replacement.initial_info().can_operate);
    // Cleanup of an already-ended connection cannot release this replacement.
    assert!(observer.info(options(500)).await.unwrap().control.occupied);
    assert!(
        replacement
            .session(target)
            .pause(BindingExpectation::Current {}, op_id(), options(500))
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
    let target = SessionTarget {
        session_id: created.session_id.unwrap(),
    };
    peer.request(
        json!(5),
        "session.pause",
        json!({"binding":{"mode":"current"},"target":target,"operation_id":OperationId::new().unwrap()}),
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
    // Fail Session preparation after Agent admission.
    resources
        .fail_validation
        .store(2, std::sync::atomic::Ordering::SeqCst);

    request.initial_message = Some(input("not attempted"));
    let response = peer
        .request(json!(123), "agent.create", value(request))
        .await;
    assert!(response.get("error").is_none());
    let partial: AgentCreateReceipt = serde_json::from_value(response["result"].clone()).unwrap();
    assert!(partial.agent_id.is_some());
    assert!(partial.session_id.is_none());
    assert_eq!(partial.result.steps.agent, CreateStep::Succeeded {});
    assert!(matches!(
        partial.result.steps.session,
        CreateStep::Failed { .. }
    ));
    assert_eq!(
        partial.result.steps.message,
        Some(CreateStep::NotAttempted {})
    );
    let response = peer
        .request(json!(125), "agent.create", value(create_request()))
        .await;
    let created: AgentCreateReceipt = serde_json::from_value(response["result"].clone()).unwrap();
    let target = SessionTarget {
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
    session
        .pause(BindingExpectation::Current {}, op_id(), options(500))
        .await
        .unwrap();
    let text = "x\n".repeat(128_000);
    let accepted = session
        .send(BindingExpectation::Current {}, input(&text), options(5_000))
        .await
        .unwrap();
    let inputs = session.inputs(options(5_000)).await.unwrap();
    assert_eq!(inputs.next_turn.len(), 1);
    assert_eq!(inputs.next_turn[0].input.message_id, accepted.message_id);
    assert_eq!(inputs.next_turn[0].input.text, text);
    session
        .resume(BindingExpectation::Current {}, op_id(), options(500))
        .await
        .unwrap();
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
    assert_eq!(
        replacement
            .list_agents(AgentListRequest::default(), options(500))
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    assert!(
        replacement_session
            .pause(BindingExpectation::Current {}, op_id(), options(500))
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
        agent_id: first.info(CallOptions::default()).await.unwrap().agent_id,
    };
    assert_eq!(
        client
            .list_agents(AgentListRequest::default(), options(500))
            .await
            .unwrap()
            .items
            .len(),
        1
    );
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
    let session = client.session(created.session_id.unwrap());
    assert_eq!(
        client
            .list_sessions(agent.clone(), SessionListRequest::default(), options(500))
            .await
            .unwrap()
            .items
            .len(),
        2
    );
    assert_eq!(
        session.info(options(500)).await.unwrap().id,
        session.target().session_id
    );
    session
        .pause(BindingExpectation::Current {}, op_id(), options(500))
        .await
        .unwrap();
    let loaded = session
        .load(BindingExpectation::Current {}, op_id(), options(500))
        .await
        .unwrap();
    assert_eq!(
        loaded.agent_id,
        session.info(CallOptions::default()).await.unwrap().agent_id
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        while session.state(options(500)).await.unwrap().data.residency != Residency::Loaded {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let unloaded = session
        .unload(BindingExpectation::Current {}, op_id(), options(500))
        .await
        .unwrap();
    assert_eq!(unloaded.result.scheduling, Scheduling::Paused);
    let cancelled = session
        .cancel(BindingExpectation::Current {}, op_id(), false, options(500))
        .await
        .unwrap();
    assert!(!cancelled.result.cancel_claimed);
    assert!(cancelled.turn_id.is_none());
    let closed = session
        .close(BindingExpectation::Current {}, op_id(), options(500))
        .await
        .unwrap();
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
    let target = session.target();
    session
        .send(
            BindingExpectation::Current {},
            input("outlive transport"),
            options(500),
        )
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
            .info()
            .unwrap()
            .outcome,
        Some(TurnOutcome::Completed)
    );
}
