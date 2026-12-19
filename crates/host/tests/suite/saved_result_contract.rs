//! Real Host/Runtime, typed operations, OS pipes and authenticated loopback WSS.
//! Only the model event source and test TLS/access credentials are fixtures.
use crate::common::*;
use crate::wss_common;
use minicore_host::*;
use minicore_host_core::storage::testing::read_history_bytes;
use minicore_host_core::{Host, HostSettings};
use minicore_host_protocol::*;
use std::{sync::atomic::Ordering, time::Duration};

async fn stopped(client: &HostClient) {
    client
        .shutdown(
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Graceful,
            },
            options(3000),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.info(options(3000)).await.unwrap().lifecycle != HostLifecycle::Stopped {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn saved_result_shares_exact_contract_on_typed_stdio_and_wss() {
    let directory = tempfile::tempdir().unwrap();
    let (_, resources) = fixture();
    let original_host = Host::open_persistent(
        directory.path(),
        HostSettings {
            name: "saved query adapters".into(),
        },
        resources.clone(),
    )
    .await
    .unwrap();
    let original_client = HostClient::in_process(original_host.clone()).unwrap();
    let mut request = create_request();
    request.mode = StorageMode::Persistent;
    request.config.session_defaults.execution.compaction.enabled = false;
    let created = original_client
        .create_agent(request, options(3000))
        .await
        .unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    let original = original_client.session(target.clone());
    original
        .send(
            BindingExpectation::Current {},
            input("actual saved adapter result"),
            options(3000),
        )
        .await
        .unwrap();
    resources.model.started.acquire().await.unwrap().forget();
    let turn = running(&original).await;
    resources.model.finish.add_permits(1);
    let live = wait_turn(&original, &turn, options(3000)).await.unwrap();
    let history = value(live.history());
    let old_identity = live.identity();
    assert!(live.info().is_some() && live.config().is_some());
    assert!(live.saved_terminal().is_none());
    stopped(&original_client).await;
    original_client.close();
    drop(original);
    drop(original_client);
    drop(original_host);

    let host = Host::open_persistent(
        directory.path(),
        HostSettings {
            name: "ignored".into(),
        },
        resources.clone(),
    )
    .await
    .unwrap();
    let local = HostClient::in_process(host.clone()).unwrap();
    let (stdio, pipes) = stdio_pipes(host.clone()).await;
    let server = wss_common::Server::start(host.clone()).await;
    let network = server.client(wss_common::FIRST).await.unwrap();
    let path = directory
        .path()
        .join("sessions")
        .join(target.session_id.as_str())
        .join("history.jsonl");
    let bytes = read_history_bytes(&path).unwrap();
    let mut expected = None;
    for loaded in [false, true] {
        if loaded {
            local
                .session(target.clone())
                .load(BindingExpectation::Current {}, op_id(), options(3000))
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while local
                    .session(target.clone())
                    .state(options(3000))
                    .await
                    .unwrap()
                    .data
                    .residency
                    != Residency::Loaded
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        let before = value(
            local
                .session(target.clone())
                .state(options(3000))
                .await
                .unwrap(),
        );
        for client in [&local, &stdio, &network] {
            let session = client.session(target.clone());
            let result = session
                .turn_result(turn.clone(), options(3000))
                .await
                .unwrap();
            assert_eq!(result.turn_id, old_identity.turn_id);
            assert_ne!(
                result.session.host_incarnation,
                old_identity.session.host_incarnation
            );
            assert_eq!(result.session.host_id, old_identity.session.host_id);
            assert_eq!(result.session.agent_id, target.agent_id);
            assert_eq!(result.session.session_id, target.session_id);
            assert!(result.load_id().is_none());
            assert!(result.info().is_none() && result.config().is_none());
            let saved = result.saved_terminal().unwrap();
            assert_eq!(saved.outcome, TurnOutcome::Completed);
            assert!(saved.reason.is_none());
            assert_eq!(value(result.history()), history);
            let wire = value(&result);
            assert!(wire.get("load_id").is_none());
            assert_eq!(wire["origin"], "saved");
            assert_eq!(wire["terminal"]["outcome"], "completed");
            assert!(wire.get("info").is_none());
            assert!(wire.get("config").is_none());
            if let Some(expected) = &expected {
                assert_eq!(&wire, expected);
            } else {
                expected = Some(wire);
            }
            assert!(
                matches!(session.turn_result(TurnId::new().unwrap(), options(3000)).await, Err(CallError::Business(fault)) if fault.kind() == Some(FaultKind::SessionTurnNotFound))
            );
        }
        assert_eq!(
            value(
                local
                    .session(target.clone())
                    .state(options(3000))
                    .await
                    .unwrap()
            ),
            before
        );
        assert_eq!(read_history_bytes(&path).unwrap(), bytes);
        assert_eq!(resources.model.calls.load(Ordering::SeqCst), 1);
    }
    stdio.close();
    tokio::time::timeout(Duration::from_secs(3), pipes)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    network.close();
    drop(server);
    stopped(&local).await;
    local.close();
}
