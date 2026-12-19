//! Real Store validation failures, not injected logger failures or disk exhaustion.
use crate::diagnostic_support::*;
use minicore_host::{HostClient, SessionClient};
use minicore_host_core::SessionSnapshot;
use minicore_host_protocol::*;
use minicore_host_runtime::diagnostics::{LoggingState, Options, Output, ShutdownOutcome};
use serde_json::Value;
use std::time::Duration;
use tracing::instrument::WithSubscriber;

async fn blocked(session: &SessionClient) -> SessionSnapshot {
    tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = session.state(options()).await.unwrap();
            if !snapshot.data.owned_work.preparing && snapshot.data.block_reason.is_some() {
                break snapshot;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn real_cold_load_and_metadata_failures_keep_business_state_and_record_only_actual_attempts()
{
    let _lock = lock().await;
    let directory = tempfile::tempdir().unwrap();
    let log = directory.path().join("diagnostic.jsonl");
    let mut logging = Options::new("diagnostic-storage");
    logging.level = tracing::Level::TRACE;
    logging.output = Output::File(log.clone());
    let (dispatch, guard) = minicore_host_runtime::diagnostics::prepare(logging).unwrap();
    let default_guard = tracing::dispatcher::set_default(&dispatch);
    let health = guard.health();

    let (http, target, cold_fault, load_operation, fault, update_operation, history, metadata) =
        async {
            let http = Http::start(vec![Reply::success(), Reply::success()]).await;
            let root = directory.path().join("data");
            let seed = persistent_host(&root, &http.endpoint).await;
            let client = HostClient::in_process(seed.clone()).unwrap();
            let first = input();
            let mut creation = create(Some(first));
            creation.mode = StorageMode::Persistent;
            let created = client.create_agent(creation, options()).await.unwrap();
            let target = target(&created);
            latest_result(&client.session(target.clone()), 0).await;
            stop(&seed).await;
            drop(client);
            drop(seed);
            let session_path = root.join("sessions").join(target.session_id.as_str());
            let history = session_path.join("history.jsonl");
            let original = std::fs::read(&history).unwrap();
            let mut corrupt = original.clone();
            corrupt.extend_from_slice(b"PRIVATE_CORRUPT_HISTORY\n");
            std::fs::write(&history, corrupt).unwrap();
            let host = persistent_host(&root, &http.endpoint).await;
            let client = HostClient::in_process(host.clone()).unwrap();
            let session = client.session(target.clone());
            let before = session.state(options()).await.unwrap();
            let cold = session
                .history(
                    HistoryReadRequest {
                        direction: HistoryDirection::Forward,
                        cursor: None,
                        limit: 10,
                    },
                    options(),
                )
                .await
                .unwrap_err();
            let CallError::Business(cold_fault) = cold else {
                panic!("expected actual storage Fault")
            };
            assert_eq!(cold_fault.kind(), Some(FaultKind::SessionHistoryLoadFailed));
            let after = session.state(options()).await.unwrap();
            assert_eq!(
                before.data.controller_revision,
                after.data.controller_revision
            );
            assert!(after.data.active_turn_id.is_none());
            assert!(after.data.load_id.is_none());
            assert!(after.data.block_reason.is_none());
            let message = input();
            session
                .send(BindingExpectation::Current {}, message.clone(), options())
                .await
                .unwrap();
            let failed = blocked(&session).await;
            assert_eq!(failed.data.next_turn.len(), 1);
            assert!(failed.data.active_turn_id.is_none());
            assert_eq!(
                failed.data.block_reason.unwrap().fault.unwrap().kind(),
                Some(FaultKind::SessionHistoryLoadFailed)
            );
            assert!(
                session
                    .inputs(options())
                    .await
                    .unwrap()
                    .next_turn
                    .iter()
                    .any(|entry| entry.input.message_id == message.message_id)
            );
            assert_eq!(http.count(), 1);
            let load_operation = OperationId::new().unwrap();
            session
                .load(
                    BindingExpectation::Current {},
                    load_operation.clone(),
                    options(),
                )
                .await
                .unwrap();
            blocked(&session).await;
            assert_eq!(http.count(), 1);
            std::fs::write(&history, original).unwrap();
            session
                .resume(
                    BindingExpectation::Current {},
                    OperationId::new().unwrap(),
                    options(),
                )
                .await
                .unwrap();
            let finished = latest_result(&session, 1).await;
            assert_eq!(
                finished.info().unwrap().outcome,
                Some(TurnOutcome::Completed)
            );
            assert_eq!(http.count(), 2);

            let metadata = session_path.join("session.json");
            let saved = session_path.join("session.original");
            std::fs::rename(&metadata, &saved).unwrap();
            std::fs::create_dir(&metadata).unwrap();
            let before = session.info(options()).await.unwrap();
            let update_operation = OperationId::new().unwrap();
            let err = session
                .update(
                    BindingExpectation::Current {},
                    update_operation.clone(),
                    before.config_revision,
                    SessionUpdateChanges {
                        title: NullablePatch::Set("PRIVATE_NEW_TITLE".into()),
                        ..Default::default()
                    },
                    options(),
                )
                .await
                .unwrap_err();
            let CallError::Business(fault) = err else {
                panic!("expected actual metadata write Fault")
            };
            assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryWriteFailed));
            assert_eq!(
                session.info(options()).await.unwrap().config_revision,
                before.config_revision
            );
            assert_eq!(session.info(options()).await.unwrap().title, before.title);
            assert_eq!(health.snapshot().status, LoggingState::Ok);
            std::fs::remove_dir(&metadata).unwrap();
            std::fs::rename(&saved, &metadata).unwrap();
            let updated = session
                .update(
                    BindingExpectation::Current {},
                    OperationId::new().unwrap(),
                    before.config_revision,
                    SessionUpdateChanges {
                        title: NullablePatch::Set("PRIVATE_NEW_TITLE".into()),
                        ..Default::default()
                    },
                    options(),
                )
                .await
                .unwrap();
            assert_eq!(
                updated.result,
                MetadataUpdateResult::Committed {
                    config_revision: before.config_revision + 1
                }
            );
            assert_eq!(
                session.info(options()).await.unwrap().title.as_deref(),
                Some("PRIVATE_NEW_TITLE")
            );
            session
                .close(
                    BindingExpectation::Current {},
                    OperationId::new().unwrap(),
                    options(),
                )
                .await
                .unwrap();
            tokio::time::timeout(WAIT, async {
                while session.state(options()).await.unwrap().data.lifecycle
                    != SessionLifecycle::Closed
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            stop(&host).await;
            (
                http,
                target,
                cold_fault,
                load_operation,
                fault,
                update_operation,
                history,
                metadata,
            )
        }
        .with_subscriber(dispatch.clone())
        .await;

    drop(default_guard);
    assert_eq!(
        guard.shutdown(Duration::from_secs(2)),
        ShutdownOutcome::Flushed
    );
    let text = std::fs::read_to_string(&log).unwrap();
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let read: Vec<_> = rows
        .iter()
        .filter(|row| row["event"] == "session.history_read_failed")
        .collect();
    assert_eq!(read.len(), 4);
    for row in &read {
        assert_eq!(row["fault_code"], cold_fault.code());
        assert_eq!(row["level"], "ERROR");
        assert_eq!(row["session_id"], target.session_id.as_str());
        assert!(row.get("turn_id").is_none());
    }
    let mut phases: Vec<_> = read
        .iter()
        .map(|row| row["attributes"]["phase"].as_str().unwrap())
        .collect();
    phases.sort_unstable();
    assert_eq!(
        phases,
        ["cold_read", "load", "prepare_load", "usage_recovery"]
    );
    assert_eq!(
        read.iter()
            .filter(|row| row["operation_id"] == load_operation.as_str())
            .count(),
        1
    );
    let _ = (fault, update_operation);
    assert_eq!(
        rows.iter()
            .filter(|row| row["event"] == "session.updated"
                && row["session_id"] == target.session_id.as_str())
            .count(),
        1
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row["event"] == "session.closed"
                && row["session_id"] == target.session_id.as_str())
            .count(),
        1
    );
    for private in [
        KEY,
        BODY,
        ROLE,
        ANSWER,
        FRAMEWORK,
        "PRIVATE_CORRUPT_HISTORY",
        "PRIVATE_NEW_TITLE",
        history.to_str().unwrap(),
        metadata.to_str().unwrap(),
    ] {
        assert!(!text.contains(private));
    }
    http.finish().await;
}
