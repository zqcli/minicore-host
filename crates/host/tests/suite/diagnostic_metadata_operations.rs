//! Real Session close and metadata refusals retain operation identity and prior state.
use crate::diagnostic_support::*;
use minicore_host::HostClient;
use minicore_host_protocol::*;
use minicore_host_runtime::diagnostics::{Options, Output, ShutdownOutcome};
use serde_json::Value;
use std::time::Duration;
use tracing::instrument::WithSubscriber;

#[tokio::test(flavor = "current_thread")]
async fn update_and_close_save_errors_preserve_prior_state_and_log_close_failure_operation() {
    let _lock = lock().await;
    let directory = tempfile::tempdir().unwrap();
    let log = directory.path().join("diagnostic.jsonl");
    let mut logging = Options::new("diagnostic-metadata-operation");
    logging.level = tracing::Level::TRACE;
    logging.output = Output::File(log.clone());
    let (dispatch, guard) = minicore_host_runtime::diagnostics::prepare(logging).unwrap();
    let (dispatch, emitted) = observe_diagnostics(dispatch, log.clone());
    let default_guard = tracing::dispatcher::set_default(&dispatch);

    let expected = async {
        let mut expected = Vec::new();
        for closing in [false, true] {
            let root = directory
                .path()
                .join(if closing { "close-data" } else { "update-data" });
            let host = persistent_host(&root, "http://127.0.0.1:1/v1/chat/completions").await;
            let client = HostClient::in_process(host.clone()).unwrap();
            let mut creation = create(None);
            creation.mode = StorageMode::Persistent;
            let created = client.create_agent(creation, options()).await.unwrap();
            let target = target(&created);
            let session = client.session(target.clone());
            let metadata = root
                .join("sessions")
                .join(target.session_id.as_str())
                .join("session.json");
            let original = metadata.with_extension("original");
            std::fs::rename(&metadata, &original).unwrap();
            std::fs::create_dir(&metadata).unwrap();
            let operation = OperationId::new().unwrap();
            if closing {
                session
                    .close(BindingExpectation::Current {}, operation.clone(), options())
                    .await
                    .unwrap();
                tokio::time::timeout(
                    WAIT,
                    emitted.wait_for(|records| {
                        records.iter().any(|row| {
                            row["event"] == "session.close_failed"
                                && row["session_id"] == target.session_id.as_str()
                        })
                    }),
                )
                .await
                .unwrap();
                assert_ne!(
                    session.state(options()).await.unwrap().data.lifecycle,
                    SessionLifecycle::Closed
                );
                std::fs::remove_dir(&metadata).unwrap();
                std::fs::rename(&original, &metadata).unwrap();
                let retry_op = OperationId::new().unwrap();
                session
                    .close(BindingExpectation::Current {}, retry_op, options())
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
            } else {
                let err = session
                    .update(
                        BindingExpectation::Current {},
                        operation.clone(),
                        0,
                        SessionUpdateChanges {
                            title: NullablePatch::Set("PRIVATE_METADATA_TITLE".into()),
                            ..Default::default()
                        },
                        options(),
                    )
                    .await
                    .unwrap_err();
                assert!(matches!(
                    err,
                    CallError::Business(f) if f.kind() == Some(FaultKind::SessionHistoryWriteFailed)
                ));
                let info = session.info(options()).await.unwrap();
                assert_eq!(info.config_revision, 0);
                assert!(info.title.is_none());
                std::fs::remove_dir(&metadata).unwrap();
                std::fs::rename(&original, &metadata).unwrap();
                let committed = session
                    .update(
                        BindingExpectation::Current {},
                        OperationId::new().unwrap(),
                        0,
                        SessionUpdateChanges {
                            title: NullablePatch::Set("PRIVATE_METADATA_TITLE".into()),
                            ..Default::default()
                        },
                        options(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    committed.result,
                    MetadataUpdateResult::Committed { config_revision: 1 }
                );
                assert_eq!(
                    session.info(options()).await.unwrap().title.as_deref(),
                    Some("PRIVATE_METADATA_TITLE")
                );
                session
                    .close(
                        BindingExpectation::Current {},
                        OperationId::new().unwrap(),
                        options(),
                    )
                    .await
                    .unwrap();
            }
            stop(&host).await;
            expected.push((target, operation, closing));
        }
        expected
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
    for (target, operation, closing) in expected {
        if closing {
            let failures: Vec<_> = rows
                .iter()
                .filter(|row| {
                    row["event"] == "session.close_failed"
                        && row["session_id"] == target.session_id.as_str()
                })
                .collect();
            assert_eq!(failures.len(), 1);
            assert_eq!(failures[0]["operation_id"], operation.as_str());
            assert!(failures[0].get("turn_id").is_none());
            assert_eq!(failures[0]["fault_code"], 3301);
            assert_eq!(failures[0]["level"], "ERROR");
        } else {
            assert_eq!(
                rows.iter()
                    .filter(|row| {
                        row["event"] == "session.updated"
                            && row["session_id"] == target.session_id.as_str()
                    })
                    .count(),
                1
            );
        }
    }
    for private in [
        KEY,
        ROLE,
        FRAMEWORK,
        "PRIVATE_METADATA_TITLE",
        directory.path().to_str().unwrap(),
    ] {
        assert!(!text.contains(private));
    }
}
