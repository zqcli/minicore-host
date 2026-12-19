//! Actual production Store inode refusal plus actual provider HTTP 401.
use crate::diagnostic_support::*;
use minicore_host::HostClient;
use minicore_host_protocol::*;
use minicore_host_runtime::diagnostics::{LoggingState, Options, Output, ShutdownOutcome};
use serde_json::Value;
use std::{path::Path, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
use tracing::instrument::WithSubscriber;

fn records(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn matches(rows: &[Value], event: &str, turn: &TurnId) -> usize {
    rows.iter()
        .filter(|row| row["event"] == event && row["turn_id"] == turn.as_str())
        .count()
}

#[tokio::test(flavor = "current_thread")]
async fn primary_failure_is_recorded_and_write_failure_blocks_session_until_resume() {
    let _lock = lock().await;
    let directory = tempfile::tempdir().unwrap();
    let log = directory.path().join("diagnostic.jsonl");
    let mut logging = Options::new("diagnostic-terminal");
    logging.level = tracing::Level::TRACE;
    logging.output = Output::File(log.clone());
    let (dispatch, guard) = minicore_host_runtime::diagnostics::prepare(logging).unwrap();
    let (dispatch, emitted) = observe_diagnostics(dispatch, log.clone());
    let default_guard = tracing::dispatcher::set_default(&dispatch);
    let health = guard.health();

    let (http, target, turn, finished, history) = async {
        let gate = Arc::new(Semaphore::new(0));
        let http = Http::start(vec![Reply {
            gate: Some(gate.clone()),
            ..Reply::auth_failure()
        }])
        .await;
        let root = directory.path().join("data");
        let host = persistent_host(&root, &http.endpoint).await;
        assert!(host.bind_logging_health(health.clone()).is_ok());
        let client = HostClient::in_process(host.clone()).unwrap();
        let mut request = create(None);
        request.mode = StorageMode::Persistent;
        let created = client.create_agent(request, options()).await.unwrap();
        let target = target(&created);
        let session = client.session(target.clone());
        let message = input();
        session
            .send(BindingExpectation::Current {}, message, options())
            .await
            .unwrap();
        let turn = active_turn(&session).await;
        tokio::time::timeout(WAIT, async {
            while http.count() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let history = root
            .join("sessions")
            .join(target.session_id.as_str())
            .join("history.jsonl");
        let original = history.with_extension("original");
        std::fs::rename(&history, &original).unwrap();
        std::fs::write(&history, b"").unwrap();
        gate.add_permits(1);
        let finished = wait_turn(&session, &turn).await;
        let info = finished.info().unwrap();
        assert_eq!(info.outcome, Some(TurnOutcome::Failed));
        assert_eq!(info.fault.as_ref().unwrap().code(), 4204);
        assert_eq!(health.snapshot().status, LoggingState::Ok);
        let settled = tokio::time::timeout(WAIT, async {
            loop {
                let state = session.state(options()).await.unwrap();
                if state.data.block_reason.is_some() {
                    break state;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("history write failure must block session");
        assert_eq!(
            settled
                .data
                .block_reason
                .as_ref()
                .unwrap()
                .fault
                .as_ref()
                .unwrap()
                .code(),
            3301
        );
        tokio::time::timeout(
            Duration::from_secs(2),
            emitted.wait_for(|records| {
                records
                    .iter()
                    .filter(|record| {
                        record["event"] == "turn.failed" && record["turn_id"] == turn.as_str()
                    })
                    .count()
                    == 1
                    && records.iter().any(|record| {
                        record["event"] == "session.history_write_failed"
                            && record["turn_id"] == turn.as_str()
                    })
                    && records.iter().any(|record| {
                        record["event"] == "turn.finished" && record["turn_id"] == turn.as_str()
                    })
            }),
        )
        .await
        .expect("turn.failed, history_write_failed, and turn.finished must be logged");

        std::fs::remove_file(&history).unwrap();
        std::fs::rename(&original, &history).unwrap();
        session
            .resume(
                BindingExpectation::Current {},
                OperationId::new().unwrap(),
                options(),
            )
            .await
            .unwrap();
        assert_eq!(http.count(), 1);
        tokio::time::timeout(WAIT, async {
            while session
                .state(options())
                .await
                .unwrap()
                .data
                .block_reason
                .is_some()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        stop(&host).await;
        (http, target, turn, finished, history)
    }
    .with_subscriber(dispatch.clone())
    .await;

    drop(default_guard);
    assert_eq!(
        guard.shutdown(Duration::from_secs(2)),
        ShutdownOutcome::Flushed
    );
    let rows = records(&log);
    assert_eq!(matches(&rows, "turn.failed", &turn), 1);
    assert_eq!(matches(&rows, "turn.finished", &turn), 1);
    assert!(matches(&rows, "session.history_write_failed", &turn) >= 1);

    let primary = rows
        .iter()
        .find(|row| row["event"] == "turn.failed")
        .unwrap();
    assert_eq!(primary["level"], "ERROR");
    assert_eq!(primary["fault_code"], 4204);
    assert_eq!(primary["attributes"]["outcome"], "failed");
    let save = rows
        .iter()
        .find(|row| row["event"] == "session.history_write_failed")
        .unwrap();
    assert_eq!(save["level"], "ERROR");
    assert_eq!(save["fault_code"], 3301);
    let done = rows
        .iter()
        .find(|row| row["event"] == "turn.finished")
        .unwrap();
    assert_eq!(done["level"], "INFO");
    assert_eq!(done["fault_code"], 4204);
    assert_eq!(done["attributes"]["outcome"], "failed");
    assert!(done["attributes"]["duration_ms"].is_u64());
    for row in [primary, save, done] {
        assert_eq!(row["host_id"], finished.session.host_id.as_str());
        assert_eq!(row["agent_id"], target.agent_id.as_str());
        assert_eq!(row["session_id"], target.session_id.as_str());
        assert_eq!(row["turn_id"], turn.as_str());
        assert_eq!(row["load_id"], finished.load_id().unwrap().as_str());
    }
    assert_eq!(
        rows.iter()
            .filter(|row| row["level"] == "ERROR" && row["fault_code"] == 4204)
            .count(),
        1
    );
    let text = std::fs::read_to_string(&log).unwrap();
    for private in [
        KEY,
        ROLE,
        BODY,
        ANSWER,
        FRAMEWORK,
        ERROR_BODY,
        PROVIDER_MODEL,
        history.to_str().unwrap(),
    ] {
        assert!(!text.contains(private));
    }
    http.finish().await;
}
