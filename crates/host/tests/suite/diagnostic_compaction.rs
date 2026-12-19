//! Real Host, Runtime, HTTP provider and append-only Store. Only the loopback
//! responses and response gates are scripted; file replacement exercises the
//! production Journal's original-inode check, not a simulated disk failure.
use crate::diagnostic_support::*;
use minicore_host::{HostClient, SessionClient};
use minicore_host_core::storage::testing::read_history_bytes;
use minicore_host_core::{
    CallerContext, CompactionActivity, CompactionSource, Host, SessionSnapshot,
};
use minicore_host_protocol::*;
use minicore_host_runtime::diagnostics::{Options, Output, ShutdownOutcome};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex, Weak, mpsc},
    time::Duration,
};
use tokio::sync::Semaphore;
use tracing::{
    Dispatch, Event, Metadata, Subscriber,
    instrument::WithSubscriber,
    span::{Attributes, Id, Record},
};

const SUMMARY: &str = "PRIVATE_COMPACTION_SUMMARY";
fn response(text: &str, gate: Option<Arc<Semaphore>>) -> Reply {
    Reply {
        status: 200,
        gate,
        body: format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":null}]}),
            json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]})
        ),
    }
}
fn replies(last: impl IntoIterator<Item = Reply>) -> Vec<Reply> {
    [
        response(&ANSWER.repeat(90), None),
        response(&ANSWER.repeat(95), None),
    ]
    .into_iter()
    .chain(last)
    .collect()
}
async fn seed(
    http: &Http,
    root: Option<&std::path::Path>,
) -> (Arc<Host>, HostClient, SessionClient) {
    let mut config = configuration(&http.endpoint);
    config.models[0].context_window = 4096;
    let host = match root {
        Some(root) => {
            Host::open_configured(root, config, |config| async { Ok(prepare(config).await) })
                .await
                .unwrap()
        }
        None => Host::memory_configured(prepare(config).await).unwrap(),
    };
    let client = HostClient::in_process(host.clone()).unwrap();
    let mut creation = create(None);
    creation.mode = if root.is_some() {
        StorageMode::Persistent
    } else {
        StorageMode::Memory
    };
    creation.config.session_defaults.execution.compaction = CompactionSettings {
        enabled: false,
        trigger_percent: 50,
        target_percent: 20,
    };
    let created = client.create_agent(creation, options()).await.unwrap();
    let session = client.session(target(&created));
    for idx in 0..2 {
        let mut message = input();
        message.text = BODY.repeat(65);
        session
            .send(BindingExpectation::Current {}, message, options())
            .await
            .unwrap();
        assert_eq!(
            latest_result(&session, idx).await.info().unwrap().outcome,
            Some(TurnOutcome::Completed)
        );
    }
    (host, client, session)
}
async fn compact(session: &SessionClient) -> CompactReceipt {
    session
        .compact(
            BindingExpectation::Current {},
            OperationId::new().unwrap(),
            options(),
        )
        .await
        .unwrap()
}
async fn state_where(
    session: &SessionClient,
    predicate: impl Fn(&SessionSnapshot) -> bool,
) -> SessionSnapshot {
    tokio::time::timeout(WAIT, async {
        loop {
            let state = session.state(options()).await.unwrap();
            if predicate(&state) {
                return state;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}
async fn finished(session: &SessionClient) -> CompactionActivity {
    tokio::time::timeout(WAIT, async {
        loop {
            let state = session.state(options()).await.unwrap();
            if state.data.owned_work.compaction.is_none()
                && let Some(activity) = session.context(options()).await.unwrap().data.compaction
                && activity.state.finished()
            {
                return activity;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}
async fn utility_started(http: &Http) {
    tokio::time::timeout(WAIT, http.started.acquire_many(3))
        .await
        .unwrap()
        .unwrap()
        .forget();
}

async fn emitted_for_session(
    emitted: &EmittedDiagnostics,
    event: &str,
    session: &SessionId,
) -> Vec<Value> {
    tokio::time::timeout(
        WAIT,
        emitted.wait_for(|records| {
            records
                .iter()
                .any(|record| record["event"] == event && record["session_id"] == session.as_str())
        }),
    )
    .await
    .expect("compaction diagnostic did not reach the production subscriber")
}

async fn enable_automatic(session: &SessionClient) {
    let mut execution = session.info(options()).await.unwrap().config.execution;
    execution.compaction.enabled = true;
    session
        .update(
            BindingExpectation::Current {},
            OperationId::new().unwrap(),
            0,
            SessionUpdateChanges {
                reset_remote: false,
                config: SessionConfigPatch {
                    execution: Some(execution),
                    ..Default::default()
                },
                ..Default::default()
            },
            options(),
        )
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        while !session
            .info(options())
            .await
            .unwrap()
            .config
            .execution
            .compaction
            .enabled
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[derive(Clone)]
struct QueryTarget {
    host: Weak<Host>,
    caller: CallerContext,
    session: SessionTarget,
}
#[derive(Default)]
struct Probe {
    target: Mutex<Option<QueryTarget>>,
    calls: Mutex<Vec<&'static str>>,
    blocked: Mutex<Vec<&'static str>>,
}
impl Probe {
    fn arm(&self, host: &Arc<Host>, caller: CallerContext, session: SessionTarget) {
        *self.target.lock().unwrap() = Some(QueryTarget {
            host: Arc::downgrade(host),
            caller,
            session,
        });
    }
    fn check(&self, hook: &'static str) {
        let Some(target) = self.target.lock().unwrap().clone() else {
            return;
        };
        let Some(host) = target.host.upgrade() else {
            return;
        };
        self.calls.lock().unwrap().push(hook);
        let (send, receive) = mpsc::channel();
        std::thread::spawn(move || {
            host.info(&target.caller).unwrap();
            host.session_state(&target.caller, &target.session).unwrap();
            let _ = send.send(());
        });
        if receive.recv_timeout(Duration::from_millis(500)).is_err() {
            self.blocked.lock().unwrap().push(hook);
        }
    }
    fn disarm(&self) {
        self.target.lock().unwrap().take();
    }
}
struct Reentry {
    inner: Dispatch,
    probe: Arc<Probe>,
}
impl Subscriber for Reentry {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        self.inner.enabled(metadata)
    }
    fn new_span(&self, attributes: &Attributes<'_>) -> Id {
        self.probe.check("new_span");
        self.inner.new_span(attributes)
    }
    fn record(&self, span: &Id, values: &Record<'_>) {
        self.inner.record(span, values);
    }
    fn record_follows_from(&self, span: &Id, follows: &Id) {
        self.inner.record_follows_from(span, follows);
    }
    fn event(&self, event: &Event<'_>) {
        if event.metadata().target() == "minicore_diagnostics" {
            self.probe.check("event");
        }
        self.inner.event(event);
    }
    fn enter(&self, span: &Id) {
        self.probe.check("enter");
        self.inner.enter(span);
    }
    fn exit(&self, span: &Id) {
        self.probe.check("exit");
        self.inner.exit(span);
    }
    fn clone_span(&self, span: &Id) -> Id {
        self.inner.clone_span(span)
    }
    fn try_close(&self, span: Id) -> bool {
        self.probe.check("try_close");
        self.inner.try_close(span)
    }
}
fn operation_rows<'a>(rows: &'a [Value], operation: &OperationId, event: &str) -> Vec<&'a Value> {
    rows.iter()
        .filter(|row| row["event"] == event && row["operation_id"] == operation.as_str())
        .collect()
}
fn one<'a>(rows: &'a [Value], operation: &OperationId, event: &str) -> &'a Value {
    let found = operation_rows(rows, operation, event);
    assert_eq!(found.len(), 1, "expected one {event} for {operation}");
    found[0]
}

#[tokio::test(flavor = "current_thread")]
async fn real_compaction_boundaries_preserve_original_saves_identities_and_lock_free_diagnostics() {
    let _lock = lock().await;

    // The same accepted utility path succeeds without a subscriber.
    let http = Http::start(replies([response(SUMMARY, None)])).await;
    let (host, _client, session) = seed(&http, None).await;
    compact(&session).await;
    assert!(matches!(
        finished(&session).await.state,
        CompactionState::Finished {
            result: CompactionOutcome::Compacted { .. }
        }
    ));
    stop(&host).await;
    http.finish().await;

    let directory = tempfile::tempdir().unwrap();
    let log = directory.path().join("diagnostic.jsonl");
    let mut logging = Options::new("diagnostic-compaction");
    logging.level = tracing::Level::TRACE;
    logging.output = Output::File(log.clone());
    let (inner, guard) = minicore_host_runtime::diagnostics::prepare(logging).unwrap();
    let (inner, emitted) = observe_diagnostics(inner, log.clone());
    let probe = Arc::new(Probe::default());
    let dispatch = Dispatch::new(Reentry {
        inner,
        probe: probe.clone(),
    });
    let default_guard = tracing::dispatcher::set_default(&dispatch);

    let (
        accepted,
        accepted_saved,
        change,
        save_fault,
        history,
        cancelled,
        cancel_operation,
        failed_utility,
        fault,
        turn,
        automatic_failure,
        automatic_history,
        automatic_save_turn,
    ) = async {
        let gate = Arc::new(Semaphore::new(0));
        let http = Http::start(replies([
            response(SUMMARY, Some(gate.clone())),
            response(SUMMARY, None),
        ]))
        .await;
        let root = directory.path().join("persistent");
        let (host, _client, session) = seed(&http, Some(&root)).await;
        let connection = host.connect().unwrap();
        probe.arm(&host, connection.caller(), session.target());
        let accepted = compact(&session).await;
        utility_started(&http).await;
        let rejected = session
            .compact(BindingExpectation::Current {}, OperationId::new().unwrap(), options())
            .await
            .unwrap_err();
        assert!(
            matches!(rejected, CallError::Business(fault) if fault.kind() == Some(FaultKind::SessionBusy))
        );
        let history = root
            .join("sessions")
            .join(session.target().session_id.as_str())
            .join("history.jsonl");
        let original = history.with_extension("original");
        let bytes = read_history_bytes(&history).unwrap();
        std::fs::rename(&history, &original).unwrap();
        std::fs::write(&history, b"").unwrap();
        gate.add_permits(1);
        let failed = finished(&session).await;
        let CompactionState::Finished {
            result: CompactionOutcome::Failed { fault: save_fault },
        } = &failed.state
        else {
            panic!("expected failed compaction on history write failure: {:?}", failed.state);
        };
        let save_fault = save_fault.clone();
        assert_eq!(
            save_fault.kind(),
            Some(FaultKind::SessionHistoryWriteFailed)
        );
        let blocked = state_where(&session, |state| state.data.block_reason.is_some()).await;
        assert!(blocked.data.active_turn_id.is_none());
        emitted_for_session(
            &emitted,
            "session.history_write_failed",
            &session.target().session_id,
        )
        .await;
        assert_eq!(read_history_bytes(&history).unwrap(), b"");
        std::fs::remove_file(&history).unwrap();
        std::fs::rename(&original, &history).unwrap();
        session
            .resume(BindingExpectation::Current {}, OperationId::new().unwrap(), options())
            .await
            .unwrap();
        let unblocked = state_where(&session, |state| state.data.block_reason.is_none()).await;
        assert!(unblocked.data.block_reason.is_none());
        let accepted_saved = compact(&session).await;
        let saved = finished(&session).await;
        let CompactionState::Finished {
            result: CompactionOutcome::Compacted { change },
        } = saved.state
        else {
            panic!("expected compacted state after recovery: {:?}", saved.state);
        };
        assert_eq!(http.count(), 4);
        let after = read_history_bytes(&history).unwrap();
        assert!(after.starts_with(&bytes));
        assert_eq!(
            std::str::from_utf8(&after[bytes.len()..])
                .unwrap()
                .lines()
                .count(),
            1
        );
        probe.disarm();
        stop(&host).await;
        http.finish().await;

        let gate = Arc::new(Semaphore::new(0));
        let http = Http::start(replies([response(SUMMARY, Some(gate))])).await;
        let (host, _client, session) = seed(&http, None).await;
        let connection = host.connect().unwrap();
        probe.arm(&host, connection.caller(), session.target());
        let cancelled = compact(&session).await;
        utility_started(&http).await;
        let cancel_operation = OperationId::new().unwrap();
        let claim = session
            .cancel_compact(BindingExpectation::Current {}, cancel_operation.clone(), cancelled.operation_id.clone(), options())
            .await
            .unwrap();
        assert!(claim.result.cancel_claimed);
        assert_eq!(
            finished(&session).await.state,
            CompactionState::Finished {
                result: CompactionOutcome::Cancelled {}
            }
        );
        let repeated = session
            .cancel_compact(
                BindingExpectation::Current {},
                OperationId::new().unwrap(),
                cancelled.operation_id.clone(),
                options(),
            )
            .await
            .unwrap();
        assert!(!repeated.result.cancel_claimed);
        probe.disarm();
        stop(&host).await;
        http.abort().await;

        let http = Http::start(replies([Reply::auth_failure()])).await;
        let (host, _client, session) = seed(&http, None).await;
        let failed_utility = compact(&session).await;
        let CompactionState::Finished {
            result: CompactionOutcome::Failed { fault },
        } = finished(&session).await.state
        else {
            panic!("utility must fail")
        };
        assert_eq!(fault.kind(), Some(FaultKind::SessionCompactionFailed));
        assert_eq!(http.count(), 3);
        stop(&host).await;
        http.finish().await;

        let http = Http::start(replies([response(SUMMARY, None), Reply::success()])).await;
        let (host, _client, session) = seed(&http, None).await;
        enable_automatic(&session).await;
        let connection = host.connect().unwrap();
        probe.arm(&host, connection.caller(), session.target());
        let prior = finished_count(&session).await;
        session.send(BindingExpectation::Current {}, input(), options()).await.unwrap();
        let turn = latest_result(&session, prior).await;
        assert_eq!(
            turn.info().unwrap().outcome,
            Some(TurnOutcome::Completed)
        );
        let automatic = finished(&session).await;
        assert!(
            matches!(&automatic.source, CompactionSource::Automatic { turn_id, load_id, .. }
            if turn_id == &turn.turn_id && load_id == turn.load_id().unwrap())
        );
        assert_eq!(http.count(), 4);
        probe.disarm();
        stop(&host).await;
        http.finish().await;

        let http = Http::start(replies([Reply::auth_failure()])).await;
        let (host, _client, session) = seed(&http, None).await;
        enable_automatic(&session).await;
        let prior = finished_count(&session).await;
        session.send(BindingExpectation::Current {}, input(), options()).await.unwrap();
        let automatic_failure = latest_result(&session, prior).await;
        assert_eq!(
            automatic_failure.info().unwrap().outcome,
            Some(TurnOutcome::Failed)
        );
        assert_eq!(
            automatic_failure
                .info()
                .unwrap()
                .fault
                .as_ref()
                .unwrap()
                .kind(),
            Some(FaultKind::SessionCompactionFailed)
        );
        let CompactionState::Finished {
            result: CompactionOutcome::Failed {
                fault: original_fault,
            },
        } = finished(&session).await.state
        else {
            panic!("automatic utility must fail")
        };
        assert_eq!(
            automatic_failure.info().unwrap().fault.as_ref(),
            Some(&original_fault)
        );
        assert_eq!(
            automatic_failure
                .info()
                .unwrap()
                .fault
                .as_ref()
                .unwrap()
                .diagnostic_id(),
            original_fault.diagnostic_id()
        );
        assert_eq!(http.count(), 3);
        stop(&host).await;
        http.finish().await;

        let gate = Arc::new(Semaphore::new(0));
        let http = Http::start(replies([response(SUMMARY, Some(gate.clone()))])).await;
        let root = directory.path().join("automatic-save");
        let (host, _client, session) = seed(&http, Some(&root)).await;
        enable_automatic(&session).await;
        session.send(BindingExpectation::Current {}, input(), options()).await.unwrap();
        utility_started(&http).await;
        let automatic_save_turn = active_turn(&session).await;
        let automatic_history = root
            .join("sessions")
            .join(session.target().session_id.as_str())
            .join("history.jsonl");
        let original = automatic_history.with_extension("original");
        std::fs::rename(&automatic_history, &original).unwrap();
        std::fs::write(&automatic_history, b"").unwrap();
        gate.add_permits(1);
        let failed_compaction = finished(&session).await;
        assert!(matches!(
            failed_compaction.state,
            CompactionState::Finished {
                result: CompactionOutcome::Failed { .. }
            }
        ));
        let automatic_saved = wait_turn(&session, &automatic_save_turn).await;
        assert_eq!(
            automatic_saved.info().unwrap().outcome,
            Some(TurnOutcome::Failed)
        );
        assert_eq!(
            automatic_saved
                .info()
                .unwrap()
                .fault
                .as_ref()
                .unwrap()
                .kind(),
            Some(FaultKind::SessionHistoryWriteFailed)
        );
        let blocked = state_where(&session, |state| state.data.block_reason.is_some()).await;
        assert!(blocked.data.block_reason.is_some());
        emitted_for_session(
            &emitted,
            "session.history_write_failed",
            &session.target().session_id,
        )
        .await;
        std::fs::remove_file(&automatic_history).unwrap();
        std::fs::rename(&original, &automatic_history).unwrap();
        session
            .resume(BindingExpectation::Current {}, OperationId::new().unwrap(), options())
            .await
            .unwrap();
        let unblocked = state_where(&session, |state| state.data.block_reason.is_none()).await;
        assert_eq!(unblocked.data.scheduling, Scheduling::Auto);
        assert_eq!(http.count(), 3);
        stop(&host).await;
        http.finish().await;

        (
            accepted,
            accepted_saved,
            change,
            save_fault,
            history,
            cancelled,
            cancel_operation,
            failed_utility,
            fault,
            turn,
            automatic_failure,
            automatic_history,
            automatic_save_turn,
        )
    }
    .with_subscriber(dispatch.clone())
    .await;

    assert!(
        probe.blocked.lock().unwrap().is_empty(),
        "callbacks held owner locks: {:?}",
        probe.blocked.lock().unwrap()
    );
    for hook in ["new_span", "enter", "exit", "try_close", "event"] {
        assert!(
            probe.calls.lock().unwrap().contains(&hook),
            "missing reentry hook {hook}"
        );
    }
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
    let automatic_errors: Vec<_> = rows
        .iter()
        .filter(|row| {
            row["level"] == "ERROR" && row["turn_id"] == automatic_failure.turn_id.as_str()
        })
        .collect();
    assert_eq!(
        automatic_errors.len(),
        1,
        "forwarded automatic utility failure was logged twice: {automatic_errors:?}"
    );
    assert_eq!(automatic_errors[0]["event"], "session.compaction_finished");
    let auto_compaction_failed = rows
        .iter()
        .find(|row| {
            row["event"] == "session.compaction_finished"
                && row["turn_id"] == automatic_save_turn.as_str()
        })
        .unwrap();
    assert_eq!(auto_compaction_failed["attributes"]["outcome"], "failed");
    assert_eq!(auto_compaction_failed["level"], "ERROR");
    assert!(rows.iter().any(|row| {
        row["event"] == "session.history_write_failed"
            && row["turn_id"] == automatic_save_turn.as_str()
            && row["fault_code"] == save_fault.code()
    }));
    let auto_turn = rows
        .iter()
        .find(|row| {
            row["event"] == "turn.finished" && row["turn_id"] == automatic_save_turn.as_str()
        })
        .unwrap();
    assert_eq!(auto_turn["attributes"]["outcome"], "failed");
    let start = one(&rows, &accepted.operation_id, "session.compaction_started");
    assert_eq!(start["attributes"]["receipt_index"], 0);
    assert_eq!(
        start["attributes"]["controller_revision"],
        accepted.result.controller_revision
    );
    for row in rows.iter().filter(|row| {
        row["operation_id"] == accepted.operation_id.as_str()
            && (row["component"] == "session.compaction"
                || row["event"] == "session.history_write_failed")
    }) {
        assert_eq!(row["host_id"], accepted.host_id.as_str());
        assert_eq!(row["host_incarnation"], accepted.host_incarnation.as_str());
        assert_eq!(row["agent_id"], accepted.agent_id.as_str());
        assert_eq!(row["session_id"], accepted.session_id.as_str());
        assert!(row.get("turn_id").is_none());
    }
    let committing = one(
        &rows,
        &accepted.operation_id,
        "session.compaction_committing",
    );
    assert_eq!(committing["attributes"]["phase"], "committing");
    let save_error = one(
        &rows,
        &accepted.operation_id,
        "session.history_write_failed",
    );
    assert_eq!(save_error["fault_code"], save_fault.code());
    assert_eq!(save_error["level"], "ERROR");
    let failed_after_write = one(&rows, &accepted.operation_id, "session.compaction_finished");
    assert_eq!(failed_after_write["level"], "ERROR");
    assert_eq!(failed_after_write["attributes"]["outcome"], "failed");
    assert_eq!(failed_after_write["fault_code"], save_fault.code());
    let done = one(
        &rows,
        &accepted_saved.operation_id,
        "session.compaction_finished",
    );
    assert_eq!(done["level"], "INFO");
    assert_eq!(done["attributes"]["outcome"], "compacted");
    assert_eq!(done["attributes"]["covered_items"], change.covered_items);
    assert!(done["attributes"]["duration_ms"].is_u64());
    let claim = one(
        &rows,
        &cancelled.operation_id,
        "session.compaction_cancel_claimed",
    );
    assert_eq!(
        claim["attributes"]["cancel_operation_id"],
        cancel_operation.as_str()
    );
    let cancelled_done = one(
        &rows,
        &cancelled.operation_id,
        "session.compaction_finished",
    );
    assert_eq!(cancelled_done["level"], "INFO");
    assert_eq!(cancelled_done["attributes"]["outcome"], "cancelled");
    assert!(cancelled_done.get("fault_code").is_none());
    let failed = one(
        &rows,
        &failed_utility.operation_id,
        "session.compaction_finished",
    );
    assert_eq!(failed["level"], "ERROR");
    assert_eq!(failed["fault_code"], fault.code());
    assert_eq!(
        rows.iter()
            .filter(|row| row["level"] == "ERROR"
                && row["operation_id"] == failed_utility.operation_id.as_str())
            .count(),
        1
    );
    let auto_rows: Vec<_> = rows
        .iter()
        .filter(|row| {
            row["component"] == "session.compaction" && row["turn_id"] == turn.turn_id.as_str()
        })
        .collect();
    for event in [
        "session.compaction_started",
        "session.compaction_committing",
        "session.compaction_finished",
    ] {
        assert_eq!(
            auto_rows.iter().filter(|row| row["event"] == event).count(),
            1
        );
    }
    for row in auto_rows {
        assert_eq!(row["load_id"], turn.load_id().unwrap().as_str());
        assert!(row["attributes"]["loop_id"].is_string());
        assert_eq!(row["attributes"]["request_index"], 0);
        assert_eq!(row["attributes"]["response_index"], 0);
        assert!(row.get("operation_id").is_none());
    }
    for row in rows
        .iter()
        .filter(|row| row["component"] == "session.compaction")
    {
        assert!(
            row["attributes"].get("input_tokens").is_none(),
            "unknown usage must stay absent"
        );
    }
    for private in [
        KEY,
        ROLE,
        BODY,
        ANSWER,
        FRAMEWORK,
        ERROR_BODY,
        PROVIDER_MODEL,
        SUMMARY,
        history.to_str().unwrap(),
        automatic_history.to_str().unwrap(),
    ] {
        assert!(!text.contains(private), "private payload leaked: {private}");
    }

    let http = Http::start(replies([Reply::auth_failure()])).await;
    let (host, _client, session) = seed(&http, None).await;
    compact(&session).await;
    assert!(matches!(
        finished(&session).await.state,
        CompactionState::Finished {
            result: CompactionOutcome::Failed { .. }
        }
    ));
    stop(&host).await;
    http.finish().await;
}
