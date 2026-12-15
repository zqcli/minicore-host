use super::storage::{Fixture, stop, turn};
use super::*;
use std::sync::Arc;

async fn create(
    fixture: &Fixture,
    host: &Arc<Host>,
    caller: &CallerContext,
    mode: StorageMode,
    behavior: &str,
) -> SessionRef {
    let mut config = agy_agent_config(
        &fixture.workspace,
        &fixture.command,
        &fixture.profile,
        "agy/gemini-4-hydrogen",
        &fixture.log,
    );
    config.session_defaults.tools.clear();
    config
        .external_agent
        .as_mut()
        .unwrap()
        .env
        .insert("MOCK_AGY_COMPACT".into(), behavior.into());
    if behavior == "timeout" {
        config.session_defaults.execution.model_timeout_ms = 1_000;
    }
    let created = host
        .create_agent_async(
            caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "ACP compaction".into(),
                mode,
                config,
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    }
}

pub(super) async fn finished(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> CompactionActivity {
    let mut states = host.session_states(caller, target).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state = states.snapshot().unwrap().data;
            if !state
                .owned_work
                .compaction
                .as_ref()
                .is_some_and(|work| !work.state.finished())
                && let Some(activity) = host
                    .session_context(caller, target)
                    .await
                    .unwrap()
                    .data
                    .compaction
                && activity.state.finished()
            {
                return activity;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .expect("external compaction must settle")
}

fn request(host: &Host, caller: &CallerContext, target: &SessionRef) -> OperationId {
    let operation_id = OperationId::new().unwrap();
    host.session_compact(
        caller,
        CompactRequest {
            target: target.clone(),
            operation_id: operation_id.clone(),
        },
    )
    .unwrap();
    operation_id
}

fn ordinary_history(rows: &[HistoryRecordData]) -> Vec<Value> {
    rows.iter()
        .filter(|row| {
            matches!(
                row.item,
                HistoryItemData::Assistant { .. }
                    | HistoryItemData::ToolResult { .. }
                    | HistoryItemData::TurnFinished { .. }
                    | HistoryItemData::User { .. }
            )
        })
        .map(|row| serde_json::to_value(row).unwrap())
        .collect()
}

#[tokio::test]
async fn agy_compaction_records_backend_checkpoint_without_replacing_host_history() {
    for mode in [StorageMode::Persistent, StorageMode::Memory] {
        let fixture = Fixture::new();
        let host = fixture.open().await;
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let target = create(&fixture, &host, &caller, mode, "completed").await;
        let before = turn(&host, &caller, &target, "ORIGINAL_CONTEXT", 1).await;
        request(&host, &caller, &target);
        let activity = finished(&host, &caller, &target).await;
        let CompactionState::Finished {
            result: CompactionOutcome::ExternalCompacted { compaction },
        } = activity.state
        else {
            panic!("unexpected compaction result: {:?}", activity.state);
        };
        assert_eq!(compaction.compaction_id, "cmp-1");
        assert_eq!(
            compaction.summary.as_deref(),
            Some("Saved ACP working context.")
        );
        assert_eq!(
            compaction.context_tokens,
            Some(CompactionContextTokens {
                before_tokens: 12000,
                after_tokens: 800
            })
        );
        assert_eq!(activity.utility_usage.len(), 1);
        assert_eq!(
            activity.utility_usage[0].usage.unwrap().input_tokens(),
            Some(100)
        );
        let after = crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap();
        assert_eq!(ordinary_history(&after), ordinary_history(&before));
        assert_eq!(after.len(), before.len() + 1);
        assert!(
            matches!(&after.last().unwrap().item, HistoryItemData::ExternalCompaction { compaction: saved } if saved == &compaction)
        );
        let events = read_log_events(&fixture.log);
        assert_eq!(
            events
                .iter()
                .filter(|event| event["event"] == "session/prompt" && event["text"] == "/compact")
                .count(),
            1
        );
        assert!(events.iter().any(|event| event["event"] == "initialize"
            && event["clientCapabilities"]["session"]["compaction"].is_object()));
        stop(&host, &caller).await;
        if mode == StorageMode::Memory {
            assert!(!fixture.session_path(&target).exists());
        } else {
            let saved =
                fs::read_to_string(fixture.session_path(&target).join("history.jsonl")).unwrap();
            assert!(saved.contains("Saved ACP working context."));
            let reopened = fixture.open().await;
            let connection = reopened.connect().unwrap();
            let caller = connection.caller();
            let restored = crate::support::all_history(&reopened, &caller, &target)
                .await
                .unwrap();
            assert_eq!(
                serde_json::to_value(&restored).unwrap(),
                serde_json::to_value(&after).unwrap()
            );
            stop(&reopened, &caller).await;
        }
    }
}

#[tokio::test]
async fn agy_compaction_failures_are_honest_and_leave_no_model_turn() {
    for (behavior, message) in [
        ("unsupported", "did not advertise"),
        ("unconfirmed", "unconfirmed"),
        ("failed", "backend compact failed"),
        ("timeout", "timed out"),
    ] {
        let fixture = Fixture::new();
        let host = fixture.open().await;
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let target = create(&fixture, &host, &caller, StorageMode::Memory, behavior).await;
        let before = turn(&host, &caller, &target, "CONTEXT_BEFORE_FAILURE", 1).await;
        request(&host, &caller, &target);
        let activity = finished(&host, &caller, &target).await;
        assert!(
            matches!(&activity.state, CompactionState::Finished { result: CompactionOutcome::Failed { fault } } if fault.message().contains(message)),
            "{behavior}: {:?}",
            activity.state
        );
        if matches!(behavior, "unconfirmed" | "failed") {
            assert_eq!(
                activity.utility_usage[0].usage.unwrap().input_tokens(),
                Some(100)
            );
        }
        let after = crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap();
        assert_eq!(ordinary_history(&after), ordinary_history(&before));
        assert!(
            !after
                .iter()
                .any(|row| matches!(row.item, HistoryItemData::ExternalCompaction { .. }))
        );
        let events = read_log_events(&fixture.log);
        assert_eq!(
            events
                .iter()
                .filter(|event| event["event"] == "session/prompt" && event["text"] == "/compact")
                .count(),
            usize::from(behavior != "unsupported")
        );
        let next = turn(&host, &caller, &target, "AFTER_FAILED_COMPACT", 2).await;
        assert!(
            matches!(&next.last().unwrap().item, HistoryItemData::TurnFinished { terminal } if terminal.outcome == TurnOutcome::Completed)
        );
        stop(&host, &caller).await;
    }
}

#[tokio::test]
async fn agy_compaction_is_exclusive_and_cancellable_without_a_turn() {
    let fixture = Fixture::new();
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&fixture, &host, &caller, StorageMode::Memory, "cancel").await;
    let before = turn(&host, &caller, &target, "CONTEXT_BEFORE_CANCEL", 1).await;
    let operation_id = request(&host, &caller, &target);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !fs::read_to_string(&fixture.log).ok().is_some_and(|text| {
            text.lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .any(|event| event["event"] == "compact_waiting")
        }) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        host.session_state(&caller, &target)
            .unwrap()
            .data
            .active_turn_id
            .is_none()
    );
    let busy = host
        .session_compact(
            &caller,
            CompactRequest {
                target: target.clone(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap_err();
    assert_eq!(busy.kind(), Some(FaultKind::SessionBusy));
    let cancel = host
        .session_compact_cancel(
            &caller,
            CompactCancelRequest {
                target: target.clone(),
                operation_id: OperationId::new().unwrap(),
                target_operation_id: operation_id,
            },
        )
        .unwrap();
    assert!(cancel.result.cancel_claimed);
    let activity = finished(&host, &caller, &target).await;
    assert!(matches!(
        activity.state,
        CompactionState::Finished {
            result: CompactionOutcome::Cancelled
        }
    ));
    let after = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    assert_eq!(ordinary_history(&after), ordinary_history(&before));
    assert!(
        !after
            .iter()
            .any(|row| matches!(row.item, HistoryItemData::ExternalCompaction { .. }))
    );
    assert_eq!(
        read_log_events(&fixture.log)
            .iter()
            .filter(|event| event["event"] == "session/cancel")
            .count(),
        1
    );
    stop(&host, &caller).await;
}

#[tokio::test]
async fn agy_cold_compaction_accepts_command_catalog_after_resume_response() {
    let fixture = Fixture::new();
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(
        &fixture,
        &host,
        &caller,
        StorageMode::Persistent,
        "late_commands",
    )
    .await;
    turn(&host, &caller, &target, "CONTEXT_BEFORE_RESTART", 1).await;
    stop(&host, &caller).await;

    let reopened = fixture.open().await;
    let connection = reopened.connect().unwrap();
    let caller = connection.caller();
    let mut states = reopened.session_states(&caller, &target).unwrap();
    reopened
        .session_load(
            &caller,
            SessionControlRequest {
                target: target.clone(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !reopened
            .session_context(&caller, &target)
            .await
            .unwrap()
            .data
            .history_loaded
        {
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    request(&reopened, &caller, &target);
    let activity = finished(&reopened, &caller, &target).await;
    assert!(
        matches!(
            activity.state,
            CompactionState::Finished {
                result: CompactionOutcome::ExternalCompacted { .. }
            }
        ),
        "{:?}",
        activity.state
    );
    assert!(
        read_log_events(&fixture.log)
            .iter()
            .any(|event| event["event"] == "commands_after_response"
                && event["method"] == "session/resume")
    );
    stop(&reopened, &caller).await;
}
