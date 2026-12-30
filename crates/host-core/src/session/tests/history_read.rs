use super::*;
use crate::storage::testing::JournalTestExt as _;
use crate::storage::testing::read_history_bytes;

async fn read(fixture: &Fixture) -> Vec<HistoryItemData> {
    fixture
        .session
        .history_read(
            &fixture.connection.caller(),
            &HistoryReadRequest {
                anchor_turn_id: None,
                direction: minicore_host_protocol::HistoryDirection::Forward,
                cursor: None,
                limit: 100,
            },
        )
        .await
        .unwrap()
        .data
        .items
        .into_iter()
        .map(|row| row.item)
        .collect()
}

#[tokio::test]
async fn pending_partial_read_does_not_confirm_its_save() {
    let gates = (0..3)
        .map(|_| Arc::new(Semaphore::new(0)))
        .collect::<Vec<_>>();
    let (entered, mut saves) = mpsc::unbounded_channel();
    let fixture = setup(
        Arc::new(Resources {
            model: model(vec![vec![ModelEvent::text_delta(
                "unfinished pending content",
            )]]),
            tools: ToolSet::default(),
        }),
        |inner| {
            Arc::new(GatedJournal {
                inner,
                gates: Mutex::new(gates.iter().cloned().collect()),
                entered,
                count: AtomicUsize::new(0),
            })
        },
    );
    send(&fixture, "input");
    assert_eq!(saves.recv().await, Some(0));
    gates[0].add_permits(1);
    assert_eq!(saves.recv().await, Some(1));
    let items = read(&fixture).await;
    assert!(matches!(
        &items[..],
        [
            HistoryItemData::User { .. },
            HistoryItemData::Partial { .. }
        ]
    ));
    {
        let state = fixture.session.state.lock().unwrap();
        assert!(state.transcript.flushed_position < state.transcript.position);
        assert!(matches!(
            &state.transcript.runtime_items[..],
            [HistoryItem::User(_)]
        ));
    }
    assert_eq!(records(&fixture).len(), 1, "partial has not been written");
    gates[1].add_permits(1);
    assert_eq!(saves.recv().await, Some(2));
    assert_eq!(
        serde_json::to_value(&read(&fixture).await[..items.len()]).unwrap(),
        serde_json::to_value(&items).unwrap()
    );
    gates[2].add_permits(1);
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    assert_single_terminal(&fixture, TurnOutcome::Failed, 1);
    assert_eq!(
        serde_json::to_value(&read(&fixture).await[..items.len()]).unwrap(),
        serde_json::to_value(items).unwrap()
    );
}

#[tokio::test]
async fn failed_partial_read_and_resume_reload_keep_consistent_history() {
    use crate::backend::TestAppendFault::{FullWrite, NoWrite};
    for failure in [NoWrite, FullWrite] {
        let model = model(vec![vec![ModelEvent::text_delta("failed save partial")]]);
        let (fixture, backend) = failure_setup(
            model.clone(),
            ToolSet::default(),
            vec![None, Some(failure), Some(failure)],
        );
        send(&fixture, "input");
        until_blocked(&fixture).await;
        let bytes =
            read_history_bytes(fixture.store.canonical_path().join("history.jsonl")).unwrap();
        let before = serde_json::to_value(read(&fixture).await).unwrap();
        assert_eq!(before.as_array().unwrap().len(), 3);
        assert_eq!(before[1]["kind"], "partial");
        assert_eq!(
            fixture
                .session
                .state
                .lock()
                .unwrap()
                .lifecycle
                .block_reason
                .as_ref()
                .unwrap()
                .kind(),
            Some(FaultKind::SessionHistoryWriteFailed)
        );
        assert_eq!(backend.appends.load(Ordering::SeqCst), 3);
        assert_eq!(
            read_history_bytes(fixture.store.canonical_path().join("history.jsonl")).unwrap(),
            bytes
        );
        fixture
            .session
            .resume(&fixture.connection.caller())
            .unwrap();
        until(&fixture, |state| state.lifecycle.block_reason.is_none()).await;
        let after = read(&fixture).await;
        assert_eq!(after.len(), 3);
        assert!(matches!(&after[0], HistoryItemData::User { .. }));
        assert!(matches!(&after[1], HistoryItemData::Partial { .. }));
        assert!(matches!(&after[2], HistoryItemData::TurnFinished { .. }));
        assert_eq!(records(&fixture).len(), 3);
        assert_eq!(backend.appends.load(Ordering::SeqCst), 4);
        assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    }
}

fn seed_cold_turns(count: usize, reason: Option<String>) -> (Fixture, Arc<JournalHistory>) {
    let mut backend = None;
    let fixture = setup(
        Arc::new(Resources {
            model: model(Vec::new()),
            tools: ToolSet::default(),
        }),
        |journal| {
            backend = Some(journal.clone());
            journal
        },
    );
    fixture
        .store
        .open_journal()
        .unwrap()
        .append_entries(
            (0..count)
                .map(|_| HistoryEntry::TurnFinished {
                    remote_delivery: None,
                    turn_id: TurnId::new().unwrap(),
                    finished_at: Timestamp::now(),
                    requests: 0,
                    tool_rounds: 0,
                    model_attempts: Vec::new(),
                    outcome: TurnOutcome::Completed,
                    reason: reason.clone(),
                })
                .collect(),
        )
        .unwrap();
    (fixture, backend.unwrap())
}

async fn cold_page(
    fixture: &Fixture,
    direction: HistoryDirection,
    cursor: Option<String>,
    limit: u64,
) -> HistoryPageData<HistoryRecordData> {
    fixture
        .session
        .history_read(
            &fixture.connection.caller(),
            &HistoryReadRequest {
                anchor_turn_id: None,
                direction,
                cursor,
                limit,
            },
        )
        .await
        .unwrap()
        .data
}

#[tokio::test]
async fn turn_anchor_pages_from_each_edge_of_a_multi_record_turn() {
    let fixture = setup(
        Arc::new(Resources {
            model: model(vec![
                final_events("a"),
                final_events("b"),
                final_events("c"),
            ]),
            tools: ToolSet::default(),
        }),
        |journal| journal,
    );
    for (i, prompt) in ["first", "middle", "last"].into_iter().enumerate() {
        send(&fixture, prompt);
        until(&fixture, |s| {
            s.runner.completed.len() == i + 1 && s.runner.active.is_none()
        })
        .await;
    }
    let caller = fixture.connection.caller();
    let session = &fixture.session;
    let rows = records(&fixture);
    let turn = rows[3].entry.turn_id().unwrap();
    for (direction, first, second) in [
        (HistoryDirection::Forward, 3..5, 5..7),
        (HistoryDirection::Backward, 4..6, 2..4),
    ] {
        let mut request = HistoryReadRequest {
            anchor_turn_id: Some(turn.clone()),
            direction,
            cursor: None,
            limit: 2,
        };
        let page = session.history_read(&caller, &request).await.unwrap().data;
        assert_eq!(page.upper_bound, 9);
        assert!(page.items.iter().map(|r| r.position).eq(first));
        assert!(page.items.iter().all(|r| r.turn_id.as_ref() == Some(turn)));
        request.cursor = Some(page.next_cursor.unwrap());
        let error = session.history_read(&caller, &request).await.unwrap_err();
        assert_eq!(error.kind(), Some(FaultKind::SessionHistoryCursorInvalid));
        request.anchor_turn_id = None;
        let page = session.history_read(&caller, &request).await.unwrap().data;
        assert_eq!(page.upper_bound, 9);
        assert!(page.items.iter().map(|r| r.position).eq(second));
    }
}

#[tokio::test]
async fn cold_turn_anchor_prefetches_and_rejects_an_inactive_turn_after_branch_selection() {
    let (fixture, backend) = seed_cold_turns(8, None);
    let caller = fixture.connection.caller();
    let session = &fixture.session;
    let rows = records(&fixture);
    let request = HistoryReadRequest {
        anchor_turn_id: rows[5].entry.turn_id().cloned(),
        direction: HistoryDirection::Backward,
        cursor: None,
        limit: 2,
    };
    let page = session.history_read(&caller, &request).await.unwrap().data;
    assert_eq!(page.upper_bound, 8);
    assert!(page.items.iter().map(|r| r.position).eq(4..6));
    let continuation = HistoryReadRequest {
        cursor: Some(page.next_cursor.unwrap()),
        anchor_turn_id: None,
        ..request.clone()
    };
    let next = session.history_read(&caller, &continuation).await.unwrap();
    assert_eq!(next.data.upper_bound, 8);
    assert!(next.data.items.iter().map(|r| r.position).eq(2..4));
    assert_eq!(backend.cold_native_reads(), 1);
    session
        .tree_select(
            &caller,
            SessionTreeSelectRequest {
                binding: BindingExpectation::Current {},
                anchor: rows[1]
                    .entry
                    .turn_id()
                    .cloned()
                    .map(minicore_host_protocol::SessionTreeAnchor::Turn),
                edit_prompt: false,
            },
        )
        .await
        .unwrap();
    let stale = session
        .history_read(&caller, &continuation)
        .await
        .unwrap_err();
    assert_eq!(stale.kind(), Some(FaultKind::SessionHistoryCursorInvalid));
    let missing = session.history_read(&caller, &request).await.unwrap_err();
    assert_eq!(missing.kind(), Some(FaultKind::SessionTurnNotFound));
    assert_eq!(missing.message(), "Turn is not on the active history route");
}

#[tokio::test]
async fn automation_history_bounds_encoded_bytes_from_each_edge_without_skipping_rows() {
    let (fixture, _) = seed_cold_turns(5, Some("\n".repeat(150 * 1024)));
    let connection = automation_connection(&fixture);
    let caller = connection.caller();
    for direction in [HistoryDirection::Forward, HistoryDirection::Backward] {
        let mut request = HistoryReadRequest {
            anchor_turn_id: None,
            direction,
            cursor: None,
            limit: 5,
        };
        let expected = match direction {
            HistoryDirection::Forward => [0..2, 2..4, 4..5],
            HistoryDirection::Backward => [3..5, 1..3, 0..1],
        };
        for positions in expected {
            let (page, cursor) = fixture
                .session
                .history_read_with_cursor(&caller, &request)
                .await
                .unwrap();
            assert!(serde_json::to_vec(&page).unwrap().len() <= 768 * 1024);
            assert_eq!(page.data.upper_bound, 5);
            assert!(page.data.items.iter().map(|r| r.position).eq(positions));
            assert_eq!(
                page.data.next_cursor,
                cursor.after(page.data.items.len()).unwrap()
            );
            request.cursor = page.data.next_cursor;
        }
        assert!(request.cursor.is_none());
    }
}

#[tokio::test]
async fn oversized_history_record_is_an_explicit_error_only_for_automation() {
    let (fixture, _) = seed_cold_turns(1, Some("x".repeat(768 * 1024)));
    let connection = automation_connection(&fixture);
    let request = HistoryReadRequest {
        anchor_turn_id: None,
        direction: HistoryDirection::Forward,
        cursor: None,
        limit: 1,
    };
    let fault = fixture
        .session
        .history_read(&connection.caller(), &request)
        .await
        .unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryLoadFailed));
    assert_eq!(read(&fixture).await.len(), 1);
}

#[tokio::test]
async fn cold_history_prefetch_reads_the_adjacent_window_in_both_directions() {
    let count = 600;
    let (fixture, backend) = seed_cold_turns(count, None);

    for direction in [HistoryDirection::Forward, HistoryDirection::Backward] {
        for limit in [100, 256] {
            let reads = backend.cold_native_reads();
            let mut boundary = match direction {
                HistoryDirection::Forward => 0,
                HistoryDirection::Backward => count,
            };
            let mut cursor = None;
            loop {
                let page = cold_page(&fixture, direction, cursor, limit as u64).await;
                let expected = match direction {
                    HistoryDirection::Forward => boundary..(boundary + limit).min(count),
                    HistoryDirection::Backward => boundary.saturating_sub(limit)..boundary,
                };
                boundary = match direction {
                    HistoryDirection::Forward => expected.end,
                    HistoryDirection::Backward => expected.start,
                };
                assert_eq!(page.upper_bound, count as u64);
                assert!(
                    page.items
                        .iter()
                        .map(|r| r.position)
                        .eq(expected.map(|n| n as u64))
                );
                cursor = page.next_cursor;
                if cursor.is_none() {
                    break;
                }
            }
            let native_reads = backend.cold_native_reads() - reads;
            eprintln!(
                "{direction:?} {limit}, {count} records: {native_reads} native history reads"
            );
            assert_eq!(native_reads, 2, "{direction:?} {limit}");
        }
    }
}

#[tokio::test]
async fn cold_history_partial_consumption_keeps_its_cursor_and_route() {
    let (fixture, _) = seed_cold_turns(8, None);
    let caller = fixture.connection.caller();
    let read = |cursor| HistoryReadRequest {
        anchor_turn_id: None,
        direction: HistoryDirection::Forward,
        cursor,
        limit: 4,
    };
    let (first, bounds) = fixture
        .session
        .history_read_with_cursor(&caller, &read(None))
        .await
        .unwrap();
    let anchor = first.data.items[0].turn_id.clone();
    // inspect may return only a prefix of the owner's page. The next cursor
    // still starts at the consumed position, not at the prefetch boundary.
    let cursor = bounds.after(2).unwrap();
    let next = fixture
        .session
        .history_read(&caller, &read(cursor.clone()))
        .await
        .unwrap()
        .data;
    assert!(next.items.iter().map(|row| row.position).eq(2..6));

    fixture
        .session
        .tree_select(
            &caller,
            SessionTreeSelectRequest {
                binding: BindingExpectation::Current {},
                anchor: anchor.map(minicore_host_protocol::SessionTreeAnchor::Turn),
                edit_prompt: false,
            },
        )
        .await
        .unwrap();
    let fault = fixture
        .session
        .history_read(&caller, &read(cursor))
        .await
        .unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryCursorInvalid));
    let branch = fixture
        .session
        .history_read(&caller, &read(None))
        .await
        .unwrap()
        .data;
    assert!(branch.items.iter().map(|row| row.position).eq(0..1));
    assert!(branch.next_cursor.is_none());
}

#[tokio::test]
async fn cold_history_reads_full_requested_page_when_prefetch_exceeds_byte_budget() {
    let (fixture, backend) = seed_cold_turns(4, Some("x".repeat(1024 * 1024)));
    let first = cold_page(&fixture, HistoryDirection::Forward, None, 1).await;
    let next = cold_page(&fixture, HistoryDirection::Forward, first.next_cursor, 2).await;
    assert!(next.items.iter().map(|row| row.position).eq(1..3));
    assert!(next.next_cursor.is_some());
    assert_eq!(backend.cold_native_reads(), 2);
}

#[tokio::test]
async fn cold_usage_returns_only_missing_records_but_validates_the_entire_journal() {
    let (fixture, _) = seed_cold_turns(600, None);
    let old_tail = fixture.store.read_history().unwrap().records;
    let last_turn = old_tail.last().unwrap().entry.turn_id().cloned();
    fixture
        .store
        .open_journal()
        .unwrap()
        .append_entries(vec![HistoryEntry::TreeSelected { turn_id: last_turn }])
        .unwrap();

    let pending = fixture
        .session
        .usage_cold_records(598)
        .await
        .unwrap()
        .unwrap();
    eprintln!(
        "600 owned usage records, 598 already ingested: {} records offered to the ledger",
        pending.len()
    );
    assert_eq!(
        pending,
        old_tail[598..]
            .iter()
            .map(|r| crate::usage::UsageRecordFact::extract(r).unwrap())
            .collect::<Vec<_>>()
    );
    assert!(
        fixture
            .session
            .usage_cold_records(600)
            .await
            .unwrap()
            .unwrap()
            .is_empty()
    );

    // An indexed position cannot prove the source still validates.
    std::fs::write(
        fixture.store.canonical_path().join("history.jsonl"),
        b"{corrupt\n",
    )
    .unwrap();
    let err = fixture.session.usage_cold_records(600).await.unwrap_err();
    assert_eq!(err.kind(), Some(FaultKind::SessionHistoryLoadFailed));
}
