use super::*;
use crate::storage::testing::read_history_bytes;

async fn read(fixture: &Fixture) -> Vec<HistoryItemData> {
    fixture
        .session
        .history_read(
            &fixture.connection.caller(),
            &HistoryReadRequest {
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
