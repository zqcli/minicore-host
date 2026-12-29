use super::*;
use crate::storage::CompactionProjection;
use minicore_host_protocol::TurnId;
use minicore_host_runtime::LoopId;
use minicore_host_runtime::{
    UserInput,
    history::{UserHistory, UserMessageKind},
};

fn marker_fixture() -> (tempfile::TempDir, SessionStore, SessionJournal, Vec<u8>) {
    let (temp, session) = fixture();
    let mut journal = session.open_journal().unwrap();
    let inputs = ["original", "retained"]
        .into_iter()
        .map(|text| HistoryEntry::Input {
            received_at: minicore_host_protocol::Timestamp::now(),
            turn_id: TurnId::new().unwrap(),
            message_id: minicore_host_protocol::MessageId::new().unwrap(),
            source: minicore_host_protocol::MessageSource::User {},
            mode: minicore_host_protocol::MessageMode::FollowUp,
            in_reply_to: None,
            user: UserHistory {
                loop_id: LoopId::new().unwrap(),
                kind: UserMessageKind::Prompt,
                input: UserInput::text(text).unwrap(),
            },
        })
        .collect();
    journal.append_entries(inputs).unwrap();
    let prefix = read_owned(&journal);
    (temp, session, journal, prefix)
}

fn compaction_entry() -> HistoryEntry {
    CompactionProjection::new(
        2,
        1,
        SummaryHistory {
            content: Text::new("actual summary fixture"),
        },
    )
    .into_entry_with_tokens(None)
}

#[test]
fn compaction_zero_write_rolls_back_and_allows_retry_once() {
    let (_temp, session, mut journal, prefix) = marker_fixture();
    journal.failure = Some(TestFailure::WritePrefix(0));
    assert!(journal.append_entries(vec![compaction_entry()]).is_err());
    assert_eq!(read_owned(&journal), prefix);
    assert_eq!(
        journal.positions(),
        SavePositions {
            accepted: 2,
            persisted: Some(2)
        }
    );
    let range = journal.append_entries(vec![compaction_entry()]).unwrap();
    assert_eq!(range, SaveRange { start: 2, end: 3 });
    let once = read_owned(&journal);
    assert!(once.starts_with(&prefix));
    drop(journal);
    let loaded = session.read_history().unwrap();
    assert_eq!(loaded.records.len(), 3);
    assert_eq!(loaded.runtime_history().len(), 2);
    assert!(matches!(
        &loaded.records[2].entry,
        HistoryEntry::Compaction {
            source_position: 2,
            covered_items: 1,
            summary,
            ..
        } if summary.content.as_str() == "actual summary fixture"
    ));
}

#[test]
fn compaction_file_sync_failure_rolls_back_tail_and_allows_retry_without_duplicate() {
    let (_temp, session, mut journal, prefix) = marker_fixture();
    journal.failure = Some(TestFailure::FileSync);
    assert!(journal.append_entries(vec![compaction_entry()]).is_err());
    assert_eq!(read_owned(&journal), prefix);
    assert_eq!(journal.positions().persisted, Some(2));
    let range = journal.append_entries(vec![compaction_entry()]).unwrap();
    assert_eq!(range, SaveRange { start: 2, end: 3 });
    let written = read_owned(&journal);
    let readable = decode_history(&written, session.id()).unwrap();
    assert!(matches!(
        readable.records[2].entry,
        HistoryEntry::Compaction {
            covered_items: 1,
            ..
        }
    ));
    assert_eq!(journal.positions().persisted, Some(3));
    assert!(
        journal
            .append_batch(vec![HistoryRecord::new(
                session.id().clone(),
                2,
                CompactionProjection::new(
                    2,
                    1,
                    SummaryHistory {
                        content: Text::new("must not replay")
                    }
                )
                .into_entry_with_tokens(None)
            )])
            .is_err()
    );
    assert_eq!(read_owned(&journal), written);
}

#[test]
fn compaction_partial_write_rolls_back_tail_and_preserves_every_original_byte() {
    let (_temp, session, mut journal, prefix) = marker_fixture();
    let path = session.canonical_path().join("history.jsonl");
    journal.failure = Some(TestFailure::WritePrefix(17));
    assert!(journal.append_entries(vec![compaction_entry()]).is_err());
    assert_eq!(read_owned(&journal), prefix);
    assert_eq!(
        journal.positions(),
        SavePositions {
            accepted: 2,
            persisted: Some(2)
        }
    );
    let range = journal.append_entries(vec![compaction_entry()]).unwrap();
    assert_eq!(range, SaveRange { start: 2, end: 3 });
    drop(journal);
    assert_eq!(session.read_history().unwrap().records.len(), 3);
    assert!(std::fs::read(&path).unwrap().starts_with(&prefix));
}

#[test]
fn compaction_file_replacement_during_sync_poisons_journal_without_repair() {
    let (_temp, session, mut journal, _prefix) = marker_fixture();
    journal.failure = Some(TestFailure::ReplaceFileAfterSync);
    assert!(matches!(
        journal.append_entries(vec![compaction_entry()]),
        Err(StorageError::UncertainWrite)
    ));
    assert_eq!(journal.positions().persisted, Some(2));
    assert!(matches!(
        journal.append_entries(vec![compaction_entry()]),
        Err(StorageError::UncertainWrite)
    ));
    assert_eq!(
        std::fs::read(session.canonical_path().join("history.jsonl")).unwrap(),
        b"replacement"
    );
}
