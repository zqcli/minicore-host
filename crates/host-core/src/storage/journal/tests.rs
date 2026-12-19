use super::*;
use crate::storage::{AgentData, AgentRecord, DataRoot, HostRecord, SessionData, SessionRecord};
use minicore_host_protocol::{AgentConfig, AgentId, HostId, SessionConfig, StorageMode};
use minicore_host_runtime::{Text, history::SummaryHistory};
use std::io::Read;

fn fixture() -> (tempfile::TempDir, SessionStore) {
    let temp = tempfile::tempdir().unwrap();
    let root = DataRoot::acquire(temp.path().join("host")).unwrap();
    let host = root.host(HostId::new().unwrap());
    host.save_host(&HostRecord::new(
        host.id().clone(),
        serde_json::json!({"test":true}),
        1,
    ))
    .unwrap();
    let agent = host.agent(AgentId::new().unwrap(), StorageMode::Persistent);
    agent
        .save(&AgentRecord::new(
            agent.id().clone(),
            host.id().clone(),
            AgentData {
                configuration: crate::storage::AgentConfiguration::Inline {
                    name: "test".into(),
                    config: AgentConfig::default(),
                },
                mode: StorageMode::Persistent,
                config_revision: 1,
                default_session_id: None,
            },
        ))
        .unwrap();
    let session = agent
        .session(SessionId::new().unwrap(), StorageMode::Persistent)
        .unwrap();
    session
        .create(&SessionRecord::new(
            session.id().clone(),
            agent.id().clone(),
            SessionData {
                tree_parent: None,
                forked_from: None,
                inherited_history_len: 0,
                created_at: minicore_host_protocol::Timestamp::now(),
                last_activity_at: minicore_host_protocol::Timestamp::now(),
                title: None,
                first_user_preview: None,
                last_outcome: None,
                mode: StorageMode::Persistent,
                agent_config_revision: 1,
                config_revision: 1,
                effective_config: SessionConfig::default(),
                prompt_inheritance: Default::default(),
                parent: None,
                delegation_root: None,
                closed: None,
                external_session: None,
                external_context: None,
            },
        ))
        .unwrap();
    (temp, session)
}
fn entry(text: &str) -> HistoryEntry {
    HistoryEntry::Compaction {
        source_position: 0,
        covered_items: 0,
        summary: SummaryHistory {
            content: Text::new(text),
        },
        context_tokens: None,
    }
}

// Windows byte-range locks prevent unrelated handles from reading a writer's
// file. Inspect the actual owned file without releasing the lease or disturbing
// its cursor; accepted/persisted assertions still observe real stored bytes.
fn read_owned(journal: &SessionJournal) -> Vec<u8> {
    let backend = &journal.backend;
    let mut file = &*backend.file;
    let position = file.stream_position().unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).unwrap();
    file.seek(SeekFrom::Start(position)).unwrap();
    bytes
}

#[test]
fn failed_zero_byte_write_rolls_back_and_allows_next_append() {
    let (_temp, session) = fixture();
    let mut journal = session.open_journal().unwrap();
    journal.failure = Some(TestFailure::WritePrefix(0));
    assert!(journal.append_entries(vec![entry("failed")]).is_err());
    assert_eq!(
        journal.positions(),
        SavePositions {
            accepted: 0,
            persisted: Some(0)
        }
    );
    assert!(read_owned(&journal).is_empty());
    let range = journal.append_entries(vec![entry("succeeded")]).unwrap();
    assert_eq!(range, SaveRange { start: 0, end: 1 });
    drop(journal);
    assert_eq!(session.read_history().unwrap().records.len(), 1);
}
#[test]
fn failed_sync_rolls_back_tail_and_allows_retry_without_duplicate() {
    let (_temp, session) = fixture();
    let mut journal = session.open_journal().unwrap();
    journal.failure = Some(TestFailure::FileSync);
    assert!(journal.append_entries(vec![entry("unsynced")]).is_err());
    assert!(read_owned(&journal).is_empty());
    assert_eq!(
        journal.positions(),
        SavePositions {
            accepted: 0,
            persisted: Some(0)
        }
    );
    let range = journal.append_entries(vec![entry("retried")]).unwrap();
    assert_eq!(range, SaveRange { start: 0, end: 1 });
    assert_eq!(
        decode_history(&read_owned(&journal), session.id())
            .unwrap()
            .records
            .len(),
        1
    );
    assert_eq!(journal.positions().persisted, Some(1));
}
#[test]
fn partial_write_rolls_back_tail_and_preserves_confirmed_prefix() {
    let (_temp, session) = fixture();
    let path = session.canonical_path().join("history.jsonl");
    let mut journal = session.open_journal().unwrap();
    journal
        .append_entries(vec![entry("first confirmed")])
        .unwrap();
    let original = read_owned(&journal);
    journal.failure = Some(TestFailure::WritePrefix(17));
    assert!(journal.append_entries(vec![entry("second range")]).is_err());
    assert_eq!(read_owned(&journal), original);
    assert_eq!(
        journal.positions(),
        SavePositions {
            accepted: 1,
            persisted: Some(1)
        }
    );
    let range = journal.append_entries(vec![entry("third range")]).unwrap();
    assert_eq!(range, SaveRange { start: 1, end: 2 });
    drop(journal);
    assert_eq!(session.read_history().unwrap().records.len(), 2);
    assert!(std::fs::read(&path).unwrap().starts_with(&original));
}
#[test]
fn append_batch_rejects_noncontiguous_positions_and_wrong_session_without_poisoning() {
    let (_temp, session) = fixture();
    let mut journal = session.open_journal().unwrap();
    assert_eq!(
        journal.append_batch(Vec::new()).unwrap(),
        SaveRange { start: 0, end: 0 }
    );
    assert!(matches!(
        journal.append_batch(vec![HistoryRecord::new(
            session.id().clone(),
            1,
            entry("skipped position"),
        )]),
        Err(StorageError::InvalidHistory {
            problem: HistoryProblem::UnexpectedPosition {
                expected: 0,
                found: 1
            },
            ..
        })
    ));
    assert!(matches!(
        journal.append_batch(vec![HistoryRecord::new(
            SessionId::new().unwrap(),
            0,
            entry("wrong session"),
        )]),
        Err(StorageError::InvalidHistory {
            problem: HistoryProblem::WrongSession,
            ..
        })
    ));
    let range = journal
        .append_batch(vec![HistoryRecord::new(
            session.id().clone(),
            0,
            entry("valid"),
        )])
        .unwrap();
    assert_eq!(range, SaveRange { start: 0, end: 1 });
    assert!(matches!(
        journal.append_batch(vec![HistoryRecord::new(
            session.id().clone(),
            0,
            entry("duplicate"),
        )]),
        Err(StorageError::InvalidHistory {
            problem: HistoryProblem::DuplicatePosition {
                expected: 1,
                found: 0
            },
            ..
        })
    ));
}

#[test]
fn file_replacement_during_sync_poisons_journal_and_preserves_disk() {
    let (_temp, session) = fixture();
    let path = session.canonical_path().join("history.jsonl");
    let mut journal = session.open_journal().unwrap();
    journal.failure = Some(TestFailure::ReplaceFileAfterSync);
    assert!(matches!(
        journal.append_entries(vec![entry("accepted")]),
        Err(StorageError::UncertainWrite)
    ));
    assert_eq!(journal.positions().persisted, Some(0));
    assert_eq!(std::fs::read(path).unwrap(), b"replacement");
    assert!(matches!(
        journal.append_entries(vec![entry("poisoned")]),
        Err(StorageError::UncertainWrite)
    ));
}
#[test]
fn directory_replacement_during_sync_cannot_be_confirmed() {
    let (_temp, session) = fixture();
    let mut journal = session.open_journal().unwrap();
    journal.failure = Some(TestFailure::ReplaceDirectoryAfterSync);
    #[cfg(unix)]
    {
        assert!(matches!(
            journal.append_entries(vec![entry("accepted")]),
            Err(StorageError::UncertainWrite)
        ));
        assert_eq!(journal.positions().persisted, Some(0));
        assert_eq!(
            std::fs::read(session.canonical_path().join("history.jsonl")).unwrap(),
            b"replacement"
        );
        assert!(matches!(
            journal.append_entries(vec![entry("poisoned")]),
            Err(StorageError::UncertainWrite)
        ));
    }
    #[cfg(windows)]
    {
        // The hook must observe the OS rejecting the directory replacement.
        journal.append_entries(vec![entry("accepted")]).unwrap();
        assert_eq!(journal.positions().persisted, Some(1));
        assert_eq!(
            decode_history(&read_owned(&journal), session.id())
                .unwrap()
                .records
                .len(),
            1
        );
    }
}

mod compaction;

mod lease;

#[test]
fn tree_routes_restore_branch_local_compaction_and_preserve_all_bytes() {
    use minicore_host_protocol::{
        MessageId, MessageMode, MessageSource, Timestamp, TurnId, TurnOutcome,
    };
    use minicore_host_runtime::{LoopId, UserHistory, UserInput, UserMessageKind};
    let (_temp, store) = fixture();
    let mut journal = store.open_journal().unwrap();
    let first = TurnId::new().unwrap();
    let second = TurnId::new().unwrap();
    let third = TurnId::new().unwrap();
    let turn = |id: &TurnId, text: &str| {
        vec![
            HistoryEntry::Input {
                received_at: Timestamp::now(),
                turn_id: id.clone(),
                message_id: MessageId::new().unwrap(),
                source: MessageSource::User {},
                mode: MessageMode::FollowUp,
                in_reply_to: None,
                user: UserHistory {
                    loop_id: LoopId::new().unwrap(),
                    kind: UserMessageKind::Prompt,
                    input: UserInput::text(text).unwrap(),
                },
            },
            HistoryEntry::TurnFinished {
                finished_at: Timestamp::now(),
                requests: 0,
                tool_rounds: 0,
                model_attempts: Vec::new(),
                turn_id: id.clone(),
                outcome: TurnOutcome::Completed,
                reason: None,
            },
        ]
    };
    journal.append_entries(turn(&first, "A")).unwrap();
    journal.append_entries(turn(&second, "B")).unwrap();
    journal
        .append_entries(vec![HistoryEntry::Compaction {
            source_position: 4,
            covered_items: 2,
            context_tokens: None,
            summary: minicore_host_runtime::SummaryHistory {
                content: Text::new("summary AB"),
            },
        }])
        .unwrap();
    let before = read_owned(&journal);
    journal
        .append_entries(vec![HistoryEntry::TreeSelected {
            turn_id: Some(first.clone()),
        }])
        .unwrap();
    journal.append_entries(turn(&third, "C")).unwrap();
    journal
        .append_entries(vec![HistoryEntry::Compaction {
            source_position: 8,
            covered_items: 2,
            context_tokens: None,
            summary: minicore_host_runtime::SummaryHistory {
                content: Text::new("summary AC"),
            },
        }])
        .unwrap();
    assert!(read_owned(&journal).starts_with(&before));
    drop(journal);
    let loaded = store.read_history().unwrap();
    assert_eq!(loaded.runtime_history().len(), 3); // all actual records remain
    let tree = crate::storage::HistoryTree::from_records(&loaded.records).unwrap();
    assert_eq!(tree.route(), &[0, 1, 6, 7, 8]);
    assert!(matches!(
        &loaded.records[8].entry,
        HistoryEntry::Compaction { source_position: 8, covered_items: 2, summary, .. }
            if summary.content.as_str() == "summary AC"
    ));
    let mut journal = store.open_journal().unwrap();
    journal
        .append_entries(vec![HistoryEntry::TreeSelected {
            turn_id: Some(second),
        }])
        .unwrap();
    drop(journal);
    let loaded = store.read_history().unwrap();
    let tree = crate::storage::HistoryTree::from_records(&loaded.records).unwrap();
    assert_eq!(tree.route(), &[0, 1, 2, 3, 4]);
    assert!(matches!(
        &loaded.records[4].entry,
        HistoryEntry::Compaction { source_position: 4, covered_items: 2, summary, .. }
            if summary.content.as_str() == "summary AB"
    ));
    let mut journal = store.open_journal().unwrap();
    journal
        .append_entries(vec![HistoryEntry::TreeSelected {
            turn_id: Some(first),
        }])
        .unwrap();
    drop(journal);
    let loaded = store.read_history().unwrap();
    let tree = crate::storage::HistoryTree::from_records(&loaded.records).unwrap();
    assert_eq!(tree.route(), &[0, 1]);
    assert!(matches!(
        &loaded.records[0].entry,
        HistoryEntry::Input { user, .. } if user.input.as_text() == "A"
    ));
}

#[test]
fn runtime_summary_entry_is_rejected_on_write_read_and_projection() {
    use minicore_host_protocol::TurnId;
    use minicore_host_runtime::history::HistoryItem;
    let (_temp, store) = fixture();
    let summary = SummaryHistory {
        content: Text::new("nested summary"),
    };
    let bad_item = HistoryItem::Summary(summary.clone());
    assert!(crate::HistoryItemData::try_from(&bad_item).is_err());
    let bad_entry = HistoryEntry::Runtime {
        turn_id: TurnId::new().unwrap(),
        response_index: 0,
        item: bad_item,
    };
    let mut journal = store.open_journal().unwrap();
    let write_err = journal.append_entries(vec![bad_entry.clone()]).unwrap_err();
    assert!(matches!(
        write_err,
        StorageError::InvalidHistory {
            problem: HistoryProblem::InvalidRecord(_),
            ..
        }
    ));
    assert_eq!(
        journal.positions(),
        SavePositions {
            accepted: 0,
            persisted: Some(0),
        }
    );
    assert!(read_owned(&journal).is_empty());
    drop(journal);

    let bad_record = HistoryRecord::new(store.id().clone(), 0, bad_entry);
    let line = format!("{}\n", serde_json::to_string(&bad_record).unwrap());
    std::fs::write(store.canonical_path().join("history.jsonl"), line).unwrap();
    let read_err = store.read_history().unwrap_err();
    assert!(matches!(
        read_err,
        StorageError::InvalidHistory {
            problem: HistoryProblem::InvalidRecord(_),
            ..
        }
    ));
}
