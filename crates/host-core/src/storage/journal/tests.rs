use super::*;
use crate::storage::testing::{JournalTestExt, LoadedHistoryTestExt};
use crate::storage::{DataRoot, HistoryEntry};
use minicore_host_protocol::{AgentId, SessionOrigin, SessionRef, StorageMode};
use minicore_host_runtime::{Text, history::SummaryHistory};
use std::io::Read;

fn fixture() -> (tempfile::TempDir, SessionStore) {
    let (temp, _, session) = fixture_with_host();
    (temp, session)
}

fn fixture_with_host() -> (tempfile::TempDir, crate::storage::HostStore, SessionStore) {
    let (temp, host, session, record) = crate::storage::test_support::persistent_session();
    session.create(&record).unwrap();
    (temp, host, session)
}

#[test]
fn v3_and_v4_sessions_are_rejected_while_v3_host_and_agent_still_load() {
    let (_temp, host, store) = fixture_with_host();
    let record = store.load().unwrap();
    assert_eq!(record.schema_version, 5);
    let path = store.canonical_path().join("session.json");
    for version in [3, 4] {
        let mut old = serde_json::json!(record);
        old["schema_version"] = serde_json::json!(version);
        if version == 3 {
            old["data"]
                .as_object_mut()
                .unwrap()
                .remove("origin")
                .unwrap();
        }
        let bytes = serde_json::to_vec(&old).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            store.load(),
            Err(StorageError::UnsupportedSchema {
                found,
                supported: 5,
                position: None,
            }) if found == version
        ));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
    assert_eq!(
        host.load_host::<serde_json::Value>()
            .unwrap()
            .schema_version,
        3
    );
    let agent = host.agent(record.agent_id, StorageMode::Persistent);
    assert_eq!(agent.load().unwrap().schema_version, 3);
}

#[test]
fn retired_parent_and_delegation_root_are_rejected_without_rewriting_or_blocking_creator() {
    let (_temp, host, parent) = fixture_with_host();
    let original = parent.load().unwrap();
    let child = host.session(SessionId::new().unwrap(), StorageMode::Persistent);
    let mut record = original.clone();
    record.id = child.id().clone();
    record.data.origin = SessionOrigin::Agent {};
    record.data.created_by_session_id = Some(original.id.clone());
    child.create(&record).unwrap();
    assert_eq!(child.load().unwrap(), record);
    let path = child.canonical_path().join("session.json");
    let current: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(current["schema_version"], 5);
    for field in ["parent", "delegation_root"] {
        assert!(current["data"].get(field).is_none());
        let mut old = current.clone();
        old["data"][field] = serde_json::json!(SessionRef {
            agent_id: original.agent_id.clone(),
            session_id: original.id.clone(),
        });
        let bytes = serde_json::to_vec(&old).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            child.load(),
            Err(StorageError::InvalidObject { reason }) if reason.contains(field)
        ));
        assert_eq!(parent.load().unwrap(), original);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
}

#[test]
fn retired_agent_field_is_rejected_without_rewriting() {
    let (_temp, host, store) = fixture_with_host();
    let original = store.load().unwrap();
    let agent_path = host
        .canonical_path()
        .join("agents")
        .join(format!("{}.json", original.agent_id));
    let mut agent: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&agent_path).unwrap()).unwrap();
    agent["data"]["default_session_id"] = serde_json::json!(SessionId::new().unwrap());
    let bytes = serde_json::to_vec(&agent).unwrap();
    std::fs::write(&agent_path, &bytes).unwrap();
    let source = host.agent(original.agent_id, StorageMode::Persistent);
    assert!(matches!(
        source.load(),
        Err(StorageError::InvalidObject { .. })
    ));
    assert_eq!(std::fs::read(agent_path).unwrap(), bytes);
}

#[test]
fn session_can_rebind_in_place_only_to_an_existing_agent() {
    let (_temp, host, store) = fixture_with_host();
    let original = store.load().unwrap();
    let mut moved = original.clone();
    moved.agent_id = AgentId::new().unwrap();
    moved.data.binding_revision = 1;
    assert!(!store.save_classified(&moved).unwrap_err().is_uncertain());
    assert_eq!(store.load().unwrap(), original);
    let source = host.agent(original.agent_id.clone(), StorageMode::Persistent);
    let target = host.agent(moved.agent_id.clone(), StorageMode::Persistent);
    let mut record = source.load().unwrap();
    record.id = moved.agent_id.clone();
    target.save(&record).unwrap();
    assert!(source.delete_empty().is_err());
    store.save_classified(&moved).unwrap();
    store.sync_dir().unwrap();
    assert_eq!(
        host.discover_all_sessions().unwrap()[store.id()],
        moved.agent_id
    );
    source.delete_empty().unwrap();
    assert!(target.delete_empty().is_err());
    assert_eq!(store.load().unwrap(), moved);
}

#[test]
fn external_recovery_round_trip_preserves_opaque_configuration_order() {
    use serde_json::json;
    let (_temp, store) = fixture();
    let mut session = json!(store.load().unwrap());
    session["data"]["effective_config"]["source"] = json!("agy");
    session["external_recovery"] = json!({
        "scope": "profile-a",
        "reference": {"external_agent":"agy", "session_id":"remote", "resume_domain":"domain"}
    });
    let wire = session.to_string().replace(
        r#""source":"agy""#,
        r#""source":"agy","external_agent":{"z":1,"a":2}"#,
    );
    std::fs::write(store.canonical_path().join("session.json"), wire).unwrap();
    let record = store.load().unwrap();
    let recovery = record.external_recovery.as_ref().unwrap();
    assert_eq!(recovery.scope, "profile-a");
    assert_eq!(
        json!(recovery.reference),
        session["external_recovery"]["reference"]
    );
    store.save(&record).unwrap();
    assert_eq!(store.load().unwrap(), record);
    let wire = std::fs::read_to_string(store.canonical_path().join("session.json")).unwrap();
    assert!(wire.contains(r#""external_agent":{"z":1,"a":2}"#));
}

#[test]
fn invalid_session_metadata_is_rejected_without_rewriting() {
    use serde_json::json;
    let (_temp, store) = fixture();
    let path = store.canonical_path().join("session.json");
    let reject = |value: &serde_json::Value| {
        let bytes = serde_json::to_vec(value).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            store.load(),
            Err(StorageError::InvalidObject { .. })
        ));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    };
    let mut session = json!(store.load().unwrap());
    for field in [
        "origin",
        "binding_revision",
        "external_continuity",
        "prompt_inheritance",
    ] {
        let mut invalid = session.clone();
        invalid["data"]
            .as_object_mut()
            .unwrap()
            .remove(field)
            .unwrap();
        reject(&invalid);
    }
    session["data"]["effective_config"]["source"] = json!("agy");
    let reference = json!({"external_agent":"agy", "session_id":"remote"});
    let mut invalid = session.clone();
    invalid["data"]["external_session"] = reference.clone();
    reject(&invalid);
    session["external_recovery"] = json!({"scope":"", "reference":reference});
    reject(&session);
    session["external_recovery"] = json!({"scope":"profile-a", "reference":reference,
        "binding_revision":7, "route_generation":8});
    reject(&session);
    session["external_recovery"] = json!({"scope":"profile-a", "reference":reference});
    session["external_creation"] = json!({"scope":"profile-a", "source":"agy",
        "turn_id": minicore_host_protocol::TurnId::new().unwrap()});
    reject(&session);
    session.as_object_mut().unwrap().remove("external_recovery");
    session["external_creation"]["scope"] = json!(" ");
    reject(&session);
}

#[test]
fn legacy_delegation_handoff_requires_offline_cleanup_without_changing_native_history() {
    use crate::storage::testing::delegation_records;
    use serde_json::json;

    let (_temp, store) = fixture();
    let records = delegation_records(
        SessionRef {
            agent_id: store.load().unwrap().agent_id,
            session_id: store.id().clone(),
        },
        0,
    );
    let path = store.canonical_path().join("history.jsonl");
    let first = serde_json::to_string(&records[0]).unwrap();
    let mut handoff = json!(records[1]);
    let task = &records[1].delegations[0];
    let old = &mut handoff["delegations"][0];
    old["root"] = json!(task.parent);
    old["outcome"] = json!(task.outcome().unwrap());
    old["terminal_turn_id"] = json!(task.terminal_turn_id().unwrap());
    handoff["entry"]["data"]["source"]["member"] = json!("worker");
    let reject = |row: &serde_json::Value| {
        let bytes = format!("{first}\n{row}\n").into_bytes();
        std::fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            store.read_history(),
            Err(StorageError::InvalidHistory {
                position: FilePosition { line: 2, .. },
                problem: HistoryProblem::InvalidRecord(_),
            })
        ));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    };
    reject(&handoff);
    for field in ["root", "outcome", "terminal_turn_id"] {
        handoff["delegations"][0]
            .as_object_mut()
            .unwrap()
            .remove(field)
            .unwrap();
    }
    reject(&handoff); // The retired source.member alone still blocks the record.
    handoff["entry"]["data"]["source"]
        .as_object_mut()
        .unwrap()
        .remove("member")
        .unwrap();
    std::fs::write(&path, format!("{first}\n{handoff}\n")).unwrap();
    let loaded = store.read_history().unwrap();
    assert_eq!(loaded.next_position, 2);
    assert_eq!(loaded.records[1].delegations[0].terminal, task.terminal);
    assert_eq!(loaded.records, records);
}

#[test]
fn mixed_history_envelopes_retain_execution_and_delivery_across_selection() {
    use minicore_host_protocol::{
        HistoryExecutionOrigin, RemoteDeliveryState, ReplayApiFamily, ReplayOrigin, Timestamp,
        TurnId, TurnOutcome,
    };
    let (_temp, store) = fixture();
    let mut journal = store.open_journal().unwrap();
    let old = HistoryRecord::new(store.id().clone(), 0, HistoryEntry::UtilityUsage);
    let mut finished = HistoryRecord::new(
        store.id().clone(),
        1,
        HistoryEntry::TurnFinished {
            remote_delivery: Some(RemoteDeliveryState::Delivered),
            finished_at: Timestamp::now(),
            requests: 1,
            tool_rounds: 0,
            model_attempts: vec![1],
            turn_id: TurnId::new().unwrap(),
            outcome: TurnOutcome::Completed,
            reason: None,
        },
    );
    finished.execution = Some(HistoryExecutionOrigin {
        agent_id: AgentId::new().unwrap(),
        source: Default::default(),
        usage_scope: Default::default(),
    });
    finished.replay_origin = Some(ReplayOrigin {
        api_family: ReplayApiFamily::Responses,
        provider_id: "provider".into(),
        provider_model: "model".into(),
        compatibility_domain: "domain".into(),
    });
    let selection = HistoryRecord::new(
        store.id().clone(),
        2,
        HistoryEntry::TreeSelected { turn_id: None },
    );
    let records = vec![old, finished, selection];
    journal.append_batch(records.clone()).unwrap();
    drop(journal);
    let loaded = store.read_history().unwrap();
    assert_eq!(loaded.records, records);
    let tree = crate::storage::HistoryTree::from_records(&loaded.records).unwrap();
    assert_eq!(tree.generation(), 3);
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
                remote_delivery: None,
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
