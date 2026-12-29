use super::*;
use minicore_host_runtime::{
    Text, ToolCallId,
    history::SummaryHistory,
    model::{ModelPartial, ToolCall},
};

fn projection(position: u64, covered: u64, text: &str) -> CompactionProjection {
    CompactionProjection::new(
        position,
        covered,
        SummaryHistory {
            content: Text::new(text),
        },
    )
}
fn raw(entries: &[HistoryEntry]) -> Vec<HistoryItem> {
    entries
        .iter()
        .filter_map(HistoryEntry::runtime_item)
        .collect()
}
fn complete_turn() -> Vec<HistoryEntry> {
    let turn = TurnId::new().unwrap();
    let loop_id = LoopId::new().unwrap();
    vec![
        input(turn.clone(), loop_id),
        response(turn.clone(), loop_id),
        HistoryEntry::TurnFinished {
            remote_delivery: None,
            finished_at: minicore_host_protocol::Timestamp::now(),
            requests: 1,
            tool_rounds: 0,
            model_attempts: vec![1],
            turn_id: turn,
            outcome: TurnOutcome::Completed,
            reason: None,
        },
    ]
}
fn partial_turn() -> Vec<HistoryEntry> {
    let turn = TurnId::new().unwrap();
    let loop_id = LoopId::new().unwrap();
    vec![
        input(turn.clone(), loop_id),
        HistoryEntry::Partial {
            turn_id: turn.clone(),
            loop_id,
            response_index: 0,
            partial: ModelPartial {
                request_index: 0,
                content: vec![AssistantPart::Text("actual unfinished output".into())],
                incomplete_tool_calls: vec![],
                usage: None,
                provider_replay: None,
            },
        },
        HistoryEntry::TurnFinished {
            remote_delivery: None,
            finished_at: minicore_host_protocol::Timestamp::now(),
            requests: 1,
            tool_rounds: 0,
            model_attempts: vec![1],
            turn_id: turn,
            outcome: TurnOutcome::Cancelled,
            reason: None,
        },
    ]
}
fn tool_exchange() -> Vec<HistoryEntry> {
    let turn = TurnId::new().unwrap();
    let loop_id = LoopId::new().unwrap();
    vec![
        input(turn.clone(), loop_id),
        tool_response(turn.clone(), loop_id),
        tool_result(turn, loop_id),
    ]
}
fn append(journal: &mut SessionJournal, entries: Vec<HistoryEntry>) -> SaveRange {
    journal.append_entries(entries).unwrap()
}
fn assert_invalid_file(f: &Fixture, bytes: &[u8]) {
    fs::write(f.history_path(), bytes).unwrap();
    assert!(f.session.read_history().is_err());
    assert!(f.session.open_journal().is_err());
    assert_eq!(read_history_bytes(f.history_path()).unwrap(), bytes);
}

#[test]
fn repeated_compaction_reload_keeps_raw_bytes_and_both_markers() {
    let f = Fixture::new();
    let mut original = tool_exchange();
    original.extend(complete_turn());
    let mut journal = f.session.open_journal().unwrap();
    append(&mut journal, original.clone());
    let first_prefix = read_history_bytes(f.history_path()).unwrap();
    let first = projection(6, 3, "first actual summary fixture").into_entry_with_tokens(None);
    append(&mut journal, vec![first.clone()]);
    let first_compacted = read_history_bytes(f.history_path()).unwrap();
    assert!(first_compacted.starts_with(&first_prefix));
    drop(journal);

    let first_loaded = f.session.read_history().unwrap();
    assert_eq!(first_loaded.runtime_history(), raw(&original));
    assert_eq!(first_loaded.records[6].entry, first);
    let mut journal = f.session.open_journal().unwrap();
    let next = complete_turn();
    original.extend(next.clone());
    append(&mut journal, next);
    let second_prefix = read_history_bytes(f.history_path()).unwrap();
    let second = projection(10, 5, "second summary includes the earlier summary")
        .into_entry_with_tokens(None);
    let range = append(&mut journal, vec![second.clone()]);
    assert_eq!(range, SaveRange { start: 10, end: 11 });
    let second_compacted = read_history_bytes(f.history_path()).unwrap();
    assert!(second_compacted.starts_with(&second_prefix));
    assert!(second_prefix.starts_with(&first_compacted));
    drop(journal);

    let loaded = f.session.read_history().unwrap();
    assert_eq!(loaded.records.len(), 11);
    assert_eq!(loaded.runtime_history(), raw(&original));
    assert_eq!(loaded.records[6].entry, first);
    assert_eq!(loaded.records[10].entry, second);
    assert_eq!(
        loaded
            .records
            .iter()
            .filter(|r| matches!(r.entry, HistoryEntry::Compaction { .. }))
            .count(),
        2
    );
    assert!(loaded.records[6].entry.runtime_item().is_none());
    assert!(loaded.records[6].entry.turn_id().is_none());
    assert_eq!(
        read_history_bytes(f.history_path()).unwrap(),
        second_compacted
    );
}

#[test]
fn current_envelopes_and_literal_summary_remain_exact_when_compaction_is_appended() {
    let f = Fixture::new();
    let mut entries = tool_exchange();
    entries.push(response(TurnId::new().unwrap(), LoopId::new().unwrap()));
    entries.extend(partial_turn());
    entries.extend(complete_turn());
    let mut bytes = Vec::new();
    for (position, entry) in entries.iter().cloned().enumerate() {
        let record = HistoryRecord::new(f.session.id().clone(), position as u64, entry);
        serde_json::to_writer(&mut bytes, &record).unwrap();
        bytes.push(b'\n');
    }
    // A complete current envelope without a newline needs no normalization.
    bytes.pop();
    fs::write(f.history_path(), &bytes).unwrap();
    let loaded = f.session.read_history().unwrap();
    assert_eq!(loaded.runtime_history(), raw(&entries));
    assert!(
        loaded
            .records
            .iter()
            .all(|record| !matches!(record.entry, HistoryEntry::Compaction { .. }))
    );
    let marker = projection(10, 5, "replacement with explicit cumulative coverage")
        .into_entry_with_tokens(None);
    let mut journal = f.session.open_journal().unwrap();
    append(&mut journal, vec![marker.clone()]);
    drop(journal);
    let written = read_history_bytes(f.history_path()).unwrap();
    assert!(written.starts_with(&bytes));
    let loaded = f.session.read_history().unwrap();
    assert!(
        loaded.records[..10]
            .iter()
            .all(|record| record.schema_version == HISTORY_SCHEMA_VERSION)
    );
    assert_eq!(loaded.records[10].schema_version, HISTORY_SCHEMA_VERSION);
    assert_eq!(loaded.runtime_history(), raw(&entries));
    assert_eq!(loaded.records[10].entry, marker);
    assert_eq!(
        f.session.load().unwrap().schema_version,
        SESSION_SCHEMA_VERSION
    );
}

#[test]
fn old_and_unknown_history_versions_fail_without_changes() {
    let f = Fixture::new();
    let prior = complete_turn();
    let prefix = record_bytes(&f.session, prior);
    for version in [0, 1, 2, 4, 999] {
        let mut record = HistoryRecord::new(
            f.session.id().clone(),
            3,
            projection(3, 1, "summary").into_entry_with_tokens(None),
        );
        record.schema_version = version;
        let mut bytes = prefix.clone();
        serde_json::to_writer(&mut bytes, &record).unwrap();
        bytes.push(b'\n');
        assert_invalid_file(&f, &bytes);
    }
}

#[test]
fn marker_fields_are_required_typed_and_strict_without_guessing_coverage() {
    let f = Fixture::new();
    let prefix = record_bytes(&f.session, complete_turn());
    let marker = HistoryRecord::new(
        f.session.id().clone(),
        3,
        projection(3, 1, "summary").into_entry_with_tokens(None),
    );
    let valid = serde_json::to_value(marker).unwrap();
    let mut invalid = Vec::new();
    for field in ["source_position", "covered_items", "summary"] {
        let mut value = valid.clone();
        value["entry"]["data"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        invalid.push(value);
    }
    for coverage in [
        serde_json::json!(-1),
        serde_json::json!(1.5),
        serde_json::Value::Null,
        serde_json::json!("1"),
    ] {
        let mut value = valid.clone();
        value["entry"]["data"]["covered_items"] = coverage;
        invalid.push(value);
    }
    let mut extra = valid;
    extra["entry"]["data"]["invented_anchor"] = serde_json::json!("none");
    invalid.push(extra);
    for value in invalid {
        let mut bytes = prefix.clone();
        serde_json::to_writer(&mut bytes, &value).unwrap();
        bytes.push(b'\n');
        assert_invalid_file(&f, &bytes);
    }
}

#[test]
fn invalid_source_empty_out_of_range_and_nonadvancing_markers_are_rejected_by_projection() {
    let f = Fixture::new();
    let entries = complete_turn();
    let original = raw(&entries);
    let mut journal = f.session.open_journal().unwrap();
    append(&mut journal, entries.clone());
    for candidate in [
        projection(2, 1, "stale"),
        projection(4, 1, "future"),
        projection(3, 0, "zero"),
        projection(3, 3, "out of native range"),
        projection(3, 1, " \n\t"),
    ] {
        assert!(candidate.validate(&original, 3, 0).is_err());
    }
    append(
        &mut journal,
        vec![projection(3, 1, "first").into_entry_with_tokens(None)],
    );
    for covered in [0, 1] {
        let candidate = projection(4, covered, "nonadvancing");
        assert!(candidate.validate(&original, 4, 1).is_err());
    }
    let marker = projection(4, 2, "advancing").into_entry_with_tokens(None);
    append(&mut journal, vec![marker.clone()]);
    drop(journal);
    assert_eq!(f.session.read_history().unwrap().records[4].entry, marker);
}

#[test]
fn cuts_cannot_split_tool_call_results_or_cover_an_unclosed_tail() {
    let entries = tool_exchange();
    let original = raw(&entries);
    let split = projection(3, 2, "would orphan result");
    assert!(split.validate(&original, 3, 0).is_err());

    let mut unclosed = tool_exchange();
    unclosed.pop();
    let missing = projection(2, 2, "cannot assume pending call is old");
    assert!(missing.validate(&raw(&unclosed), 2, 0).is_err());
}

#[test]
fn historical_missing_and_mixed_results_remain_raw_without_fabricated_outcomes() {
    let f = Fixture::new();
    let turn = TurnId::new().unwrap();
    let loop_id = LoopId::new().unwrap();
    let mut assistant = tool_response(turn.clone(), loop_id);
    if let HistoryEntry::Runtime {
        item: HistoryItem::Assistant(item),
        ..
    } = &mut assistant
    {
        item.content.push(AssistantPart::ToolCall(
            ToolCall::new(
                ToolCallId::new("missing-call").unwrap(),
                "read_file".parse().unwrap(),
                serde_json::json!({"path":"unknown.txt"}),
                1,
            )
            .unwrap(),
        ));
    }
    let mut entries = vec![
        input(turn.clone(), loop_id),
        assistant,
        tool_result(turn.clone(), loop_id),
        HistoryEntry::TurnFinished {
            remote_delivery: None,
            finished_at: minicore_host_protocol::Timestamp::now(),
            requests: 1,
            tool_rounds: 1,
            model_attempts: vec![1],
            turn_id: turn,
            outcome: TurnOutcome::Cancelled,
            reason: Some("historical cancellation, tool outcome unknown".into()),
        },
    ];
    // A new native group establishes the end of the historical incomplete one.
    // A reused ToolCallId belongs to the actual new Loop, not the missing group.
    entries.extend(tool_exchange());
    let original = raw(&entries);
    let bytes = record_bytes(&f.session, entries.clone());
    fs::write(f.history_path(), &bytes).unwrap();
    assert_eq!(
        f.session.read_history().unwrap().runtime_history(),
        original
    );
    let candidate = projection(7, 3, "historical missing call is unknown");
    candidate.validate(&original, 7, 0).unwrap();
    let mut journal = f.session.open_journal().unwrap();
    append(
        &mut journal,
        vec![candidate.clone().into_entry_with_tokens(None)],
    );
    drop(journal);
    let loaded = f.session.read_history().unwrap();
    assert_eq!(loaded.runtime_history(), original);
    assert!(
        read_history_bytes(f.history_path())
            .unwrap()
            .starts_with(&bytes)
    );
    assert_eq!(
        loaded.records[7].entry,
        candidate.clone().into_entry_with_tokens(None)
    );
    let projected = candidate.project(&loaded.runtime_history()).unwrap();
    assert_eq!(&projected[1..], &original[3..]);
    assert_eq!(
        projected
            .iter()
            .filter(|item| matches!(item, HistoryItem::ToolResult(_)))
            .count(),
        1
    );
    assert_eq!(
        loaded
            .runtime_history()
            .iter()
            .filter(|item| matches!(item, HistoryItem::ToolResult(_)))
            .count(),
        2
    );
}

#[test]
fn a_later_result_cannot_cross_already_committed_coverage() {
    let f = Fixture::new();
    let turn = TurnId::new().unwrap();
    let loop_id = LoopId::new().unwrap();
    let entries = vec![
        tool_response(turn.clone(), loop_id),
        input(TurnId::new().unwrap(), LoopId::new().unwrap()),
    ];
    let mut journal = f.session.open_journal().unwrap();
    append(&mut journal, entries.clone());
    let candidate = projection(2, 1, "old call with no recorded result");
    candidate.validate(&raw(&entries), 2, 0).unwrap();
    append(
        &mut journal,
        vec![candidate.clone().into_entry_with_tokens(None)],
    );
    drop(journal);
    let mut crossing = entries;
    crossing.push(tool_result(turn, loop_id));
    assert!(candidate.project(&raw(&crossing)).is_err());
}

#[test]
fn coverage_cannot_stop_between_results_in_one_multi_tool_batch() {
    let f = Fixture::new();
    let mut entries = tool_exchange();
    if let HistoryEntry::Runtime {
        item: HistoryItem::Assistant(item),
        ..
    } = &mut entries[1]
    {
        item.content.push(AssistantPart::ToolCall(
            ToolCall::new(
                ToolCallId::new("second-call").unwrap(),
                "read_file".parse().unwrap(),
                serde_json::json!({"path":"second.txt"}),
                1,
            )
            .unwrap(),
        ));
    }
    let mut result = entries[2].clone();
    if let HistoryEntry::Runtime {
        item: HistoryItem::ToolResult(item),
        ..
    } = &mut result
    {
        item.call_id = ToolCallId::new("second-call").unwrap();
    }
    entries.push(result);
    let native = raw(&entries);
    let mut journal = f.session.open_journal().unwrap();
    append(&mut journal, entries.clone());
    for cut in [2, 3] {
        let candidate = projection(4, cut, "must keep both actual results with their calls");
        assert!(candidate.validate(&native, 4, 0).is_err());
    }
    let valid = projection(4, 4, "whole exchange");
    valid.validate(&native, 4, 0).unwrap();
    let marker = valid.into_entry_with_tokens(None);
    append(&mut journal, vec![marker.clone()]);
    drop(journal);
    let loaded = f.session.read_history().unwrap();
    assert_eq!(loaded.runtime_history(), native);
    assert_eq!(loaded.records[4].entry, marker);
}

#[test]
fn nonadjacent_recorded_result_still_cannot_cross_covered_prefix() {
    let mut entries = tool_exchange();
    entries.insert(2, input(TurnId::new().unwrap(), LoopId::new().unwrap()));
    let native = raw(&entries);
    let cut = projection(4, 2, "would leave the actual result without its call");
    assert!(cut.validate(&native, 4, 0).is_err());
}
