//! Wire-contract fixtures only; these values do not claim actual execution.
use super::*;
use serde_json::{Value, json};

fn session() -> SessionIdentity {
    SessionIdentity {
        host_id: HostId::new().unwrap(),
        host_incarnation: HostIncarnation::new().unwrap(),
        agent_id: AgentId::new().unwrap(),
        session_id: SessionId::new().unwrap(),
    }
}

fn terminal() -> SavedTurnTerminal {
    SavedTurnTerminal {
        position: 9,
        recorded_at: Timestamp::now(),
        terminal: crate::TurnTerminalData {
            finished_at: Timestamp::now(),
            requests: 0,
            tool_rounds: 0,
            model_attempts: Vec::new(),
            outcome: TurnOutcome::Completed,
            reason: None,
        },
    }
}

fn user(position: u64) -> TurnRecordData {
    TurnRecordData::Item(TurnHistoryItemData {
        delegations: Vec::new(),
        position,
        recorded_at: Timestamp::now(),
        response_index: None,
        item: HistoryItemData::Compaction {
            text: "fixture".into(),
            source_position: position,
            covered_items: 1,
            context_tokens: None,
        },
    })
}

fn retained(records: Vec<TurnRecordData>) -> TurnResultSnapshot {
    TurnResultSnapshot {
        session: session(),
        turn_id: TurnId::new().unwrap(),
        origin: TurnResultOrigin::Retained {
            load_id: LoadId::new().unwrap(),
            info: Box::new(TurnStateData {
                history_position: None,
                recorded_at: None,
                finished_at: None,
                state: TurnState::Finished,
                runner_revision: 2,
                config_revision: 1,
                outcome: Some(TurnOutcome::Completed),
                requests: 1,
                tool_rounds: 0,
                phase: None,
                model_retry: None,
                model_attempts: vec![1],
                fault: None,
                cleanup_faults: Vec::new(),
                context_used_tokens: None,
                context_window_tokens: None,
            }),
            config: Box::new(SessionConfig::default()),
            records,
        },
    }
}

fn saved(records: Vec<TurnRecordData>) -> TurnResultSnapshot {
    TurnResultSnapshot {
        session: session(),
        turn_id: TurnId::new().unwrap(),
        origin: TurnResultOrigin::Saved {
            terminal: terminal(),
            records,
        },
    }
}

#[test]
fn retained_and_saved_results_keep_their_distinct_wire_shapes() {
    for fixture in [retained(vec![user(1), user(2)]), saved(vec![user(1)])] {
        let value = serde_json::to_value(&fixture).unwrap();
        let read: TurnResultSnapshot = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(read).unwrap(), value);
        let live = fixture.info().is_some();
        assert_eq!(value["origin"], if live { "retained" } else { "saved" });
        assert_eq!(value.get("load_id").is_some(), live);
        assert_eq!(value.get("info").is_some(), live);
        assert_eq!(value.get("config").is_some(), live);
        assert_eq!(value.get("terminal").is_some(), !live);
        assert_eq!(value["records"][0]["record"], "item");
    }
}

#[test]
fn origin_rejects_externally_tagged_objects() {
    for (fixture, origin) in [
        (saved(Vec::new()), json!({"saved": null})),
        (retained(Vec::new()), json!({"retained": null})),
    ] {
        let mut value = serde_json::to_value(fixture).unwrap();
        value["origin"] = origin;
        assert!(serde_json::from_value::<TurnResultSnapshot>(value).is_err());
    }
}

#[test]
fn origin_rejects_missing_or_mixed_fields() {
    let live = serde_json::to_value(retained(Vec::new())).unwrap();
    let cold: Value = serde_json::to_value(saved(Vec::new())).unwrap();
    for key in ["load_id", "info", "config"] {
        let mut value = live.clone();
        value.as_object_mut().unwrap().remove(key);
        assert!(serde_json::from_value::<TurnResultSnapshot>(value).is_err());
        for extra in [live[key].clone(), Value::Null] {
            let mut value = cold.clone();
            value[key] = extra;
            assert!(serde_json::from_value::<TurnResultSnapshot>(value).is_err());
        }
    }
    for extra in [cold["terminal"].clone(), Value::Null] {
        let mut value = live.clone();
        value["terminal"] = extra;
        assert!(serde_json::from_value::<TurnResultSnapshot>(value).is_err());
    }
    let mut value = cold.clone();
    value.as_object_mut().unwrap().remove("terminal");
    assert!(serde_json::from_value::<TurnResultSnapshot>(value).is_err());
    let mut value = cold;
    value["origin"] = json!("retained");
    assert!(serde_json::from_value::<TurnResultSnapshot>(value).is_err());
}

#[test]
fn results_reject_unknown_top_level_fields() {
    for fixture in [retained(Vec::new()), saved(Vec::new())] {
        let mut value = serde_json::to_value(fixture).unwrap();
        value["unexpected"] = json!(true);
        assert!(serde_json::from_value::<TurnResultSnapshot>(value).is_err());
    }
}

#[test]
fn saved_terminal_must_follow_the_last_record() {
    for position in [4, 3] {
        let mut value = serde_json::to_value(saved(vec![user(1), user(4)])).unwrap();
        value["terminal"]["position"] = json!(position);
        assert!(serde_json::from_value::<TurnResultSnapshot>(value).is_err());
    }
}

#[test]
fn items_cannot_wrap_partials_or_terminals() {
    let partial = ModelPartialData {
        content: Vec::new(),
        incomplete_tool_calls: Vec::new(),
        usage: None,
    };
    let record = TurnRecordData::Partial(TurnPartialData {
        position: 1,
        recorded_at: Timestamp::now(),
        response_index: 0,
        partial: partial.clone(),
    });
    for fixture in [retained(vec![record.clone()]), saved(vec![record])] {
        let value = serde_json::to_value(fixture).unwrap();
        let read: TurnResultSnapshot = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(read.partials().len(), 1);
        for item in [
            HistoryItemData::Partial {
                partial: partial.clone(),
            },
            HistoryItemData::TurnFinished {
                terminal: terminal().terminal,
                remote_delivery: None,
            },
        ] {
            let mut invalid = value.clone();
            invalid["records"][0] = json!(TurnRecordData::Item(TurnHistoryItemData {
                delegations: Vec::new(),
                position: 1,
                recorded_at: Timestamp::now(),
                response_index: Some(0),
                item,
            }));
            assert!(serde_json::from_value::<TurnResultSnapshot>(invalid).is_err());
        }
    }
}

#[test]
fn records_must_be_strictly_ordered_by_position() {
    for positions in [[2, 1], [3, 3]] {
        let fixture = saved(positions.into_iter().map(user).collect());
        let value = serde_json::to_value(&fixture).unwrap();
        assert!(serde_json::from_value::<TurnResultSnapshot>(value).is_err());
    }
}

#[test]
fn accessors_split_records_without_reordering() {
    let result = retained(vec![user(1), user(4)]);
    assert_eq!(result.history().len(), 2);
    assert!(result.partials().is_empty());
    assert_eq!(result.identity().load_id.as_ref(), result.load_id());
    assert!(saved(Vec::new()).identity().load_id.is_none());
}
