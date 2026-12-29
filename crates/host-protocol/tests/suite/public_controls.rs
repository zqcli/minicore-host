use minicore_host_protocol::*;
use serde_json::{Value, json};

fn operation() -> Value {
    json!(OperationId::new().unwrap())
}
#[test]
fn metadata_changes_reject_empty_unknown_and_illegal_null_values() {
    for changes in [
        json!({}),
        json!({"id":"other"}),
        json!({"name":null}),
        json!({"name":" "}),
        json!({"config":{"role":null}}),
        json!({"config":{"mode":"memory"}}),
    ] {
        assert!(serde_json::from_value::<AgentUpdateChanges>(changes).is_err());
    }
    for changes in [
        json!({}),
        json!({"title":""}),
        json!({"title":"bad\u{0000}"}),
        json!({"config":{"model":null}}),
        json!({"config":{"default_session_id":null}}),
    ] {
        assert!(serde_json::from_value::<SessionUpdateChanges>(changes).is_err());
    }
    let clear: SessionUpdateChanges =
        serde_json::from_value(json!({"title":null,"config":{"tools":[],"workspace":null}}))
            .unwrap();
    assert_eq!(clear.title, NullablePatch::Clear);
    assert_eq!(clear.config.tools, Some(vec![]));
    assert_eq!(clear.config.workspace, NullablePatch::Clear);
    assert_eq!(
        serde_json::to_string(&clear).unwrap(),
        r#"{"title":null,"config":{"tools":[],"workspace":null}}"#
    );
    let mut omitted = clear;
    omitted.title = NullablePatch::Unchanged;
    assert_eq!(
        serde_json::to_string(&omitted).unwrap(),
        r#"{"config":{"tools":[],"workspace":null}}"#
    );
    assert!(AgentUpdateChanges::default().validate().is_err());
}
#[test]
fn session_update_and_tree_select_reject_reset_remote() {
    let changes = json!({"title":"updated","reset_remote":true});
    let tree = json!({"binding":{"mode":"current"},"anchor":null,"reset_remote":true});
    assert!(serde_json::from_value::<SessionUpdateChanges>(changes).is_err());
    assert!(serde_json::from_value::<SessionTreeSelectRequest>(tree).is_err());
}
#[test]
fn saving_and_committed_receipts_have_distinct_strict_facts() {
    let receipt = AgentUpdateReceipt {
        host_id: HostId::new().unwrap(),
        host_incarnation: HostIncarnation::new().unwrap(),
        operation_id: OperationId::new().unwrap(),
        agent_id: AgentId::new().unwrap(),
        result: MetadataUpdateResult::Saving { config_revision: 4 },
    };
    let value = serde_json::to_value(&receipt).unwrap();
    assert_eq!(
        serde_json::from_value::<AgentUpdateReceipt>(value.clone()).unwrap(),
        receipt
    );
    let mut invalid = value;
    invalid["result"]["committed"] = json!(true);
    assert!(serde_json::from_value::<AgentUpdateReceipt>(invalid).is_err());
    assert!(serde_json::from_value::<AgentStartResult>(json!({"lifecycle":"stopped"})).is_err());
    assert!(
        serde_json::from_value::<MetadataUpdateResult>(
            json!({"status":"saving","config_revision":0,"error":null})
        )
        .is_err()
    );
}
#[test]
fn queued_inputs_validate_each_fifo_without_inventing_global_order_or_turn() {
    let entry = |queue, order| QueuedInputRecord {
        input: MessageInput {
            message_id: MessageId::new().unwrap(),
            mode: MessageMode::Steer,
            text: "queued".into(),
            in_reply_to: None,
        },
        source: MessageSource::User {},
        queue,
        order,
        received_at: None,
        delegation_task_id: None,
        delegations: Vec::new(),
    };
    let list = InputList {
        host_id: HostId::new().unwrap(),
        host_incarnation: HostIncarnation::new().unwrap(),
        agent_id: AgentId::new().unwrap(),
        session_id: SessionId::new().unwrap(),
        controller_revision: 5,
        next_step: vec![
            entry(InputQueue::NextStep, 7),
            entry(InputQueue::NextStep, 9),
        ],
        next_turn: vec![entry(InputQueue::NextTurn, 2)],
        agent_next_step: Vec::new(),
        agent_next_turn: Vec::new(),
    };
    let value = serde_json::to_value(&list).unwrap();
    assert_eq!(
        serde_json::from_value::<InputList>(value.clone()).unwrap(),
        list
    );
    let mut invalid = value.clone();
    invalid["next_step"][0]["bound_turn"] = json!(TurnId::new().unwrap());
    assert!(serde_json::from_value::<InputList>(invalid).is_err());
    let mut invalid = value.clone();
    invalid["next_step"][0]["queue"] = json!("next-turn");
    assert!(serde_json::from_value::<InputList>(invalid).is_err());
    let mut invalid = value;
    invalid["next_step"][1]["order"] = json!(6);
    assert!(serde_json::from_value::<InputList>(invalid).is_err());
}
#[test]
fn removal_has_required_identity_and_strict_optional_precondition() {
    let value = json!({
        "binding":{"mode":"current"},"target":{"session_id":SessionId::new().unwrap()},
        "operation_id":operation(),
        "message_id":MessageId::new().unwrap()
    });
    assert!(serde_json::from_value::<InputRemoveRequest>(value.clone()).is_ok());
    let mut invalid = value.clone();
    invalid["expected_controller_revision"] = Value::Null;
    assert!(serde_json::from_value::<InputRemoveRequest>(invalid).is_err());
    let mut invalid = value;
    invalid["bound_turn"] = json!(TurnId::new().unwrap());
    assert!(serde_json::from_value::<InputRemoveRequest>(invalid).is_err());
}
