use super::action::*;
use minicore_host_protocol::*;
use serde_json::json;

#[test]
fn parses_valid_create_and_defaults() {
    let action = AgentAction::parse(json!({
        "action": "create",
        "member": "worker-1",
        "text": "Audit auth tests",
        "model": "gpt-5",
        "reasoning": "high",
        "workspace": "/tmp/ws",
        "mode": "persistent",
        "allow_delegation": true
    }))
    .unwrap();
    let AgentAction::Create(create) = action else {
        panic!("expected Create");
    };
    assert_eq!(create.member, "worker-1");
    assert_eq!(create.text, "Audit auth tests");
    assert_eq!(create.model.unwrap().as_str(), "gpt-5");
    assert_eq!(create.reasoning, Some(ReasoningPreference::High));
    assert_eq!(create.workspace.unwrap().path, "/tmp/ws");
    assert_eq!(create.mode, Some(StorageMode::Persistent));
    assert_eq!(create.allow_delegation, Some(true));
}

#[test]
fn rejects_blank_create_text_and_mode_mismatch() {
    assert!(AgentAction::parse(json!({"action": "create", "member": "w", "text": "   "})).is_err());
    assert!(
        AgentAction::parse(json!({
            "action": "create",
            "member": "w",
            "text": "hi",
            "mode": "steer"
        }))
        .is_err()
    );
}

#[test]
fn parses_send_targets_and_rejects_in_reply_to_broadcast() {
    assert!(matches!(
        AgentAction::parse(json!({"action": "send", "target": "parent", "text": "done"})).unwrap(),
        AgentAction::Send(SendAction {
            target: SendTarget::Parent,
            mode: MessageMode::Steer,
            ..
        })
    ));
    assert!(matches!(
        AgentAction::parse(
            json!({"action": "send", "member": "peer-a", "text": "hi", "mode": "follow_up"})
        )
        .unwrap(),
        AgentAction::Send(SendAction {
            target: SendTarget::Member(m),
            mode: MessageMode::FollowUp,
            ..
        }) if m == "peer-a"
    ));
    assert!(
        AgentAction::parse(json!({
            "action": "send",
            "target": "children",
            "text": "sync",
            "in_reply_to": "0123456789abcdefghjk"
        }))
        .is_err()
    );
}

#[test]
fn parses_inspect_targets_and_pagination_guards() {
    assert!(matches!(
        AgentAction::parse(json!({"action": "inspect"})).unwrap(),
        AgentAction::Inspect(InspectAction {
            target: InspectTarget::Team,
            ..
        })
    ));
    assert!(matches!(
        AgentAction::parse(json!({"action": "inspect", "member": "worker", "limit": 5})).unwrap(),
        AgentAction::Inspect(InspectAction {
            target: InspectTarget::Member(m),
            limit: Some(5),
            ..
        }) if m == "worker"
    ));
    assert!(AgentAction::parse(json!({"action": "inspect", "limit": 5})).is_err());
    assert!(
        AgentAction::parse(json!({"action": "inspect", "target": "self", "limit": 0})).is_err()
    );
}

#[test]
fn parses_control_cancel_and_close_variants() {
    assert!(matches!(
        AgentAction::parse(
            json!({"action": "control", "command": "cancel", "member": "w", "keep_inbox": true})
        )
        .unwrap(),
        AgentAction::Control(ControlAction::Cancel {
            member,
            keep_inbox: true
        }) if member == "w"
    ));
    assert!(matches!(
        AgentAction::parse(json!({"action": "control", "command": "close", "scope": true}))
            .unwrap(),
        AgentAction::Control(ControlAction::CloseScope)
    ));
    assert!(
        AgentAction::parse(
            json!({"action": "control", "command": "close", "member": "w", "scope": true})
        )
        .is_err()
    );
    assert!(
        AgentAction::parse(json!({"action": "control", "command": "cancel", "scope": true}))
            .is_err()
    );
    assert!(AgentAction::parse(json!({"action": "update"})).is_err());
}

#[test]
fn rejects_unknown_fields_without_echoing_supplied_key() {
    let err = AgentAction::parse(json!({
        "action": "wait",
        "secret_unknown_arg": 123
    }))
    .unwrap_err();
    assert!(!err.message().contains("secret_unknown_arg"));
    assert!(err.message().contains("`members`"));
}

#[test]
fn rejects_reserved_target_keywords_as_member_handles() {
    for reserved in ["parent", "children", "team", "self", "member", "root"] {
        assert!(!is_valid_member_name(reserved));
        let err = AgentAction::parse(json!({
            "action": "create",
            "member": reserved,
            "text": "task"
        }))
        .unwrap_err();
        assert!(err.message().contains("reserved"), "{reserved}: {err}");
    }
    assert!(
        AgentAction::parse(json!({
            "action": "send",
            "target": "team",
            "text": "invalid broadcast target"
        }))
        .is_err()
    );
    assert!(
        AgentAction::parse(json!({
            "action": "send",
            "target": "self",
            "text": "invalid self target"
        }))
        .is_err()
    );
}
