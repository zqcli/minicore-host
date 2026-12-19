use super::history::compact_history_items;
use minicore_host_protocol::*;
use serde_json::Value;

fn history_page(text: &str) -> HistoryPageData<crate::HistoryRecordData> {
    HistoryPageData {
        items: (41..=46)
            .map(|position| crate::HistoryRecordData {
                execution: None,
                position,
                recorded_at: Timestamp::from_unix_milliseconds(0).unwrap(),
                turn_id: None,
                response_index: None,
                delegations: Vec::new(),
                item: crate::HistoryItemData::Compaction {
                    text: text.to_owned(),
                    source_position: position,
                    covered_items: 1,
                    context_tokens: None,
                },
            })
            .collect(),
        next_cursor: Some("older-page".to_owned()),
        upper_bound: 47,
    }
}

fn positions(items: &[Value]) -> Vec<u64> {
    items
        .iter()
        .map(|item| item["position"].as_u64().unwrap())
        .collect()
}

#[test]
fn history_projection_preserves_owner_order() {
    for direction in [HistoryDirection::Forward, HistoryDirection::Backward] {
        for default_page in [true, false] {
            let (items, truncated) =
                compact_history_items(history_page("summary").items, direction, default_page)
                    .unwrap();
            assert_eq!(positions(&items), vec![41, 42, 43, 44, 45, 46]);
            assert!(!truncated);
        }
    }
}

#[test]
fn history_projection_preserves_replay_named_tool_arguments() {
    use minicore_host_runtime::model::{AssistantPart, ModelFinishReason, ToolCall};

    let arguments = serde_json::json!({
        "provider_replay": {"customer_value": "keep"},
        "nested": [{"provider_replay": [1, 2, 3]}]
    });
    let mut row = history_page("").items.remove(0);
    row.item = crate::HistoryItemData::Assistant {
        response: crate::ModelResponseData {
            model: None,
            content: vec![AssistantPart::ToolCall(
                ToolCall::new(
                    "business-key".parse().unwrap(),
                    "echo".parse().unwrap(),
                    arguments.clone(),
                    0,
                )
                .unwrap(),
            )],
            finish_reason: ModelFinishReason::ToolCalls,
            usage: Default::default(),
            usage_scope: crate::UsageScope::SingleRequest,
            prompt_tokens: None,
            generated_tokens: None,
            timing: None,
        },
    };
    let (items, truncated) =
        compact_history_items(vec![row], HistoryDirection::Forward, true).unwrap();
    assert!(!truncated);
    assert!(items[0]["response"].get("provider_replay").is_none());
    assert_eq!(
        items[0]["response"]["content"][0]["data"]["arguments"],
        arguments
    );
}

#[test]
fn history_budget_keeps_requested_edge_in_owner_order() {
    let page = history_page(&"x".repeat(12 * 1024));
    for (default_page, forward, backward) in [
        (true, vec![41, 42], vec![45, 46]),
        (false, vec![41, 42, 43, 44, 45], vec![42, 43, 44, 45, 46]),
    ] {
        for (direction, expected) in [
            (HistoryDirection::Forward, forward),
            (HistoryDirection::Backward, backward),
        ] {
            let (items, truncated) =
                compact_history_items(page.items.clone(), direction, default_page).unwrap();
            assert_eq!(positions(&items), expected);
            assert!(truncated);
        }
    }
}

#[test]
fn prune_settled_cap_preserves_resident_temporary_members_and_cleans_members_map() {
    use super::handoff::prune_settled_cap;
    use super::registry::{MAX_SETTLED_RECEIPTS, MemberEntry, Registry, TeamScope};
    use crate::collaboration::{ChildDelegationSpec, TeamHostHandle};
    use std::collections::HashMap;
    use std::sync::Arc;

    let host_id = HostId::new().unwrap();
    let inc = HostIncarnation::new().unwrap();
    let agent_id = AgentId::new().unwrap();
    let root = SessionRef {
        agent_id: agent_id.clone(),
        session_id: SessionId::new().unwrap(),
    };
    let handle = TeamHostHandle::new(std::sync::Weak::new(), host_id.clone(), inc.clone());
    let scope = TeamScope::new(root.clone(), 1, 1, handle);
    let mut reg = Registry::default();
    let mut entries = HashMap::new();

    // Oldest settled entry is a STILL-RESIDENT temporary member (must never be pruned).
    let resident_temp = SessionRef {
        agent_id: agent_id.clone(),
        session_id: SessionId::new().unwrap(),
    };
    let make_entry = |child: &SessionRef, temporary: bool, closed: bool, finished_at: i64| {
        let spec = ChildDelegationSpec {
            host_id: host_id.clone(),
            host_incarnation: inc.clone(),
            root: root.clone(),
            parent: root.clone(),
            child: child.clone(),
            member: child.session_id.as_str().to_owned(),
            task_message_id: MessageId::new().unwrap(),
            origin: ToolCallRef {
                turn_id: TurnId::new().unwrap(),
                tool_call_id: minicore_host_runtime::ToolCallId::new("call-1").unwrap(),
            },
            temporary,
        };
        let mut entry = MemberEntry::new_active(spec, 1, false);
        entry.active_spec = None;
        entry.closed = closed;
        entry.finished_at_ms = Some(finished_at);
        entry
    };
    entries.insert(
        resident_temp.session_id.clone(),
        make_entry(&resident_temp, true, false, 1),
    );
    reg.members
        .insert(resident_temp.session_id.clone(), Arc::downgrade(&scope));

    // Add MAX_SETTLED_RECEIPTS + 5 older closed/persistent entries.
    let mut pruned_ids = Vec::new();
    for i in 0..(MAX_SETTLED_RECEIPTS + 5) {
        let child = SessionRef {
            agent_id: agent_id.clone(),
            session_id: SessionId::new().unwrap(),
        };
        entries.insert(
            child.session_id.clone(),
            make_entry(&child, false, true, 100 + i as i64),
        );
        reg.members
            .insert(child.session_id.clone(), Arc::downgrade(&scope));
        if i < 6 {
            pruned_ids.push(child.session_id);
        }
    }

    prune_settled_cap(&mut entries, &mut reg);

    assert!(
        entries.contains_key(&resident_temp.session_id),
        "resident temporary member must never be pruned from scope.entries"
    );
    assert!(
        reg.members.contains_key(&resident_temp.session_id),
        "resident temporary member must stay indexed in Registry.members"
    );
    assert_eq!(entries.len(), MAX_SETTLED_RECEIPTS);
    for old in &pruned_ids {
        assert!(!entries.contains_key(old));
        assert!(
            !reg.members.contains_key(old),
            "pruned settled entries must also be removed from Registry.members"
        );
    }
}
