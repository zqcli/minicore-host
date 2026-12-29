use super::CreateAction;
use crate::collaboration::available_agents_from_infos;
use crate::{SessionInfo, SessionSnapshot, TurnCapability};
use minicore_host_protocol::*;
use serde::Serialize;
use serde_json::{Value, json};

pub(super) const DEFAULT_INSPECT_HISTORY_LIMIT: u64 = 6;
const DEFAULT_INSPECT_HISTORY_BYTES: usize = 32 * 1024;
const EXPLICIT_INSPECT_HISTORY_BYTES: usize = 64 * 1024;
const MAX_INSPECT_ITEM_STRING_BYTES: usize = 4 * 1024;

pub(super) fn resolve_agent_selector(
    cap: &TurnCapability,
    selector: &str,
) -> Result<AgentId, Fault> {
    let avail = available_agents_from_infos(&cap.agent_infos()?, &cap.source().session.agent_id);
    if let Some(f) = avail.iter().find(|e| e.agent == selector) {
        return Ok(f.agent_id.clone());
    }
    if let Ok(id) = selector.parse::<AgentId>() {
        if let Some(f) = avail.iter().find(|e| e.agent_id == id) {
            return Ok(f.agent_id.clone());
        }
        if avail.is_empty() {
            return Ok(id);
        }
    }
    let msg = if avail.is_empty() {
        "requested agent is not configured or active".to_owned()
    } else {
        let names: Vec<_> = avail.iter().map(|e| e.agent.as_str()).collect();
        format!(
            "requested agent is not configured or active (available agents: {})",
            names.join(", ")
        )
    };
    Err(Fault::new(FaultKind::HostAgentNotFound, msg))
}

pub(super) fn build_create_patch(
    cap: &TurnCapability,
    action: &CreateAction,
    target_agent: &AgentRef,
    own_agent: &AgentRef,
) -> Result<SessionConfigPatch, Fault> {
    let target_cfg = cap.agent_snapshot(target_agent)?.config;
    let caller_cfg = cap
        .session_info_by_id(&cap.source().session.session_id)?
        .config;
    let same = target_agent == own_agent;
    let model = action.model.clone().or(same.then_some(caller_cfg.model));
    let eff = model.as_ref().unwrap_or(&target_cfg.session_defaults.model);
    let web_search = if caller_cfg.web_search.is_some() && cap.model_supports_web_search(eff)? {
        caller_cfg.web_search
    } else {
        None
    };
    let instructions = action.instructions.as_deref().map(|extra| {
        match (target_cfg.instructions.trim(), extra.trim()) {
            ("", e) => e.to_owned(),
            (b, "") => b.to_owned(),
            (b, e) => format!("{b}\n\n{e}"),
        }
    });
    let workspace = match (action.workspace.clone(), caller_cfg.workspace) {
        (Some(ws), _) | (None, Some(ws)) => NullablePatch::Set(ws),
        (None, None) => NullablePatch::Unchanged,
    };
    Ok(SessionConfigPatch {
        model,
        reasoning: action.reasoning.or(same.then_some(caller_cfg.reasoning)),
        web_search,
        instructions,
        workspace,
        execution: Some(caller_cfg.execution),
        ..SessionConfigPatch::default()
    })
}

pub(super) fn session_inspect_json(
    snap: SessionSnapshot,
    info: SessionInfo,
    history: Value,
) -> Value {
    let steer = snap.data.next_step.len() + snap.data.agent_next_step.len();
    let follow_up = snap.data.next_turn.len() + snap.data.agent_next_turn.len();
    json!({
        "host_id": snap.host_id,
        "host_incarnation": snap.host_incarnation,
        "agent_id": snap.agent_id,
        "session_id": snap.session_id,
        "status": snap.data.status,
        "last_outcome": snap.data.last_outcome,
        "binding_revision": snap.binding_revision,
        "title": info.title,
        "model": info.config.model,
        "reasoning": info.config.reasoning,
        "workspace": info.config.workspace,
        "created_at": info.created_at,
        "last_activity_at": info.last_activity_at,
        "activity": {
            "active_turn_id": snap.data.active_turn_id,
            "preparing": snap.data.owned_work.preparing,
            "compacting": snap.data.owned_work.compaction.is_some(),
            "pending_interactions": snap.data.pending_interactions.len(),
            "pending_inbox": { "steer": steer, "follow_up": follow_up },
            "block_reason": snap.data.block_reason,
        },
        "history": history,
    })
}

pub(super) fn compact_history(
    page: HistoryPageData<crate::HistoryRecordData>,
    cursor: crate::HistoryPageCursor,
    dir: HistoryDirection,
    default_page: bool,
) -> Result<Value, Fault> {
    let count = page.items.len();
    let (items, truncated) = compact_history_items(page.items, dir, default_page)?;
    let next_cursor = if items.len() < count {
        cursor.after(items.len())?
    } else {
        page.next_cursor
    };
    let mut out = json!({
        "items": items,
        "next_cursor": next_cursor,
        "upper_bound": page.upper_bound,
    });
    if truncated {
        out["truncated"] = Value::Bool(true);
    }
    Ok(out)
}

pub(super) fn compact_history_items(
    mut items: Vec<crate::HistoryRecordData>,
    dir: HistoryDirection,
    default_page: bool,
) -> Result<(Vec<Value>, bool), Fault> {
    let budget = if default_page {
        DEFAULT_INSPECT_HISTORY_BYTES
    } else {
        EXPLICIT_INSPECT_HISTORY_BYTES
    };
    let backward = dir == HistoryDirection::Backward;
    if backward {
        items.reverse();
    }
    let (mut truncated, mut kept, mut used) = (false, Vec::new(), 0usize);
    for item in items {
        let mut val = encoded(item)?;
        cap_content_strings(&mut val, &mut truncated);
        let size = serde_json::to_string(&val).map_err(internal)?.len();
        if !kept.is_empty() && used.saturating_add(size) > budget {
            truncated = true;
            break;
        }
        used = used.saturating_add(size);
        kept.push(val);
    }
    if backward {
        kept.reverse();
    }
    Ok((kept, truncated))
}

fn cap_content_strings(value: &mut Value, truncated: &mut bool) {
    match value {
        Value::Object(map) => {
            for (k, entry) in map.iter_mut() {
                if k == "content"
                    && let Value::String(text) = entry
                    && text.len() > MAX_INSPECT_ITEM_STRING_BYTES
                {
                    let mut end = MAX_INSPECT_ITEM_STRING_BYTES;
                    while !text.is_char_boundary(end) {
                        end -= 1;
                    }
                    let omitted = text.len() - end;
                    text.truncate(end);
                    text.push_str(&format!("\n… [{omitted} bytes omitted]"));
                    *truncated = true;
                    continue;
                }
                cap_content_strings(entry, truncated);
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|i| cap_content_strings(i, truncated)),
        _ => {}
    }
}

pub(super) fn encoded(v: impl Serialize) -> Result<Value, Fault> {
    serde_json::to_value(v).map_err(internal)
}

pub(super) fn internal(e: impl std::fmt::Display) -> Fault {
    Fault::new(FaultKind::HostInternalUnexpected, e.to_string())
}

#[cfg(test)]
mod tests {
    use super::compact_history_items;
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
}
