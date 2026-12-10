use crate::team::{
    action::{CreateAction, SendAction},
    handoff::turn_outcome_str,
    registry::{ProjectedMember, TeamManager, available_agents, id_fault},
};
use crate::{SessionInfo, SessionSnapshot, TurnCapability};
use minicore_host_protocol::*;
use serde::Serialize;
use serde_json::{Value, json};

pub(crate) fn send_children(
    cap: &TurnCapability,
    scopes: &TeamManager,
    caller: &SessionRef,
    req: SendAction,
) -> Result<Value, Fault> {
    let children = scopes.active_direct_children(caller)?;
    let (mut deliveries, mut ok_cnt, mut err_cnt, mut first_err) =
        (Vec::with_capacity(children.len()), 0usize, 0usize, None);
    for (member, child) in children {
        let input = MessageInput {
            message_id: MessageId::new().map_err(id_fault)?,
            mode: req.mode,
            text: req.text.clone(),
            in_reply_to: None,
        };
        let target = MessageTarget::Session {
            agent_id: child.agent_id.clone(),
            session_id: child.session_id.clone(),
        };
        match cap.send(SendMessage::new(input, target)) {
            Ok(acc) => {
                ok_cnt += 1;
                deliveries.push(json!({
                    "member": member,
                    "agent_id": child.agent_id,
                    "session_id": child.session_id,
                    "message_id": acc.message_id,
                    "status": "accepted",
                    "result": acc.result,
                }));
            }
            Err(err) => {
                err_cnt += 1;
                first_err.get_or_insert_with(|| err.clone());
                deliveries.push(json!({
                    "member": member,
                    "agent_id": child.agent_id,
                    "session_id": child.session_id,
                    "status": "failed",
                    "error": err,
                }));
            }
        }
    }
    if ok_cnt == 0
        && let Some(err) = first_err
    {
        return Err(err);
    }
    let s = cap.source();
    Ok(json!({
        "kind": "children.send",
        "host_id": s.host_id,
        "host_incarnation": s.host_incarnation,
        "delivered_count": ok_cnt,
        "failed_count": err_cnt,
        "deliveries": deliveries,
    }))
}

pub(crate) const DEFAULT_INSPECT_HISTORY_LIMIT: u64 = 6;
const DEFAULT_INSPECT_HISTORY_BYTES: usize = 32 * 1024;
const EXPLICIT_INSPECT_HISTORY_BYTES: usize = 64 * 1024;
const MAX_INSPECT_ITEM_STRING_BYTES: usize = 4 * 1024;

pub(crate) fn resolve_agent_selector(
    cap: &TurnCapability,
    selector: &str,
) -> Result<AgentId, Fault> {
    let avail = available_agents(cap)?;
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

pub(crate) fn build_create_patch(
    cap: &TurnCapability,
    action: &CreateAction,
    target_agent: &AgentRef,
    own_agent: &AgentRef,
) -> Result<SessionConfigPatch, Fault> {
    let target_cfg = cap.agent_snapshot(target_agent)?.config;
    let caller_cfg = cap.session_snapshot(&cap.source().session)?.config;
    let same = target_agent == own_agent;
    let model = action.model.clone().or(same.then_some(caller_cfg.model));
    let eff = model.as_ref().unwrap_or(&target_cfg.session_defaults.model);
    let web_search = caller_cfg
        .web_search
        .filter(|_| cap.model_supports_web_search(eff).unwrap_or(false));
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

pub(crate) fn settled_inspect_json(
    cap: &TurnCapability,
    settled: ProjectedMember,
    member_name: Option<String>,
) -> Value {
    let src = cap.source();
    let member = member_name.unwrap_or(settled.member);
    json!({
        "host_id": src.host_id,
        "host_incarnation": src.host_incarnation,
        "agent_id": settled.agent_id,
        "session_id": settled.session_id,
        "member": member,
        "status": settled.state,
        "last_outcome": settled.last_outcome,
        "can_send": settled.can_send,
        "ephemeral_released": settled.ephemeral_released,
        "result_preview": settled.result_preview,
        "history": Value::Null,
    })
}

pub(crate) fn session_inspect_json(
    snap: SessionSnapshot,
    info: SessionInfo,
    summary: Option<ProjectedMember>,
    history: Value,
    member_name: Option<String>,
) -> Value {
    let status = summary.as_ref().map_or(snap.data.status, |s| s.state);
    let last_outcome = summary
        .as_ref()
        .and_then(|s| s.last_outcome.clone())
        .or_else(|| {
            snap.data
                .last_outcome
                .map(|o| turn_outcome_str(o).to_owned())
        });
    let can_send = summary.as_ref().map_or_else(
        || !matches!(status, SessionStatus::Closing | SessionStatus::Closed),
        |s| s.can_send,
    );
    let steer = snap.data.next_step.len() + snap.data.agent_next_step.len();
    let follow_up = snap.data.next_turn.len() + snap.data.agent_next_turn.len();
    let mut val = json!({
        "host_id": snap.host_id,
        "host_incarnation": snap.host_incarnation,
        "agent_id": snap.agent_id,
        "session_id": snap.session_id,
        "status": status,
        "last_outcome": last_outcome,
        "can_send": can_send,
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
    });
    if let Some(m) = member_name {
        val["member"] = Value::String(m);
    }
    val
}

pub(crate) fn compact_history(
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

pub(crate) fn compact_history_items(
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
        strip_replay_and_cap_strings(&mut val, &mut truncated);
        let size = serde_json::to_string(&val).map_or(0, |s| s.len());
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

fn strip_replay_and_cap_strings(value: &mut Value, truncated: &mut bool) {
    match value {
        Value::Object(map) => {
            map.remove("provider_replay");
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
                strip_replay_and_cap_strings(entry, truncated);
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|i| strip_replay_and_cap_strings(i, truncated)),
        _ => {}
    }
}

pub(crate) fn encoded(v: impl Serialize) -> Result<Value, Fault> {
    serde_json::to_value(v).map_err(internal)
}

pub(crate) fn internal(e: impl std::fmt::Display) -> Fault {
    Fault::new(FaultKind::HostInternalUnexpected, e.to_string())
}
