use crate::collaboration::{ChildDelegationSpec, ChildSettlement, TeamHostHandle};
use crate::team::{
    diagnostics,
    registry::{
        MAX_RESULT_PREVIEW_CHARS, MAX_SETTLED_RECEIPTS, MemberEntry, Registry, TeamManager,
        TeamScope, now_unix_ms,
    },
};
use minicore_host_protocol::*;
use std::collections::HashMap;
use std::sync::{Arc, atomic::Ordering};

pub(crate) struct EvictionWork {
    pub host_handle: TeamHostHandle,
    pub session: SessionRef,
    pub parent_session_id: SessionId,
    pub member: String,
    pub evicted_for_lru: bool,
}

impl TeamManager {
    pub(crate) fn on_child_settled(
        &self,
        scope: &Arc<TeamScope>,
        spec: ChildDelegationSpec,
        settlement: ChildSettlement,
    ) {
        let handoff_input = (!scope.closing.is_cancelled())
            .then(|| {
                MessageId::new().ok().map(|id| MessageInput {
                    message_id: id,
                    mode: MessageMode::FollowUp,
                    text: format_delegation_result(&spec, &settlement),
                    in_reply_to: Some(spec.task_message_id.clone()),
                })
            })
            .flatten();

        let deliver_res =
            scope
                .host_handle
                .deliver_handoff(&spec, settlement.outcome, handoff_input);
        let delivered = matches!(deliver_res, Ok(Some(_)));
        let deliver_fault = deliver_res.err();
        let outcome_str = settlement
            .outcome
            .map(turn_outcome_str)
            .unwrap_or("not_executed")
            .to_owned();
        let preview = clip_preview(settlement.response_text.as_deref());

        let (settled_info, to_evict, scope_closed) = {
            let mut reg = self.registry();
            let mut entries = scope.entries();
            let scope_closed = scope.closing.is_cancelled();
            let mut info = None;
            let mut immediate_evict = None;
            if let Some(entry) = entries.get_mut(&spec.child)
                && entry
                    .active_spec
                    .as_ref()
                    .is_some_and(|s| s.task_message_id == spec.task_message_id)
            {
                let depth = entry.depth;
                let ms = u64::try_from(entry.started_at.elapsed().as_millis()).ok();
                entry.active_spec = None;
                entry.closed = scope_closed || settlement.closed;
                entry.last_outcome = Some(outcome_str.clone());
                entry.finished_at_ms = Some(now_unix_ms());
                entry.delivered = Some(delivered);
                entry.result_preview = preview;
                if spec.temporary
                    && !settlement.closed
                    && (scope_closed || self.retained_temporary_limit == 0)
                {
                    entry.released = true;
                    entry.closed = true;
                    immediate_evict = Some(EvictionWork {
                        host_handle: scope.host_handle.clone(),
                        session: spec.child.clone(),
                        parent_session_id: spec.parent.session_id.clone(),
                        member: spec.member.clone(),
                        evicted_for_lru: false,
                    });
                }
                info = Some((depth, ms));
                prune_settled_cap(&mut entries);
                scope.settled_seq.fetch_add(1, Ordering::Release);
                scope.state_changed.notify_waiters();
            }
            drop(entries);

            let mut to_evict = Vec::new();
            if info.is_some() {
                reg.prune_retired_lru();
                reg.retained_lru.retain(|(_, s)| s != &spec.child);
                if let Some(evict) = immediate_evict {
                    to_evict.push(evict);
                } else if spec.temporary && !settlement.closed {
                    reg.retained_lru
                        .push_back((Arc::downgrade(scope), spec.child.clone()));
                    to_evict.extend(evict_lru_overflow(&mut reg, self.retained_temporary_limit));
                }
            }
            (info, to_evict, scope_closed)
        };

        if let Some((depth, ms)) = settled_info {
            diagnostics::delegation_settled(
                &spec,
                depth,
                &outcome_str,
                delivered,
                scope_closed,
                ms,
                deliver_fault.as_ref(),
            );
        }
        spawn_evictions(to_evict, self.retained_temporary_limit);
    }
}

fn clip_preview(text: Option<&str>) -> Option<String> {
    let trimmed = text?.trim();
    if trimmed.is_empty() {
        return None;
    }
    let clipped: String = trimmed.chars().take(MAX_RESULT_PREVIEW_CHARS).collect();
    Some(if trimmed.chars().count() > MAX_RESULT_PREVIEW_CHARS {
        format!("{clipped}…")
    } else {
        clipped
    })
}

fn evict_lru_overflow(registry: &mut Registry, limit: usize) -> Vec<EvictionWork> {
    let mut out = Vec::new();
    while registry.retained_lru.len() > limit {
        let Some((ws, session)) = registry.retained_lru.pop_front() else {
            break;
        };
        let Some(scope) = ws.upgrade() else { continue };
        if let Some(entry) = scope.entries().get_mut(&session)
            && !entry.is_active()
            && entry.temporary
            && !entry.closed
            && !entry.released
        {
            entry.released = true;
            entry.closed = true;
            out.push(EvictionWork {
                host_handle: scope.host_handle.clone(),
                session,
                parent_session_id: entry.parent.session_id.clone(),
                member: entry.member.clone(),
                evicted_for_lru: true,
            });
        }
    }
    out
}

fn spawn_evictions(work: Vec<EvictionWork>, limit: usize) {
    let Ok(rt) = tokio::runtime::Handle::try_current() else {
        return;
    };
    for item in work {
        rt.spawn(async move {
            let ok = item
                .host_handle
                .reclaim_temporary(&item.session)
                .await
                .is_ok();
            if item.evicted_for_lru {
                diagnostics::delegation_memory_evicted(
                    &item.host_handle.host_id,
                    &item.host_handle.host_incarnation,
                    &item.session,
                    &item.parent_session_id,
                    Some(item.member.as_str()),
                    limit,
                    ok,
                );
            }
        });
    }
}

fn prune_settled_cap(entries: &mut HashMap<SessionRef, MemberEntry>) {
    let settled = entries.values().filter(|e| !e.is_active()).count();
    if settled <= MAX_SETTLED_RECEIPTS {
        return;
    }
    let mut cands: Vec<_> = entries
        .values()
        .filter_map(|e| {
            (!e.is_active()).then_some((e.finished_at_ms.unwrap_or(0), e.session.clone()))
        })
        .collect();
    cands.sort_by_key(|(ts, _)| *ts);
    for (_, s) in cands.into_iter().take(settled - MAX_SETTLED_RECEIPTS) {
        entries.remove(&s);
    }
}

pub(crate) fn format_delegation_result(spec: &ChildDelegationSpec, s: &ChildSettlement) -> String {
    let mut out = String::from("<delegation-result");
    let member = spec.member.trim();
    if !member.is_empty() {
        out.push_str(" member=\"");
        out.push_str(member);
        out.push('"');
    }
    match s.outcome {
        Some(o) => {
            out.push_str(" outcome=\"");
            out.push_str(turn_outcome_str(o));
            out.push('"');
        }
        None => out.push_str(" status=\"not_executed\""),
    }
    out.push_str(" session=\"");
    out.push_str(spec.child.session_id.as_str());
    out.push_str("\">");
    if let Some(fault) = &s.fault {
        out.push_str("\nfault: ");
        out.push_str(fault.message());
    }
    if let Some(body) = s.response_text.clone().or_else(|| {
        s.partial_text
            .as_deref()
            .map(|p| format!("{p}\n\n(partial response)"))
    }) {
        out.push_str(if s.fault.is_some() { "\n\n" } else { "\n" });
        out.push_str(&body);
    }
    out.push_str("\n</delegation-result>");
    out
}

pub(crate) fn turn_outcome_str(o: TurnOutcome) -> &'static str {
    match o {
        TurnOutcome::Completed => "completed",
        TurnOutcome::Failed => "failed",
        TurnOutcome::Cancelled => "cancelled",
    }
}
