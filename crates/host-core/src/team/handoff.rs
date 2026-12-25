use crate::collaboration::{ChildDelegationSpec, ChildSettlement, TeamHostHandle};
use crate::team::{
    diagnostics,
    registry::{
        MAX_RESULT_PREVIEW_CHARS, MAX_SETTLED_RECEIPTS, MemberEntry, Registry, TeamManager,
        TeamScope, now_unix_ms,
    },
    retire::PendingHandoff,
};
use minicore_host_protocol::*;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, atomic::Ordering};
use tracing::instrument::WithSubscriber;

pub(crate) struct EvictionWork {
    pub host_handle: TeamHostHandle,
    pub session: SessionRef,
}

impl TeamManager {
    pub(crate) fn on_child_settled(
        self: &Arc<Self>,
        scope: &Arc<TeamScope>,
        spec: ChildDelegationSpec,
        settlement: ChildSettlement,
    ) {
        let outcome_str = settlement
            .outcome
            .map(turn_outcome_str)
            .unwrap_or("not_executed")
            .to_owned();
        let preview = clip_preview(settlement.response_text.as_deref());

        // Settle active_spec BEFORE delivering handoff to parent so an immediate
        // follow-up send from parent resolves as ContinueMember and installs a
        // new child settlement hook instead of falling back to a plain message.
        let (settled_info, immediate_evict, needs_lru_pass, scope_closed) = {
            let mut reg = self.registry();
            if reg
                .roots
                .get(&scope.root.session_id)
                .is_none_or(|s| !Arc::ptr_eq(s, scope))
            {
                return;
            }
            let mut entries = scope.entries();
            let scope_closed = scope.closing.is_cancelled();
            let mut info = None;
            let mut immediate_evict = None;
            if let Some(entry) = entries.get_mut(&spec.child.session_id)
                && entry
                    .active_spec
                    .as_ref()
                    .is_some_and(|s| s.task_message_id == spec.task_message_id)
            {
                let depth = entry.depth;
                let ms = u64::try_from(entry.started_at.elapsed().as_millis()).ok();
                entry.active_spec = None;
                entry.closed = settlement.closed;
                entry.last_outcome = Some(outcome_str.clone());
                entry.finished_at_ms = Some(now_unix_ms());
                entry.delivered = None;
                entry.result_preview = preview;
                if spec.temporary
                    && !settlement.closed
                    && !scope_closed
                    && self.retained_temporary_limit == 0
                {
                    entry.released = true;
                    entry.closed = true;
                    reg.members.remove(&spec.child.session_id);
                    reg.evicting.insert(spec.child.session_id.clone());
                    immediate_evict = Some(EvictionWork {
                        host_handle: scope.host_handle.clone(),
                        session: spec.child.clone(),
                    });
                } else if entry.closed {
                    reg.members.remove(&spec.child.session_id);
                }
                let mut work = scope.work.lock().unwrap();
                work.delivering += 1;
                if immediate_evict.is_some() {
                    work.reclaiming += 1;
                }
                info = Some((depth, ms));
                prune_settled_cap(&mut entries, &mut reg);
            }
            drop(entries);

            let mut needs_lru_pass = false;
            if info.is_some() {
                reg.prune_retired_lru();
                reg.retained_lru
                    .retain(|(_, s)| s.session_id != spec.child.session_id);
                if !scope_closed
                    && immediate_evict.is_none()
                    && spec.temporary
                    && !settlement.closed
                {
                    reg.retained_lru
                        .push_back((Arc::downgrade(scope), spec.child.clone()));
                    needs_lru_pass = reg.retained_lru.len() > self.retained_temporary_limit;
                }
            }
            (info, immediate_evict, needs_lru_pass, scope_closed)
        };

        let Some((depth, ms)) = settled_info else {
            return;
        };

        if !scope_closed && immediate_evict.is_none() && spec.temporary && !settlement.closed {
            let manager = Arc::downgrade(self);
            scope.host_handle.bind_idle_hook(
                &spec.child,
                Arc::new(move || {
                    if let Some(manager) = manager.upgrade() {
                        manager.schedule_lru_pass();
                    }
                }),
            );
        }

        let pending = PendingHandoff {
            spec: spec.clone(),
            text: format_delegation_result(&spec, &settlement),
            outcome: settlement.outcome,
            terminal_turn_id: settlement.terminal_turn_id,
        };
        let deliver_res = if scope_closed || scope.closing.is_cancelled() {
            scope
                .host_handle
                .deliver_handoff(
                    &spec,
                    pending.outcome,
                    pending.terminal_turn_id.clone(),
                    None,
                )
                .map(|_| false)
        } else {
            pending.deliver(scope).map(|()| true)
        };
        let delivered = matches!(deliver_res, Ok(true));
        let deliver_fault = deliver_res.err();

        {
            let mut entries = scope.entries();
            if let Some(entry) = entries.get_mut(&spec.child.session_id)
                && !entry.is_active()
                && entry.last_task_message_id == spec.task_message_id
            {
                entry.delivered = Some(delivered);
            }
            scope.settled_seq.fetch_add(1, Ordering::Release);
            scope.state_changed.notify_waiters();
            let mut work = scope.work.lock().unwrap();
            work.delivering -= 1;
            if !delivered && !scope.closing.is_cancelled() {
                work.pending.push_back(Arc::new(pending));
            }
        }

        diagnostics::delegation_settled(
            &spec,
            depth,
            &outcome_str,
            delivered,
            scope_closed,
            ms,
            deliver_fault.as_ref(),
        );

        if let Some(item) = immediate_evict {
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                let scope = Arc::clone(scope);
                let manager = Arc::clone(self);
                rt.spawn(
                    async move {
                        let result = item.host_handle.reclaim_temporary(&item.session).await;
                        manager.finish_reclaim(&scope, item.session, result.is_ok());
                    }
                    .with_current_subscriber(),
                );
            } else {
                self.finish_reclaim(scope, item.session, false);
            }
        }
        if needs_lru_pass {
            self.schedule_lru_pass();
        }
    }

    fn schedule_lru_pass(self: &Arc<Self>) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        {
            let mut reg = self.registry();
            if reg.retained_lru.len() <= self.retained_temporary_limit {
                return;
            }
            if reg.lru_running {
                reg.lru_requested = true;
                return;
            }
            reg.lru_running = true;
        }
        let manager = Arc::clone(self);
        rt.spawn(
            async move {
                loop {
                    manager.evict_lru_overflow_async().await;
                    let mut reg = manager.registry();
                    if !std::mem::take(&mut reg.lru_requested) {
                        reg.lru_running = false;
                        return;
                    }
                }
            }
            .with_current_subscriber(),
        );
    }

    async fn evict_lru_overflow_async(&self) {
        let mut skipped: HashSet<SessionId> = HashSet::new();
        loop {
            let candidate = {
                let mut reg = self.registry();
                reg.prune_retired_lru();
                if reg.retained_lru.len() <= self.retained_temporary_limit {
                    return;
                }
                let next_idx = reg.retained_lru.iter().position(|(_, s)| {
                    !reg.evicting.contains(&s.session_id) && !skipped.contains(&s.session_id)
                });
                let Some(idx) = next_idx else {
                    return;
                };
                let (ws, session) = reg.retained_lru[idx].clone();
                let Some(scope) = ws.upgrade() else {
                    reg.retained_lru.remove(idx);
                    continue;
                };
                let info = {
                    let entries = scope.entries();
                    entries.get(&session.session_id).and_then(|e| {
                        (!e.is_active() && e.temporary && !e.closed && !e.released)
                            .then(|| (e.parent.session_id.clone(), e.member.clone()))
                    })
                };
                let Some((parent_session_id, member)) = info else {
                    reg.retained_lru.remove(idx);
                    continue;
                };
                reg.evicting.insert(session.session_id.clone());
                (scope, session, parent_session_id, member)
            };

            let (scope, session, parent_session_id, member) = candidate;
            let res = scope.host_handle.reclaim_temporary_if_idle(&session).await;

            let emit_evicted = {
                let mut reg = self.registry();
                reg.evicting.remove(&session.session_id);
                match res {
                    Ok(true) => {
                        reg.retained_lru
                            .retain(|(_, s)| s.session_id != session.session_id);
                        reg.members.remove(&session.session_id);
                        let mut entries = scope.entries();
                        if let Some(entry) = entries.get_mut(&session.session_id)
                            && !entry.is_active()
                        {
                            entry.released = true;
                            entry.closed = true;
                        }
                        Some(true)
                    }
                    Ok(false) => {
                        // Session is actively executing (e.g. a peer message) or
                        // has queued input; keep it alive and try the next idle entry.
                        if let Some(pos) = reg
                            .retained_lru
                            .iter()
                            .position(|(_, s)| s.session_id == session.session_id)
                            && let Some(item) = reg.retained_lru.remove(pos)
                        {
                            reg.retained_lru.push_back(item);
                        }
                        skipped.insert(session.session_id.clone());
                        None
                    }
                    Err(_) => {
                        skipped.insert(session.session_id.clone());
                        Some(false)
                    }
                }
            };

            scope.state_changed.notify_waiters();
            if let Some(ok) = emit_evicted {
                diagnostics::delegation_memory_evicted(
                    &scope.host_handle.host_id,
                    &scope.host_handle.host_incarnation,
                    &session,
                    &parent_session_id,
                    Some(member.as_str()),
                    self.retained_temporary_limit,
                    ok,
                );
            }
        }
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

pub(super) fn prune_settled_cap(entries: &mut HashMap<SessionId, MemberEntry>, reg: &mut Registry) {
    let settled = entries.values().filter(|e| !e.is_active()).count();
    if settled <= MAX_SETTLED_RECEIPTS {
        return;
    }
    // Never prune resident temporary children still owned for LRU/root cleanup.
    let mut cands: Vec<_> = entries
        .values()
        .filter_map(|e| {
            (!e.is_active()
                && (e.closed || e.released)
                && !reg.evicting.contains(&e.session.session_id))
            .then_some((e.finished_at_ms.unwrap_or(0), e.session.session_id.clone()))
        })
        .collect();
    if cands.is_empty() {
        return;
    }
    cands.sort_by_key(|(ts, _)| *ts);
    let to_remove = (settled - MAX_SETTLED_RECEIPTS).min(cands.len());
    for (_, s) in cands.into_iter().take(to_remove) {
        entries.remove(&s);
        reg.members.remove(&s);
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
