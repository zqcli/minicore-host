use crate::team::{
    handoff::turn_outcome_str,
    lifecycle::active_count,
    registry::{
        AvailableAgentEntry, MemberEntry, PendingInboxCounts, ProjectedMember, TeamManager,
        TeamScope, available_agents,
    },
    resolve::{find_member, member_priority},
};
use crate::{SessionSummary, TurnCapability};
use minicore_host_protocol::*;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::Ordering;

impl TeamManager {
    pub(crate) fn member_status(
        &self,
        caller: &SessionRef,
        target: &SessionRef,
        cap: &TurnCapability,
    ) -> Option<ProjectedMember> {
        let sc = self.registry().caller_scope(caller)?;
        let agent = agent_lookup(cap)
            .remove(&target.agent_id)
            .unwrap_or_else(|| target.agent_id.to_string());
        let entries = sc.entries();
        if target.session_id == sc.root.session_id {
            let addressable = can_send_to_root(&sc.root, caller, &entries);
            drop(entries);
            return Some(project_root(&sc.root, &agent, cap, caller, addressable));
        }
        let e = entries.get(&target.session_id)?.clone();
        let parent = name_map(&sc.root, &entries).remove(&e.parent.session_id);
        let addressable = target.session_id != caller.session_id
            && find_member(&entries, &e.member)
                .is_some_and(|m| m.session.session_id == target.session_id);
        drop(entries);
        Some(project_entry(
            &e,
            &agent,
            parent.as_deref(),
            cap,
            addressable,
        ))
    }

    pub(crate) fn children_summary(&self, caller: &SessionRef, cap: &TurnCapability) -> Value {
        let Some(sc) = self.registry().caller_scope(caller) else {
            return json!({
                "scope_root": caller,
                "running_count": 0,
                "idle_count": 0,
                "closed_count": 0,
                "members": [],
            });
        };
        let (members, c) = project_scope(
            &sc,
            caller,
            cap,
            false,
            &available_agents(cap).unwrap_or_default(),
        );
        json!({
            "scope_root": sc.root,
            "running_count": c.running,
            "idle_count": c.idle,
            "closed_count": c.closed,
            "members": members,
        })
    }

    pub(crate) fn team_summary(
        &self,
        caller: &SessionRef,
        cap: &TurnCapability,
    ) -> Result<Value, Fault> {
        let agents_list = available_agents(cap)?;
        let models_list = cap.available_models()?;
        let limit = cap.max_active_team_members()?;
        let (scope, used) = {
            let reg = self.registry();
            let sc = reg.caller_scope(caller);
            let used = match &sc {
                Some(s) => reg.pending_count(&s.root) + active_count(&s.entries()),
                None => reg.pending_count(caller),
            };
            (sc, used)
        };
        let (scope_root, members, c) = match &scope {
            Some(sc) => {
                let (m, c) = project_scope(sc, caller, cap, true, &agents_list);
                (sc.root.clone(), m, c)
            }
            None => {
                let agent = agents_list
                    .iter()
                    .find(|a| a.agent_id == caller.agent_id)
                    .map_or_else(|| caller.agent_id.to_string(), |a| a.agent.clone());
                let root = project_root(caller, &agent, cap, caller, false);
                let c = ScopeCounts::from_members(std::slice::from_ref(&root));
                (caller.clone(), vec![root], c)
            }
        };
        let self_e = members
            .iter()
            .find(|m| m.session_id == caller.session_id)
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionOwnershipMismatch,
                    "caller is not in its team",
                )
            })?;
        let parent_val = self_e
            .parent_session_id
            .as_ref()
            .and_then(|pid| members.iter().find(|m| &m.session_id == pid))
            .map_or(Value::Null, member_ctx);
        Ok(json!({
            "kind": "team.inspect",
            "host_id": cap.source().host_id,
            "scope_root": scope_root,
            "delegation_capacity": { "used": used, "limit": limit.get() },
            "self": member_ctx(self_e),
            "parent": parent_val,
            "running_count": c.running,
            "idle_count": c.idle,
            "closed_count": c.closed,
            "members": members,
            "available_agents": agents_list,
            "available_models": models_list,
        }))
    }

    pub fn render_current_team_block(
        &self,
        caller: &SessionRef,
        cap: &TurnCapability,
    ) -> Option<String> {
        let limit = cap.max_active_team_members().ok()?;
        let (sc, used) = {
            let reg = self.registry();
            let sc = reg.caller_scope(caller)?;
            let entries = sc.entries();
            if entries.is_empty() {
                return None;
            }
            let used = reg.pending_count(&sc.root) + active_count(&entries);
            drop(entries);
            (sc, used)
        };
        let (subs, c) = project_scope(
            &sc,
            caller,
            cap,
            false,
            &available_agents(cap).unwrap_or_default(),
        );
        if subs.is_empty() {
            return None;
        }
        let mut lines = Vec::with_capacity(subs.len() + 3);
        lines.push("<current-team>".to_owned());
        lines.push(format!(
            "capacity: {used}/{} (running={}, idle={}, closed={})",
            limit.get(),
            c.running,
            c.idle,
            c.closed
        ));
        for e in &subs {
            let p = e.parent_member.as_deref().unwrap_or("root");
            let mut parts = vec![
                format!("- {}", e.member),
                format!("agent={}", e.agent),
                format!("state={}", e.state.as_str()),
            ];
            if let Some(o) = &e.last_outcome {
                parts.push(format!("last_outcome={o}"));
            }
            parts.push(format!("parent={p}"));
            parts.push(format!("can_send={}", e.can_send));
            if e.session_id == caller.session_id {
                parts.push("self=true".to_owned());
            }
            if e.pending_inbox.steer > 0 || e.pending_inbox.follow_up > 0 {
                parts.push(format!(
                    "pending_inbox=steer:{},follow_up:{}",
                    e.pending_inbox.steer, e.pending_inbox.follow_up
                ));
            }
            lines.push(parts.join(" | "));
        }
        lines.push("</current-team>".to_owned());
        Some(lines.join("\n"))
    }

    pub(crate) async fn wait_children(
        &self,
        caller: &SessionRef,
        targets: Option<&[SessionRef]>,
    ) -> &'static str {
        let Some(sc) = self.registry().caller_scope(caller) else {
            return "all_settled";
        };
        let initial_seq = sc.settled_seq.load(Ordering::Acquire);
        let init_running: Vec<SessionRef> = targets
            .map(|list| {
                let entries = sc.entries();
                list.iter()
                    .filter(|t| {
                        entries
                            .get(&t.session_id)
                            .is_some_and(MemberEntry::is_active)
                    })
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        loop {
            let notified = sc.state_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let done = {
                let entries = sc.entries();
                let active = |t: &SessionRef| {
                    entries
                        .get(&t.session_id)
                        .is_some_and(MemberEntry::is_active)
                };
                let adv = sc.settled_seq.load(Ordering::Acquire) > initial_seq;
                match targets {
                    Some(list) if list.iter().all(|t| !active(t)) => Some("all_settled"),
                    Some(_) if adv && init_running.iter().any(|t| !active(t)) => {
                        Some("child_settled")
                    }
                    None if !entries.values().any(MemberEntry::is_active) => Some("all_settled"),
                    None if adv => Some("child_settled"),
                    _ => None,
                }
            };
            if let Some(status) = done {
                return status;
            }
            notified.await;
        }
    }
}

fn inbox(summary: Option<&SessionSummary>) -> PendingInboxCounts {
    summary.map_or(
        PendingInboxCounts {
            steer: 0,
            follow_up: 0,
        },
        |s| PendingInboxCounts {
            steer: s.next_step + s.agent_next_step,
            follow_up: s.next_turn + s.agent_next_turn,
        },
    )
}

fn can_send_to_root(
    root: &SessionRef,
    caller: &SessionRef,
    entries: &HashMap<SessionId, MemberEntry>,
) -> bool {
    entries
        .get(&caller.session_id)
        .is_some_and(|e| e.is_active() && e.parent.session_id == root.session_id)
}

fn project_root(
    root: &SessionRef,
    agent: &str,
    cap: &TurnCapability,
    caller: &SessionRef,
    addressable: bool,
) -> ProjectedMember {
    let summary = cap.session_summary(root).ok().flatten();
    let state = summary.as_ref().map_or(
        if root.session_id == caller.session_id {
            SessionStatus::Running
        } else {
            SessionStatus::Idle
        },
        |s| s.status,
    );
    ProjectedMember {
        member: "root".to_owned(),
        agent: agent.to_owned(),
        role: summary.as_ref().map_or("", |s| s.role.as_str()).to_owned(),
        agent_id: root.agent_id.clone(),
        session_id: root.session_id.clone(),
        parent_member: None,
        parent_session_id: None,
        depth: 0,
        temporary: None,
        state,
        ephemeral_released: None,
        last_outcome: summary
            .as_ref()
            .and_then(|s| s.last_outcome)
            .map(|o| turn_outcome_str(o).to_owned()),
        can_send: addressable && !matches!(state, SessionStatus::Closing | SessionStatus::Closed),
        pending_inbox: inbox(summary.as_ref()),
        elapsed_ms: None,
        started_at_ms: None,
        finished_at_ms: None,
        delivered: None,
        result_preview: None,
    }
}

pub(crate) fn project_entry(
    e: &MemberEntry,
    agent: &str,
    parent_member: Option<&str>,
    cap: &TurnCapability,
    addressable: bool,
) -> ProjectedMember {
    let active = e.is_active();
    let summary = if !active && (e.released || e.closed) {
        None
    } else {
        cap.session_summary(&e.session).ok().flatten()
    };
    let state = if active {
        summary
            .as_ref()
            .map_or(SessionStatus::Running, |s| s.status)
    } else if e.released || e.closed {
        SessionStatus::Closed
    } else {
        summary.as_ref().map_or(SessionStatus::Idle, |s| s.status)
    };
    ProjectedMember {
        member: e.member.clone(),
        agent: agent.to_owned(),
        role: summary.as_ref().map_or("", |s| s.role.as_str()).to_owned(),
        agent_id: e.session.agent_id.clone(),
        session_id: e.session.session_id.clone(),
        parent_member: parent_member.map(str::to_owned),
        parent_session_id: Some(e.parent.session_id.clone()),
        depth: e.depth,
        temporary: Some(e.temporary),
        state,
        ephemeral_released: (!active).then_some(e.released),
        last_outcome: summary
            .as_ref()
            .and_then(|s| s.last_outcome)
            .map(|o| turn_outcome_str(o).to_owned())
            .or_else(|| (!active).then(|| e.last_outcome.clone()).flatten()),
        can_send: addressable
            && (active || (!e.released && !e.closed))
            && !matches!(state, SessionStatus::Closing | SessionStatus::Closed),
        pending_inbox: inbox(summary.as_ref()),
        elapsed_ms: active.then(|| e.started_at.elapsed().as_millis() as u64),
        started_at_ms: Some(e.started_at_ms),
        finished_at_ms: (!active).then_some(e.finished_at_ms).flatten(),
        delivered: (!active).then_some(e.delivered).flatten(),
        result_preview: (!active).then(|| e.result_preview.clone()).flatten(),
    }
}

fn project_scope(
    sc: &TeamScope,
    caller: &SessionRef,
    cap: &TurnCapability,
    include_root: bool,
    agents: &[AvailableAgentEntry],
) -> (Vec<ProjectedMember>, ScopeCounts) {
    let agents: HashMap<_, _> = agents
        .iter()
        .map(|e| (&e.agent_id, e.agent.as_str()))
        .collect();
    // Session queries can themselves consult the team registry.
    let entries = sc.entries().clone();
    let names = name_map(&sc.root, &entries);
    let mut ordered: Vec<&MemberEntry> = entries.values().collect();
    ordered.sort_by_key(|e| (!e.is_active(), e.depth, e.started_at_ms));
    let mut by_handle: HashMap<&str, &MemberEntry> = HashMap::with_capacity(ordered.len());
    for &e in &ordered {
        let current = by_handle.entry(&e.member).or_insert(e);
        if member_priority(e) > member_priority(current) {
            *current = e;
        }
    }
    let mut members = Vec::with_capacity(usize::from(include_root) + ordered.len());
    if include_root {
        members.push(project_root(
            &sc.root,
            agents
                .get(&sc.root.agent_id)
                .copied()
                .unwrap_or(sc.root.agent_id.as_str()),
            cap,
            caller,
            can_send_to_root(&sc.root, caller, &entries),
        ));
    }
    for e in ordered {
        let p = names
            .get(&e.parent.session_id)
            .map(String::as_str)
            .unwrap_or(e.parent.session_id.as_str());
        members.push(project_entry(
            e,
            agents
                .get(&e.session.agent_id)
                .copied()
                .unwrap_or(e.session.agent_id.as_str()),
            Some(p),
            cap,
            e.session.session_id != caller.session_id
                && by_handle[e.member.as_str()].session.session_id == e.session.session_id,
        ));
    }
    let counts = ScopeCounts::from_members(&members);
    (members, counts)
}

fn member_ctx(e: &ProjectedMember) -> Value {
    json!({
        "member": e.member, "agent": e.agent, "role": e.role, "state": e.state,
        "last_outcome": e.last_outcome, "can_send": e.can_send,
        "agent_id": e.agent_id, "session_id": e.session_id, "depth": e.depth,
    })
}

#[derive(Clone, Copy, Default)]
struct ScopeCounts {
    running: usize,
    idle: usize,
    closed: usize,
}

impl ScopeCounts {
    fn from_members(members: &[ProjectedMember]) -> Self {
        let mut c = Self::default();
        for e in members {
            match e.state {
                SessionStatus::Idle => c.idle += 1,
                SessionStatus::Closing | SessionStatus::Closed => c.closed += 1,
                _ => c.running += 1,
            }
        }
        c
    }
}

pub(crate) fn name_map(
    root: &SessionRef,
    entries: &HashMap<SessionId, MemberEntry>,
) -> HashMap<SessionId, String> {
    let mut names = HashMap::from([(root.session_id.clone(), "root".to_owned())]);
    for e in entries.values() {
        names.insert(e.session.session_id.clone(), e.member.clone());
    }
    names
}

pub(crate) fn agent_lookup(cap: &TurnCapability) -> HashMap<AgentId, String> {
    available_agents(cap)
        .unwrap_or_default()
        .into_iter()
        .map(|e| (e.agent_id, e.agent))
        .collect()
}
