use crate::team::{
    action::{SendTarget, invalid},
    projection::{agent_lookup, name_map, project_entry},
    registry::{MemberEntry, MemberInspectTarget, ResolvedSendTarget, TeamManager, TeamScope},
};
use crate::{TurnCapability, collaboration::ChildDelegationSpec};
use minicore_host_protocol::*;
use std::collections::HashMap;
use std::sync::Arc;

impl TeamManager {
    fn require_scope(&self, caller: &SessionRef) -> Result<Arc<TeamScope>, Fault> {
        self.registry()
            .caller_scope(caller)
            .ok_or_else(|| invalid("no delegation scope exists for this session"))
    }

    pub(crate) fn resolve_send(
        &self,
        caller: &SessionRef,
        target: SendTarget,
    ) -> Result<ResolvedSendTarget, Fault> {
        match target {
            SendTarget::Parent => self
                .parent_delegation(caller)
                .map(ResolvedSendTarget::DelegatedReply),
            SendTarget::Member(member) => {
                let reg = self.registry();
                let sc = reg.caller_scope(caller).ok_or_else(|| {
                    invalid("no active delegation scope; create a delegated member first")
                })?;
                sc.ensure_open()?;
                let entries = sc.entries();
                let entry = find_member(&entries, &member)
                    .ok_or_else(|| unknown_member_fault(&known_names(&entries)))?;
                if entry.session.session_id == caller.session_id {
                    return Err(invalid("cannot send a message to yourself"));
                }
                if let Some(spec) = entry
                    .active_spec
                    .as_ref()
                    .filter(|s| s.parent.session_id == caller.session_id)
                {
                    return Ok(ResolvedSendTarget::DelegatedReply(Box::new(spec.clone())));
                }
                if let Some(spec) = entries
                    .get(&caller.session_id)
                    .and_then(|e| e.active_spec.as_ref())
                    && spec.parent.session_id == entry.session.session_id
                    && entry.is_active()
                {
                    return Ok(ResolvedSendTarget::DelegatedReply(Box::new(spec.clone())));
                }
                if entry.is_active() {
                    return Ok(ResolvedSendTarget::Message(entry.session.clone()));
                }
                if entry.released || entry.closed {
                    return Err(invalid(format!(
                        "target member '{member}' session was already released or closed and cannot continue; create a new member instead"
                    )));
                }
                if reg.evicting.contains(&entry.session.session_id)
                    || reg.roots.contains_key(&entry.session.session_id)
                    || reg
                        .member_scope(&entry.session)
                        .is_none_or(|c| !Arc::ptr_eq(&c, &sc))
                {
                    return Err(Fault::new(
                        FaultKind::SessionOwnershipMismatch,
                        "target member now belongs to another delegation scope",
                    ));
                }
                if entry.parent.session_id == caller.session_id {
                    Ok(ResolvedSendTarget::ContinueMember {
                        target: entry.session.clone(),
                        member: entry.member.clone(),
                        temporary: entry.temporary,
                        allow_delegation: entry.allow_delegation,
                    })
                } else {
                    Ok(ResolvedSendTarget::Message(entry.session.clone()))
                }
            }
            SendTarget::Children => Err(invalid(
                "children broadcast is handled via active_direct_children",
            )),
        }
    }

    pub(crate) fn active_direct_children(
        &self,
        caller: &SessionRef,
    ) -> Result<Vec<ChildDelegationSpec>, Fault> {
        let sc = self
            .registry()
            .caller_scope(caller)
            .ok_or_else(|| invalid("caller has no active direct children to send to"))?;
        sc.ensure_open()?;
        let entries = sc.entries();
        let mut out: Vec<_> = entries
            .values()
            .filter_map(|e| {
                let spec = e.active_spec.as_ref()?;
                (spec.parent.session_id == caller.session_id).then_some((e.started_at_ms, spec))
            })
            .collect();
        if out.is_empty() {
            return Err(invalid("caller has no active direct children to send to"));
        }
        out.sort_by_key(|(time, spec)| (*time, &spec.member, spec.child.session_id.as_str()));
        Ok(out.into_iter().map(|(_, spec)| spec.clone()).collect())
    }

    pub(crate) fn resolve_parent_session(&self, caller: &SessionRef) -> Result<SessionRef, Fault> {
        Ok(self.parent_delegation(caller)?.parent)
    }

    fn parent_delegation(&self, caller: &SessionRef) -> Result<Box<ChildDelegationSpec>, Fault> {
        let sc = self.registry().member_scope(caller).ok_or_else(|| {
            invalid("target \"parent\" is only valid inside a delegated child session")
        })?;
        sc.entries()
            .get(&caller.session_id)
            .and_then(|e| e.active_spec.clone())
            .map(Box::new)
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionOwnershipMismatch,
                    "caller no longer belongs to this delegation scope",
                )
            })
    }

    pub(crate) fn resolve_inspect(
        &self,
        caller: &SessionRef,
        member: &str,
        cap: &TurnCapability,
    ) -> Result<MemberInspectTarget, Fault> {
        let sc = self.require_scope(caller)?;
        let entries = sc.entries();
        let e = find_member(&entries, member)
            .ok_or_else(|| unknown_member_fault(&known_names(&entries)))?;
        if e.is_active() {
            return Ok(MemberInspectTarget::Active(e.session.clone()));
        }
        let names = name_map(&sc.root, &entries);
        let e = e.clone();
        drop(entries);
        let agent = agent_lookup(cap)
            .remove(&e.session.agent_id)
            .unwrap_or_else(|| e.session.agent_id.to_string());
        let p = names
            .get(&e.parent.session_id)
            .map(String::as_str)
            .or(Some("root"));
        let proj = project_entry(
            &e,
            &agent,
            p,
            cap,
            e.session.session_id != caller.session_id,
        );
        Ok(MemberInspectTarget::Settled {
            session: e.session.clone(),
            projection: Box::new(proj),
        })
    }

    pub(crate) fn resolve_member_session(
        &self,
        caller: &SessionRef,
        member: &str,
    ) -> Result<SessionRef, Fault> {
        let sc = self.require_scope(caller)?;
        let entries = sc.entries();
        find_member(&entries, member)
            .filter(|e| !e.closed && !e.released)
            .map(|e| e.session.clone())
            .ok_or_else(|| unknown_member_fault(&known_names(&entries)))
    }

    pub(super) fn resolve_close_member(
        &self,
        caller: &SessionRef,
        member: &str,
    ) -> Result<SessionRef, Fault> {
        let target = self.resolve_member_session(caller, member)?;
        if target.session_id == caller.session_id {
            return Err(super::action::invalid(
                "a team member cannot close its own session",
            ));
        }
        Ok(target)
    }

    pub(crate) fn resolve_wait_targets(
        &self,
        caller: &SessionRef,
        names: Option<&[String]>,
    ) -> Result<Option<Vec<SessionRef>>, Fault> {
        let Some(names) = names else {
            return Ok(None);
        };
        let sc = self.require_scope(caller)?;
        let entries = sc.entries();
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            let e = find_member(&entries, name)
                .ok_or_else(|| unknown_member_fault(&known_names(&entries)))?;
            if e.session.session_id == caller.session_id {
                return Err(invalid("wait targets must not include the calling session"));
            }
            if !out
                .iter()
                .any(|s: &SessionRef| s.session_id == e.session.session_id)
            {
                out.push(e.session.clone());
            }
        }
        Ok(Some(out))
    }
}

pub(crate) fn find_member<'a>(
    entries: &'a HashMap<SessionId, MemberEntry>,
    name: &str,
) -> Option<&'a MemberEntry> {
    let mut settled = None;
    for e in entries.values().filter(|e| e.member == name) {
        if e.is_active() {
            return Some(e);
        }
        if settled.is_none_or(|old| member_priority(e) > member_priority(old)) {
            settled = Some(e);
        }
    }
    settled
}

pub(crate) fn member_priority(e: &MemberEntry) -> (bool, i64, std::time::Instant, &str) {
    (
        e.is_active(),
        e.finished_at_ms.unwrap_or(e.started_at_ms),
        e.started_at,
        e.session.session_id.as_str(),
    )
}

fn known_names(entries: &HashMap<SessionId, MemberEntry>) -> Vec<String> {
    let mut names: Vec<_> = entries.values().map(|e| e.member.clone()).collect();
    names.sort();
    names.dedup();
    names
}

fn unknown_member_fault(known: &[String]) -> Fault {
    if known.is_empty() {
        invalid("target member does not exist in this delegation scope (no named members in scope)")
    } else {
        invalid(format!(
            "target member does not exist in this delegation scope (known members: {})",
            known.join(", ")
        ))
    }
}
