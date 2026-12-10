use crate::TurnCapability;
use crate::team::{
    action::{SendTarget, invalid},
    projection::{agent_lookup, name_map, project_entry},
    registry::{MemberEntry, MemberInspectTarget, ResolvedSendTarget, TeamManager, TeamScope},
};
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
        let reg = self.registry();
        let caller_scope = reg.member_scope(caller);
        let scope = caller_scope
            .clone()
            .or_else(|| reg.roots.get(caller).cloned());
        match target {
            SendTarget::Parent => {
                let sc = caller_scope.ok_or_else(|| {
                    invalid("target \"parent\" is only valid inside a delegated child session")
                })?;
                let parent = sc
                    .entries()
                    .get(caller)
                    .filter(|e| e.is_active())
                    .map(|e| e.parent.clone())
                    .ok_or_else(|| {
                        Fault::new(
                            FaultKind::SessionOwnershipMismatch,
                            "caller no longer belongs to this delegation scope",
                        )
                    })?;
                Ok(ResolvedSendTarget::Message(parent))
            }
            SendTarget::Member(member) => {
                let sc = scope.ok_or_else(|| {
                    invalid("no active delegation scope; create a delegated member first")
                })?;
                sc.ensure_open()?;
                let entries = sc.entries();
                let entry = find_member(&entries, &member)
                    .ok_or_else(|| unknown_member_fault(&known_names(&entries)))?;
                if entry.session == *caller {
                    return Err(invalid("cannot send a message to yourself"));
                }
                if entry.is_active() {
                    return Ok(ResolvedSendTarget::Message(entry.session.clone()));
                }
                if entry.released || entry.closed {
                    return Err(invalid(format!(
                        "target member '{member}' session was already released or closed and cannot continue; create a new member instead"
                    )));
                }
                if reg.roots.contains_key(&entry.session)
                    || reg
                        .member_scope(&entry.session)
                        .is_some_and(|c| !Arc::ptr_eq(&c, &sc))
                {
                    return Err(Fault::new(
                        FaultKind::SessionOwnershipMismatch,
                        "target member now belongs to another delegation scope",
                    ));
                }
                if entry.parent == *caller {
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
    ) -> Result<Vec<(String, SessionRef)>, Fault> {
        let sc = self
            .registry()
            .caller_scope(caller)
            .ok_or_else(|| invalid("caller has no active direct children to send to"))?;
        sc.ensure_open()?;
        let entries = sc.entries();
        let mut out: Vec<_> = entries
            .values()
            .filter_map(|e| {
                (e.is_active() && e.parent == *caller).then_some((
                    e.started_at_ms,
                    e.member.clone(),
                    e.session.clone(),
                ))
            })
            .collect();
        if out.is_empty() {
            return Err(invalid("caller has no active direct children to send to"));
        }
        out.sort_by(|l, r| {
            (l.0, &l.1, l.2.session_id.as_str()).cmp(&(r.0, &r.1, r.2.session_id.as_str()))
        });
        Ok(out.into_iter().map(|(_, m, s)| (m, s)).collect())
    }

    pub(crate) fn resolve_parent_session(&self, caller: &SessionRef) -> Result<SessionRef, Fault> {
        let sc = self.registry().member_scope(caller).ok_or_else(|| {
            invalid("target \"parent\" is only valid inside a delegated child session")
        })?;
        sc.entries()
            .get(caller)
            .filter(|e| e.is_active())
            .map(|e| e.parent.clone())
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
        let agent = agent_lookup(cap)
            .remove(&e.session.agent_id)
            .unwrap_or_else(|| e.session.agent_id.to_string());
        let p = names
            .get(&e.parent.session_id)
            .map(String::as_str)
            .or(Some("root"));
        let proj = project_entry(e, &agent, p, cap);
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
            .map(|e| e.session.clone())
            .ok_or_else(|| unknown_member_fault(&known_names(&entries)))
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
            if &e.session == caller {
                return Err(invalid("wait targets must not include the calling session"));
            }
            if !out.contains(&e.session) {
                out.push(e.session.clone());
            }
        }
        Ok(Some(out))
    }
}

fn find_member<'a>(
    entries: &'a HashMap<SessionRef, MemberEntry>,
    name: &str,
) -> Option<&'a MemberEntry> {
    entries
        .values()
        .find(|e| e.is_active() && e.member == name)
        .or_else(|| {
            entries
                .values()
                .filter(|e| e.member == name)
                .max_by_key(|e| e.finished_at_ms.unwrap_or(e.started_at_ms))
        })
}

fn known_names(entries: &HashMap<SessionRef, MemberEntry>) -> Vec<String> {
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
