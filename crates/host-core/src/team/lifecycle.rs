use crate::TurnCapability;
use crate::collaboration::{ChildDelegationSpec, ChildSettleHook, RootCloseHook};
use crate::team::{
    action::invalid,
    diagnostics,
    registry::{DispatchContext, MemberEntry, Registry, TeamManager, TeamScope},
};
use minicore_host_protocol::*;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Weak, atomic::Ordering};

pub(crate) struct DelegationStart {
    pub allow_delegation: Option<bool>,
    pub temporary: bool,
    pub name: String,
    pub reservation: Option<CreateReservation>,
}

pub(crate) struct CreateReservation {
    manager: Weak<TeamManager>,
    pub(crate) root: SessionRef,
    name: Option<String>,
}

impl CreateReservation {
    fn release(&mut self, registry: &mut Registry) {
        let Some(name) = self.name.take() else {
            return;
        };
        let pending = registry
            .pending_creates
            .get_mut(&self.root.session_id)
            .expect("pending create missing");
        pending.remove(&name);
        if pending.is_empty() {
            registry.pending_creates.remove(&self.root.session_id);
        }
    }
}

impl Drop for CreateReservation {
    fn drop(&mut self) {
        if self.name.is_some()
            && let Some(mgr) = self.manager.upgrade()
            && let Ok(mut reg) = mgr.state.lock()
        {
            self.release(&mut reg);
        }
    }
}

struct StartPlan {
    spec: ChildDelegationSpec,
    depth: usize,
    allow: bool,
    prev: Option<MemberEntry>,
}

impl TeamManager {
    pub(crate) fn reserve_create(
        self: &Arc<Self>,
        capability: &TurnCapability,
        name: &str,
        allow_delegation: Option<bool>,
    ) -> Result<CreateReservation, Fault> {
        let limit = capability.max_active_team_members()?;
        let src = capability.source();
        let mut reg = self.registry();
        reg.ensure_available(&src.session.session_id)?;
        let scope = reg.caller_scope(&src.session);
        let root = scope.as_ref().map_or(&src.session, |s| &s.root).clone();
        if let Some(s) = &scope {
            s.ensure_open()?;
        }
        let entries = scope.as_ref().map(|s| s.entries());
        let parent = entries
            .as_deref()
            .and_then(|m| m.get(&src.session.session_id))
            .filter(|e| e.is_active());
        delegation_depth(&root, &src.session, parent, allow_delegation)?;
        let res = check_admission(&reg, &root, entries.as_deref(), name, limit);
        let active = reg.pending_count(&root) + entries.as_deref().map_or(0, active_count);
        drop(entries);
        if let Err(fault) = res {
            drop(reg);
            if fault.kind() == Some(FaultKind::SessionBusy) {
                diagnostics::delegation_capacity_rejected(
                    src,
                    &root,
                    Some(name),
                    active,
                    limit.get(),
                    &fault,
                );
            }
            return Err(fault);
        }
        reg.pending_creates
            .entry(root.session_id.clone())
            .or_default()
            .insert(name.to_owned());
        Ok(CreateReservation {
            manager: Arc::downgrade(self),
            root,
            name: Some(name.to_owned()),
        })
    }

    fn ensure_scope(
        self: &Arc<Self>,
        cap: &TurnCapability,
        reserved: Option<&SessionRef>,
    ) -> Result<Arc<TeamScope>, Fault> {
        cap.check_active()?;
        let src = cap.source();
        let handle = cap.team_host_handle()?;
        let binding_revision = cap.session_snapshot(&src.session)?.binding_revision;
        let scope = {
            let mut reg = self.registry();
            let id = (src.host_id.clone(), src.host_incarnation.clone());
            if reg.host.as_ref().is_some_and(|h| h != &id) {
                return Err(Fault::new(
                    FaultKind::HostOwnershipMismatch,
                    "scope manager belongs to another Host incarnation",
                ));
            }
            reg.host.get_or_insert(id);
            reg.ensure_available(&src.session.session_id)?;
            let existing = reg.caller_scope(&src.session);
            let root = existing.as_ref().map_or(&src.session, |s| &s.root);
            if reserved.is_some_and(|r| r.session_id != root.session_id)
                || existing.as_ref().is_some_and(|scope| {
                    root.session_id == src.session.session_id
                        && scope.binding_revision != binding_revision
                })
            {
                return Err(Fault::new(
                    FaultKind::SessionOwnershipMismatch,
                    "caller delegation changed before task acceptance",
                ));
            }
            if let Some(scope) = existing {
                scope
            } else {
                reg.last_incarnation = reg.last_incarnation.checked_add(1).ok_or_else(|| {
                    Fault::new(
                        FaultKind::HostInternalUnexpected,
                        "team incarnation exhausted",
                    )
                })?;
                let s = TeamScope::new(
                    src.session.clone(),
                    binding_revision,
                    reg.last_incarnation,
                    handle,
                );
                reg.roots
                    .insert(src.session.session_id.clone(), Arc::clone(&s));
                s
            }
        };
        scope.ensure_open()?;
        if !scope.root_bound.load(Ordering::Acquire) {
            let _guard = scope.bind_gate.lock().expect("bind gate poisoned");
            if !scope.root_bound.load(Ordering::Acquire) {
                let (mgr, sw) = (Arc::downgrade(self), Arc::downgrade(&scope));
                let hook: RootCloseHook = Arc::new(move || {
                    if let (Some(m), Some(s)) = (mgr.upgrade(), sw.upgrade()) {
                        m.on_root_closed(&s);
                    }
                });
                if let Err(err) = cap.bind_root_scope(scope.closing.clone(), hook) {
                    scope.closing.cancel();
                    self.remove_root(&scope);
                    return Err(err);
                }
                scope.root_bound.store(true, Ordering::Release);
            }
        }
        scope.ensure_open()?;
        Ok(scope)
    }

    fn prepare_dispatch(
        self: &Arc<Self>,
        cap: &TurnCapability,
        scope: &Arc<TeamScope>,
        origin: &ToolCallRef,
        target: &SessionRef,
        msg_id: &MessageId,
        mut start: DelegationStart,
    ) -> Result<StartPlan, Fault> {
        let limit = start
            .reservation
            .is_none()
            .then(|| cap.max_active_team_members())
            .transpose()?;
        let src = cap.source();
        let mut reg = self.registry();
        scope.ensure_open()?;
        if !reg.is_current(scope) || reg.evicting.contains(&target.session_id) {
            return Err(super::registry::closed());
        }
        if reg.roots.contains_key(&target.session_id) {
            return Err(Fault::new(
                FaultKind::SessionOwnershipMismatch,
                "a root scope holder cannot be its own delegated member",
            ));
        }
        if reg
            .member_scope(target)
            .is_some_and(|o| !Arc::ptr_eq(scope, &o))
        {
            return Err(Fault::new(
                FaultKind::SessionOwnershipMismatch,
                "Session already belongs to another delegation scope",
            ));
        }
        let mut entries = scope.entries();
        if entries
            .get(&target.session_id)
            .is_some_and(MemberEntry::is_active)
        {
            return Err(invalid("delegated member already started another task"));
        }
        let prev = entries.get(&target.session_id).cloned();
        if start.reservation.is_none()
            && prev.as_ref().is_none_or(|p| {
                p.closed || p.released || p.parent.session_id != src.session.session_id
            })
        {
            return Err(invalid("delegated member is no longer reusable"));
        }
        let parent = entries
            .get(&src.session.session_id)
            .filter(|e| e.is_active());
        let depth = delegation_depth(&scope.root, &src.session, parent, start.allow_delegation)?;
        if let Some(mut res) = start.reservation.take() {
            res.release(&mut reg);
        } else {
            let lim = limit.expect("unreserved start has a sampled limit");
            let res = check_admission(&reg, &scope.root, Some(&entries), &start.name, lim);
            let active = reg.pending_count(&scope.root) + active_count(&entries);
            if let Err(fault) = res {
                drop(entries);
                drop(reg);
                if fault.kind() == Some(FaultKind::SessionBusy) {
                    diagnostics::delegation_capacity_rejected(
                        src,
                        &scope.root,
                        Some(&start.name),
                        active,
                        lim.get(),
                        &fault,
                    );
                }
                return Err(fault);
            }
        }
        reg.retained_lru
            .retain(|(_, s)| s.session_id != target.session_id);
        let allow = start.allow_delegation.unwrap_or_default();
        let spec = ChildDelegationSpec {
            host_id: src.host_id.clone(),
            host_incarnation: src.host_incarnation.clone(),
            root: scope.root.clone(),
            parent: src.session.clone(),
            child: target.clone(),
            member: start.name,
            task_message_id: msg_id.clone(),
            origin: origin.clone(),
            temporary: start.temporary,
        };
        entries.insert(
            target.session_id.clone(),
            MemberEntry::new_active(spec.clone(), depth, allow),
        );
        reg.members
            .insert(target.session_id.clone(), Arc::downgrade(scope));
        scope.state_changed.notify_waiters();
        Ok(StartPlan {
            spec,
            depth,
            allow,
            prev,
        })
    }

    pub(crate) fn start_member(
        self: &Arc<Self>,
        cap: &TurnCapability,
        dispatch: DispatchContext,
        target: SessionRef,
        input: MessageInput,
        start: DelegationStart,
    ) -> Result<MessageAccepted, Fault> {
        dispatch.check()?;
        cap.check_active()?;
        if target.session_id == cap.source().session.session_id {
            return Err(Fault::new(
                FaultKind::SessionOwnershipMismatch,
                "a Session cannot delegate to itself",
            ));
        }
        let scope = self.ensure_scope(cap, start.reservation.as_ref().map(|r| &r.root))?;
        let StartPlan {
            spec,
            depth,
            allow,
            prev,
        } = self.prepare_dispatch(
            cap,
            &scope,
            &dispatch.origin,
            &target,
            &input.message_id,
            start,
        )?;

        let (mgr, sw, hook_spec) = (Arc::downgrade(self), Arc::downgrade(&scope), spec.clone());
        let on_settled: ChildSettleHook = Arc::new(move |settlement| {
            if let (Some(m), Some(s)) = (mgr.upgrade(), sw.upgrade()) {
                m.on_child_settled(&s, hook_spec.clone(), settlement);
            }
        });
        match cap.dispatch_delegated_child(spec.clone(), input, on_settled) {
            Ok(accepted) => {
                let active = active_count(&scope.entries());
                diagnostics::delegation_started(
                    &spec,
                    depth,
                    prev.is_none().then_some(allow),
                    active,
                );
                Ok(accepted)
            }
            Err(error) => {
                self.rollback_dispatch(&scope, &target, &spec.task_message_id, prev);
                Err(error)
            }
        }
    }

    fn rollback_dispatch(
        &self,
        scope: &Arc<TeamScope>,
        target: &SessionRef,
        task_id: &MessageId,
        prev: Option<MemberEntry>,
    ) {
        let mut reg = self.registry();
        let mut entries = scope.entries();
        if !entries
            .get(&target.session_id)
            .and_then(|e| e.active_spec.as_ref())
            .is_some_and(|s| &s.task_message_id == task_id)
        {
            return;
        }
        if let Some(p) = prev {
            let lru = p.temporary && !p.closed && !p.released;
            entries.insert(target.session_id.clone(), p);
            if lru {
                reg.retained_lru
                    .push_back((Arc::downgrade(scope), target.clone()));
            }
        } else {
            entries.remove(&target.session_id);
            reg.members.remove(&target.session_id);
        }
        scope.state_changed.notify_waiters();
    }
}

pub(crate) fn active_count(entries: &HashMap<SessionId, MemberEntry>) -> usize {
    entries.values().filter(|e| e.is_active()).count()
}

fn check_admission(
    reg: &Registry,
    root: &SessionRef,
    entries: Option<&HashMap<SessionId, MemberEntry>>,
    name: &str,
    limit: NonZeroUsize,
) -> Result<(), Fault> {
    if reg.pending_count(root) + entries.map_or(0, active_count) >= limit.get() {
        return Err(Fault::new(
            FaultKind::SessionBusy,
            format!("active team member limit ({limit}) reached"),
        ));
    }
    if reg
        .pending_creates
        .get(&root.session_id)
        .is_some_and(|p| p.contains(name))
        || entries.is_some_and(|m| m.values().any(|e| e.is_active() && e.member == name))
    {
        let mut active: Vec<String> = entries
            .map(|m| {
                m.values()
                    .filter(|e| e.is_active())
                    .map(|e| e.member.clone())
                    .collect()
            })
            .unwrap_or_default();
        active.sort();
        active.dedup();
        return Err(if active.is_empty() {
            invalid(
                "member name is already reserved or active in this delegation scope; choose a unique member name",
            )
        } else {
            invalid(format!(
                "member name is already active in this delegation scope (active members: {}); choose a unique member name",
                active.join(", ")
            ))
        });
    }
    Ok(())
}

fn delegation_depth(
    root: &SessionRef,
    caller: &SessionRef,
    parent: Option<&MemberEntry>,
    grant: Option<bool>,
) -> Result<usize, Fault> {
    if let Some(p) = parent {
        if grant == Some(true) {
            return Err(invalid("only a root Session can grant delegation"));
        }
        if !p.allow_delegation {
            return Err(invalid(
                "this delegated Session is not allowed to start new delegated work",
            ));
        }
        Ok(p.depth + 1)
    } else if caller.session_id == root.session_id {
        Ok(1)
    } else {
        Err(Fault::new(
            FaultKind::SessionOwnershipMismatch,
            "caller no longer belongs to this delegation scope",
        ))
    }
}
