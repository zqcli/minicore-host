//! Retiring a collaboration scope revokes its authority without closing its root.
use super::registry::{Registry, TeamManager, TeamScope, closed, id_fault};
use crate::{TurnCapability, collaboration::ChildDelegationSpec};
use minicore_host_protocol::*;
use std::{collections::VecDeque, sync::Arc};
use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard};

type ScopeOperationLease = (Arc<TeamScope>, OwnedRwLockReadGuard<()>);

#[derive(Default)]
pub(super) struct ScopeWork {
    pub delivering: usize,
    pub reclaiming: usize,
    pub pending: VecDeque<Arc<PendingHandoff>>,
    pub(super) failed_reclaims: Vec<SessionRef>,
    pub(super) retiring: bool,
}

pub(super) struct PendingHandoff {
    pub spec: ChildDelegationSpec,
    pub text: String,
    pub outcome: Option<TurnOutcome>,
    pub terminal_turn_id: Option<TurnId>,
}

impl PendingHandoff {
    pub(super) fn deliver(&self, scope: &TeamScope) -> Result<(), Fault> {
        let input = MessageInput {
            message_id: MessageId::new().map_err(id_fault)?,
            mode: MessageMode::FollowUp,
            text: self.text.clone(),
            in_reply_to: Some(self.spec.task_message_id.clone()),
        };
        scope
            .host_handle
            .deliver_handoff(
                &self.spec,
                self.outcome,
                self.terminal_turn_id.clone(),
                Some(input),
            )?
            .ok_or_else(|| blocked("delegation result was not accepted"))?;
        Ok(())
    }
}

impl TeamManager {
    pub(super) fn finish_reclaim(
        &self,
        scope: &Arc<TeamScope>,
        child: SessionRef,
        succeeded: bool,
    ) {
        let mut reg = self.registry();
        reg.evicting.remove(&child.session_id);
        let mut work = scope.work.lock().unwrap();
        work.reclaiming -= 1;
        if !succeeded {
            work.failed_reclaims.push(child);
        }
        scope.state_changed.notify_waiters();
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct TeamScopeBlockers {
    pub pending_creates: usize,
    pub running: usize,
    pub idle_memory: usize,
    pub idle_persistent: usize,
    pub pending_handoffs: usize,
    pub cleanup: bool,
}

impl Registry {
    pub(super) fn ensure_available(&self, id: &SessionId) -> Result<(), Fault> {
        if self.evicting.contains(id)
            || self.roots.get(id).is_some_and(|s| s.closing.is_cancelled())
            || self.members.contains_key(id) && self.live_member_scope(id).is_none()
        {
            return Err(closed());
        }
        Ok(())
    }

    fn blockers(&self, id: &SessionId) -> TeamScopeBlockers {
        let mut result = TeamScopeBlockers {
            pending_creates: self.pending_creates.get(id).map_or(0, |set| set.len()),
            ..Default::default()
        };
        if let Some(scope) = self.roots.get(id) {
            let entries = scope.entries();
            let work = scope.work.lock().unwrap();
            result.pending_handoffs = work.pending.len() + work.delivering;
            result.cleanup = scope.closing.is_cancelled()
                || work.reclaiming > 0
                || scope.operations.try_write().is_err();
            result.idle_memory = work.failed_reclaims.len();
            for (id, e) in entries.iter() {
                result.cleanup |= self.evicting.contains(id);
                if e.is_active() {
                    result.running += 1;
                } else if !e.closed && !e.released {
                    if e.temporary {
                        result.idle_memory += 1;
                    } else {
                        result.idle_persistent += 1;
                    }
                }
            }
        }
        result
    }

    fn revoke(&mut self, scope: &Arc<TeamScope>) {
        scope.closing.cancel();
        let old = Arc::downgrade(scope);
        self.retained_lru.retain(|(weak, _)| !weak.ptr_eq(&old));
        scope.state_changed.notify_waiters();
    }
}

impl TeamManager {
    pub(crate) fn is_live_delegated_child(&self, session_id: &SessionId) -> bool {
        let reg = self.registry();
        // Keep the rebind interlock until all retirement work has completed.
        reg.members.contains_key(session_id) || reg.evicting.contains(session_id)
    }

    pub(crate) fn live_parent(&self, session_id: &SessionId) -> Option<SessionRef> {
        self.live_lineage(session_id).map(|(parent, _)| parent)
    }

    /// Membership outlives a task's settlement hook. Read both identities from
    /// one live scope so retirement cannot mix two different memberships.
    pub(crate) fn live_lineage(&self, session_id: &SessionId) -> Option<(SessionRef, SessionRef)> {
        let reg = self.registry();
        let scope = reg.live_member_scope(session_id)?;
        scope
            .entries()
            .get(session_id)
            .map(|entry| (entry.parent.clone(), scope.root.clone()))
    }

    pub(super) fn operation_lease(
        &self,
        cap: &TurnCapability,
    ) -> Result<Option<ScopeOperationLease>, Fault> {
        let caller = &cap.source().session;
        let (scope, lease) = {
            let reg = self.registry();
            reg.ensure_available(&caller.session_id)?;
            let Some(scope) = reg.caller_scope(caller) else {
                return Ok(None);
            };
            let guard = Arc::clone(&scope.operations)
                .try_read_owned()
                .map_err(|_| closed())?;
            (scope, guard)
        };
        if cap.session_snapshot(&scope.root)?.binding_revision != scope.binding_revision {
            return Err(closed());
        }
        scope.ensure_open()?;
        Ok(Some((scope, lease)))
    }

    pub(crate) fn rebind_scope_blockers(
        &self,
        root_session_id: &SessionId,
    ) -> Option<TeamScopeBlockers> {
        let blockers = self.registry().blockers(root_session_id);
        (blockers != TeamScopeBlockers::default()).then_some(blockers)
    }

    /// Called under the root's binding gate before committing a new binding.
    pub(crate) fn revoke_empty_scope(&self, root_session_id: &SessionId) -> Result<(), Fault> {
        let mut reg = self.registry();
        if reg.blockers(root_session_id) != TeamScopeBlockers::default()
            || reg.members.contains_key(root_session_id)
            || reg.evicting.contains(root_session_id)
        {
            return Err(blocked("Session still belongs to a team scope"));
        }
        if let Some(scope) = reg.roots.remove(root_session_id) {
            reg.revoke(&scope);
            reg.remove_scope_members(&scope);
        }
        Ok(())
    }

    pub(crate) fn begin_retire_scope(
        &self,
        root_session_id: &SessionId,
        drain_handoffs: bool,
    ) -> Result<RetireScopePlan, Fault> {
        let reg = self.registry();
        if reg.members.contains_key(root_session_id)
            || reg.evicting.contains(root_session_id)
            || reg.pending_creates.contains_key(root_session_id)
        {
            return Err(blocked(
                "cannot retire a delegated child or a scope with pending creates",
            ));
        }
        let Some(scope) = reg.roots.get(root_session_id).cloned() else {
            return Ok(RetireScopePlan::default());
        };
        let lease = Arc::clone(&scope.operations)
            .try_write_owned()
            .map_err(|_| blocked("team operations are in progress"))?;
        let (members, handoffs) = reg.retirement_snapshot(&scope, drain_handoffs)?;
        Ok(RetireScopePlan {
            scope: Some((scope, lease)),
            members,
            handoffs,
        })
    }
}

type RetirementSnapshot = (Vec<Retirement>, VecDeque<Arc<PendingHandoff>>);

impl Registry {
    fn retirement_snapshot(
        &self,
        scope: &TeamScope,
        drain_handoffs: bool,
    ) -> Result<RetirementSnapshot, Fault> {
        let mut members = Vec::new();
        let handoffs = {
            let entries = scope.entries();
            let work = scope.work.lock().unwrap();
            if work.delivering != 0
                || work.reclaiming != 0
                || (scope.closing.is_cancelled() && !work.retiring)
            {
                return Err(blocked("team delivery or cleanup is in progress"));
            }
            if !drain_handoffs && !work.pending.is_empty() {
                return Err(blocked("team results await delivery"));
            }
            for (id, entry) in entries.iter() {
                if entry.is_active() || self.evicting.contains(id) {
                    return Err(blocked("team members are running or being evicted"));
                }
                if !entry.closed && !entry.released {
                    members.push(if entry.temporary {
                        Retirement::ReleaseMemory(entry.session.clone())
                    } else {
                        Retirement::DetachReuseOnly(id.clone())
                    });
                }
            }
            members.extend(
                work.failed_reclaims
                    .iter()
                    .cloned()
                    .map(Retirement::ReleaseMemory),
            );
            work.pending.clone()
        };
        Ok((members, handoffs))
    }
}

#[derive(PartialEq)]
enum Retirement {
    ReleaseMemory(SessionRef),
    DetachReuseOnly(SessionId),
}

/// Dropping the preflight only releases the exclusive operation lease. Once
/// execution revokes authority, retries resume outstanding work on a sealed scope.
#[must_use]
#[derive(Default)]
pub(crate) struct RetireScopePlan {
    scope: Option<(Arc<TeamScope>, OwnedRwLockWriteGuard<()>)>,
    members: Vec<Retirement>,
    handoffs: VecDeque<Arc<PendingHandoff>>,
}

impl RetireScopePlan {
    pub(crate) fn member_ids(&self) -> impl Iterator<Item = SessionId> + '_ {
        self.members.iter().map(|item| match item {
            Retirement::ReleaseMemory(session) => session.session_id.clone(),
            Retirement::DetachReuseOnly(id) => id.clone(),
        })
    }

    pub(crate) async fn execute(
        self,
        manager: &TeamManager,
    ) -> Result<TeamRetireScopeResult, Fault> {
        let mut result = TeamRetireScopeResult {
            retired: self.scope.is_some(),
            closed_memory_members: 0,
            detached_persistent_members: 0,
            drained_handoffs: 0,
        };
        let Some((scope, _lease)) = self.scope else {
            return Ok(result);
        };
        {
            // Host has fenced peer input on every candidate. Recheck for
            // eviction, closure or a handoff that changed the plan meanwhile.
            let mut reg = manager.registry();
            let id = &scope.root.session_id;
            if !reg.roots.get(id).is_some_and(|s| Arc::ptr_eq(s, &scope))
                || reg.pending_creates.contains_key(id)
                || reg.members.contains_key(id)
                || reg.evicting.contains(id)
            {
                return Err(blocked("team scope changed during preflight"));
            }
            let (members, pending) = reg.retirement_snapshot(&scope, true)?;
            if members != self.members
                || pending.len() != self.handoffs.len()
                || pending
                    .iter()
                    .zip(&self.handoffs)
                    .any(|(a, b)| !Arc::ptr_eq(a, b))
            {
                return Err(blocked("team obligations changed during preflight"));
            }
            scope.work.lock().unwrap().retiring = true;
            reg.revoke(&scope);
        }
        for pending in self.handoffs {
            pending.deliver(&scope)?;
            scope.work.lock().unwrap().pending.pop_front();
            result.drained_handoffs += 1;
        }
        for member in self.members {
            match member {
                Retirement::ReleaseMemory(session) => {
                    if !scope
                        .host_handle
                        .reclaim_temporary_if_idle(&session)
                        .await?
                    {
                        return Err(blocked("memory member is no longer idle"));
                    }
                    let mut entries = scope.entries();
                    if let Some(entry) = entries.get_mut(&session.session_id) {
                        entry.released = true;
                        entry.closed = true;
                    }
                    scope
                        .work
                        .lock()
                        .unwrap()
                        .failed_reclaims
                        .retain(|s| s.session_id != session.session_id);
                    result.closed_memory_members += 1;
                }
                Retirement::DetachReuseOnly(_) => result.detached_persistent_members += 1,
            }
        }
        let mut reg = manager.registry();
        reg.remove_scope_members(&scope);
        reg.remove_root_if_same(&scope);
        Ok(result)
    }
}

fn blocked(reason: &'static str) -> Fault {
    Fault::new(FaultKind::SessionTeamScopeActive, reason)
}

#[cfg(test)]
#[path = "retire_tests.rs"]
mod tests;
