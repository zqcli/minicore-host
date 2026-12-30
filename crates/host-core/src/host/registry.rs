use super::*;
use std::collections::{HashMap, HashSet};

#[derive(Default)]
pub(super) struct SessionRegistry {
    sessions: HashMap<SessionId, Arc<SessionController>>,
    session_load_failures: BTreeMap<SessionId, (Option<AgentId>, Fault)>,
}

#[derive(Clone)]
pub(super) struct PendingReconcile {
    pub session_id: SessionId,
    pub from_agent_id: AgentId,
    pub to_agent_id: AgentId,
    pub operation_id: OperationId,
}

#[derive(Default)]
pub(crate) struct HostCoordinationLock {
    pub(super) next_barrier: u64,
    pub(super) rebind_reservations: HashSet<SessionId>,
    pub(super) pinned_agents: HashSet<AgentId>,
    pub(super) pending_reconciles: HashMap<SessionId, PendingReconcile>,
}
impl HostCoordinationLock {
    pub(crate) fn ensure_unpinned(&self, id: &AgentId) -> Result<(), Fault> {
        if self.pinned_agents.contains(id) {
            return Err(Fault::new(
                FaultKind::SessionBusy,
                "Agent is reserved for Session rebinding",
            ));
        }
        Ok(())
    }
    pub(crate) fn ensure_removable(&self, id: &AgentId) -> Result<(), Fault> {
        self.ensure_unpinned(id)?;
        if self
            .pending_reconciles
            .values()
            .any(|p| &p.from_agent_id == id || &p.to_agent_id == id)
        {
            return Err(Fault::new(
                FaultKind::SessionReconcileRequired,
                "Agent participates in an unresolved Session binding",
            ));
        }
        Ok(())
    }
}
impl Host {
    pub(crate) fn coordinate(&self) -> std::sync::MutexGuard<'_, HostCoordinationLock> {
        self.coordination
            .lock()
            .expect("Host coordination poisoned")
    }
    fn registry(&self) -> std::sync::MutexGuard<'_, SessionRegistry> {
        self.sessions.lock().expect("Session registry poisoned")
    }
    pub(crate) fn lookup_session(&self, id: &SessionId) -> Result<Arc<SessionController>, Fault> {
        self.lookup_session_for(id, None)
    }
    pub(super) fn lookup_session_for(
        &self,
        id: &SessionId,
        caller: Option<&CallerContext>,
    ) -> Result<Arc<SessionController>, Fault> {
        let r = self.registry();
        if let Some((owner, f)) = r.session_load_failures.get(id)
            && (owner.is_some() || caller.is_some_and(|c| c.session_origin().is_user()))
        {
            return Err(f.clone());
        }
        r.sessions
            .get(id)
            .cloned()
            .ok_or_else(|| Fault::new(FaultKind::AgentSessionNotFound, "Session is not retained"))
    }
    pub(super) fn recovery_counts(&self) -> (u64, u64) {
        let r = self.registry();
        (
            r.sessions.len() as u64,
            r.session_load_failures.len() as u64,
        )
    }
    pub(super) fn all_sessions(&self) -> Vec<Arc<SessionController>> {
        let mut v: Vec<_> = self.registry().sessions.values().cloned().collect();
        v.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        v
    }
    pub(crate) fn bound_sessions(&self, agent: &AgentId) -> Vec<Arc<SessionController>> {
        self.sessions_for_agents(|id| id == agent)
    }
    pub(super) fn sessions_for_agents(
        &self,
        include: impl Fn(&AgentId) -> bool,
    ) -> Vec<Arc<SessionController>> {
        let mut sessions: Vec<_> = self
            .registry()
            .sessions
            .values()
            .filter(|s| include(&s.published_agent_id()))
            .cloned()
            .collect();
        sessions.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        sessions
    }
    pub(super) fn group_sessions(
        &self,
        mut groups: BTreeMap<AgentId, Vec<Arc<SessionController>>>,
    ) -> BTreeMap<AgentId, Vec<Arc<SessionController>>> {
        if !groups.is_empty() {
            for session in self.registry().sessions.values() {
                if let Some(group) = groups.get_mut(&session.published_agent_id()) {
                    group.push(Arc::clone(session));
                }
            }
            for group in groups.values_mut() {
                group.sort_unstable_by(|a, b| a.id.cmp(&b.id));
            }
        }
        groups
    }

    pub(crate) fn register_session(&self, s: Arc<SessionController>) {
        self.registry().sessions.insert(s.id.clone(), s);
    }
    pub(crate) fn remove_session(&self, s: &Arc<SessionController>) -> bool {
        let mut r = self.registry();
        if !r
            .sessions
            .get(&s.id)
            .is_some_and(|current| Arc::ptr_eq(current, s))
        {
            return false;
        }
        r.sessions.remove(&s.id);
        true
    }
    pub(crate) fn register_failure(&self, id: SessionId, agent: Option<AgentId>, f: Fault) {
        self.registry().session_load_failures.insert(id, (agent, f));
    }
    pub(crate) fn unavailable_children(&self, agent: &AgentId, mode: StorageMode) -> bool {
        self.registry()
            .session_load_failures
            .values()
            .any(|(owner, _)| match owner {
                Some(owner) => owner == agent,
                None => mode == StorageMode::Persistent,
            })
    }
    pub(crate) fn failures_for(&self, agent: &AgentId) -> Vec<SessionLoadFailure> {
        self.registry()
            .session_load_failures
            .iter()
            .filter(|(_, (owner, _))| owner.as_ref() == Some(agent))
            .map(|(id, (_, fault))| SessionLoadFailure {
                session_id: id.clone(),
                fault: fault.clone(),
            })
            .collect()
    }
}
