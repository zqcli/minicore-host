use super::{
    CollaborationRegistry, DEFAULT_MAX_RETAINED_MEMORY_SESSIONS, EvictionPermit,
    MAX_SETTLED_GLOBAL, MAX_SETTLED_PER_SESSION, diagnostics, registry::State,
};
use minicore_host_protocol::SessionId;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tracing::instrument::WithSubscriber;

impl State {
    /// Only fully acknowledged terminal facts count against the budgets. A
    /// pending handoff or a racing confirmation must retain its exact record.
    pub fn prune_settled(&mut self) {
        if self.tasks.len() <= MAX_SETTLED_PER_SESSION {
            return;
        }
        let mut counts = HashMap::new();
        let mut total = 0;
        let mut remove = Vec::new();
        for (index, task) in self.tasks.iter().enumerate().rev() {
            if task.busy() {
                continue;
            }
            let ids = [task.caller(), task.target.as_ref()];
            if total >= MAX_SETTLED_GLOBAL
                || ids
                    .into_iter()
                    .flatten()
                    .any(|id| counts.get(id) == Some(&MAX_SETTLED_PER_SESSION))
            {
                remove.push(index);
            } else {
                total += 1;
                for id in ids.into_iter().flatten() {
                    *counts.entry(id).or_insert(0) += 1;
                }
            }
        }
        for index in remove {
            self.tasks.remove(index);
        }
    }
}

impl CollaborationRegistry {
    pub fn register_memory_managed(self: &Arc<Self>, session_id: SessionId) {
        {
            let mut state = self.lock();
            state.memory.retain(|id| id != &session_id);
            state.memory.push_back(session_id);
        }
        self.schedule_eviction();
    }

    pub fn touch_memory_managed(&self, session_id: &SessionId) {
        let mut state = self.lock();
        if let Some(index) = state.memory.iter().position(|id| id == session_id) {
            state.memory.remove(index);
            state.memory.push_back(session_id.clone());
        }
    }

    pub fn on_session_idle(self: &Arc<Self>, session_id: &SessionId) {
        self.touch_memory_managed(session_id);
        self.schedule_eviction();
    }

    fn eviction_permit(self: &Arc<Self>, skipped: &HashSet<SessionId>) -> Option<EvictionPermit> {
        let mut state = self.lock();
        if state.memory.len() <= DEFAULT_MAX_RETAINED_MEMORY_SESSIONS + state.evicting.len() {
            return None;
        }
        // Do not evict the sole idle Session merely because active delegations
        // pushed the total over budget. Busy and already claimed Sessions do
        // not count towards the retained idle set.
        let mut candidates = state.memory.iter().filter(|id| {
            !skipped.contains(*id) && !state.evicting.contains(*id) && !state.busy(id)
        });
        let session_id = candidates.next()?.clone();
        candidates.nth(DEFAULT_MAX_RETAINED_MEMORY_SESSIONS - 1)?;
        state.evicting.insert(session_id.clone());
        self.start_work();
        Some(EvictionPermit {
            registry: self.clone(),
            session_id,
        })
    }

    pub(super) fn schedule_eviction(self: &Arc<Self>) {
        let Some(handle) = self.handle.get().cloned() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let mut skipped = HashSet::new();
        let Some(first) = self.eviction_permit(&skipped) else {
            return;
        };
        let registry = self.clone();
        runtime.spawn(
            async move {
                let mut next = Some(first);
                while let Some(permit) = next {
                    let id = &permit.session_id;
                    // The Host resolves the current binding and performs its own
                    // revision-checked idle close. An ordinary send can win here.
                    match handle.reclaim_memory_if_idle(id).await {
                        Ok(true) => {
                            registry.remove_session_state(id);
                            diagnostics::delegation_memory_evicted(
                                &handle,
                                id,
                                DEFAULT_MAX_RETAINED_MEMORY_SESSIONS,
                                true,
                            );
                        }
                        Ok(false) => {
                            skipped.insert(id.clone());
                        }
                        Err(fault) => {
                            diagnostics::eviction_failed(&handle, id, &fault);
                            diagnostics::delegation_memory_evicted(
                                &handle,
                                id,
                                DEFAULT_MAX_RETAINED_MEMORY_SESSIONS,
                                false,
                            );
                            skipped.insert(id.clone());
                        }
                    }
                    drop(permit);
                    next = registry.eviction_permit(&skipped);
                }
            }
            .with_current_subscriber(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collaboration::registry::tests::{params, registry, session};

    #[test]
    fn only_idle_overflow_is_claimed_and_the_permit_fences_both_directions() {
        let reg = registry();
        let (caller, busy, oldest, next) = (session(), session(), session(), session());
        let active = reg.reserve(params(&caller, &busy)).unwrap();
        for id in [
            &caller.session_id,
            &busy.session_id,
            &oldest.session_id,
            &next.session_id,
        ] {
            reg.register_memory_managed(id.clone());
        }
        for _ in 2..DEFAULT_MAX_RETAINED_MEMORY_SESSIONS {
            reg.register_memory_managed(SessionId::new().unwrap());
        }
        let skipped = HashSet::new();
        assert!(reg.eviction_permit(&skipped).is_none());
        reg.touch_memory_managed(&oldest.session_id);
        reg.register_memory_managed(SessionId::new().unwrap());
        let permit = reg.eviction_permit(&skipped).unwrap();
        assert_eq!(permit.session_id, next.session_id);
        assert_eq!(reg.inflight_work(), 2);
        assert!(reg.eviction_permit(&skipped).is_none());
        assert!(reg.reserve(params(&next, &oldest)).is_err());
        assert!(reg.reserve(params(&oldest, &next)).is_err());
        drop(permit);
        assert!(reg.reserve(params(&oldest, &next)).is_ok());
        drop(active);
        assert_eq!(reg.inflight_work(), 0);
    }
}
