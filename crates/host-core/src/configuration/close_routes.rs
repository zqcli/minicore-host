//! Ownership of external Session close routes, independent of resource generations.
use crate::ResourceResolver;
use crate::extensions::{ExternalAgentDriver, ExternalSessionKey};
use minicore_host_protocol::{Fault, FaultKind, HostIncarnation, SessionId};
use std::{
    collections::{BTreeMap, BTreeSet},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

struct SessionRoute {
    key: ExternalSessionKey,
    drivers: BTreeMap<u64, Arc<dyn ExternalAgentDriver>>,
}

impl SessionRoute {
    fn check_owner(&self, key: &ExternalSessionKey) -> Result<(), Fault> {
        if self.key == *key {
            Ok(())
        } else {
            Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "external session already belongs to another host or driver",
            ))
        }
    }
}

#[derive(Default)]
struct CloseRoutesState {
    // Live resolvers retain prefix/tail cleanup and custom resolver close hooks.
    resolvers: Vec<Weak<dyn ResourceResolver>>,
    // Independent builders retain distinct drivers; reloads of one builder
    // update its slot. A process driver retains transport, not process ownership.
    sessions: BTreeMap<(SessionId, u64), SessionRoute>,
    // Independent ExtensionKind::Builtin drivers registered across published generations.
    builtins: Vec<Arc<dyn ExternalAgentDriver>>,
}

pub(crate) struct ExternalCloseRoutes {
    id: u64,
    // Leaf lock: never invoke drivers or resolvers while held.
    state: Mutex<CloseRoutesState>,
}

impl Default for ExternalCloseRoutes {
    fn default() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self {
            id: NEXT.fetch_add(1, Ordering::Relaxed),
            state: Mutex::default(),
        }
    }
}

fn driver_addr(driver: &Arc<dyn ExternalAgentDriver>) -> usize {
    Arc::as_ptr(driver).cast::<()>().addr()
}

impl ExternalCloseRoutes {
    #[cfg(test)]
    pub(crate) fn resolver_count(&self) -> usize {
        self.state
            .lock()
            .expect("external close routes poisoned")
            .resolvers
            .len()
    }

    /// Register a published resolver and its prefetched builtin drivers.
    /// Callers must prefetch `resolver.builtin_drivers()` outside owner/network locks.
    pub(crate) fn record_resolver(
        &self,
        resolver: &Arc<dyn ResourceResolver>,
        builtins: Vec<Arc<dyn ExternalAgentDriver>>,
    ) {
        let candidate = Arc::downgrade(resolver);
        let mut state = self.state.lock().expect("external close routes poisoned");
        state.resolvers.retain(|old| old.strong_count() != 0);
        if !state
            .resolvers
            .iter()
            .any(|old| old.as_ptr().cast::<()>() == candidate.as_ptr().cast::<()>())
        {
            state.resolvers.push(candidate);
        }
        for driver in builtins {
            let addr = driver_addr(&driver);
            if !state
                .builtins
                .iter()
                .any(|existing| driver_addr(existing) == addr)
            {
                state.builtins.push(driver);
            }
        }
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub(crate) fn prepare_key(
        &self,
        driver: &dyn ExternalAgentDriver,
        host: &HostIncarnation,
        session_id: &SessionId,
        remote_generation: u64,
    ) -> Result<ExternalSessionKey, Fault> {
        let key = ExternalSessionKey {
            host_incarnation: host.clone(),
            driver_id: driver.id().clone(),
            session_id: session_id.clone(),
            remote_generation,
        };
        let state = self.state.lock().expect("external close routes poisoned");
        if let Some(route) = state.sessions.get(&(session_id.clone(), remote_generation)) {
            route.check_owner(&key)?;
        }
        Ok(key)
    }

    /// Commit at dispatch, including a fresh ownership check. If ran under the
    /// process transport lock, the writer drops the previous driver afterward.
    pub(crate) fn commit_session(
        &self,
        driver: &Arc<dyn ExternalAgentDriver>,
        key: ExternalSessionKey,
        builder_id: u64,
    ) -> Result<Option<Arc<dyn ExternalAgentDriver>>, Fault> {
        let mut state = self.state.lock().expect("external close routes poisoned");
        let route = state
            .sessions
            .entry((key.session_id.clone(), key.remote_generation))
            .or_insert_with(|| SessionRoute {
                key: key.clone(),
                drivers: BTreeMap::new(),
            });
        route.check_owner(&key)?;
        Ok(route.drivers.insert(builder_id, driver.clone()))
    }

    pub(crate) fn clear_sessions(&self) {
        let sessions = std::mem::take(
            &mut self
                .state
                .lock()
                .expect("external close routes poisoned")
                .sessions,
        );
        drop(sessions);
    }

    #[cfg(test)]
    pub(crate) fn tracks(&self, key: &ExternalSessionKey) -> bool {
        self.state
            .lock()
            .unwrap()
            .sessions
            .get(&(key.session_id.clone(), key.remote_generation))
            .is_some_and(|route| route.key == *key)
    }

    pub(crate) fn close_session_generation(&self, session_id: &SessionId, remote_generation: u64) {
        self.close(session_id, Some(remote_generation));
    }
    pub(crate) fn close_all_session_generations(&self, session_id: &SessionId) {
        self.close(session_id, None);
    }
    fn close(&self, session_id: &SessionId, generation: Option<u64>) {
        let (tracked, live_resolvers) = {
            let mut state = self.state.lock().expect("external close routes poisoned");
            let keys: Vec<_> = match generation {
                Some(generation) => vec![(session_id.clone(), generation)],
                None => state
                    .sessions
                    .range((session_id.clone(), 0)..=(session_id.clone(), u64::MAX))
                    .map(|(key, _)| key.clone())
                    .collect(),
            };
            let tracked: Vec<_> = keys
                .into_iter()
                .filter_map(|key| state.sessions.remove(&key))
                .collect();
            let mut live = Vec::new();
            state.resolvers.retain(|weak| {
                if let Some(resolver) = weak.upgrade() {
                    live.push(resolver);
                    true
                } else {
                    false
                }
            });
            (tracked, live)
        };
        for resolver in live_resolvers {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                resolver.close_published_external_session(session_id, generation)
            }));
        }
        for route in tracked {
            let mut seen = BTreeSet::new();
            for driver in route.drivers.into_values() {
                if seen.insert(driver_addr(&driver)) {
                    let _ = catch_unwind(AssertUnwindSafe(|| driver.close_session(&route.key)));
                }
            }
        }
    }

    pub(crate) async fn shutdown_remaining(
        &self,
        current_builtins: Vec<Arc<dyn ExternalAgentDriver>>,
    ) -> Result<(), Fault> {
        let mut seen: BTreeSet<usize> = current_builtins.iter().map(driver_addr).collect();
        let candidates = {
            let state = self.state.lock().expect("external close routes poisoned");
            let mut out = state.builtins.clone();
            out.extend(
                state
                    .sessions
                    .values()
                    .flat_map(|route| route.drivers.values().cloned()),
            );
            out
        };
        let mut result = Ok(());
        for driver in candidates {
            if seen.insert(driver_addr(&driver)) {
                result = result.and(driver.shutdown().await);
            }
        }
        if result.is_ok() {
            let removed = {
                let mut state = self.state.lock().expect("external close routes poisoned");
                (
                    std::mem::take(&mut state.sessions),
                    std::mem::take(&mut state.builtins),
                )
            };
            drop(removed);
        }
        result
    }
}
