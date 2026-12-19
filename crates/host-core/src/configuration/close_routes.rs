//! Cross-generation external Session close routing and independent builtin shutdown.
use crate::ResourceResolver;
use crate::extensions::{ExternalAgentDriver, ExternalSessionKey, SessionSlotHandle};
use minicore_host_protocol::{Fault, FaultKind, SessionId};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, Weak},
};

struct SessionRouteEntry {
    key: ExternalSessionKey,
    driver: Arc<dyn ExternalAgentDriver>,
    slot: SessionSlotHandle,
}

#[derive(Default)]
struct CloseRoutesState {
    // Live resolvers retain prefix/tail cleanup and mock close_external_session hooks.
    resolvers: Vec<Weak<dyn ResourceResolver>>,
    // Per-SessionId map keyed by ExtensionRegistry table id so independent
    // builders preserve distinct close handles while reloads sharing one builder
    // update their slot in place. For process drivers this holds only
    // ProcessTransport (never ProcessExtensionInstance).
    sessions: BTreeMap<SessionId, BTreeMap<u64, SessionRouteEntry>>,
    // Independent ExtensionKind::Builtin drivers registered across published generations.
    builtins: Vec<Arc<dyn ExternalAgentDriver>>,
}

#[derive(Default)]
pub(crate) struct ExternalCloseRoutes {
    // Leaf lock: never invoke drivers or resolvers while held.
    state: Mutex<CloseRoutesState>,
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

    pub(crate) fn commit_session(
        &self,
        driver: &Arc<dyn ExternalAgentDriver>,
        key: ExternalSessionKey,
        slot: SessionSlotHandle,
    ) -> Result<Option<Arc<dyn ExternalAgentDriver>>, Fault> {
        let mut state = self.state.lock().expect("external close routes poisoned");
        let slots = state.sessions.entry(key.session_id.clone()).or_default();
        if slots.values().any(|old| old.key != key) {
            return Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "external session already belongs to another host or driver",
            ));
        }
        let source_id = slot.source_id();
        Ok(slots
            .insert(
                source_id,
                SessionRouteEntry {
                    key,
                    driver: driver.clone(),
                    slot,
                },
            )
            .map(|old| old.driver))
    }

    pub(crate) fn close_session(&self, session_id: &SessionId) {
        let (tracked, live_resolvers) = {
            let mut state = self.state.lock().expect("external close routes poisoned");
            let tracked = state.sessions.remove(session_id).unwrap_or_default();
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
        let mut seen = BTreeSet::new();
        let mut to_close = Vec::new();
        for entry in tracked.into_values() {
            // Clear the originating builder's table even after its resolver dropped.
            entry.slot.remove(session_id);
            if seen.insert((driver_addr(&entry.driver), entry.key.clone())) {
                to_close.push((entry.key, entry.driver));
            }
        }
        for resolver in live_resolvers {
            if let Some((key, driver)) = resolver.take_external_session(session_id)
                && seen.insert((driver_addr(&driver), key.clone()))
            {
                to_close.push((key, driver));
            }
        }
        for (key, driver) in to_close {
            driver.close_session(&key);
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
                    .flat_map(|slots| slots.values().map(|entry| entry.driver.clone())),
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
            let mut state = self.state.lock().expect("external close routes poisoned");
            state.sessions.clear();
            state.builtins.clear();
        }
        result
    }
}
