//! External Session routing, process-driver lookup and builtin lifecycle views.
use super::{ExtensionRegistry, RegisteredPackage};
use crate::extensions::{
    ExternalAgentDriver, ExternalSessionKey, process::ProcessExternalAgentDriver,
};
use minicore_host_protocol::{
    AgentSource, ExtensionKind, Fault, FaultKind, HostIncarnation, SessionId,
};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

pub(super) struct SessionTable {
    id: u64,
    pub(super) map: Mutex<BTreeMap<(SessionId, u64), SessionBinding>>,
}

impl Default for SessionTable {
    fn default() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self {
            id: NEXT.fetch_add(1, Ordering::Relaxed),
            map: Mutex::new(BTreeMap::new()),
        }
    }
}

#[derive(Clone)]
pub(crate) struct SessionSlotHandle {
    source_id: u64,
    table: Weak<SessionTable>,
}

impl SessionSlotHandle {
    pub(crate) fn source_id(&self) -> u64 {
        self.source_id
    }

    /// Remove `session_id` from the originating `ExtensionRegistry` even if
    /// its old `ResourceResolver` wrapper was already dropped after reload.
    pub(crate) fn remove(&self, session_id: &SessionId, remote_generation: u64) {
        let Some(table) = self.table.upgrade() else {
            return;
        };
        let removed = table
            .map
            .lock()
            .expect("external session registry poisoned")
            .remove(&(session_id.clone(), remote_generation));
        drop(removed);
    }
}

pub(super) struct SessionBinding {
    pub(super) key: ExternalSessionKey,
    pub(super) driver: Arc<dyn ExternalAgentDriver>,
}

impl ExtensionRegistry {
    pub(crate) fn session_slot(&self) -> SessionSlotHandle {
        SessionSlotHandle {
            source_id: self.sessions.id,
            table: Arc::downgrade(&self.sessions),
        }
    }

    pub(crate) fn process_driver(
        &self,
        source: &AgentSource,
    ) -> Option<&Arc<ProcessExternalAgentDriver>> {
        let AgentSource::External(id) = source else {
            return None;
        };
        self.packages.get(id.as_str())?.process_driver.as_ref()
    }

    pub(crate) fn builtin_drivers(&self) -> Vec<Arc<dyn ExternalAgentDriver>> {
        self.packages
            .values()
            .filter(|package| package.description.kind == ExtensionKind::Builtin)
            .filter_map(RegisteredPackage::lifecycle_driver)
            .collect()
    }

    pub(crate) fn prepare_session_key(
        &self,
        driver: &Arc<dyn ExternalAgentDriver>,
        host: &HostIncarnation,
        session: &SessionId,
        remote_generation: u64,
    ) -> Result<ExternalSessionKey, Fault> {
        let key = ExternalSessionKey {
            host_incarnation: host.clone(),
            driver_id: driver.id().clone(),
            session_id: session.clone(),
            remote_generation,
        };
        let sessions = self
            .sessions
            .map
            .lock()
            .expect("external session registry poisoned");
        Self::check_owner(&sessions, &key)?;
        Ok(key)
    }

    fn check_owner(
        sessions: &BTreeMap<(SessionId, u64), SessionBinding>,
        key: &ExternalSessionKey,
    ) -> Result<(), Fault> {
        if sessions
            .get(&(key.session_id.clone(), key.remote_generation))
            .is_some_and(|old| old.key != *key)
        {
            return Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "external session already belongs to another host or driver",
            ));
        }
        Ok(())
    }

    /// Lock order: `ProcessTransport.state` (if called on dispatch) ->
    /// `ExtensionRegistry.sessions` -> `ExternalCloseRoutes.state`.
    /// Returned previous drivers must be dropped outside all locks.
    pub(crate) fn commit_session_binding_with(
        &self,
        driver: &Arc<dyn ExternalAgentDriver>,
        key: ExternalSessionKey,
        close_routes: Option<&crate::configuration::ExternalCloseRoutes>,
    ) -> Result<[Option<Arc<dyn ExternalAgentDriver>>; 2], Fault> {
        let mut sessions = self
            .sessions
            .map
            .lock()
            .expect("external session registry poisoned");
        Self::check_owner(&sessions, &key)?;
        let prev_route = match close_routes {
            Some(routes) => routes.commit_session(driver, key.clone(), self.session_slot())?,
            None => None,
        };
        let prev_reg = sessions
            .insert(
                (key.session_id.clone(), key.remote_generation),
                SessionBinding {
                    key,
                    driver: driver.clone(),
                },
            )
            .map(|old| old.driver);
        Ok([prev_reg, prev_route])
    }

    pub(crate) fn take_session(
        &self,
        id: &SessionId,
        remote_generation: u64,
    ) -> Option<(ExternalSessionKey, Arc<dyn ExternalAgentDriver>)> {
        self.sessions
            .map
            .lock()
            .expect("external session registry poisoned")
            .remove(&(id.clone(), remote_generation))
            .map(|binding| (binding.key, binding.driver))
    }

    pub(crate) fn close_all_for_session(&self, id: &SessionId) {
        let bindings: Vec<_> = {
            let mut sessions = self
                .sessions
                .map
                .lock()
                .expect("external session registry poisoned");
            let keys: Vec<_> = sessions
                .range((id.clone(), 0)..=(id.clone(), u64::MAX))
                .map(|(key, _)| key.clone())
                .collect();
            keys.into_iter()
                .filter_map(|key| sessions.remove(&key))
                .collect()
        };
        for binding in bindings {
            binding.driver.close_session(&binding.key);
        }
    }

    pub(crate) fn close_session(&self, id: &SessionId, remote_generation: u64) {
        if let Some((key, driver)) = self.take_session(id, remote_generation) {
            driver.close_session(&key);
        }
    }
}
