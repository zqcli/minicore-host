mod automation;
mod caller;
mod diagnostics;
mod network;
pub(crate) mod subscription;
#[cfg(test)]
mod tests;

pub(crate) use automation::{AutomationMethod, AutomationPolicy, forbidden};
pub(crate) use caller::InternalAuthority;
pub use caller::{CallerContext, ConnectionHandle, NetworkStatus};

use automation::AutomationIdentity;
use caller::ConnectionIdentity;
use minicore_host_protocol::{
    ConnectionInfo, ControlStateData, Fault, FaultKind, HostId, HostIncarnation, HostLifecycle,
};
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex, MutexGuard, Weak,
    atomic::{AtomicBool, AtomicU8, Ordering},
};

struct RegistryState {
    config_network_key: Option<caller::AccessKey>,
    override_network_key: Option<caller::AccessKey>,
    next_number: u64,
    connections: HashMap<u64, Weak<ConnectionIdentity>>,
    operator: Option<u64>,
    revision: u64,
}
impl RegistryState {
    fn effective_network_key(&self) -> Option<&caller::AccessKey> {
        self.override_network_key
            .as_ref()
            .or(self.config_network_key.as_ref())
    }
    fn network_status(&self) -> NetworkStatus {
        let mut connections = 0usize;
        let mut operator_is_network = false;
        for (number, stored) in &self.connections {
            if let Some(identity) = stored.upgrade()
                && identity.network
            {
                connections += 1;
                operator_is_network |= self.operator == Some(*number);
            }
        }
        NetworkStatus {
            connections,
            operator_is_network,
        }
    }
    fn control_state(&self) -> ControlStateData {
        ControlStateData {
            occupied: self.operator.is_some(),
            revision: self.revision,
        }
    }
    fn bump_revision(&mut self) {
        self.revision = self
            .revision
            .checked_add(1)
            .expect("control revision exhausted");
    }
    fn contains_identity(&self, identity: &Arc<ConnectionIdentity>) -> bool {
        self.connections
            .get(&identity.number)
            .and_then(Weak::upgrade)
            .is_some_and(|stored| Arc::ptr_eq(&stored, identity))
    }
}

pub(crate) struct ConnectionRegistry {
    pub(crate) configuration: Weak<crate::configuration::ConfigurationOwner>,
    pub(crate) observation: Arc<crate::observation::ObservationHub>,
    host_id: HostId,
    incarnation: HostIncarnation,
    host: std::sync::OnceLock<Weak<crate::Host>>,
    state: Mutex<RegistryState>,
    network_status: tokio::sync::watch::Sender<NetworkStatus>,
    // Admission fences, not a second lifecycle owner. Updated only by Host.
    host_phase: AtomicU8,
    execution_enabled: Arc<AtomicBool>,
}

impl ConnectionRegistry {
    pub(crate) fn attach_host(&self, host: &Arc<crate::Host>) {
        let _ = self.host.set(Arc::downgrade(host));
    }
    pub(crate) fn host_owned(&self) -> Result<Arc<crate::Host>, Fault> {
        self.host.get().and_then(Weak::upgrade).ok_or_else(|| {
            Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "Host owner is no longer available",
            )
        })
    }
    #[cfg(test)]
    pub(crate) fn new(host_id: HostId, incarnation: HostIncarnation) -> Arc<Self> {
        Self::with_configuration(host_id, incarnation, Weak::new())
    }
    pub(crate) fn current_observers(&self) -> Option<Arc<crate::ObserveDispatcher>> {
        self.configuration.upgrade()?.snapshot().observers.clone()
    }
    pub(crate) fn with_configuration(
        host_id: HostId,
        incarnation: HostIncarnation,
        configuration: Weak<crate::configuration::ConfigurationOwner>,
    ) -> Arc<Self> {
        let (network_status, _) = tokio::sync::watch::channel(NetworkStatus::default());
        Arc::new(Self {
            configuration,
            observation: crate::observation::ObservationHub::new(
                host_id.clone(),
                incarnation.clone(),
            ),
            host_id,
            incarnation,
            host: std::sync::OnceLock::new(),
            host_phase: AtomicU8::new(0),
            execution_enabled: Arc::new(AtomicBool::new(true)),
            network_status,
            state: Mutex::new(RegistryState {
                config_network_key: None,
                override_network_key: None,
                next_number: 0,
                connections: HashMap::new(),
                operator: None,
                revision: 0,
            }),
        })
    }
    pub(crate) fn connect(self: &Arc<Self>) -> Result<ConnectionHandle, Fault> {
        let state = self.state.lock().expect("connection mutex poisoned");
        self.open_connection(state, false, None)
    }
    fn open_connection(
        self: &Arc<Self>,
        mut state: MutexGuard<'_, RegistryState>,
        network: bool,
        automation: Option<AutomationIdentity>,
    ) -> Result<ConnectionHandle, Fault> {
        let connection = self.register(&mut state, network, automation)?;
        let status = network.then(|| state.network_status());
        let connection_number = connection.identity.number;
        let can_operate = connection.initial.can_operate;
        let control_revision = connection.initial.control.revision;
        drop(state);
        self.emit_connection_opened(connection_number, network, can_operate, control_revision);
        if let Some(status) = status {
            self.network_status.send_replace(status);
        }
        if can_operate {
            self.publish_control_change();
        }
        Ok(connection)
    }
    fn local_identity<'a>(
        &self,
        state: &RegistryState,
        caller: &'a CallerContext,
        msg: &'static str,
    ) -> Result<&'a Arc<ConnectionIdentity>, Fault> {
        self.check(state, caller, false)?;
        let identity = caller
            .identity
            .as_ref()
            .filter(|id| !id.network)
            .ok_or_else(|| Fault::new(FaultKind::HostAccessInvalid, msg))?;
        Ok(identity)
    }
    fn finish_operator_change(
        &self,
        action: &'static str,
        connection_number: u64,
        status: NetworkStatus,
        control_revision: u64,
    ) {
        self.emit_control_changed(
            action,
            Some(connection_number),
            status.operator_is_network,
            control_revision,
            None,
        );
        self.network_status.send_replace(status);
        self.publish_control_change();
    }
    /// Release operator control from a trusted local connection without closing it.
    pub(crate) fn release_operator(&self, caller: &CallerContext) -> Result<(), Fault> {
        let mut state = self.state.lock().expect("connection mutex poisoned");
        let identity = self.local_identity(
            &state,
            caller,
            "only a local connection can release operator control",
        )?;
        let released = state.operator == Some(identity.number);
        if released {
            state.operator = None;
            state.bump_revision();
        }
        let status = state.network_status();
        let connection_number = identity.number;
        let control_revision = state.revision;
        drop(state);
        if released {
            self.finish_operator_change("released", connection_number, status, control_revision);
        }
        Ok(())
    }
    /// Reclaim operator control for a trusted local connection when unoccupied.
    pub(crate) fn reclaim_operator(&self, caller: &CallerContext) -> Result<(), Fault> {
        let mut state = self.state.lock().expect("connection mutex poisoned");
        let identity = self.local_identity(
            &state,
            caller,
            "only a local connection can reclaim operator control",
        )?;
        if state.operator == Some(identity.number) {
            return Ok(());
        }
        if state.operator.is_some() {
            return Err(Fault::new(
                FaultKind::HostAccessReadOnly,
                "another connection currently holds operator control",
            ));
        }
        state.operator = Some(identity.number);
        state.bump_revision();
        let status = state.network_status();
        let connection_number = identity.number;
        let control_revision = state.revision;
        drop(state);
        self.finish_operator_change("reclaimed", connection_number, status, control_revision);
        Ok(())
    }
    fn publish_control_change(&self) {
        if let Some(host) = self.host.get().and_then(Weak::upgrade) {
            host.publish_host_state_owned();
        }
    }
    fn register(
        self: &Arc<Self>,
        state: &mut RegistryState,
        network: bool,
        automation: Option<AutomationIdentity>,
    ) -> Result<ConnectionHandle, Fault> {
        let number = state.next_number;
        state.next_number = number.checked_add(1).ok_or_else(|| {
            Fault::new(
                FaultKind::HostInternalUnexpected,
                "connection sequence exhausted",
            )
        })?;
        let can_operate = automation.is_none() && state.operator.is_none();
        if can_operate {
            state.revision = state.revision.checked_add(1).ok_or_else(|| {
                Fault::new(
                    FaultKind::HostInternalUnexpected,
                    "control revision exhausted",
                )
            })?;
            state.operator = Some(number);
        }
        let (validity, _) = tokio::sync::watch::channel(true);
        let identity = Arc::new(ConnectionIdentity {
            number,
            network,
            automation,
            validity,
        });
        state.connections.insert(number, Arc::downgrade(&identity));
        let initial = ConnectionInfo {
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            can_operate,
            control: state.control_state(),
        };
        Ok(ConnectionHandle::new(Arc::clone(self), identity, initial))
    }
    pub(in crate::control) fn close(&self, identity: &Arc<ConnectionIdentity>) {
        let mut state = self.state.lock().expect("connection mutex poisoned");
        if !state.contains_identity(identity) {
            return;
        }
        identity.validity.send_replace(false);
        self.observation.close_connection(identity.number);
        state.connections.remove(&identity.number);
        let released_operator = state.operator == Some(identity.number);
        if released_operator {
            state.operator = None;
            state.bump_revision();
        }
        let status = identity.network.then(|| state.network_status());
        let control_revision = state.revision;
        drop(state);
        self.emit_connection_closed(
            identity.number,
            identity.network,
            released_operator,
            control_revision,
        );
        if let Some(status) = status {
            self.network_status.send_replace(status);
        }
        if released_operator {
            self.publish_control_change();
        }
    }
    fn check_live(&self, state: &RegistryState, caller: &CallerContext) -> Result<(), Fault> {
        let same_registry = caller
            .registry
            .upgrade()
            .is_some_and(|r| std::ptr::eq(r.as_ref(), self));
        if same_registry && let Some(authority) = &caller.internal {
            return authority.check();
        }
        let identity = caller.identity.as_ref().ok_or_else(|| {
            Fault::new(
                FaultKind::HostAccessInvalid,
                "internal capability belongs to another Host",
            )
        })?;
        let alive = state.contains_identity(identity);
        if !same_registry || !alive {
            return Err(Fault::new(
                FaultKind::HostAccessInvalid,
                "the original connection is no longer valid for this Host",
            ));
        }
        Ok(())
    }
    pub(crate) fn ensure_live_connection(&self, caller: &CallerContext) -> Result<(), Fault> {
        let state = self.state.lock().expect("connection mutex poisoned");
        self.check_live(&state, caller)
    }
    fn check(
        &self,
        state: &RegistryState,
        caller: &CallerContext,
        write: bool,
    ) -> Result<(), Fault> {
        if caller.is_automation() {
            return Err(forbidden("method is unavailable to automation"));
        }
        self.check_live(state, caller)?;
        if write
            && let Some(identity) = &caller.identity
            && state.operator != Some(identity.number)
        {
            return Err(Fault::new(
                FaultKind::HostAccessReadOnly,
                "this connection has read-only access",
            ));
        }
        Ok(())
    }
    /// Shared linearization boundary for connection invalidation and direct-owner
    /// acceptance. Lock order: this registry, then a single direct owner's state.
    pub(crate) fn accept<T>(
        &self,
        caller: &CallerContext,
        action: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let state = self.state.lock().expect("connection mutex poisoned");
        self.check(&state, caller, true)?;
        action()
    }
    /// Root business admission shares the connection/Host shutdown boundary.
    pub(crate) fn accept_business<T>(
        &self,
        caller: &CallerContext,
        action: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        self.accept(caller, || {
            self.ensure_business_owned()?;
            action()
        })
    }
    /// Controls may drain accepted work, but cannot restart stopped execution.
    pub(crate) fn accept_execution<T>(
        &self,
        caller: &CallerContext,
        action: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        self.accept(caller, || {
            self.ensure_execution_owned()?;
            action()
        })
    }
    /// The Host admission mutex also fences independently registered cleanup
    /// and notifications. The closure checks its non-connection capability.
    pub(crate) fn accept_internal_owned<T>(
        &self,
        action: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let _state = self.state.lock().expect("connection mutex poisoned");
        action()
    }
    pub(crate) fn ensure_business_owned(&self) -> Result<(), Fault> {
        if self.host_phase.load(Ordering::SeqCst) != 0 {
            Err(Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "Host no longer accepts new business work",
            ))
        } else {
            Ok(())
        }
    }
    pub(crate) fn ensure_execution_owned(&self) -> Result<(), Fault> {
        if self.execution_allowed_owned() {
            Ok(())
        } else {
            Err(Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "Host has stopped business execution",
            ))
        }
    }
    pub(crate) fn execution_allowed_owned(&self) -> bool {
        self.execution_enabled.load(Ordering::SeqCst)
    }
    pub(crate) fn set_host_lifecycle_owned(&self, lifecycle: HostLifecycle) {
        let phase = match lifecycle {
            HostLifecycle::Running => 0,
            HostLifecycle::Draining => 1,
            HostLifecycle::Starting | HostLifecycle::Stopping | HostLifecycle::Stopped => 2,
        };
        self.host_phase.store(phase, Ordering::SeqCst);
        self.execution_enabled.store(phase < 2, Ordering::SeqCst);
    }
    pub(crate) fn read<T>(
        &self,
        caller: &CallerContext,
        action: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let state = self.state.lock().expect("connection mutex poisoned");
        self.check(&state, caller, false)?;
        action()
    }
    pub(crate) fn control_state_owned(&self) -> ControlStateData {
        self.state
            .lock()
            .expect("connection mutex poisoned")
            .control_state()
    }
    pub(crate) fn snapshot(&self, caller: &CallerContext) -> Result<ControlStateData, Fault> {
        let state = self.state.lock().expect("connection mutex poisoned");
        self.check(&state, caller, false)?;
        Ok(state.control_state())
    }
}
