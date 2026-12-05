use minicore_host_protocol::{
    ConnectionInfo, ControlStateData, Fault, FaultKind, HostId, HostIncarnation, HostLifecycle,
};
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, AtomicU8, Ordering},
};
use subtle::ConstantTimeEq;

/// Trusted context created by a live access handle. It cannot be deserialized
/// from business JSON, and retaining it does not keep the connection valid.
#[derive(Clone)]
pub struct CallerContext {
    registry: Weak<ConnectionRegistry>,
    identity: Option<Arc<ConnectionIdentity>>,
    internal: Option<Arc<dyn InternalAuthority>>,
}

pub(crate) trait InternalAuthority: Send + Sync {
    fn check(&self) -> Result<(), Fault>;
    fn source(&self) -> minicore_host_protocol::MessageSource;
}
impl CallerContext {
    pub(crate) fn internal(
        registry: &Arc<ConnectionRegistry>,
        authority: Arc<dyn InternalAuthority>,
    ) -> Self {
        Self {
            registry: Arc::downgrade(registry),
            identity: None,
            internal: Some(authority),
        }
    }
    pub(crate) fn source(&self) -> minicore_host_protocol::MessageSource {
        self.internal
            .as_ref()
            .map_or(minicore_host_protocol::MessageSource::User, |authority| {
                authority.source()
            })
    }
    pub(crate) fn connection_number(&self) -> u64 {
        self.identity
            .as_ref()
            .expect("external observation context")
            .number
    }
    pub(crate) fn read_revocation(&self) -> Option<tokio::sync::watch::Receiver<bool>> {
        self.identity
            .as_ref()
            .map(|identity| identity.validity.subscribe())
    }
    pub(crate) fn revocation(&self) -> tokio::sync::watch::Receiver<bool> {
        self.identity
            .as_ref()
            .expect("external observation context")
            .validity
            .subscribe()
    }
}
impl std::fmt::Debug for CallerContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallerContext").finish_non_exhaustive()
    }
}

/// One trusted in-process connection. Drop or close invalidates even cloned
/// caller contexts. Existing read-only handles are never promoted.
pub struct ConnectionHandle {
    registry: Arc<ConnectionRegistry>,
    identity: Arc<ConnectionIdentity>,
    initial: ConnectionInfo,
}
impl ConnectionHandle {
    pub fn caller(&self) -> CallerContext {
        CallerContext {
            registry: Arc::downgrade(&self.registry),
            identity: Some(Arc::clone(&self.identity)),
            internal: None,
        }
    }
    pub fn initial_info(&self) -> &ConnectionInfo {
        &self.initial
    }
    /// Resolves when this original connection is invalidated. Transport cleanup
    /// observes this signal; authority is already revoked at the owner boundary.
    pub fn closed(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let mut validity = self.identity.validity.subscribe();
        async move {
            if *validity.borrow() {
                let _ = validity.changed().await;
            }
        }
    }
    pub fn close(&self) {
        self.registry.close(&self.identity);
    }
}
impl Drop for ConnectionHandle {
    fn drop(&mut self) {
        self.close();
    }
}

/// Configured credentials never participate in public serialization or Debug.
struct AccessKey(String);
impl std::fmt::Debug for AccessKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AccessKey([REDACTED])")
    }
}
impl AccessKey {
    fn new(value: String) -> Result<Self, Fault> {
        if value.trim().is_empty() {
            return Err(Fault::new(
                FaultKind::HostAccessInvalid,
                "network configuration requires a nonempty access key",
            ));
        }
        Ok(Self(value))
    }
    fn matches(&self, supplied: &str) -> bool {
        bool::from(self.0.as_bytes().ct_eq(supplied.as_bytes()))
    }
}

/// Live summary of authenticated network connections on this Host.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct NetworkStatus {
    pub connections: usize,
    pub operator_is_network: bool,
}

struct ConnectionIdentity {
    number: u64,
    network: bool,
    validity: tokio::sync::watch::Sender<bool>,
}
struct RegistryState {
    config_network_key: Option<AccessKey>,
    override_network_key: Option<AccessKey>,
    next_number: u64,
    connections: HashMap<u64, Weak<ConnectionIdentity>>,
    operator: Option<u64>,
    revision: u64,
}
impl RegistryState {
    fn effective_network_key(&self) -> Option<&AccessKey> {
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
                if self.operator == Some(*number) {
                    operator_is_network = true;
                }
            }
        }
        NetworkStatus {
            connections,
            operator_is_network,
        }
    }
}

pub(crate) struct ConnectionRegistry {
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
    pub(crate) fn new(host_id: HostId, incarnation: HostIncarnation) -> Arc<Self> {
        let (network_status, _) = tokio::sync::watch::channel(NetworkStatus::default());
        Arc::new(Self {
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
    fn diagnostic_context(&self) -> minicore_host_diagnostics::Context {
        minicore_host_diagnostics::Context {
            host_id: Some(self.host_id.clone()),
            host_incarnation: Some(self.incarnation.clone()),
            ..minicore_host_diagnostics::Context::default()
        }
    }
    fn emit_connection_opened(
        &self,
        connection_number: u64,
        network: bool,
        can_operate: bool,
        control_revision: u64,
    ) {
        crate::diagnostics::Record::new(
            crate::diagnostics::event(
                tracing::Level::INFO,
                minicore_host_diagnostics::Scope::Host,
                "host.access",
                "transport.connection_opened",
                "Host connection opened",
                &[
                    "connection_number",
                    "transport",
                    "can_operate",
                    "control_revision",
                ],
            ),
            minicore_host_diagnostics::EventData::default()
                .context(self.diagnostic_context())
                .attribute("connection_number", connection_number)
                .attribute("transport", if network { "network" } else { "local" })
                .attribute("can_operate", can_operate)
                .attribute("control_revision", control_revision),
        )
        .emit();
    }
    fn emit_auth_rejected(&self, configured: bool, fault: &Fault) {
        crate::diagnostics::Record::new(
            crate::diagnostics::event(
                tracing::Level::WARN,
                minicore_host_diagnostics::Scope::Host,
                "host.access",
                "transport.auth_rejected",
                "Network connection authentication rejected",
                &["transport", "configured"],
            ),
            minicore_host_diagnostics::EventData::default()
                .context(self.diagnostic_context())
                .fault(fault)
                .attribute("transport", "network")
                .attribute("configured", configured),
        )
        .emit();
    }
    fn emit_connection_closed(
        &self,
        connection_number: u64,
        network: bool,
        released_operator: bool,
        control_revision: u64,
    ) {
        crate::diagnostics::Record::new(
            crate::diagnostics::event(
                tracing::Level::INFO,
                minicore_host_diagnostics::Scope::Host,
                "host.access",
                "transport.connection_closed",
                "Host connection closed",
                &[
                    "connection_number",
                    "transport",
                    "released_operator",
                    "control_revision",
                ],
            ),
            minicore_host_diagnostics::EventData::default()
                .context(self.diagnostic_context())
                .attribute("connection_number", connection_number)
                .attribute("transport", if network { "network" } else { "local" })
                .attribute("released_operator", released_operator)
                .attribute("control_revision", control_revision),
        )
        .emit();
    }
    fn emit_control_changed(
        &self,
        action: &'static str,
        connection_number: Option<u64>,
        operator_is_network: bool,
        control_revision: u64,
        revoked_connections: Option<u64>,
    ) {
        let mut data = minicore_host_diagnostics::EventData::default()
            .context(self.diagnostic_context())
            .attribute("action", action)
            .attribute("operator_is_network", operator_is_network)
            .attribute("control_revision", control_revision);
        if let Some(connection_number) = connection_number {
            data = data.attribute("connection_number", connection_number);
        }
        if let Some(revoked_connections) = revoked_connections {
            data = data.attribute("revoked_connections", revoked_connections);
        }
        crate::diagnostics::Record::new(
            crate::diagnostics::event(
                tracing::Level::INFO,
                minicore_host_diagnostics::Scope::Host,
                "host.access",
                "host.control_changed",
                "Host operator control state changed",
                &[
                    "action",
                    "connection_number",
                    "operator_is_network",
                    "control_revision",
                    "revoked_connections",
                ],
            ),
            data,
        )
        .emit();
    }
    pub(crate) fn network_status(&self) -> NetworkStatus {
        let state = self.state.lock().expect("connection mutex poisoned");
        state.network_status()
    }
    pub(crate) fn subscribe_network_status(&self) -> tokio::sync::watch::Receiver<NetworkStatus> {
        self.network_status.subscribe()
    }
    pub(crate) fn connect(self: &Arc<Self>) -> Result<ConnectionHandle, Fault> {
        let mut state = self.state.lock().expect("connection mutex poisoned");
        let connection = self.register(&mut state, false)?;
        let connection_number = connection.identity.number;
        let can_operate = connection.initial.can_operate;
        let control_revision = connection.initial.control.revision;
        drop(state);
        self.emit_connection_opened(connection_number, false, can_operate, control_revision);
        if can_operate {
            self.publish_control_change();
        }
        Ok(connection)
    }
    pub(crate) fn connect_network(
        self: &Arc<Self>,
        supplied_key: &str,
    ) -> Result<ConnectionHandle, Fault> {
        let mut state = self.state.lock().expect("connection mutex poisoned");
        let configured = state.effective_network_key().is_some();
        if !state
            .effective_network_key()
            .is_some_and(|key| key.matches(supplied_key))
        {
            drop(state);
            let fault = Fault::new(
                FaultKind::HostAccessInvalid,
                "network authentication failed",
            );
            self.emit_auth_rejected(configured, &fault);
            return Err(fault);
        }
        let connection = self.register(&mut state, true)?;
        let status = state.network_status();
        let connection_number = connection.identity.number;
        let can_operate = connection.initial.can_operate;
        let control_revision = connection.initial.control.revision;
        drop(state);
        self.emit_connection_opened(connection_number, true, can_operate, control_revision);
        self.network_status.send_replace(status);
        if can_operate {
            self.publish_control_change();
        }
        Ok(connection)
    }
    pub(crate) fn require_network_enabled(&self) -> Result<(), Fault> {
        let state = self.state.lock().expect("connection mutex poisoned");
        if state.effective_network_key().is_none() {
            return Err(Fault::new(
                FaultKind::HostAccessInvalid,
                "network access is not configured",
            ));
        }
        Ok(())
    }
    fn keys_equal(left: Option<&AccessKey>, right: Option<&AccessKey>) -> bool {
        match (left, right) {
            (None, None) => true,
            (Some(a), Some(b)) => a.matches(&b.0),
            _ => false,
        }
    }
    fn revoke_network_connections(&self, state: &mut RegistryState) -> (usize, bool) {
        let mut revoked_connections = 0usize;
        let mut released_operator = false;
        let operator = state.operator;
        state.connections.retain(|number, stored| {
            if let Some(identity) = stored.upgrade() {
                if !identity.network {
                    return true;
                }
                identity.validity.send_replace(false);
                self.observation.close_connection(identity.number);
                revoked_connections += 1;
            }
            released_operator |= operator == Some(*number);
            false
        });
        if released_operator {
            state.operator = None;
            state.revision = state
                .revision
                .checked_add(1)
                .expect("control revision exhausted");
        }
        (revoked_connections, released_operator)
    }
    /// The embedding owner prepares/validates configuration outside this lock.
    /// `publish` must only check versions and commit prepared state: no I/O,
    /// child calls, or reentry. A failed commit leaves authentication unchanged.
    pub(crate) fn publish_network<T>(
        &self,
        candidate: Option<String>,
        publish: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let candidate = candidate.map(AccessKey::new).transpose()?;
        let mut state = self.state.lock().expect("connection mutex poisoned");
        let result = publish()?;
        let before_matches = {
            let new_effective = state.override_network_key.as_ref().or(candidate.as_ref());
            Self::keys_equal(state.effective_network_key(), new_effective)
        };
        state.config_network_key = candidate;
        let changed = !before_matches;
        let (revoked_connections, released_operator) = if changed {
            self.revoke_network_connections(&mut state)
        } else {
            (0, false)
        };
        let status = state.network_status();
        let control_revision = state.revision;
        drop(state);
        if changed {
            if revoked_connections > 0 || released_operator {
                self.emit_control_changed(
                    "network_revoked",
                    None,
                    status.operator_is_network,
                    control_revision,
                    Some(revoked_connections as u64),
                );
            }
            self.network_status.send_replace(status);
            self.publish_control_change();
        }
        Ok(result)
    }
    /// Set or clear an embedded runtime network access key override.
    /// When `Some`, this key takes precedence over `config_network_key` so
    /// a `host.reload` without a configured key does not drop an active
    /// embedded remote session.
    pub(crate) fn set_network_override(&self, candidate: Option<String>) -> Result<(), Fault> {
        let candidate = candidate.map(AccessKey::new).transpose()?;
        let mut state = self.state.lock().expect("connection mutex poisoned");
        let before_matches = {
            let new_effective = candidate.as_ref().or(state.config_network_key.as_ref());
            Self::keys_equal(state.effective_network_key(), new_effective)
        };
        state.override_network_key = candidate;
        let changed = !before_matches;
        let (revoked_connections, released_operator) = if changed {
            self.revoke_network_connections(&mut state)
        } else {
            (0, false)
        };
        let status = state.network_status();
        let control_revision = state.revision;
        drop(state);
        if changed {
            if revoked_connections > 0 || released_operator {
                self.emit_control_changed(
                    "network_revoked",
                    None,
                    status.operator_is_network,
                    control_revision,
                    Some(revoked_connections as u64),
                );
            }
            self.network_status.send_replace(status);
            self.publish_control_change();
        }
        Ok(())
    }
    /// Release operator control from a trusted local connection without closing
    /// the connection or its subscriptions.
    pub(crate) fn release_operator(&self, caller: &CallerContext) -> Result<(), Fault> {
        let mut state = self.state.lock().expect("connection mutex poisoned");
        self.check(&state, caller, false)?;
        let identity = caller.identity.as_ref().ok_or_else(|| {
            Fault::new(
                FaultKind::HostAccessInvalid,
                "only a local connection can release operator control",
            )
        })?;
        if identity.network {
            return Err(Fault::new(
                FaultKind::HostAccessInvalid,
                "only a local connection can release operator control",
            ));
        }
        let released = state.operator == Some(identity.number);
        if released {
            state.operator = None;
            state.revision = state
                .revision
                .checked_add(1)
                .expect("control revision exhausted");
        }
        let status = state.network_status();
        let connection_number = identity.number;
        let control_revision = state.revision;
        drop(state);
        if released {
            self.emit_control_changed(
                "released",
                Some(connection_number),
                status.operator_is_network,
                control_revision,
                None,
            );
            self.network_status.send_replace(status);
            self.publish_control_change();
        }
        Ok(())
    }
    /// Reclaim operator control for a trusted local connection when no other
    /// connection holds operator control.
    pub(crate) fn reclaim_operator(&self, caller: &CallerContext) -> Result<(), Fault> {
        let mut state = self.state.lock().expect("connection mutex poisoned");
        self.check(&state, caller, false)?;
        let identity = caller.identity.as_ref().ok_or_else(|| {
            Fault::new(
                FaultKind::HostAccessInvalid,
                "only a local connection can reclaim operator control",
            )
        })?;
        if identity.network {
            return Err(Fault::new(
                FaultKind::HostAccessInvalid,
                "only a local connection can reclaim operator control",
            ));
        }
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
        state.revision = state
            .revision
            .checked_add(1)
            .expect("control revision exhausted");
        let status = state.network_status();
        let connection_number = identity.number;
        let control_revision = state.revision;
        drop(state);
        self.emit_control_changed(
            "reclaimed",
            Some(connection_number),
            status.operator_is_network,
            control_revision,
            None,
        );
        self.network_status.send_replace(status);
        self.publish_control_change();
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
    ) -> Result<ConnectionHandle, Fault> {
        let number = state.next_number;
        state.next_number = number.checked_add(1).ok_or_else(|| {
            Fault::new(
                FaultKind::HostInternalUnexpected,
                "connection sequence exhausted",
            )
        })?;
        let can_operate = state.operator.is_none();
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
            validity,
        });
        state.connections.insert(number, Arc::downgrade(&identity));
        let initial = ConnectionInfo {
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            can_operate,
            control: ControlStateData {
                occupied: state.operator.is_some(),
                revision: state.revision,
            },
        };
        Ok(ConnectionHandle {
            registry: Arc::clone(self),
            identity,
            initial,
        })
    }
    fn close(&self, identity: &Arc<ConnectionIdentity>) {
        let mut state = self.state.lock().expect("connection mutex poisoned");
        if !state
            .connections
            .get(&identity.number)
            .and_then(Weak::upgrade)
            .is_some_and(|stored| Arc::ptr_eq(&stored, identity))
        {
            return;
        }
        identity.validity.send_replace(false);
        self.observation.close_connection(identity.number);
        state.connections.remove(&identity.number);
        let released_operator = state.operator == Some(identity.number);
        if released_operator {
            state.operator = None;
            state.revision = state
                .revision
                .checked_add(1)
                .expect("control revision exhausted");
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
    fn check(
        &self,
        state: &RegistryState,
        caller: &CallerContext,
        write: bool,
    ) -> Result<(), Fault> {
        let same_registry = caller
            .registry
            .upgrade()
            .is_some_and(|registry| std::ptr::eq(registry.as_ref(), self));
        if same_registry && let Some(authority) = &caller.internal {
            return authority.check();
        }
        let identity = caller.identity.as_ref().ok_or_else(|| {
            Fault::new(
                FaultKind::HostAccessInvalid,
                "internal capability belongs to another Host",
            )
        })?;
        let alive = state
            .connections
            .get(&identity.number)
            .and_then(Weak::upgrade)
            .is_some_and(|identity| {
                Arc::ptr_eq(
                    &identity,
                    caller.identity.as_ref().expect("external identity"),
                )
            });
        if !same_registry || !alive {
            return Err(Fault::new(
                FaultKind::HostAccessInvalid,
                "the original connection is no longer valid for this Host",
            ));
        }
        if write && state.operator != Some(identity.number) {
            return Err(Fault::new(
                FaultKind::HostAccessReadOnly,
                "this connection has read-only access",
            ));
        }
        Ok(())
    }
    /// This is the shared linearization boundary for connection invalidation
    /// and direct-owner acceptance. The closure must be short and synchronous.
    /// Lock order: this registry, then a single direct owner's state.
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
    // Caller holds the Host boundary (and the registry acceptance boundary for
    // a client request). Children only consume these lock-free fences.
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
        let state = self.state.lock().expect("connection mutex poisoned");
        ControlStateData {
            occupied: state.operator.is_some(),
            revision: state.revision,
        }
    }
    pub(crate) fn snapshot(&self, caller: &CallerContext) -> Result<ControlStateData, Fault> {
        let state = self.state.lock().expect("connection mutex poisoned");
        self.check(&state, caller, false)?;
        Ok(ControlStateData {
            occupied: state.operator.is_some(),
            revision: state.revision,
        })
    }
}

#[cfg(test)]
mod network_tests {
    use super::*;
    fn registry() -> Arc<ConnectionRegistry> {
        ConnectionRegistry::new(HostId::new().unwrap(), HostIncarnation::new().unwrap())
    }
    const FIRST: &str = "fixture-first-network-access-key";
    const SECOND: &str = "fixture-second-network-access-key";

    #[test]
    fn disabled_or_invalid_configuration_never_authenticates_and_secrets_are_redacted() {
        let registry = registry();
        assert!(registry.require_network_enabled().is_err());
        assert!(registry.connect_network("").is_err());
        for invalid in ["", " \t\n"] {
            assert!(
                registry
                    .publish_network(Some(invalid.into()), || Ok(()))
                    .is_err()
            );
        }
        let key = AccessKey::new(FIRST.into()).unwrap();
        assert_eq!(format!("{key:?}"), "AccessKey([REDACTED])");
        registry
            .publish_network(Some(FIRST.into()), || Ok(()))
            .unwrap();
        assert!(registry.connect_network("").is_err());
        assert!(registry.connect_network(SECOND).is_err());
        let operator = registry.connect_network(FIRST).unwrap();
        assert!(operator.initial_info().can_operate);
    }

    #[test]
    fn publication_failure_and_same_key_preserve_original_connections() {
        let registry = registry();
        registry
            .publish_network(Some(FIRST.into()), || Ok(()))
            .unwrap();
        let operator = registry.connect_network(FIRST).unwrap();
        let before = registry.snapshot(&operator.caller()).unwrap();
        let failure = Fault::new(
            FaultKind::HostMethodUnavailable,
            "fixture candidate cannot be published",
        );
        assert_eq!(
            registry.publish_network(Some(SECOND.into()), || Err::<(), _>(failure.clone())),
            Err(failure)
        );
        assert!(registry.connect_network(SECOND).is_err());
        assert_eq!(
            registry.publish_network(Some(FIRST.into()), || Ok(42)),
            Ok(42)
        );
        assert_eq!(registry.snapshot(&operator.caller()).unwrap(), before);
        assert!(registry.accept(&operator.caller(), || Ok(())).is_ok());
        assert!(
            !registry
                .connect_network(FIRST)
                .unwrap()
                .initial_info()
                .can_operate
        );
    }

    #[tokio::test]
    async fn successful_key_commit_invalidates_network_only_before_returning() {
        let registry = registry();
        registry
            .publish_network(Some(FIRST.into()), || Ok(()))
            .unwrap();
        let operator = registry.connect_network(FIRST).unwrap();
        let observer = registry.connect_network(FIRST).unwrap();
        let local = registry.connect().unwrap();
        let revocation = operator.closed();
        let mut published = false;
        registry
            .publish_network(Some(SECOND.into()), || {
                published = true;
                Ok(())
            })
            .unwrap();
        assert!(published);
        revocation.await;
        for caller in [operator.caller(), observer.caller()] {
            assert_eq!(
                registry.read(&caller, || Ok(())).unwrap_err().kind(),
                Some(FaultKind::HostAccessInvalid)
            );
        }
        let control = registry.snapshot(&local.caller()).unwrap();
        assert!(!control.occupied);
        assert_eq!(control.revision, 2);
        let replacement = registry.connect_network(SECOND).unwrap();
        assert!(replacement.initial_info().can_operate);
        operator.close();
        observer.close();
        assert_eq!(
            registry.snapshot(&replacement.caller()).unwrap().revision,
            3
        );
        assert_eq!(
            registry
                .accept(&local.caller(), || Ok(()))
                .unwrap_err()
                .kind(),
            Some(FaultKind::HostAccessReadOnly)
        );
    }

    #[test]
    fn local_operator_survives_network_key_rotation() {
        let registry = registry();
        let local = registry.connect().unwrap();
        registry
            .publish_network(Some(FIRST.into()), || Ok(()))
            .unwrap();
        let _network = registry.connect_network(FIRST).unwrap();
        registry
            .publish_network(Some(SECOND.into()), || Ok(()))
            .unwrap();
        assert_eq!(registry.snapshot(&local.caller()).unwrap().revision, 1);
        assert!(registry.accept(&local.caller(), || Ok(())).is_ok());
        assert!(
            !registry
                .connect_network(SECOND)
                .unwrap()
                .initial_info()
                .can_operate
        );
    }

    #[test]
    fn acceptance_and_key_commit_have_one_linearization_boundary() {
        let registry = registry();
        registry
            .publish_network(Some(FIRST.into()), || Ok(()))
            .unwrap();
        let network = registry.connect_network(FIRST).unwrap();
        let (accepted_tx, accepted_rx) = std::sync::mpsc::channel();
        let (finish_tx, finish_rx) = std::sync::mpsc::channel();
        let caller = network.caller();
        let accepting_registry = registry.clone();
        let accepted = std::thread::spawn(move || {
            accepting_registry.accept(&caller, || {
                accepted_tx.send(()).unwrap();
                finish_rx.recv().unwrap();
                Ok("owner accepted before publication")
            })
        });
        accepted_rx.recv().unwrap();
        let publishing_registry = registry.clone();
        let (commit_tx, commit_rx) = std::sync::mpsc::channel();
        let publishing = std::thread::spawn(move || {
            publishing_registry
                .publish_network(Some(SECOND.into()), || {
                    commit_tx.send(()).unwrap();
                    Ok(())
                })
                .unwrap();
        });
        assert!(commit_rx.try_recv().is_err());
        finish_tx.send(()).unwrap();
        assert_eq!(
            accepted.join().unwrap().unwrap(),
            "owner accepted before publication"
        );
        publishing.join().unwrap();
        commit_rx.recv().unwrap();
        assert_eq!(
            registry
                .accept(&network.caller(), || Ok(()))
                .unwrap_err()
                .kind(),
            Some(FaultKind::HostAccessInvalid)
        );
    }

    #[test]
    fn local_operator_handoff_reclaim_and_override_survive_config_reload() {
        let registry = registry();
        let local = registry.connect().unwrap();
        assert!(local.initial_info().can_operate);
        assert_eq!(
            registry.network_status(),
            NetworkStatus {
                connections: 0,
                operator_is_network: false,
            }
        );

        // Set embedded runtime override key and release local operator.
        registry.set_network_override(Some(FIRST.into())).unwrap();
        registry.release_operator(&local.caller()).unwrap();
        assert_eq!(
            registry
                .accept(&local.caller(), || Ok(()))
                .unwrap_err()
                .kind(),
            Some(FaultKind::HostAccessReadOnly)
        );

        // Remote client connects and receives operator control.
        let remote = registry.connect_network(FIRST).unwrap();
        assert!(remote.initial_info().can_operate);
        assert_eq!(
            registry.network_status(),
            NetworkStatus {
                connections: 1,
                operator_is_network: true,
            }
        );

        // A config reload publishing `None` keeps the runtime override active.
        registry.publish_network(None, || Ok(())).unwrap();
        assert!(registry.accept(&remote.caller(), || Ok(())).is_ok());

        // Local cannot reclaim while remote still holds operator.
        assert_eq!(
            registry
                .reclaim_operator(&local.caller())
                .unwrap_err()
                .kind(),
            Some(FaultKind::HostAccessReadOnly)
        );
        // Network connection cannot call release_operator.
        assert_eq!(
            registry
                .release_operator(&remote.caller())
                .unwrap_err()
                .kind(),
            Some(FaultKind::HostAccessInvalid)
        );

        // Clearing runtime override kicks remote and allows local to reclaim.
        registry.set_network_override(None).unwrap();
        assert_eq!(
            registry.network_status(),
            NetworkStatus {
                connections: 0,
                operator_is_network: false,
            }
        );
        assert_eq!(
            registry
                .read(&remote.caller(), || Ok(()))
                .unwrap_err()
                .kind(),
            Some(FaultKind::HostAccessInvalid)
        );
        registry.reclaim_operator(&local.caller()).unwrap();
        assert!(registry.accept(&local.caller(), || Ok(())).is_ok());
    }
}
