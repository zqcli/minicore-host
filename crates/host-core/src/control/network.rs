use super::caller::{AccessKey, ConnectionHandle, NetworkStatus};
use super::{ConnectionRegistry, RegistryState};
use minicore_host_protocol::{Fault, FaultKind};
use std::sync::Arc;

impl ConnectionRegistry {
    pub(crate) fn network_status(&self) -> NetworkStatus {
        self.state
            .lock()
            .expect("connection mutex poisoned")
            .network_status()
    }
    pub(crate) fn subscribe_network_status(&self) -> tokio::sync::watch::Receiver<NetworkStatus> {
        self.network_status.subscribe()
    }
    pub(crate) fn connect_network(
        self: &Arc<Self>,
        supplied_key: &str,
    ) -> Result<ConnectionHandle, Fault> {
        let state = self.state.lock().expect("connection mutex poisoned");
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
        self.open_connection(state, true, None)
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
            (Some(a), Some(b)) => a.matches(b.as_str()),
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
            state.bump_revision();
        }
        (revoked_connections, released_operator)
    }
    fn apply_network_key<T>(
        &self,
        candidate: Option<String>,
        is_override: bool,
        revoke_generation: Option<u64>,
        publish: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let candidate = candidate.map(AccessKey::new).transpose()?;
        let mut state = self.state.lock().expect("connection mutex poisoned");
        let result = publish()?;
        if let Some(generation) = revoke_generation {
            self.revoke_automation_matching_locked(&mut state, |a| a.generation == generation);
        }
        // Stopping an embedded listener must release its operator immediately,
        // even when the underlying Host happens to use the same key.
        let stopping = is_override && candidate.is_none() && state.override_network_key.is_some();
        let revoke = stopping || {
            let new_effective = if is_override {
                candidate.as_ref().or(state.config_network_key.as_ref())
            } else {
                state.override_network_key.as_ref().or(candidate.as_ref())
            };
            !Self::keys_equal(state.effective_network_key(), new_effective)
        };
        if is_override {
            state.override_network_key = candidate;
        } else {
            state.config_network_key = candidate;
        }
        let (revoked_connections, released_operator) = if revoke {
            self.revoke_network_connections(&mut state)
        } else {
            (0, false)
        };
        let status = state.network_status();
        let control_revision = state.revision;
        drop(state);
        if revoke {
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
    /// The embedding owner prepares/validates configuration outside this lock.
    /// `publish` must only check versions and commit prepared state: no I/O,
    /// child calls, or reentry. A failed commit leaves authentication unchanged.
    pub(crate) fn publish_network<T>(
        &self,
        candidate: Option<String>,
        publish: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        self.publish_configuration_atomic(candidate, None, publish)
    }
    /// Publish and invalidate the old generation at the same admission boundary.
    /// The callback must not call back into the registry, including revocation.
    pub(crate) fn publish_configuration_atomic<T>(
        &self,
        key: Option<String>,
        revoke_generation: Option<u64>,
        apply: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        self.apply_network_key(key, false, revoke_generation, apply)
    }
    /// Set or clear an embedded runtime network access key override so
    /// `host.reload` without a configured key does not drop an active remote session.
    pub(crate) fn set_network_override(&self, candidate: Option<String>) -> Result<(), Fault> {
        self.apply_network_key(candidate, true, None, || Ok(()))
    }
}
