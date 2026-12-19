use super::ConnectionRegistry;
use minicore_host_protocol::{ConnectionInfo, Fault, FaultKind, MessageSource};
use std::sync::{Arc, Weak};
use subtle::ConstantTimeEq;

/// Trusted context created by a live access handle. It cannot be deserialized
/// from business JSON, and retaining it does not keep the connection valid.
#[derive(Clone)]
pub struct CallerContext {
    pub(super) registry: Weak<ConnectionRegistry>,
    pub(super) identity: Option<Arc<ConnectionIdentity>>,
    pub(super) internal: Option<Arc<dyn InternalAuthority>>,
}

pub(crate) trait InternalAuthority: Send + Sync {
    fn check(&self) -> Result<(), Fault>;
    fn source(&self) -> MessageSource;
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
    pub(crate) fn source(&self) -> MessageSource {
        self.internal
            .as_ref()
            .map_or(MessageSource::User {}, |authority| authority.source())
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
    pub(super) identity: Arc<ConnectionIdentity>,
    pub(super) initial: ConnectionInfo,
}

impl ConnectionHandle {
    pub(super) fn new(
        registry: Arc<ConnectionRegistry>,
        identity: Arc<ConnectionIdentity>,
        initial: ConnectionInfo,
    ) -> Self {
        Self {
            registry,
            identity,
            initial,
        }
    }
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
pub(super) struct AccessKey(String);

impl std::fmt::Debug for AccessKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AccessKey([REDACTED])")
    }
}

impl AccessKey {
    pub(super) fn new(value: String) -> Result<Self, Fault> {
        if value.trim().is_empty() {
            return Err(Fault::new(
                FaultKind::HostAccessInvalid,
                "network configuration requires a nonempty access key",
            ));
        }
        Ok(Self(value))
    }
    pub(super) fn matches(&self, supplied: &str) -> bool {
        bool::from(self.0.as_bytes().ct_eq(supplied.as_bytes()))
    }
    pub(super) fn as_str(&self) -> &str {
        &self.0
    }
}

/// Live summary of authenticated network connections on this Host.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct NetworkStatus {
    pub connections: usize,
    pub operator_is_network: bool,
}

pub(super) struct ConnectionIdentity {
    pub(super) number: u64,
    pub(super) network: bool,
    pub(super) validity: tokio::sync::watch::Sender<bool>,
}
