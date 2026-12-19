//! Host-owned network authentication, outbound profile selection, and publication boundary.
use super::Host;
use crate::configuration::{DIRECT_NETWORK, NetworkDescription, PublishedConfiguration};
use crate::control::{CallerContext, ConnectionHandle, NetworkStatus};
use minicore_host_protocol::{
    Fault, FaultKind, HostLifecycle, NetworkSelectRequest, NetworkSelectResult,
};
use std::sync::Arc;
use tokio::sync::watch::Receiver;

fn err(kind: FaultKind, msg: impl Into<String>) -> Fault {
    Fault::new(kind, msg)
}

pub(super) fn describe_networks(snap: &PublishedConfiguration) -> Vec<NetworkDescription> {
    let default_net = snap.config.effective_default_network();
    let check = |name: &str| match snap.resources.as_ref() {
        Some(r) => match r.check_network(name) {
            Ok(()) => (true, None),
            Err(f) => (false, Some(f.message().to_owned())),
        },
        None => (false, Some("Host execution resources were retired".into())),
    };
    let all = std::iter::once((DIRECT_NETWORK, None)).chain(
        snap.config
            .network
            .iter()
            .map(|(n, p)| (n.as_str(), Some(p))),
    );
    all.map(|(name, prof)| {
        let (available, unavailable_reason) = check(name);
        NetworkDescription {
            name: name.to_owned(),
            description: prof.and_then(|p| p.description.clone()),
            is_default: default_net == name,
            proxy: prof.and_then(|p| p.proxy.clone()),
            no_proxy: prof.and_then(|p| p.no_proxy.clone()),
            has_ca_cert: prof.is_some_and(|p| p.ca_cert_file.is_some()),
            connect_timeout_ms: prof.and_then(|p| p.connect_timeout_ms),
            available,
            unavailable_reason,
        }
    })
    .collect()
}

macro_rules! net_fwd {
    ($f:ident($($a:ident: $t:ty),*) -> $r:ty => $m:ident) => {
        pub fn $f(&self $(, $a: $t)*) -> $r { self.access.$m($($a),*) }
    };
}

impl Host {
    pub fn network_list(&self, c: &CallerContext) -> Result<Vec<NetworkDescription>, Fault> {
        self.access
            .read(c, || Ok(describe_networks(&self.configuration.snapshot())))
    }

    pub fn network_select(
        &self,
        caller: &CallerContext,
        req: NetworkSelectRequest,
    ) -> Result<NetworkSelectResult, Fault> {
        let result = self.access.accept_business(caller, || {
            if self.lock_state().lifecycle != HostLifecycle::Running {
                return Err(err(
                    FaultKind::HostLifecycleUnavailable,
                    "Host network cannot change during shutdown",
                ));
            }
            let mut st = self.config_state();
            let cur = Arc::clone(&st.snapshot);
            let res = cur.resources.as_ref().ok_or_else(|| {
                err(
                    FaultKind::HostLifecycleUnavailable,
                    "Host resources retired",
                )
            })?;
            if let Some(p) = &req.provider
                && cur
                    .config
                    .providers
                    .get(p)
                    .is_none_or(|provider| !provider.api.uses_http())
            {
                return Err(err(
                    FaultKind::HostConfigInvalid,
                    format!("provider {p:?} is not a configured HTTP provider"),
                ));
            }
            if let Some(n) = &req.network {
                if n != DIRECT_NETWORK && !cur.config.network.contains_key(n) {
                    return Err(err(
                        FaultKind::HostConfigInvalid,
                        format!("network profile {n:?} is not configured"),
                    ));
                }
                res.check_network(n)?;
            }
            let mut next = st.provider_network_overrides.clone();
            match (&req.provider, &req.network) {
                (Some(p), Some(n)) => {
                    next.insert(p.clone(), n.clone());
                }
                (Some(p), None) => {
                    next.remove(p);
                }
                (None, Some(n)) => {
                    for (p, provider) in &cur.config.providers {
                        if !provider.api.uses_http() {
                            continue;
                        }
                        next.insert(p.clone(), n.clone());
                    }
                }
                (None, None) => next.clear(),
            }
            res.validate_network_overrides(&next)?;
            res.apply_network_overrides(next.clone());
            st.provider_network_overrides = next;
            let (default_network, active_network) = match &req.provider {
                Some(p) => (
                    cur.config
                        .effective_provider_network(&cur.config.providers[p])
                        .expect("validated HTTP provider")
                        .to_owned(),
                    st.provider_network_overrides.get(p).cloned(),
                ),
                None => (
                    cur.config.effective_default_network().to_owned(),
                    req.network.clone(),
                ),
            };
            let effective_network = active_network
                .as_deref()
                .unwrap_or(&default_network)
                .to_owned();
            Ok(NetworkSelectResult {
                provider: req.provider,
                active_network,
                default_network,
                effective_network,
            })
        })?;
        self.network_selected_record(&result).emit();
        Ok(result)
    }

    net_fwd!(release_operator(c: &CallerContext) -> Result<(), Fault> => release_operator);
    net_fwd!(reclaim_operator(c: &CallerContext) -> Result<(), Fault> => reclaim_operator);
    net_fwd!(network_status() -> NetworkStatus => network_status);
    net_fwd!(subscribe_network_status() -> Receiver<NetworkStatus> => subscribe_network_status);
    net_fwd!(require_network_access() -> Result<(), Fault> => require_network_enabled);
    net_fwd!(connect_network(key: &str) -> Result<ConnectionHandle, Fault> => connect_network);
    net_fwd!(set_network_access_override(k: Option<String>) -> Result<(), Fault> => set_network_override);
    pub fn configure_network_access(&self, key: Option<String>) -> Result<(), Fault> {
        self.access.publish_network(key, || Ok(()))
    }
}
