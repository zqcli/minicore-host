use super::{
    DriverQuotaTarget, ExtensionPackage, ExternalAgentDriver, ExternalSessionKey, PackageRegistrar,
    QuotaProvider,
    package::{ToolBindings, invalid},
};
use crate::{HookRegistry, QuotaQueryFuture, UsageQuotaRequest, UsageQuotaResult};
use minicore_host_protocol::{
    AgentSource, ExtensionHealthState, ExtensionId, ExtensionKind, ExtensionPackageDescription,
    ExternalAgentCapabilityDescription, ExternalAgentId, Fault, FaultKind, HostIncarnation,
    SessionId,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

/// Registration requires exclusive access. Published candidates share driver
/// instances and their close routing across configuration reloads.
#[derive(Clone, Default)]
pub struct ExtensionRegistry {
    drivers: BTreeMap<ExternalAgentId, Arc<dyn ExternalAgentDriver>>,
    quotas: BTreeMap<ExternalAgentId, Arc<dyn QuotaProvider>>,
    packages: BTreeMap<ExtensionId, ExtensionPackageDescription>,
    pub(crate) tools: ToolBindings,
    pub(crate) hooks: Arc<HookRegistry>,
    sessions: Arc<Mutex<BTreeMap<SessionId, ExternalSessionKey>>>,
    cancel: CancellationToken,
}

impl ExtensionRegistry {
    pub fn register_package(&mut self, package: &dyn ExtensionPackage) -> Result<(), Fault> {
        let id = package.id();
        if self.packages.contains_key(&id) {
            return Err(invalid(format!("duplicate extension package {id}")));
        }
        let pending = PackageRegistrar::collect(package, id.clone())?;
        if let Some(name) = pending
            .tools
            .keys()
            .find(|name| self.tools.contains_key(*name))
        {
            return Err(invalid(format!("duplicate extension tool {name}")));
        }
        // Driver and quota IDs must equal the unique package ID. There is no
        // independent registration path that can claim either slot.
        let description = ExtensionPackageDescription {
            id: id.clone(),
            kind: ExtensionKind::Builtin,
            enabled: true,
            health: ExtensionHealthState::Ready,
            tools: pending.tools.keys().cloned().collect(),
            hook_points: pending.hooks.hook_points(),
            commands: Vec::new(),
            external_agent: pending.driver.as_ref().map(|(id, driver)| {
                ExternalAgentCapabilityDescription {
                    id: id.clone(),
                    supports_quota: pending.quota.is_some(),
                    supports_compaction: driver.capabilities().compaction,
                }
            }),
        };
        // The atomic hook merge is the last fallible step.
        if !pending.hooks.is_empty() {
            Arc::make_mut(&mut self.hooks).merge_from(&pending.hooks)?;
        }
        if let Some((key, driver)) = pending.driver {
            self.drivers.insert(key, driver);
        }
        if let Some((key, quota)) = pending.quota {
            self.quotas.insert(key, quota);
        }
        self.tools.extend(pending.tools);
        self.packages.insert(id, description);
        Ok(())
    }
    pub fn merge_hooks(&mut self, mut hooks: Arc<HookRegistry>) -> Result<(), Fault> {
        Arc::make_mut(&mut hooks).merge_from(&self.hooks)?;
        self.hooks = hooks;
        Ok(())
    }
    pub fn package_descriptions(&self) -> Vec<ExtensionPackageDescription> {
        self.packages.values().cloned().collect()
    }
    pub fn has_quota_provider(&self, id: &ExternalAgentId) -> bool {
        self.quotas.contains_key(id)
    }
    pub(crate) fn external_agent_capabilities(&self) -> Vec<ExternalAgentCapabilityDescription> {
        self.packages
            .values()
            .filter_map(|package| package.external_agent.clone())
            .collect()
    }
    pub fn driver(&self, id: &ExternalAgentId) -> Option<&dyn ExternalAgentDriver> {
        self.drivers.get(id).map(Arc::as_ref)
    }
    pub(crate) fn require(&self, source: &AgentSource) -> Result<&dyn ExternalAgentDriver, Fault> {
        if let AgentSource::External(id) = source
            && let Some(driver) = self.driver(id)
        {
            return Ok(driver);
        }
        Err(Fault::new(
            FaultKind::SessionResourceMissing,
            format!("external agent driver {source} is not registered"),
        ))
    }
    pub(crate) fn bind_session(
        &self,
        driver: &dyn ExternalAgentDriver,
        host: &HostIncarnation,
        session: &SessionId,
    ) -> Result<ExternalSessionKey, Fault> {
        let key = ExternalSessionKey {
            host_incarnation: host.clone(),
            driver_id: driver.id().clone(),
            session_id: session.clone(),
        };
        let mut sessions = self
            .sessions
            .lock()
            .expect("external session registry poisoned");
        if sessions.get(session).is_some_and(|old| old != &key) {
            return Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "external session already belongs to another host or driver",
            ));
        }
        sessions.insert(session.clone(), key.clone());
        Ok(key)
    }
    pub(crate) fn close_session(&self, id: &SessionId) {
        let key = self
            .sessions
            .lock()
            .expect("external session registry poisoned")
            .remove(id);
        if let Some(key) = key
            && let Some(driver) = self.driver(&key.driver_id)
        {
            driver.close_session(&key);
        }
    }
    pub(crate) fn token(&self) -> CancellationToken {
        self.cancel.child_token()
    }
    pub(crate) fn query_quota(
        &self,
        req: UsageQuotaRequest,
        targets: Vec<DriverQuotaTarget>,
    ) -> QuotaQueryFuture<'_> {
        Box::pin(async move {
            let mut grouped = BTreeMap::new();
            for target in targets {
                if let AgentSource::External(id) = &target.source
                    && let Some((key, provider)) = self.quotas.get_key_value(id)
                {
                    let (_, batch) = grouped.entry(key).or_insert_with(|| (provider, Vec::new()));
                    batch.push(target);
                }
            }
            let mut result = UsageQuotaResult::default();
            for (provider, targets) in grouped.into_values() {
                result.profiles.extend(
                    provider
                        .query_quota(req.clone(), targets, self.token())
                        .await?
                        .profiles,
                );
            }
            Ok(result)
        })
    }
    pub(crate) fn begin_force_shutdown(&self) {
        self.cancel.cancel();
    }
    pub(crate) async fn shutdown(&self) -> Result<(), Fault> {
        self.cancel.cancel();
        let mut result = Ok(());
        for driver in self.drivers.values() {
            result = result.and(driver.shutdown().await);
        }
        if result.is_ok() {
            self.sessions
                .lock()
                .expect("external session registry poisoned")
                .clear();
        }
        result
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Probe(AgentSource, AtomicUsize);
    impl QuotaProvider for Probe {
        fn query_quota(
            &self,
            req: UsageQuotaRequest,
            targets: Vec<DriverQuotaTarget>,
            _: CancellationToken,
        ) -> QuotaQueryFuture<'_> {
            assert!(req.force);
            assert_eq!(req.profile.as_deref(), Some("selected"));
            assert_eq!(targets.len(), 1);
            assert_eq!(targets[0].source, self.0);
            self.1.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(UsageQuotaResult::default()) })
        }
    }

    impl ExtensionPackage for Arc<Probe> {
        fn id(&self) -> ExtensionId {
            self.0.as_str().parse().unwrap()
        }
        fn register(&self, registrar: &mut PackageRegistrar) -> Result<(), Fault> {
            registrar.register_quota(self.0.as_str().parse().unwrap(), self.clone())
        }
    }

    #[tokio::test]
    async fn routes_only_matching_quota_targets_with_the_full_request() {
        let mut registry = ExtensionRegistry::default();
        let mut probes = Vec::new();
        let target = |source| DriverQuotaTarget {
            agent_name: "fixture".into(),
            source,
            external_agent: None,
        };
        let mut targets = vec![
            target(AgentSource::Native),
            target(AgentSource::External("other".parse().unwrap())),
        ];
        for name in ["one", "two"] {
            let id: ExternalAgentId = name.parse().unwrap();
            let source = AgentSource::External(id);
            let probe = Arc::new(Probe(source.clone(), AtomicUsize::default()));
            registry.register_package(&probe).unwrap();
            probes.push(probe);
            targets.push(target(source));
        }
        registry
            .query_quota(
                UsageQuotaRequest {
                    force: true,
                    profile: Some("selected".into()),
                },
                targets,
            )
            .await
            .unwrap();
        for probe in probes {
            assert_eq!(probe.1.load(Ordering::SeqCst), 1);
        }
    }
}
