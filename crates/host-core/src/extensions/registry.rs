use super::{
    DriverQuotaTarget, ExternalAgentDriver, ExternalSessionKey, QuotaProvider, ToolProvider,
};
use crate::{HookRegistry, QuotaQueryFuture, ToolId, UsageQuotaRequest, UsageQuotaResult};
use minicore_host_protocol::{
    AgentSource, ExternalAgentCapabilityDescription, ExternalAgentId, Fault, FaultKind,
    HostIncarnation, SessionId,
};
use minicore_host_runtime::tools::ToolSpec;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

pub trait ExtensionPackage {
    fn register(&self, registrar: &mut ExtensionRegistrar) -> Result<(), Fault>;
}

pub type ExtensionRegistrar = ExtensionRegistry;

/// Registration requires exclusive access. Published candidates share driver
/// instances and their close routing across configuration reloads.
#[derive(Clone, Default)]
pub struct ExtensionRegistry {
    drivers: BTreeMap<ExternalAgentId, Arc<dyn ExternalAgentDriver>>,
    quotas: BTreeMap<ExternalAgentId, Arc<dyn QuotaProvider>>,
    pub(crate) tools: BTreeMap<String, (ToolId, ToolSpec, Arc<dyn ToolProvider>)>,
    pub(crate) hooks: Arc<HookRegistry>,
    sessions: Arc<Mutex<BTreeMap<SessionId, ExternalSessionKey>>>,
    cancel: CancellationToken,
}

impl ExtensionRegistry {
    pub fn register_driver(&mut self, driver: Arc<dyn ExternalAgentDriver>) -> Result<(), Fault> {
        let id = driver.id().clone();
        if self.drivers.contains_key(&id) {
            return Err(invalid(format!("duplicate external agent driver {id}")));
        }
        self.drivers.insert(id, driver);
        Ok(())
    }
    pub fn register_quota(
        &mut self,
        id: ExternalAgentId,
        provider: Arc<dyn QuotaProvider>,
    ) -> Result<(), Fault> {
        if self.quotas.contains_key(&id) {
            return Err(invalid(format!("duplicate quota provider {id}")));
        }
        self.quotas.insert(id, provider);
        Ok(())
    }
    pub fn has_quota_provider(&self, id: &ExternalAgentId) -> bool {
        self.quotas.contains_key(id)
    }
    pub(crate) fn external_agent_capabilities(&self) -> Vec<ExternalAgentCapabilityDescription> {
        self.drivers
            .values()
            .map(|driver| ExternalAgentCapabilityDescription {
                id: driver.id().clone(),
                supports_quota: self.has_quota_provider(driver.id()),
                supports_compaction: driver.capabilities().compaction,
            })
            .collect()
    }
    pub fn register_tool_provider(&mut self, provider: Arc<dyn ToolProvider>) -> Result<(), Fault> {
        let extension_id = provider.extension_id();
        if matches!(extension_id.trim(), "" | "core") {
            return Err(invalid("invalid or reserved tool extension id"));
        }
        // ToolSpec already carries a validated ToolName. Publish all names atomically.
        let mut pending = BTreeMap::new();
        for spec in provider.specs() {
            let id = ToolId {
                extension_id: extension_id.to_owned(),
                name: spec.name().clone(),
            };
            let name = id.name.as_str();
            if id.is_reserved() || self.tools.contains_key(name) || pending.contains_key(name) {
                return Err(invalid(format!(
                    "reserved or duplicate extension tool {name}"
                )));
            }
            pending.insert(name.to_owned(), (id, spec, Arc::clone(&provider)));
        }
        self.tools.append(&mut pending);
        Ok(())
    }
    pub fn set_hooks(&mut self, hooks: Arc<HookRegistry>) {
        self.hooks = hooks;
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
fn invalid(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::HostConfigInvalid, message)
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
            let source = AgentSource::External(id.clone());
            let probe = Arc::new(Probe(source.clone(), AtomicUsize::default()));
            registry.register_quota(id, probe.clone()).unwrap();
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
