use super::{
    DriverQuotaTarget, ExternalAgentDriver, ExternalSessionKey, QuotaProvider, ToolProvider,
};
use crate::{HookRegistry, QuotaQueryFuture, ToolId, UsageQuotaRequest, UsageQuotaResult};
use minicore_host_protocol::{
    AgentSource, ExternalAgentId, Fault, FaultKind, HostIncarnation, SessionId,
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
    pub fn register_tool(
        &mut self,
        id: ToolId,
        spec: ToolSpec,
        provider: Arc<dyn ToolProvider>,
    ) -> Result<(), Fault> {
        if id.is_reserved() || &id.name != spec.name() || self.tools.contains_key(id.name.as_str())
        {
            return Err(invalid("invalid or duplicate extension tool"));
        }
        self.tools
            .insert(id.name.as_str().to_owned(), (id, spec, provider));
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
            let mut grouped = BTreeMap::<_, Vec<_>>::new();
            for target in targets {
                if let AgentSource::External(id) = &target.source {
                    grouped.entry(id.clone()).or_default().push(target);
                }
            }
            let mut result = UsageQuotaResult::default();
            for (id, targets) in grouped {
                if let Some(provider) = self.quotas.get(&id) {
                    result.profiles.extend(
                        provider
                            .query_quota(req.clone(), targets, self.token())
                            .await?
                            .profiles,
                    );
                }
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
