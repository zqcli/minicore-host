use super::{
    CommandBinding, DriverQuotaTarget, ExtensionPackage, ExternalAgentDriver, ExternalSessionKey,
    PackageRegistrar, QuotaProvider,
    package::{ToolBindings, invalid},
};
use super::{
    ExtensionInstance, ExtensionInstanceId,
    process::{EXT_PROTOCOL_VERSION, InitializeParams, ProcessExtensionInstance},
};
use crate::{
    HookRegistry, QuotaProfileRow, QuotaQueryFuture, QuotaStatus, UsageQuotaRequest,
    UsageQuotaResult,
    config::{ExtensionDeclaration, ExtensionRequirements},
};
use minicore_host_protocol::{
    AgentSource, ExtensionHealthState, ExtensionId, ExtensionKind, ExtensionPackageDescription,
    ExternalAgentCapabilityDescription, ExternalAgentId, Fault, FaultKind, HostIncarnation,
    SessionId,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio_util::sync::CancellationToken;

/// Registration requires exclusive access. Published candidates share driver
/// instances and their close routing across configuration reloads.
#[derive(Clone, Default)]
pub struct ExtensionRegistry {
    drivers: BTreeMap<ExternalAgentId, Arc<dyn ExternalAgentDriver>>,
    quotas: BTreeMap<ExternalAgentId, Arc<dyn QuotaProvider>>,
    packages: BTreeMap<ExtensionId, ExtensionPackageDescription>,
    commands: BTreeMap<ExtensionId, BTreeMap<String, CommandBinding>>,
    package_hooks: BTreeMap<ExtensionId, (HookRegistry, ExtensionRequirements)>,
    standalone_hooks: Arc<HookRegistry>,
    processes: BTreeMap<ExtensionId, Arc<ProcessExtensionInstance>>,
    known_tools: Arc<Mutex<BTreeMap<ExtensionId, Vec<String>>>>,
    dormant_tools: BTreeSet<String>,
    pub(crate) tools: ToolBindings,
    pub(crate) hooks: Arc<HookRegistry>,
    sessions: Arc<Mutex<BTreeMap<SessionId, ExternalSessionKey>>>,
    cancel: CancellationToken,
}

// Only newly spawned processes belong to a candidate. Static drivers and any
// shared instances supplied by an embedder must survive preparation failure.
pub(crate) struct PendingProcesses {
    pub(crate) instances: Vec<Arc<ProcessExtensionInstance>>,
    known_tools: Arc<Mutex<BTreeMap<ExtensionId, Vec<String>>>>,
}
impl PendingProcesses {
    pub(crate) async fn abort(&self) -> Result<(), Fault> {
        let mut result = Ok(());
        for process in &self.instances {
            result = result.and(process.shutdown().await);
        }
        result
    }
    pub(crate) fn published(self) {
        let mut known = self.known_tools.lock().unwrap();
        for process in self.instances {
            let names = process
                .declarations()
                .tools
                .iter()
                .map(|s| s.name().as_str().to_owned())
                .collect();
            known.insert(process.extension_id().clone(), names);
        }
    }
}

struct ProcessPackage<'a>(&'a ProcessExtensionInstance);
impl ExtensionPackage for ProcessPackage<'_> {
    fn id(&self) -> ExtensionId {
        self.0.extension_id().clone()
    }
    fn register(&self, registrar: &mut PackageRegistrar) -> Result<(), Fault> {
        // ProcessExtensionInstance also enforces the initialization payload grant.
        self.0.register_with(registrar, true)
    }
}

impl ExtensionRegistry {
    fn disabled(&self, id: &str) -> bool {
        self.packages
            .values()
            .any(|p| !p.enabled && p.id.as_str() == id)
    }
    pub(crate) fn dormant_source(&self, source: &AgentSource) -> bool {
        source.is_external() && self.disabled(source.as_str())
    }
    pub(crate) fn dormant_tool(&self, name: &str) -> bool {
        self.dormant_tools.contains(name)
    }
    pub(crate) fn pending_processes(&self) -> Option<PendingProcesses> {
        (!self.processes.is_empty()).then(|| PendingProcesses {
            instances: self.processes.values().cloned().collect(),
            known_tools: self.known_tools.clone(),
        })
    }

    // The builder owns a full immutable registration. Keep driver close routes
    // and cancellation shared, but publish only active execution contributions.
    pub(crate) fn candidate(&self, config: &crate::HostConfig) -> Result<Self, Fault> {
        let mut next = self.clone();
        for (id, decl) in &config.extensions {
            if self.packages.contains_key(id) != (decl.kind == ExtensionKind::Builtin) {
                return Err(invalid(format!(
                    "unknown builtin or conflicting process extension {id}"
                )));
            }
            if decl.enabled {
                if decl.kind == ExtensionKind::Builtin {
                    self.authorize(id, decl)?;
                }
                continue;
            }
            if let Some(package) = self.packages.get(id) {
                for name in &package.tools {
                    next.tools.remove(name);
                    next.dormant_tools.insert(name.clone());
                }
                next.quotas.retain(|key, _| key.as_str() != id.as_str());
                next.package_hooks.remove(id);
                next.commands.remove(id);
            } else if let Some(names) = self.known_tools.lock().unwrap().get(id) {
                next.dormant_tools.extend(names.iter().cloned());
            }
            next.packages.insert(
                id.clone(),
                ExtensionPackageDescription {
                    id: id.clone(),
                    kind: decl.kind,
                    enabled: false,
                    health: ExtensionHealthState::Disabled,
                    tools: vec![],
                    hook_points: vec![],
                    commands: vec![],
                    external_agent: None,
                },
            );
        }
        if next.package_hooks.len() != self.package_hooks.len() {
            next.hooks = self.standalone_hooks.clone();
            for (hooks, _) in next.package_hooks.values() {
                Arc::make_mut(&mut next.hooks).merge_from(hooks)?;
            }
        }
        Ok(next)
    }

    fn authorize(&self, id: &ExtensionId, decl: &ExtensionDeclaration) -> Result<(), Fault> {
        let pkg = &self.packages[id];
        let (_, hooks) = &self.package_hooks[id];
        let g = &decl.grants;
        let r = &decl.required;
        if !g.commands && !pkg.commands.is_empty() {
            return Err(invalid(format!(
                "extension {id} exceeds grants for commands"
            )));
        }
        for name in &r.commands {
            if self.command(id, name).is_none() {
                return Err(invalid(format!(
                    "extension {id} missing required command {name}"
                )));
            }
        }
        for (name, granted, required, actual) in [
            ("tools", g.tools, &r.tools, &pkg.tools),
            (
                "hooks.before_prompt",
                g.hooks_before_prompt,
                &r.hooks_before_prompt,
                &hooks.hooks_before_prompt,
            ),
            (
                "hooks.before_toolcall",
                g.hooks_before_toolcall,
                &r.hooks_before_toolcall,
                &hooks.hooks_before_toolcall,
            ),
            (
                "hooks.observe",
                g.hooks_observe,
                &r.hooks_observe,
                &hooks.hooks_observe,
            ),
        ] {
            if !granted && !actual.is_empty() {
                return Err(invalid(format!("extension {id} exceeds grants for {name}")));
            }
            if let Some(missing) = required.iter().find(|key| !actual.contains(key)) {
                return Err(invalid(format!(
                    "extension {id} missing required {name} {missing}"
                )));
            }
        }
        for (name, granted, required, actual) in [
            ("driver", g.driver, r.driver, pkg.external_agent.is_some()),
            (
                "quota",
                g.quota,
                r.quota,
                self.quotas.keys().any(|key| key.as_str() == id.as_str()),
            ),
        ] {
            if actual && !granted || required && !actual {
                return Err(invalid(format!(
                    "extension {id} violates grants or requirements for {name}"
                )));
            }
        }
        Ok(())
    }

    pub(crate) async fn launch_processes(
        &mut self,
        config: &crate::HostConfig,
        history: &crate::ToolEnvironmentExclusions,
    ) -> Result<(), Fault> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        for (id, decl) in &config.extensions {
            if !decl.enabled || decl.kind != ExtensionKind::Process {
                continue;
            }
            let mut excluded = history.names();
            excluded.extend(config.credential_environment_names());
            let params = InitializeParams {
                ext_protocol_version: EXT_PROTOCOL_VERSION,
                extension_id: id.to_string(),
                settings: serde_json::to_value(&decl.settings)
                    .map_err(|_| invalid("invalid extension settings"))?,
                grants: decl.grants.names(),
            };
            let process = Arc::new(
                ProcessExtensionInstance::launch(
                    ExtensionInstanceId(NEXT.fetch_add(1, Ordering::Relaxed)),
                    decl.process.as_ref().expect("validated process").into(),
                    &excluded,
                    params,
                )
                .await?,
            );
            self.processes.insert(id.clone(), process.clone());
            self.register_package(&ProcessPackage(&process))?;
            self.packages.get_mut(id).unwrap().kind = ExtensionKind::Process;
            self.authorize(id, decl)?;
        }
        self.dormant_tools
            .retain(|name| !self.tools.contains_key(name));
        Ok(())
    }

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
            commands: pending
                .commands
                .values()
                .map(|entry| entry.description.clone())
                .collect(),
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
        self.commands.insert(id.clone(), pending.commands);
        self.package_hooks
            .insert(id.clone(), (pending.hooks, pending.hook_ids));
        self.packages.insert(id, description);
        Ok(())
    }
    pub fn merge_hooks(&mut self, mut hooks: Arc<HookRegistry>) -> Result<(), Fault> {
        let mut standalone = hooks.clone();
        Arc::make_mut(&mut hooks).merge_from(&self.hooks)?;
        Arc::make_mut(&mut standalone).merge_from(&self.standalone_hooks)?;
        self.standalone_hooks = standalone;
        self.hooks = hooks;
        Ok(())
    }
    pub fn package_descriptions(&self) -> Vec<ExtensionPackageDescription> {
        self.packages
            .values()
            .cloned()
            .map(|mut package| {
                if let Some(process) = self.processes.get(&package.id) {
                    package.health = process.health().state;
                }
                package
            })
            .collect()
    }
    pub(crate) fn command(&self, id: &ExtensionId, name: &str) -> Option<&CommandBinding> {
        self.commands.get(id)?.get(name)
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
        if self.disabled(id.as_str()) {
            return None;
        }
        self.drivers.get(id).map(Arc::as_ref)
    }
    pub(crate) fn require(&self, source: &AgentSource) -> Result<&dyn ExternalAgentDriver, Fault> {
        if let AgentSource::External(id) = source
            && let Some(driver) = self.driver(id)
        {
            if self.processes.iter().any(|(key, process)| {
                key.as_str() == id.as_str() && process.health().state != ExtensionHealthState::Ready
            }) {
                return Err(Fault::new(
                    FaultKind::SessionResourceMissing,
                    format!("external agent process {id} is unavailable"),
                ));
            }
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
            && let Some(driver) = self.drivers.get(&key.driver_id)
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
            for (id, (provider, targets)) in grouped {
                let source = AgentSource::External(id.clone());
                match provider
                    .query_quota(req.clone(), targets, self.token())
                    .await
                {
                    Ok(batch) if batch.profiles.iter().all(|row| row.source == source) => {
                        result.profiles.extend(batch.profiles);
                    }
                    // Reject the entire untrusted batch; never echo plugin faults or private config.
                    _ => result.profiles.push(QuotaProfileRow {
                        profile: req
                            .profile
                            .clone()
                            .unwrap_or_else(|| source.as_str().to_owned()),
                        source,
                        agents: vec![],
                        status: QuotaStatus::Error,
                        checked_at: None,
                        message: Some("Quota provider query failed".into()),
                        groups: vec![],
                    }),
                }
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

    struct Reply(Option<Vec<QuotaProfileRow>>);
    impl QuotaProvider for Reply {
        fn query_quota(
            &self,
            _: UsageQuotaRequest,
            _: Vec<DriverQuotaTarget>,
            _: CancellationToken,
        ) -> QuotaQueryFuture<'_> {
            Box::pin(async move {
                self.0
                    .clone()
                    .map(|profiles| UsageQuotaResult { profiles })
                    .ok_or_else(|| {
                        Fault::new(FaultKind::HostLifecycleUnavailable, "private detail")
                    })
            })
        }
    }

    fn row(source: &str) -> QuotaProfileRow {
        QuotaProfileRow {
            source: AgentSource::External(source.parse().unwrap()),
            profile: "selected".into(),
            agents: vec!["fixture".into()],
            status: QuotaStatus::Ok,
            checked_at: None,
            message: None,
            groups: vec![],
        }
    }

    async fn query_pair(
        first: Reply,
        second: Reply,
        profile: Option<String>,
    ) -> Vec<QuotaProfileRow> {
        let mut registry = ExtensionRegistry::default();
        let mut targets = vec![];
        for (name, reply) in [("first", first), ("second", second)] {
            let id: ExternalAgentId = name.parse().unwrap();
            registry.quotas.insert(id.clone(), Arc::new(reply));
            targets.push(DriverQuotaTarget {
                agent_name: "fixture".into(),
                source: AgentSource::External(id),
                external_agent: None,
            });
        }
        registry
            .query_quota(
                UsageQuotaRequest {
                    force: false,
                    profile,
                },
                targets,
            )
            .await
            .unwrap()
            .profiles
    }

    #[tokio::test]
    async fn failed_provider_is_redacted_and_does_not_stop_later_probes() {
        let rows = query_pair(
            Reply(None),
            Reply(Some(vec![row("second")])),
            Some("selected".into()),
        )
        .await;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].source.as_str(), "first");
        assert_eq!(rows[0].status, QuotaStatus::Error);
        assert_eq!(rows[0].profile, "selected");
        assert!(!format!("{rows:?}").contains("private detail"));
        assert_eq!(rows[1], row("second"));
    }

    #[tokio::test]
    async fn forged_source_invalidates_only_the_offending_batch() {
        let rows = query_pair(
            Reply(Some(vec![row("first")])),
            Reply(Some(vec![row("second"), row("first")])),
            None,
        )
        .await;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0], row("first"));
        assert_eq!(rows[1].source.as_str(), "second");
        assert_eq!(rows[1].profile, "second");
        assert_eq!(rows[1].status, QuotaStatus::Error);
    }

    #[tokio::test]
    async fn all_failed_probes_keep_each_source() {
        let rows = query_pair(Reply(None), Reply(None), None).await;
        assert_eq!(
            rows.iter().map(|r| r.source.as_str()).collect::<Vec<_>>(),
            ["first", "second"]
        );
        assert!(rows.iter().all(|r| r.status == QuotaStatus::Error));
    }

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
