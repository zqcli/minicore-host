use super::{
    CommandBinding, ExtensionPackage, ExternalAgentDriver, PackageRegistrar,
    package::{PackageContributions, ToolBindings, invalid},
};
use super::{ExtensionInstance, ExtensionInstanceId, process::ProcessExtensionInstance};
use crate::configuration::ExternalCloseRoutes;
use crate::{HookRegistry, config::ExtensionBackendDeclaration};
use minicore_host_protocol::{
    AgentSource, ExtensionHealthState, ExtensionId, ExtensionKind, ExtensionPackageDescription,
    ExternalAgentCapabilityDescription, ExternalAgentId, Fault, FaultKind,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
struct RegisteredPackage {
    model_provider: Option<Arc<dyn super::ModelProvider>>,
    description: ExtensionPackageDescription,
    driver: Option<Arc<dyn ExternalAgentDriver>>,
    process_driver: Option<Arc<super::process::ProcessExternalAgentDriver>>,
    commands: BTreeMap<String, CommandBinding>,
    hooks: HookRegistry,
    process: Option<Arc<ProcessExtensionInstance>>,
    // The builder still owns disabled builtins. Route close/shutdown after a
    // reload without publishing or retaining an executable driver.
    disabled_builtin: Option<Weak<dyn ExternalAgentDriver>>,
}

impl RegisteredPackage {
    fn lifecycle_driver(&self) -> Option<Arc<dyn ExternalAgentDriver>> {
        self.driver
            .clone()
            .or_else(|| self.disabled_builtin.as_ref()?.upgrade())
    }
}

/// Registration requires exclusive access. Published candidates share driver
/// instances and their close routing across configuration reloads.
#[derive(Clone, Default)]
pub struct ExtensionRegistry {
    packages: BTreeMap<ExtensionId, RegisteredPackage>,
    standalone_hooks: Arc<HookRegistry>,
    known_tools: Arc<Mutex<BTreeMap<ExtensionId, Vec<String>>>>,
    dormant_tools: BTreeSet<String>,
    pub(crate) tools: ToolBindings,
    pub(crate) hooks: Arc<HookRegistry>,
    direct_session_routes: Arc<ExternalCloseRoutes>,
    cancel: CancellationToken,
}

// Publish tool history only after the candidate is accepted.
pub(crate) struct PendingProcesses {
    pub(crate) instances: Vec<Arc<ProcessExtensionInstance>>,
    tools: BTreeMap<ExtensionId, Vec<String>>,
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
        self.known_tools.lock().unwrap().extend(self.tools);
    }
}

fn check_required<'a>(
    id: &ExtensionId,
    name: &str,
    granted: bool,
    required: &[String],
    actual: impl Clone + Iterator<Item = &'a str>,
) -> Result<(), Fault> {
    if !granted && actual.clone().next().is_some() {
        return Err(invalid(format!("extension {id} exceeds grants for {name}")));
    }
    if let Some(missing) = required
        .iter()
        .find(|key| !actual.clone().any(|v| v == key.as_str()))
    {
        return Err(invalid(format!(
            "extension {id} missing required {name} {missing}"
        )));
    }
    Ok(())
}

impl ExtensionRegistry {
    pub(crate) fn model_provider(
        &self,
        id: &ExtensionId,
    ) -> Result<Arc<dyn super::ModelProvider>, Fault> {
        self.packages
            .get(id)
            .and_then(|p| p.model_provider.clone())
            .ok_or_else(|| invalid(format!("no enabled model provider for extension {id}")))
    }

    pub(crate) fn dormant_source(&self, source: &AgentSource) -> bool {
        source.is_external()
            && self
                .packages
                .get(source.as_str())
                .is_some_and(|p| !p.description.enabled)
    }
    pub(crate) fn dormant_tool(&self, name: &str) -> bool {
        self.dormant_tools.contains(name)
    }
    pub(crate) fn pending_processes(&self) -> Option<PendingProcesses> {
        let mut instances = Vec::new();
        let mut tools = BTreeMap::new();
        for (id, package) in &self.packages {
            if let Some(process) = &package.process {
                instances.push(process.clone());
                tools.insert(id.clone(), package.description.tools.clone());
            }
        }
        (!instances.is_empty()).then(|| PendingProcesses {
            instances,
            tools,
            known_tools: self.known_tools.clone(),
        })
    }

    // The builder owns a full immutable registration. Keep driver close routes
    // and cancellation shared, but publish only active execution contributions.
    pub(crate) fn candidate(&self, config: &crate::HostConfig) -> Result<Self, Fault> {
        let mut next = self.clone();
        for (id, package) in &self.packages {
            if package.model_provider.is_some() && !config.extensions.contains_key(id) {
                return Err(invalid(format!(
                    "extension {id} requires explicit model.provider grant"
                )));
            }
        }
        let mut rebuild_hooks = false;
        for (id, entry) in &config.extensions {
            for dep in &entry.depends_on {
                let enabled = match config.extensions.get(dep) {
                    Some(declaration) => declaration.enabled,
                    None if self.packages.contains_key(dep) => true,
                    None => {
                        return Err(invalid(format!(
                            "extension {id} has missing dependency {dep}"
                        )));
                    }
                };
                if entry.enabled && !enabled {
                    return Err(invalid(format!(
                        "extension {id} depends on disabled extension {dep}"
                    )));
                }
            }
            let builtin = self.packages.get(id);
            let Some(decl) = &entry.backend else {
                if builtin.is_some() {
                    return Err(invalid(format!(
                        "ambiguous extension {id}: builtin requires explicit backend"
                    )));
                }
                continue;
            };
            if builtin.is_some() != (decl.kind == ExtensionKind::Builtin) {
                return Err(invalid(format!(
                    "unknown builtin or conflicting process extension {id}"
                )));
            }
            if entry.enabled {
                if decl.kind == ExtensionKind::Builtin {
                    self.authorize(id, decl)?;
                }
                continue;
            }
            if let Some(package) = builtin {
                rebuild_hooks |= !package.hooks.is_empty();
                for name in &package.description.tools {
                    next.tools.remove(name);
                    next.dormant_tools.insert(name.clone());
                }
            } else if let Some(names) = self.known_tools.lock().unwrap().get(id) {
                next.dormant_tools.extend(names.iter().cloned());
            }
            next.packages.insert(
                id.clone(),
                RegisteredPackage {
                    description: ExtensionPackageDescription {
                        id: id.clone(),
                        kind: decl.kind,
                        enabled: false,
                        health: ExtensionHealthState::Disabled,
                        tools: vec![],
                        hook_points: vec![],
                        commands: vec![],
                        model_provider: false,
                        external_agent: None,
                    },
                    model_provider: None,
                    driver: None,
                    process_driver: None,
                    commands: BTreeMap::new(),
                    hooks: HookRegistry::default(),
                    process: None,
                    disabled_builtin: builtin.and_then(|p| p.driver.as_ref()).map(Arc::downgrade),
                },
            );
        }
        if rebuild_hooks {
            next.hooks = self.standalone_hooks.clone();
            for package in next.packages.values().filter(|p| !p.hooks.is_empty()) {
                Arc::make_mut(&mut next.hooks).merge_from(&package.hooks)?;
            }
        }
        Ok(next)
    }

    fn authorize(&self, id: &ExtensionId, decl: &ExtensionBackendDeclaration) -> Result<(), Fault> {
        let package = &self.packages[id];
        authorize_entry(
            id,
            decl,
            &package.description,
            &package.commands,
            package.driver.is_some(),
            &package.hooks,
        )
    }

    pub(crate) async fn launch_processes(
        &mut self,
        config: &crate::HostConfig,
        plan: &crate::config::ExtensionPlan,
        history: &crate::ToolEnvironmentExclusions,
    ) -> Result<(), Fault> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let mut pending = Vec::new();
        for (id, &level) in &plan.levels {
            let entry = &config.extensions[id];
            let Some(decl) = &entry.backend else {
                continue;
            };
            if !entry.enabled || decl.kind != ExtensionKind::Process {
                continue;
            }
            pending.push((level, id, decl));
        }
        pending.sort_unstable_by_key(|&(level, id, _)| (level, id));
        for (_, id, decl) in pending {
            let mut excluded = history.names();
            excluded.extend(plan.credentials.iter().cloned());
            let instance = ExtensionInstanceId(NEXT.fetch_add(1, Ordering::Relaxed));
            let process_config = decl.process.as_ref().expect("validated process");
            let settings = serde_json::to_value(&decl.settings)
                .map_err(|_| invalid("invalid extension settings"))?;
            let (process, contributions) = ProcessExtensionInstance::launch(
                instance,
                id,
                process_config,
                &excluded,
                settings,
                &decl.grants,
            )
            .await?;
            if let Err(error) = self.insert_package_with(
                id.clone(),
                contributions,
                ExtensionKind::Process,
                Some(decl),
            ) {
                // Unregistered instances are not covered by PendingProcesses::abort.
                process.shutdown().await?;
                return Err(error);
            }
            let package = self.packages.get_mut(id).expect("registered process");
            package.process = Some(Arc::new(process));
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
        let pending =
            PackageRegistrar::collect(id.clone(), |registrar| package.register(registrar))?;
        self.insert_package_with(id, pending, ExtensionKind::Builtin, None)
    }

    fn insert_package_with(
        &mut self,
        id: ExtensionId,
        pending: PackageContributions,
        kind: ExtensionKind,
        authorize: Option<&ExtensionBackendDeclaration>,
    ) -> Result<(), Fault> {
        if let Some(name) = pending
            .tools
            .keys()
            .find(|name| self.tools.contains_key(*name))
        {
            return Err(invalid(format!("duplicate extension tool {name}")));
        }
        let description = ExtensionPackageDescription {
            id: id.clone(),
            kind,
            enabled: true,
            health: ExtensionHealthState::Ready,
            tools: pending.tools.keys().cloned().collect(),
            hook_points: pending.hooks.hook_points(),
            model_provider: pending.model_provider.is_some(),
            commands: pending
                .commands
                .values()
                .map(|entry| entry.description.clone())
                .collect(),
            external_agent: pending.driver.as_ref().map(|(id, driver)| {
                let caps = driver.capabilities();
                ExternalAgentCapabilityDescription {
                    id: id.clone(),
                    supports_compaction: caps.compaction,
                    resume_capability: caps.resume_capability,
                    structured_history_replay: caps.structured_history_replay,
                    chunked_history_import: caps.chunked_history_import,
                    separate_session_prepare: caps.separate_session_prepare,
                }
            }),
        };
        if let Some(decl) = authorize {
            authorize_entry(
                &id,
                decl,
                &description,
                &pending.commands,
                pending.driver.is_some(),
                &pending.hooks,
            )?;
        }
        // The atomic hook merge is the last fallible step.
        if !pending.hooks.is_empty() {
            Arc::make_mut(&mut self.hooks).merge_from(&pending.hooks)?;
        }
        self.tools.extend(pending.tools);
        self.packages.insert(
            id,
            RegisteredPackage {
                description,
                model_provider: pending.model_provider,
                driver: pending.driver.map(|(_, driver)| driver),
                process_driver: pending.process_driver,
                commands: pending.commands,
                hooks: pending.hooks,
                process: None,
                disabled_builtin: None,
            },
        );
        Ok(())
    }
}

fn authorize_entry(
    id: &ExtensionId,
    decl: &ExtensionBackendDeclaration,
    pkg: &ExtensionPackageDescription,
    commands: &BTreeMap<String, CommandBinding>,
    has_driver: bool,
    hooks: &HookRegistry,
) -> Result<(), Fault> {
    let g = &decl.grants;
    let r = &decl.required;
    if hooks.narrows_required(r) {
        return Err(invalid(format!(
            "extension {id} narrowed a required hook scope"
        )));
    }
    if pkg.model_provider && !g.model_provider {
        return Err(invalid(format!(
            "extension {id} exceeds grants for model.provider"
        )));
    }
    if !g.commands && !pkg.commands.is_empty() {
        return Err(invalid(format!(
            "extension {id} exceeds grants for commands"
        )));
    }
    for name in &r.commands {
        if !commands.contains_key(name) {
            return Err(invalid(format!(
                "extension {id} missing required command {name}"
            )));
        }
    }
    check_required(
        id,
        "tools",
        g.tools,
        &r.tools,
        pkg.tools.iter().map(String::as_str),
    )?;
    check_required(
        id,
        "hooks.before_prompt",
        g.hooks_before_prompt,
        &r.hooks_before_prompt,
        hooks.prompt_ids(),
    )?;
    check_required(
        id,
        "hooks.before_toolcall",
        g.hooks_before_toolcall,
        &r.hooks_before_toolcall,
        hooks.gate_ids(),
    )?;
    check_required(
        id,
        "hooks.observe",
        g.hooks_observe,
        &r.hooks_observe,
        hooks.observer_ids(),
    )?;
    if has_driver && !g.driver || r.driver && !has_driver {
        return Err(invalid(format!(
            "extension {id} violates grants or requirements for driver"
        )));
    }
    Ok(())
}

impl ExtensionRegistry {
    pub(crate) fn process_driver(
        &self,
        source: &AgentSource,
    ) -> Option<&Arc<super::process::ProcessExternalAgentDriver>> {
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

    pub(crate) fn direct_session_routes(&self) -> &Arc<ExternalCloseRoutes> {
        &self.direct_session_routes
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
            .map(|package| {
                let mut description = package.description.clone();
                if let Some(process) = &package.process {
                    description.health = process.health().state;
                }
                description
            })
            .collect()
    }
    pub(crate) fn command(&self, id: &ExtensionId, name: &str) -> Option<&CommandBinding> {
        self.packages.get(id)?.commands.get(name)
    }
    pub fn driver(&self, id: &ExternalAgentId) -> Option<&dyn ExternalAgentDriver> {
        self.packages.get(id.as_str())?.driver.as_deref()
    }
    // Profile lookup is local metadata work, not admission to the old process.
    pub(crate) fn recovery_scope(
        &self,
        config: &minicore_host_protocol::SessionConfig,
        exclusions: &crate::ToolEnvironmentExclusions,
    ) -> Result<Option<String>, Fault> {
        let AgentSource::External(id) = &config.source else {
            return Ok(None);
        };
        let package = self.packages.get(id.as_str());
        if let Some(driver) = package.and_then(RegisteredPackage::lifecycle_driver) {
            return driver.recovery_scope(config.external_agent.as_deref(), exclusions);
        }
        // Disabled process packages have no live driver and no scoped recovery SPI.
        if package.is_some_and(|p| p.description.kind == ExtensionKind::Process) {
            return Ok(None);
        }
        Err(Fault::new(
            FaultKind::SessionResourceMissing,
            format!("external agent driver {id} is not registered"),
        ))
    }
    pub(crate) fn require(
        &self,
        source: &AgentSource,
    ) -> Result<&Arc<dyn ExternalAgentDriver>, Fault> {
        if let AgentSource::External(id) = source
            && let Some(package) = self.packages.get(id.as_str())
            && let Some(driver) = package.driver.as_ref()
        {
            if let Some(process) = &package.process
                && process.health().state != ExtensionHealthState::Ready
            {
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
    pub(crate) fn token(&self) -> CancellationToken {
        self.cancel.child_token()
    }
    pub(crate) fn begin_force_shutdown(&self) {
        self.cancel.cancel();
    }
    pub(crate) async fn shutdown(&self) -> Result<(), Fault> {
        self.cancel.cancel();
        let mut result = Ok(());
        for driver in self
            .packages
            .values()
            .filter_map(RegisteredPackage::lifecycle_driver)
        {
            result = result.and(driver.shutdown().await);
        }
        if result.is_ok() {
            self.direct_session_routes.clear_sessions();
        }
        result
    }
}
