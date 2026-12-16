//! Readable Host configuration and immutable prepared execution snapshots.
//!
//! Credentials are read only by the explicit application preparation step.
//! Saved values name their source; neither queries nor Debug expose key bytes.
use crate::extensions::{
    ExtensionInstance, ExtensionRuntimeSupervisor, GenerationAdmission, GenerationId,
    GenerationLease,
};
use crate::{BoundResources, PreparedTurnBinding, ResourceFuture, ResourceResolver};
use minicore_host_protocol::*;
pub use minicore_host_protocol::{HostReloadResult, RestartField};
use minicore_host_runtime::tools::ToolSpec;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{Arc, Mutex},
};

pub use crate::config::{
    DEFAULT_MAX_ACTIVE_TEAM_MEMBERS, DIRECT_NETWORK, DollarValue, HeaderStringSource,
    HeaderValueSource, HeadersConfig, HostConfig, HostPrompts, LogLevel, LogOutput, LogSettings,
    ModelDescription, ModelSettings, NetworkDescription, NetworkProfile, ProviderApi,
    ProviderDescription, ProviderHeaderEntry, ProviderSettings, RemoteSettings, ResponsesStream,
    default_coding_role_prompt, default_compaction_continuation_prompt, default_compaction_prompt,
    default_subagent_prompt, is_valid_env_identifier, parse_dollar_value, provider_endpoint,
};

impl From<crate::HostSettings> for HostConfig {
    fn from(value: crate::HostSettings) -> Self {
        Self {
            name: value.name,
            ..Self::default()
        }
    }
}

/// Application assembly is fixed when the Host is constructed. The preparer
/// owns the deployment's static registry, never a Host or connection. It must
/// preserve candidate values, resolve all configured resources, and retain no
/// Host owner locks while awaiting preparation.
pub trait HostConfigurationPreparer: Send + Sync + 'static {
    fn prepare(&self, config: HostConfig) -> HostConfigurationFuture<'_>;
}
pub type HostConfigurationFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<PreparedHostConfiguration, Fault>> + Send + 'a>,
>;

/// Fully prepared candidate. Construction never publishes it. The assembler is
/// responsible for resolving every configured model and tool before returning.
/// This object cannot be decoded from business JSON or expose private handles.
pub struct PreparedHostConfiguration {
    pub(crate) pending_processes: Option<crate::extensions::PendingProcesses>,
    pub(crate) environment: ToolEnvironmentExclusions,
    pub(crate) instances: Vec<(Arc<dyn ExtensionInstance>, Option<String>)>,
    pub(crate) hooks: Arc<crate::HookRegistry>,
    pub(crate) config: HostConfig,
    pub(crate) resources: Arc<dyn ResourceResolver>,
    pub(crate) tools: Vec<ToolSpec>,
    pub(crate) access_key: Option<String>,
    pub(crate) preparer: Option<Arc<dyn HostConfigurationPreparer>>,
    pub(crate) directories: Arc<crate::workspace::WorkspaceDirectories>,
}
impl fmt::Debug for PreparedHostConfiguration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedHostConfiguration")
            .field("config", &self.config)
            .field("tools", &self.tools)
            .finish_non_exhaustive()
    }
}
impl PreparedHostConfiguration {
    pub fn new(
        config: HostConfig,
        resources: Arc<dyn ResourceResolver>,
        mut tools: Vec<ToolSpec>,
        access_key: Option<String>,
    ) -> Result<Self, Fault> {
        config.validate()?;
        if access_key.as_ref().is_some_and(|key| key.trim().is_empty())
            || config.remote.access_key_env.is_some() != access_key.is_some()
        {
            return Err(invalid(
                "prepared remote credential does not match its configured source",
            ));
        }
        tools.sort_by(|a, b| a.name().cmp(b.name()));
        let names: BTreeSet<_> = tools.iter().map(|tool| tool.name().as_str()).collect();
        if names.len() != tools.len()
            || names
                != config
                    .tools
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .filter(|name| !resources.dormant_tool(name))
                    .collect()
        {
            return Err(invalid(
                "prepared tool declarations differ from configured selections",
            ));
        }
        Ok(Self {
            pending_processes: None,
            environment: ToolEnvironmentExclusions::default(),
            instances: vec![],
            hooks: Arc::default(),
            directories: Arc::new(
                crate::workspace::WorkspaceDirectories::prepare(&config.workspace_roots)
                    .map_err(|error| invalid(format!("workspace roots: {error}")))?,
            ),
            config,
            resources,
            tools,
            access_key,
            preparer: None,
        })
    }
    pub(crate) async fn abort_processes(&self) -> Result<(), Fault> {
        if let Some(processes) = &self.pending_processes {
            processes.abort().await?;
        }
        Ok(())
    }
    /// Register a physical instance owned by this publication's supervisor.
    pub fn with_extension_instance(
        mut self,
        instance: Arc<dyn ExtensionInstance>,
        settings_key: Option<String>,
    ) -> Self {
        self.instances.push((instance, settings_key));
        self
    }
    /// Add hooks without replacing gates already registered by packages.
    pub fn with_hooks(mut self, hooks: Arc<crate::HookRegistry>) -> Result<Self, Fault> {
        if self.hooks.is_empty() {
            self.hooks = hooks;
        } else if !hooks.is_empty() {
            Arc::make_mut(&mut self.hooks).merge_from(&hooks)?;
        }
        Ok(self)
    }
    /// Bind the application assembler at Host initialization. Reload candidates
    /// cannot replace the assembler or the deployment's static tool registry.
    pub fn with_preparer(mut self, preparer: Arc<dyn HostConfigurationPreparer>) -> Self {
        self.preparer = Some(preparer);
        self
    }
    pub fn config(&self) -> &HostConfig {
        &self.config
    }
}

/// Read-only launch policy shared by this Host's old and new Turn bindings.
/// It contains names only, never credential values. Successful publications
/// add names for the Host lifetime; removing a configured source does not make
/// its inherited process value available to later child commands again.
#[derive(Clone, Default)]
pub struct ToolEnvironmentExclusions(Arc<Mutex<BTreeSet<String>>>);
impl ToolEnvironmentExclusions {
    pub(crate) fn include(&self, names: impl IntoIterator<Item = String>) {
        self.0
            .lock()
            .expect("tool environment mutex poisoned")
            .extend(names);
    }
    /// Snapshot at child-launch filtering time. The lock is released before
    /// command construction or spawn; already-started children are unaffected.
    pub fn names(&self) -> Vec<String> {
        self.0
            .lock()
            .expect("tool environment mutex poisoned")
            .iter()
            .cloned()
            .collect()
    }
}

pub(crate) struct ConfigurationOwner {
    pub(crate) supervisor: Arc<ExtensionRuntimeSupervisor>,
    pub(crate) tool_environment: ToolEnvironmentExclusions,
    pub(crate) state: Mutex<ConfigurationState>,
    #[cfg(test)]
    pub(crate) save_gate: Mutex<Option<Arc<tests::SaveGate>>>,
}
pub(crate) struct ConfigurationState {
    pub(crate) preparer: Option<Arc<dyn HostConfigurationPreparer>>,
    pub(crate) snapshot: Arc<PublishedConfiguration>,
    // Runtime per-provider outbound network overrides.
    pub(crate) provider_network_overrides: BTreeMap<String, String>,
    // Accepted preparation, save, publication and actual resource cleanup.
    pub(crate) saving: bool,
    pub(crate) save_fault: Option<Fault>,
    pub(crate) failed_candidate: Option<PreparedHostConfiguration>,
}
pub(crate) struct PublishedConfiguration {
    pub(crate) generation: Option<Arc<GenerationAdmission>>,
    pub(crate) hooks: Arc<crate::HookRegistry>,
    pub(crate) observers: Option<Arc<crate::ObserveDispatcher>>,
    pub(crate) config: HostConfig,
    pub(crate) revision: ConfigRevision,
    pub(crate) tools: Vec<ToolSpec>,
    pub(crate) directories: Arc<crate::workspace::WorkspaceDirectories>,
    // Retired only after the real Host shutdown barrier has settled all work.
    pub(crate) resources: Option<Arc<dyn ResourceResolver>>,
}
impl ConfigurationOwner {
    pub(crate) fn new(
        candidate: PreparedHostConfiguration,
        revision: ConfigRevision,
    ) -> Result<(Arc<Self>, Option<String>), Fault> {
        let supervisor = Arc::new(ExtensionRuntimeSupervisor::default());
        let observers = candidate.hooks.dispatcher()?;
        let generation = supervisor.reserve(
            GenerationId(revision),
            &candidate.instances,
            Some(Arc::downgrade(&candidate.resources)),
        )?;
        supervisor.activate(&generation)?;
        if let Some(processes) = candidate.pending_processes {
            processes.published();
        }
        candidate
            .environment
            .include(candidate.config.credential_environment_names());
        let owner = Arc::new(Self {
            supervisor,
            tool_environment: candidate.environment,
            #[cfg(test)]
            save_gate: Mutex::new(None),
            state: Mutex::new(ConfigurationState {
                preparer: candidate.preparer,
                snapshot: Arc::new(PublishedConfiguration {
                    generation: Some(generation),
                    hooks: candidate.hooks,
                    observers,
                    config: candidate.config,
                    revision,
                    tools: candidate.tools,
                    directories: candidate.directories,
                    resources: Some(candidate.resources),
                }),
                provider_network_overrides: BTreeMap::new(),
                saving: false,
                save_fault: None,
                failed_candidate: None,
            }),
        });
        Ok((owner, candidate.access_key))
    }
    pub(crate) fn acquire_generation(
        &self,
    ) -> Result<(Arc<PublishedConfiguration>, GenerationLease), Fault> {
        let state = self
            .state
            .lock()
            .expect("Host configuration mutex poisoned");
        let generation = state.snapshot.generation.as_ref().ok_or_else(|| {
            Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "Host resources retired",
            )
        })?;
        Ok((state.snapshot.clone(), generation.acquire()?))
    }
    pub(crate) fn leased_resources(
        &self,
    ) -> Result<(Arc<dyn ResourceResolver>, GenerationLease), Fault> {
        let (snapshot, lease) = self.acquire_generation()?;
        Ok((Self::resources(&snapshot)?, lease))
    }
    pub(crate) fn snapshot(&self) -> Arc<PublishedConfiguration> {
        Arc::clone(
            &self
                .state
                .lock()
                .expect("Host configuration mutex poisoned")
                .snapshot,
        )
    }
    pub(crate) fn retire(&self) {
        let old = {
            let mut state = self
                .state
                .lock()
                .expect("Host configuration mutex poisoned");
            let prior = &state.snapshot;
            let retired = Arc::new(PublishedConfiguration {
                generation: None,
                hooks: Arc::default(),
                observers: None,
                config: prior.config.clone(),
                revision: prior.revision,
                tools: prior.tools.clone(),
                directories: Arc::clone(&prior.directories),
                resources: None,
            });
            (
                std::mem::replace(&mut state.snapshot, retired),
                state.preparer.take(),
            )
        };
        drop(old);
    }
    pub(crate) fn status(&self) -> (bool, Option<Fault>) {
        let state = self
            .state
            .lock()
            .expect("Host configuration mutex poisoned");
        (state.saving, state.save_fault.clone())
    }
    pub(crate) fn resources(
        snapshot: &PublishedConfiguration,
    ) -> Result<Arc<dyn ResourceResolver>, Fault> {
        snapshot.resources.clone().ok_or_else(|| {
            Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "Host execution resources were retired",
            )
        })
    }
    async fn resolved(
        &self,
        snapshot: Arc<PublishedConfiguration>,
        config: &SessionConfig,
        binding: Option<PreparedTurnBinding>,
    ) -> Result<BoundResources, Fault> {
        let resources = Self::resources(&snapshot)?;
        let result = match binding {
            Some(binding) => {
                resources
                    .resolve_for_turn(config, binding.into_resolver_binding())
                    .await
            }
            None => resources.resolve(config).await,
        }?;
        if self.snapshot().revision != snapshot.revision {
            return Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "Host resources changed during Turn preparation",
            ));
        }
        Ok(result)
    }
}
impl ResourceResolver for ConfigurationOwner {
    fn extension_packages(&self) -> Vec<ExtensionPackageDescription> {
        self.snapshot()
            .resources
            .as_ref()
            .map_or_else(Vec::new, |resources| resources.extension_packages())
    }
    fn external_agent_capabilities(&self) -> Vec<ExternalAgentCapabilityDescription> {
        self.snapshot()
            .resources
            .as_ref()
            .map_or_else(Vec::new, |resources| {
                resources.external_agent_capabilities()
            })
    }
    fn ensure_driver(&self, source: &AgentSource) -> Result<(), Fault> {
        Self::resources(&self.snapshot())?.ensure_driver(source)
    }
    fn prepare_agent_config(&self, config: AgentConfig) -> Result<AgentConfig, Fault> {
        Self::resources(&self.snapshot())?.prepare_agent_config(config)
    }
    fn prepare_session_config(&self, config: SessionConfig) -> Result<SessionConfig, Fault> {
        Self::resources(&self.snapshot())?.prepare_session_config(config)
    }
    fn classify_config_change(
        &self,
        old: &SessionConfig,
        new: &SessionConfig,
    ) -> crate::extensions::ExternalConfigChangeEffect {
        Self::resources(&self.snapshot()).map_or(
            crate::extensions::ExternalConfigChangeEffect::InvalidateRemote,
            |resources| resources.classify_config_change(old, new),
        )
    }

    fn snapshot_resolver(&self) -> Result<Option<Arc<dyn ResourceResolver>>, Fault> {
        Self::resources(&self.snapshot()).map(Some)
    }
    fn prepare_external_compaction<'a>(
        &'a self,
        request: &'a crate::ExternalAgentCompactionRequest,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Fault>> + Send + 'a>> {
        let snapshot = self.snapshot();
        Box::pin(async move {
            Self::resources(&snapshot)?
                .prepare_external_compaction(request)
                .await
        })
    }
    fn compact_external_session(
        self: Arc<Self>,
        request: crate::ExternalAgentCompactionRequest,
    ) -> crate::ExternalAgentCompactionFuture {
        let snapshot = self.snapshot();
        Box::pin(async move {
            Self::resources(&snapshot)?
                .compact_external_session(request)
                .await
        })
    }
    fn resolve_for_compaction(
        self: Arc<Self>,
        config: SessionConfig,
    ) -> crate::CompactionResourceFuture {
        let snapshot = self.snapshot();
        Box::pin(async move {
            // This accepted utility keeps the selected publication even if a
            // later Host reload changes resources for future work.
            Self::resources(&snapshot)?
                .resolve_for_compaction(config)
                .await
        })
    }
    fn compaction_prompts(&self) -> crate::compaction::CompactionPrompts {
        match Self::resources(&self.snapshot()) {
            Ok(resources) => resources.compaction_prompts(),
            Err(_) => crate::compaction::CompactionPrompts::default(),
        }
    }
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        Self::resources(&self.snapshot())?.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        let snapshot = self.snapshot();
        Box::pin(self.resolved(snapshot, config, None))
    }
    fn resolve_for_turn<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> ResourceFuture<'a> {
        let snapshot = binding.snapshot.clone().unwrap_or_else(|| self.snapshot());
        Box::pin(self.resolved(snapshot, config, Some(binding)))
    }
    fn resolve_for_external_agent<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> crate::ExternalAgentResourceFuture<'a> {
        let snapshot = binding.snapshot.clone().unwrap_or_else(|| self.snapshot());
        Box::pin(async move {
            let resources = Self::resources(&snapshot)?;
            let result = resources
                .resolve_for_external_agent(config, binding.into_resolver_binding())
                .await?;
            if self.snapshot().revision != snapshot.revision {
                return Err(Fault::new(
                    FaultKind::SessionConfigConflict,
                    "Host resources changed during Turn preparation",
                ));
            }
            Ok(result)
        })
    }
    fn close_external_session(&self, session_id: &SessionId) {
        if let Ok(resources) = Self::resources(&self.snapshot()) {
            resources.close_external_session(session_id);
        }
    }
    fn invalidate_session_prefix(&self, session_id: &SessionId) {
        if let Ok(resources) = Self::resources(&self.snapshot()) {
            resources.invalidate_session_prefix(session_id);
        }
    }
    fn refresh_turn_prompt<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> crate::PromptRefreshFuture<'a> {
        let snapshot = binding.snapshot.clone().unwrap_or_else(|| self.snapshot());
        Box::pin(async move {
            let resources = Self::resources(&snapshot)?;
            resources
                .refresh_turn_prompt(config, binding.into_resolver_binding())
                .await
        })
    }
    fn query_quota<'a>(
        &'a self,
        request: crate::UsageQuotaRequest,
        targets: Vec<crate::DriverQuotaTarget>,
    ) -> crate::QuotaQueryFuture<'a> {
        let acquired = self.leased_resources();
        Box::pin(async move {
            let (resources, _lease) = acquired?;
            resources.query_quota(request, targets).await
        })
    }
    fn shutdown(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Fault>> + Send + '_>> {
        let resources = Self::resources(&self.snapshot());
        Box::pin(async move {
            self.supervisor.begin_graceful_shutdown();
            let result = resources?.shutdown().await;
            self.supervisor.shutdown().await.and(result)
        })
    }
}
pub(crate) fn invalid(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::HostConfigInvalid, message)
}

#[cfg(test)]
mod credential_environment_tests;
#[cfg(test)]
mod protocol_tests;
#[cfg(test)]
mod reload_tests;
#[cfg(test)]
mod tests;
