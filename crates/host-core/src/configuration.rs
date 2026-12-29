//! Readable Host configuration and immutable prepared execution snapshots.
//!
//! Credentials are read only by the explicit application preparation step.
//! Saved values name their source; neither queries nor Debug expose key bytes.
#[cfg(test)]
use crate::ResourceFuture;
use crate::extensions::{
    AutomationRpcDispatcher, ExtensionInstance, ExtensionRegistry, ExtensionRuntimeSupervisor,
    GenerationAdmission, GenerationId, GenerationLease,
};
use crate::{BoundExternalAgentResources, BoundResources, PreparedTurnBinding, ResourceResolver};
use minicore_host_protocol::*;
pub use minicore_host_protocol::{HostReloadResult, RestartField};
use minicore_host_runtime::tools::ToolSpec;
mod close_routes;
pub(crate) use close_routes::ExternalCloseRoutes;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{Arc, Mutex},
};

pub use crate::config::{
    DEFAULT_MAX_ACTIVE_DELEGATIONS, DEFAULT_MAX_DELEGATION_DEPTH, DIRECT_NETWORK, DollarValue,
    HeaderStringSource, HeaderValueSource, HeadersConfig, HostConfig, HostPrompts, LogLevel,
    LogOutput, LogSettings, ModelDescription, ModelSettings, NetworkDescription, NetworkProfile,
    ProviderApi, ProviderDescription, ProviderHeaderEntry, ProviderSettings, RemoteSettings,
    ResponsesStream, default_coding_role_prompt, default_compaction_continuation_prompt,
    default_compaction_prompt, default_subagent_prompt, is_valid_env_identifier,
    parse_dollar_value, provider_endpoint,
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

impl HostConfig {
    pub(crate) fn automation_grants(
        &self,
    ) -> impl Iterator<Item = (&ExtensionId, &crate::config::AutomationGrant)> {
        self.extensions
            .iter()
            .filter(|(_, entry)| entry.enabled)
            .filter_map(|(id, entry)| {
                Some((id, entry.backend.as_ref()?.grants.automation.as_ref()?))
            })
    }
}

/// Fully prepared candidate. Construction never publishes it. The assembler is
/// responsible for resolving every configured model and tool before returning.
/// This object cannot be decoded from business JSON or expose private handles.
pub struct PreparedHostConfiguration {
    pub(crate) automation_dispatcher: Option<Arc<dyn AutomationRpcDispatcher>>,
    pub(crate) extensions: Option<Arc<ExtensionRegistry>>,
    pub(crate) pending_processes: Option<crate::extensions::PendingProcesses>,
    pub(crate) environment: ToolEnvironmentExclusions,
    pub(crate) credential_names: BTreeSet<String>,
    pub(crate) instances: Vec<Arc<dyn ExtensionInstance>>,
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
        tools: Vec<ToolSpec>,
        access_key: Option<String>,
    ) -> Result<Self, Fault> {
        let plan = config.validate_candidate()?;
        Self::from_validated(config, plan, resources, tools, access_key, None)
    }

    pub(crate) fn from_validated(
        config: HostConfig,
        plan: crate::config::ExtensionPlan,
        resources: Arc<dyn ResourceResolver>,
        mut tools: Vec<ToolSpec>,
        access_key: Option<String>,
        extensions: Option<Arc<ExtensionRegistry>>,
    ) -> Result<Self, Fault> {
        if access_key.as_ref().is_some_and(|key| key.trim().is_empty())
            || config.remote.access_key_env.is_some() != access_key.is_some()
        {
            return Err(invalid(
                "prepared remote credential does not match its configured source",
            ));
        }
        tools.sort_by(|a, b| a.name().cmp(b.name()));
        let names: BTreeSet<_> = tools.iter().map(|tool| tool.name().as_str()).collect();
        let expected = crate::runtime_resources::effective_tool_names(
            &config.tools,
            extensions.is_some() && config.models.iter().any(|model| model.supports_tools),
            resources.as_ref(),
        );
        if names.len() != tools.len() || names != expected {
            return Err(invalid(
                "prepared tool declarations differ from configured selections",
            ));
        }
        Ok(Self {
            automation_dispatcher: None,
            extensions,
            pending_processes: None,
            environment: ToolEnvironmentExclusions::default(),
            credential_names: plan.credentials,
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
    pub fn with_automation_dispatcher(
        mut self,
        dispatcher: Arc<dyn AutomationRpcDispatcher>,
    ) -> Self {
        self.automation_dispatcher = Some(dispatcher);
        self
    }
    pub(crate) async fn abort_processes(&self) -> Result<(), Fault> {
        if let Some(processes) = &self.pending_processes {
            processes.abort().await?;
        }
        Ok(())
    }
    /// Register a physical instance owned by this publication's supervisor.
    pub(crate) fn with_extension_instance(mut self, instance: Arc<dyn ExtensionInstance>) -> Self {
        self.instances.push(instance);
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
    pub(crate) close_routes: Arc<ExternalCloseRoutes>,
    pub(crate) supervisor: Arc<ExtensionRuntimeSupervisor>,
    pub(crate) tool_environment: ToolEnvironmentExclusions,
    pub(crate) state: Mutex<ConfigurationState>,
    #[cfg(test)]
    pub(crate) save_gate: Mutex<Option<Arc<tests::SaveGate>>>,
    #[cfg(test)]
    pub(crate) publish_gate: Mutex<Option<Arc<tests::SaveGate>>>,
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
    pub(crate) automation_dispatcher: Option<Arc<dyn AutomationRpcDispatcher>>,
    pub(crate) extensions: Option<Arc<ExtensionRegistry>>,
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
impl PublishedConfiguration {
    pub(crate) fn selected_tool_names<'a>(
        &self,
        model: &minicore_host_protocol::ModelRef,
        tools: &'a [minicore_host_protocol::ToolBinding],
    ) -> Result<BTreeSet<&'a str>, Fault> {
        let resources = ConfigurationOwner::resources(self)?;
        let intrinsic_find_history = self.extensions.is_some()
            && self
                .config
                .models
                .iter()
                .any(|m| &m.model == model && m.supports_tools);
        Ok(crate::runtime_resources::effective_tool_names(
            tools,
            intrinsic_find_history,
            resources.as_ref(),
        ))
    }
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
        candidate.environment.include(candidate.credential_names);
        let builtin_drivers = candidate.resources.builtin_drivers();
        let close_routes = Arc::new(ExternalCloseRoutes::default());
        close_routes.record_resolver(&candidate.resources, builtin_drivers);
        let owner = Arc::new(Self {
            supervisor,
            close_routes,
            tool_environment: candidate.environment,
            #[cfg(test)]
            save_gate: Mutex::new(None),
            #[cfg(test)]
            publish_gate: Mutex::new(None),
            state: Mutex::new(ConfigurationState {
                preparer: candidate.preparer,
                snapshot: Arc::new(PublishedConfiguration {
                    automation_dispatcher: candidate.automation_dispatcher,
                    extensions: candidate.extensions,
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
    fn leased_resources(&self) -> Result<(Arc<dyn ResourceResolver>, GenerationLease), Fault> {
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
                automation_dispatcher: None,
                extensions: None,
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
    pub(crate) fn current(&self) -> Result<Arc<dyn ResourceResolver>, Fault> {
        Self::resources(&self.snapshot())
    }
    fn check_revision(&self, revision: ConfigRevision) -> Result<(), Fault> {
        if self.snapshot().revision != revision {
            return Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "Host resources changed during Turn preparation",
            ));
        }
        Ok(())
    }
    pub(crate) async fn shutdown(&self) -> Result<(), Fault> {
        let resources = self.current();
        self.supervisor.begin_graceful_shutdown();
        let current_builtins = resources
            .as_ref()
            .map(|r| r.builtin_drivers())
            .unwrap_or_default();
        let result = match resources {
            Ok(resources) => resources.shutdown().await,
            Err(fault) => Err(fault),
        };
        let result = self.supervisor.shutdown().await.and(result);
        let extra = self.close_routes.shutdown_remaining(current_builtins).await;
        result.and(extra)
    }
}

/// Owners follow publications; a resolver itself always represents one immutable view.
#[derive(Clone)]
pub(crate) enum OwnerResources {
    Published(Arc<ConfigurationOwner>),
    Direct(Arc<dyn ResourceResolver>),
}
impl From<Arc<ConfigurationOwner>> for OwnerResources {
    fn from(owner: Arc<ConfigurationOwner>) -> Self {
        Self::Published(owner)
    }
}
impl From<Arc<dyn ResourceResolver>> for OwnerResources {
    fn from(resources: Arc<dyn ResourceResolver>) -> Self {
        Self::Direct(resources)
    }
}
#[cfg(test)]
impl<R: ResourceResolver> From<Arc<R>> for OwnerResources {
    fn from(resources: Arc<R>) -> Self {
        Self::Direct(resources)
    }
}
impl OwnerResources {
    pub(crate) fn close_routes(&self) -> Option<Arc<ExternalCloseRoutes>> {
        match self {
            Self::Published(owner) => Some(Arc::clone(&owner.close_routes)),
            Self::Direct(_) => None,
        }
    }

    /// Direct resolvers have no Host publication history and start with an empty set.
    pub(crate) fn tool_environment_exclusions(&self) -> ToolEnvironmentExclusions {
        match self {
            Self::Published(owner) => owner.tool_environment.clone(),
            Self::Direct(_) => ToolEnvironmentExclusions::default(),
        }
    }

    pub(crate) fn current(&self) -> Result<Arc<dyn ResourceResolver>, Fault> {
        match self {
            Self::Published(owner) => owner.current(),
            Self::Direct(resources) => Ok(Arc::clone(resources)),
        }
    }
    pub(crate) fn acquire_leased(
        &self,
    ) -> Result<(Arc<dyn ResourceResolver>, Option<GenerationLease>), Fault> {
        match self {
            Self::Published(owner) => owner.leased_resources().map(|(r, lease)| (r, Some(lease))),
            Self::Direct(resources) => Ok((Arc::clone(resources), None)),
        }
    }
    pub(crate) async fn resolve_for_turn(
        &self,
        config: &SessionConfig,
        binding: PreparedTurnBinding,
    ) -> Result<(BoundResources, crate::compaction::CompactionPrompts), Fault> {
        let owner = match self {
            Self::Direct(resources) => {
                let prompts = resources.compaction_prompts();
                return Ok((resources.resolve_for_turn(config, binding).await?, prompts));
            }
            Self::Published(owner) => owner,
        };
        let snapshot = binding.snapshot.clone().unwrap_or_else(|| owner.snapshot());
        let resources = ConfigurationOwner::resources(&snapshot)?;
        let prompts = resources.compaction_prompts();
        let result = resources
            .resolve_for_turn(config, binding.into_resolver_binding())
            .await?;
        owner.check_revision(snapshot.revision)?;
        Ok((result, prompts))
    }
    pub(crate) async fn resolve_for_external_agent(
        &self,
        config: &SessionConfig,
        binding: PreparedTurnBinding,
    ) -> Result<Option<BoundExternalAgentResources>, Fault> {
        let owner = match self {
            Self::Direct(r) => return r.resolve_for_external_agent(config, binding).await,
            Self::Published(owner) => owner,
        };
        let snapshot = binding.snapshot.clone().unwrap_or_else(|| owner.snapshot());
        let mut resolver_binding = binding.into_resolver_binding();
        resolver_binding.close_routes = Some(Arc::clone(&owner.close_routes));
        let result = ConfigurationOwner::resources(&snapshot)?
            .resolve_for_external_agent(config, resolver_binding)
            .await?;
        owner.check_revision(snapshot.revision)?;
        Ok(result)
    }
    pub(crate) async fn refresh_turn_prompt(
        &self,
        config: &SessionConfig,
        binding: PreparedTurnBinding,
    ) -> Result<Option<Arc<dyn minicore_host_runtime::prompt::PromptProvider>>, Fault> {
        let owner = match self {
            Self::Direct(r) => return r.refresh_turn_prompt(config, binding).await,
            Self::Published(owner) => owner,
        };
        // An active Turn keeps its publication across reloads, even after compaction.
        let snapshot = binding.snapshot.clone().unwrap_or_else(|| owner.snapshot());
        ConfigurationOwner::resources(&snapshot)?
            .refresh_turn_prompt(config, binding.into_resolver_binding())
            .await
    }
    pub(crate) fn close_external_session_generation(
        &self,
        session_id: &SessionId,
        remote_generation: u64,
    ) {
        match self {
            Self::Direct(resources) => {
                resources.close_external_session_generation(session_id, remote_generation)
            }
            Self::Published(owner) => owner
                .close_routes
                .close_session_generation(session_id, remote_generation),
        }
    }
    pub(crate) fn close_external_session(&self, session_id: &SessionId) {
        match self {
            Self::Direct(resources) => resources.close_external_session(session_id),
            Self::Published(owner) => owner.close_routes.close_all_session_generations(session_id),
        }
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
