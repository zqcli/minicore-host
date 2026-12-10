//! Readable Host configuration and immutable prepared execution snapshots.
//!
//! Credentials are read only by the explicit application preparation step.
//! Saved values name their source; neither queries nor Debug expose key bytes.
use crate::{BoundResources, PreparedTurnBinding, ResourceFuture, ResourceResolver};
use minicore_host_protocol::*;
pub use minicore_host_protocol::{HostReloadResult, RestartField};
use minicore_host_runtime::tools::ToolSpec;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{Arc, Mutex},
};

pub use minicore_host_config::{
    DEFAULT_MAX_ACTIVE_TEAM_MEMBERS, DIRECT_NETWORK, DollarValue, HeaderStringSource,
    HeaderValueSource, HeadersConfig, HostConfig, HostConfigSnapshot, HostPrompts, LogLevel,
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

/// Fully prepared candidate. Construction never publishes it. The assembler is
/// responsible for resolving every configured model and tool before returning.
/// This object cannot be decoded from business JSON or expose private handles.
pub struct PreparedHostConfiguration {
    pub(crate) config: HostConfig,
    pub(crate) resources: Arc<dyn ResourceResolver>,
    pub(crate) tools: Vec<ToolSpec>,
    pub(crate) access_key: Option<String>,
    pub(crate) preparer: Option<Arc<dyn HostConfigurationPreparer>>,
    pub(crate) directories: Arc<minicore_host_workspace::WorkspaceDirectories>,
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
            || names != config.tools.iter().map(|tool| tool.name.as_str()).collect()
        {
            return Err(invalid(
                "prepared tool declarations differ from configured selections",
            ));
        }
        Ok(Self {
            directories: Arc::new(
                minicore_host_workspace::WorkspaceDirectories::prepare(&config.workspace_roots)
                    .map_err(|error| invalid(format!("workspace roots: {error}")))?,
            ),
            config,
            resources,
            tools,
            access_key,
            preparer: None,
        })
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
#[derive(Clone)]
pub struct ToolEnvironmentExclusions(Arc<Mutex<BTreeSet<String>>>);
impl ToolEnvironmentExclusions {
    fn new(config: &HostConfig) -> Self {
        let exclusions = Self(Arc::default());
        exclusions.include(config);
        exclusions
    }
    pub(crate) fn include(&self, config: &HostConfig) {
        let mut names = self.0.lock().expect("tool environment mutex poisoned");
        names.extend(config.credential_environment_names());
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
    // One record per actual invocation; operation IDs are correlation only.
    pub(crate) reloads: BTreeMap<OperationId, Vec<HostReloadReceipt>>,
}
pub(crate) struct PublishedConfiguration {
    pub(crate) config: HostConfig,
    pub(crate) revision: ConfigRevision,
    pub(crate) tools: Vec<ToolSpec>,
    pub(crate) directories: Arc<minicore_host_workspace::WorkspaceDirectories>,
    // Retired only after the real Host shutdown barrier has settled all work.
    pub(crate) resources: Option<Arc<dyn ResourceResolver>>,
}
impl ConfigurationOwner {
    pub(crate) fn new(
        candidate: PreparedHostConfiguration,
        revision: ConfigRevision,
    ) -> (Arc<Self>, Option<String>) {
        let owner = Arc::new(Self {
            tool_environment: ToolEnvironmentExclusions::new(&candidate.config),
            #[cfg(test)]
            save_gate: Mutex::new(None),
            state: Mutex::new(ConfigurationState {
                preparer: candidate.preparer,
                snapshot: Arc::new(PublishedConfiguration {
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
                reloads: BTreeMap::new(),
            }),
        });
        (owner, candidate.access_key)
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
    pub(crate) fn receipts_owned(&self, operation: &OperationId) -> Vec<Receipt> {
        self.state
            .lock()
            .expect("Host configuration mutex poisoned")
            .reloads
            .get(operation)
            .into_iter()
            .flatten()
            .cloned()
            .map(Receipt::HostReload)
            .collect()
    }
    pub(crate) fn status(&self) -> (bool, Option<Fault>) {
        let state = self
            .state
            .lock()
            .expect("Host configuration mutex poisoned");
        (state.saving, state.save_fault.clone())
    }
    fn resources(snapshot: &PublishedConfiguration) -> Result<Arc<dyn ResourceResolver>, Fault> {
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
            Some(binding) => resources.resolve_for_turn(config, binding).await,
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

    fn bind_tool_output(
        &self,
        execution: &minicore_host_runtime::ExecutionConfig,
        output: crate::ToolOutputBinding,
    ) -> minicore_host_runtime::ExecutionConfig {
        // Per ResourceResolver's contract this hook attaches observation only;
        // it may not select or replace already prepared execution resources.
        match Self::resources(&self.snapshot()) {
            Ok(resources) => resources.bind_tool_output(execution, output),
            Err(_) => execution.clone(),
        }
    }
    fn compaction_prompts(&self) -> minicore_host_compaction::CompactionPrompts {
        match Self::resources(&self.snapshot()) {
            Ok(resources) => resources.compaction_prompts(),
            Err(_) => minicore_host_compaction::CompactionPrompts::default(),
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
        let snapshot = self.snapshot();
        Box::pin(self.resolved(snapshot, config, Some(binding)))
    }
    fn resolve_for_harness<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> crate::HarnessResourceFuture<'a> {
        let snapshot = self.snapshot();
        Box::pin(async move {
            let resources = Self::resources(&snapshot)?;
            let result = resources.resolve_for_harness(config, binding).await?;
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
        let snapshot = self.snapshot();
        Box::pin(async move {
            let resources = Self::resources(&snapshot)?;
            resources.refresh_turn_prompt(config, binding).await
        })
    }
    fn query_quota<'a>(
        &'a self,
        request: crate::UsageQuotaRequest,
        targets: Vec<crate::QuotaAgentTarget>,
    ) -> crate::QuotaQueryFuture<'a> {
        let snapshot = self.snapshot();
        Box::pin(async move {
            let resources = Self::resources(&snapshot)?;
            resources.query_quota(request, targets).await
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
