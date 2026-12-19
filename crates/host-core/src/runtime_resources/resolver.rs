//! Resolve one immutable Session selection into Turn or compaction resources.
//! Turn preparation alone receives owner capabilities and executable tools;
//! compaction receives only model resources, declarations and a frozen prompt.
use crate::extensions::ExtensionRegistry;
use crate::local_tools::{BoundLocalTools, is_local_tool_name};
pub(super) use crate::runtime_resources::model::PreparedModel;
use crate::runtime_resources::{
    approval,
    prompt::{BoundPrompt, SessionPrefixCache, TeamTailRegistry},
    workspaces::WorkspaceBindings,
};
use crate::team::{AgentTool, TeamManager};
use crate::workspace::Workspace;
use crate::{
    BoundCompactionResources, BoundResources, CompactionPrompts, CompactionResourceFuture,
    ExternalAgentResourceFuture, HostPrompts, PreparedTurnBinding, PromptRefreshFuture,
    ResourceFuture, ResourceResolver,
};
use minicore_host_protocol::{
    AgentSource, Fault, FaultKind, ModelRef, ReasoningPreference, SessionConfig, SessionId,
    ToolBinding,
};
use minicore_host_provider::OutboundTransport;
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{Model, ReasoningPreference as RuntimeReasoning},
    tools::ToolSet,
};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

pub(crate) struct ProductionResources {
    pub(super) workspaces: Arc<WorkspaceBindings>,
    pub(super) models: Arc<super::model::ModelCatalog>,
    pub(super) replay_origins: BTreeMap<ModelRef, minicore_host_protocol::ReplayOrigin>,
    pub(super) http_model_providers: BTreeMap<ModelRef, String>,
    pub(super) default_networks: BTreeMap<ModelRef, String>,
    pub(super) networks: BTreeMap<String, Result<OutboundTransport, Fault>>,
    pub(super) network_overrides: Mutex<BTreeMap<String, String>>,
    pub(super) model_variants: Mutex<BTreeMap<(ModelRef, String), Arc<dyn Model>>>,
    pub(super) scopes: Arc<TeamManager>,
    pub(super) enabled: std::collections::BTreeSet<String>,
    pub(super) prompts: Arc<HostPrompts>,
    pub(super) model_retries: u8,
    pub(super) extensions: Arc<ExtensionRegistry>,
    pub(super) team_tails: TeamTailRegistry,
    pub(super) session_prefixes: SessionPrefixCache,
}

impl ProductionResources {
    fn validate_selection(&self, config: &SessionConfig) -> Result<(), Fault> {
        config
            .validate()
            .map_err(|error| session_invalid(error.to_string()))?;
        let model = self.models.get(&config.model).ok_or_else(|| {
            let available = self.models.names();
            if available.is_empty() {
                missing(format!("model {} is not configured", config.model))
            } else {
                missing(format!(
                    "model {} is not configured (available: {})",
                    config.model,
                    available.join(", ")
                ))
            }
        })?;
        match (&config.source, model.required_agent_source()) {
            (AgentSource::Native, Some(required)) => {
                return Err(session_invalid(format!(
                    "model {} requires an agent with source {:?} and cannot be used with native agents",
                    config.model,
                    required.as_str()
                )));
            }
            (source, required) if source.is_external() && required != Some(source) => {
                return Err(session_invalid(format!(
                    "{} agent requires a model backed by a {} provider (got {})",
                    source, source, config.model
                )));
            }
            _ => {}
        }
        if !model
            .descriptor()
            .supports_reasoning(reasoning(config.reasoning))
        {
            return Err(session_invalid(format!(
                "model {} does not support the selected reasoning preference",
                config.model
            )));
        }
        for tool in &config.tools {
            if !self.enabled.contains(&tool.name) {
                return Err(missing(format!("tool {} is not configured", tool.name)));
            }
        }
        if !config.tools.is_empty() && !model.descriptor().supports_tools {
            return Err(session_invalid(format!(
                "model {} does not support tools",
                config.model
            )));
        }
        if Self::requires_local(&config.tools) && config.workspace.is_none() {
            return Err(session_invalid(
                "local tools require a configured workspace",
            ));
        }
        if let Some(workspace) = &config.workspace
            && !Path::new(&workspace.path).is_absolute()
        {
            return Err(session_invalid("workspace path must be absolute"));
        }
        Ok(())
    }

    fn requires_local(tools: &[ToolBinding]) -> bool {
        tools.iter().any(|tool| is_local_tool_name(&tool.name))
    }

    pub(super) fn bind_tools(
        &self,
        selections: &[ToolBinding],
        binding: PreparedTurnBinding,
        workspace: Option<&Arc<Workspace>>,
    ) -> Result<ToolSet, Fault> {
        if selections.is_empty() {
            return Ok(ToolSet::default());
        }
        let local = if Self::requires_local(selections) {
            let ws = workspace
                .expect("validated local workspace")
                .as_ref()
                .clone();
            Some(BoundLocalTools::bind_turn(binding.clone(), ws)?)
        } else {
            None
        };
        let mut builder = ToolSet::builder();
        for selection in selections {
            if self.dormant_tool(&selection.name) {
                continue;
            }
            if selection.name == "agent" {
                builder.register(AgentTool::new(
                    binding.capability(),
                    Arc::clone(&self.scopes),
                ));
            } else if let Some(tool) = local.as_ref().and_then(|l| l.tool(&selection.name)) {
                builder.register(tool);
            } else if let Some((id, spec, provider)) = self.extensions.tools.get(&selection.name) {
                let source = binding.source();
                let tool = provider.bind(
                    id,
                    spec,
                    crate::extensions::ToolBindContext {
                        workspace: workspace.map(|ws| ws.root().to_path_buf()),
                        cancel: self.extensions.token(),
                        diagnostics: minicore_host_runtime::diagnostics::Context {
                            host_id: Some(source.host_id.clone()),
                            host_incarnation: Some(source.host_incarnation.clone()),
                            agent_id: Some(source.session.agent_id.clone()),
                            session_id: Some(source.session.session_id.clone()),
                            turn_id: Some(source.turn.turn_id.clone()),
                            ..Default::default()
                        },
                    },
                )?;
                builder
                    .register_arc_checked(tool, spec)
                    .map_err(|e| session_invalid(e.to_string()))?;
            } else {
                return Err(missing(format!(
                    "tool {} is not registered",
                    selection.name
                )));
            }
        }
        builder
            .build()
            .map_err(|error| session_invalid(format!("invalid selected tool set: {error}")))
    }

    fn active_override_for(&self, model: &ModelRef) -> Option<String> {
        let provider = self.http_model_providers.get(model)?;
        self.network_overrides
            .lock()
            .expect("network overrides mutex poisoned")
            .get(provider)
            .cloned()
    }

    fn resolve_model(&self, config: &SessionConfig) -> Result<Arc<dyn Model>, Fault> {
        let base = self
            .models
            .get(&config.model)
            .ok_or_else(|| missing(format!("model {} is not configured", config.model)))?;
        let Some(network) = self.active_override_for(&config.model) else {
            return base.as_model();
        };
        if self
            .default_networks
            .get(&config.model)
            .is_some_and(|default| default == &network)
        {
            return base.as_model();
        }
        let transport = match self.networks.get(&network) {
            Some(Ok(transport)) => transport.clone(),
            Some(Err(fault)) => return Err(fault.clone()),
            None => {
                return Err(missing(format!(
                    "network profile {network:?} is not configured"
                )));
            }
        };
        let key = (config.model.clone(), network);
        if let Some(cached) = self
            .model_variants
            .lock()
            .expect("model variants mutex poisoned")
            .get(&key)
            .cloned()
        {
            return Ok(cached);
        }
        let built = base.with_outbound(transport)?;
        let mut cache = self
            .model_variants
            .lock()
            .expect("model variants mutex poisoned");
        Ok(Arc::clone(cache.entry(key).or_insert(built)))
    }

    async fn prepare_turn(
        &self,
        config: &SessionConfig,
        binding: Option<PreparedTurnBinding>,
    ) -> Result<BoundResources, Fault> {
        self.validate(config)?;
        let workspace = match &config.workspace {
            Some(selection) => Some(self.workspaces.bind(selection).await?),
            None => None,
        };
        let workspace_root = workspace
            .as_ref()
            .map(|workspace| workspace.root().to_path_buf());
        let (prompt, pending_pin) =
            self.build_native_prompt(config, binding.as_ref(), workspace.clone(), true);

        let selected = if config.tools.is_empty() {
            ToolSet::default()
        } else {
            let binding = binding.ok_or_else(|| {
                session_invalid("selected tools require an owner-prepared Turn binding")
            })?;
            self.bind_tools(&config.tools, binding, workspace.as_ref())?
        };
        let model = self.resolve_model(config)?;
        let execution = ExecutionConfig::new(
            model,
            reasoning(config.reasoning),
            selected,
            Some(Arc::new(approval::Policy::new(
                config.execution.approval,
                true,
                true,
                workspace_root,
            ))),
            Arc::new(prompt),
        )
        .map_err(|error| session_invalid(error.to_string()))?
        .with_web_search(config.web_search.map(|mode| {
            use minicore_host_protocol::WebSearchMode;
            use minicore_host_runtime::model::WebSearchMode as RuntimeSearch;
            match mode {
                WebSearchMode::Off => RuntimeSearch::Off,
                WebSearchMode::Live => RuntimeSearch::Live,
                WebSearchMode::Cached => RuntimeSearch::Cached,
            }
        }));
        let settings = &config.execution;
        let options = ExecutionOptions {
            model_timeout: Duration::from_millis(settings.model_timeout_ms),
            tool_timeout: Duration::from_millis(settings.tool_timeout_ms),
            model_retry_attempts: self.model_retries + 1,
            model_retry_base_delay: Duration::from_millis(settings.model_retry_base_delay_ms),
            ..ExecutionOptions::default()
        };
        options
            .validate()
            .map_err(|error| session_invalid(error.to_string()))?;
        if let Some((session_id, key, prefix)) = pending_pin {
            self.session_prefixes
                .set_native_prefix(session_id, key, prefix);
        }
        Ok(BoundResources {
            execution,
            options,
            replay_origin: self.replay_origins.get(&config.model).cloned(),
        })
    }
}

impl ResourceResolver for ProductionResources {
    fn dormant_tool(&self, name: &str) -> bool {
        self.enabled.contains(name) && self.extensions.dormant_tool(name)
    }
    fn prepare_directory_agent_config(
        &self,
        config: minicore_host_protocol::AgentConfig,
    ) -> Result<minicore_host_protocol::AgentConfig, Fault> {
        if !self.extensions.dormant_source(&config.source) {
            return self.prepare_agent_config(config);
        }
        let effective = SessionConfig::from_agent(&config, &Default::default())
            .map_err(|e| Fault::new(FaultKind::AgentConfigInvalid, e.to_string()))?;
        self.validate_selection(&effective)?;
        Ok(config)
    }
    fn extension_packages(&self) -> Vec<minicore_host_protocol::ExtensionPackageDescription> {
        self.extensions.package_descriptions()
    }
    fn extension_command(
        &self,
        id: &minicore_host_protocol::ExtensionId,
        name: &str,
    ) -> Option<&crate::extensions::CommandBinding> {
        self.extensions.command(id, name)
    }
    fn prepare_external_compaction(
        &self,
        request: crate::ExternalAgentCompactionRequest,
    ) -> crate::ExternalCompactionPreparation<'_> {
        Box::pin(self.prepare_external_agent_compaction(request))
    }
    fn compact_external_session(
        self: Arc<Self>,
        prepared: crate::PreparedExternalCompaction,
    ) -> crate::ExternalAgentCompactionFuture {
        Box::pin(async move { self.dispatch_external_compaction(prepared).await })
    }
    fn resolve_for_external_agent<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> ExternalAgentResourceFuture<'a> {
        Box::pin(async move { self.prepare_external_agent_turn(config, binding).await })
    }
    fn close_external_session(&self, session_id: &SessionId) {
        self.extensions.close_all_for_session(session_id);
        self.invalidate_session_prefix(session_id);
        self.clear_team_tail(session_id);
    }
    fn team_manager(&self) -> Option<Arc<TeamManager>> {
        Some(self.scopes.clone())
    }
    fn clear_team_tail(&self, session_id: &SessionId) {
        self.team_tails.remove(session_id);
    }
    fn builtin_drivers(&self) -> Vec<Arc<dyn crate::extensions::ExternalAgentDriver>> {
        self.extensions.builtin_drivers()
    }
    fn close_external_session_generation(&self, session_id: &SessionId, remote_generation: u64) {
        self.extensions.close_session(session_id, remote_generation);
    }
    fn invalidate_session_prefix(&self, session_id: &SessionId) {
        self.session_prefixes.invalidate(session_id);
    }

    fn refresh_turn_prompt<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> PromptRefreshFuture<'a> {
        Box::pin(async move {
            if config.source.is_external() {
                return Ok(None);
            }
            let workspace = match &config.workspace {
                Some(selection) => Some(self.workspaces.bind(selection).await?),
                None => None,
            };
            let (prompt, pending_pin) =
                self.build_native_prompt(config, Some(&binding), workspace, false);
            if let Some((session_id, key, prefix)) = pending_pin {
                self.session_prefixes
                    .set_native_prefix(session_id, key, prefix);
            }
            Ok(Some(
                Arc::new(prompt) as Arc<dyn minicore_host_runtime::prompt::PromptProvider>
            ))
        })
    }

    fn begin_force_shutdown(&self) {
        self.extensions.begin_force_shutdown();
    }

    fn shutdown(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Fault>> + Send + '_>> {
        Box::pin(self.extensions.shutdown())
    }

    fn resolve_for_compaction(self: Arc<Self>, config: SessionConfig) -> CompactionResourceFuture {
        Box::pin(async move {
            self.validate(&config)?;
            let workspace = match &config.workspace {
                Some(selection) => {
                    Some(Workspace::bind(Some(selection)).await.map_err(|error| {
                        session_invalid(format!("workspace binding failed: {error}"))
                    })?)
                }
                None => None,
            };
            let mut tools = config
                .tools
                .iter()
                .filter(|selection| !self.dormant_tool(&selection.name))
                .map(|selection| {
                    Self::tool_spec(&self.extensions, &selection.name).ok_or_else(|| {
                        missing(format!("tool {} is not registered", selection.name))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            // Match ordinary ToolSet ordering without binding executable tools.
            tools.sort_by(|left, right| left.name().cmp(right.name()));
            let model = self.resolve_model(&config)?;
            Ok(BoundCompactionResources {
                replay_origin: self.replay_origins.get(&config.model).cloned(),
                model,
                reasoning: reasoning(config.reasoning),
                tools,
                prompt: Arc::new(BoundPrompt::new(
                    &self.prompts.host,
                    &config.role.instructions,
                    &config.instructions,
                    workspace.map(Arc::new),
                )),
            })
        })
    }

    fn external_resume_binding(
        &self,
        source: &AgentSource,
    ) -> Option<(crate::ExternalAgentCapabilities, Option<u64>)> {
        self.external_resume_binding_impl(source)
    }

    fn external_resume_domain(
        &self,
        source: &AgentSource,
    ) -> crate::extensions::ExternalResumeDomain {
        use crate::extensions::ExternalResumeDomain;
        let AgentSource::External(id) = source else {
            return ExternalResumeDomain::Unscoped;
        };
        self.extensions.driver(id).map_or(
            ExternalResumeDomain::Required(None),
            ExternalResumeDomain::bind,
        )
    }

    fn ensure_driver(&self, source: &AgentSource) -> Result<(), Fault> {
        if source.is_external() {
            self.extensions.require(source)?;
        }
        Ok(())
    }
    fn prepare_agent_config(
        &self,
        mut config: minicore_host_protocol::AgentConfig,
    ) -> Result<minicore_host_protocol::AgentConfig, Fault> {
        let mut effective = SessionConfig::from_agent(
            &config,
            &minicore_host_protocol::SessionOverrides::default(),
        )
        .map_err(|e| Fault::new(FaultKind::AgentConfigInvalid, e.to_string()))?;
        if config.source.is_external() {
            let driver = self
                .extensions
                .require(&config.source)
                .map_err(|e| Fault::new(FaultKind::AgentConfigInvalid, e.message()))?;
            let normalized = driver
                .normalize_config(config.external_agent.as_deref())?
                .map(Box::new);
            config.external_agent = normalized.clone();
            effective.external_agent = normalized;
        }
        self.validate(&effective)?;
        Ok(config)
    }
    fn prepare_session_config(&self, mut config: SessionConfig) -> Result<SessionConfig, Fault> {
        if config.source.is_external() {
            let driver = self.extensions.require(&config.source)?;
            config.external_agent = driver
                .normalize_config(config.external_agent.as_deref())
                .map_err(|error| match error.kind() {
                    Some(FaultKind::AgentConfigInvalid) => session_invalid(error.message()),
                    _ => error,
                })?
                .map(Box::new);
        }
        self.validate(&config)?;
        Ok(config)
    }
    fn classify_config_change(
        &self,
        old: &SessionConfig,
        new: &SessionConfig,
    ) -> crate::extensions::ExternalConfigChangeEffect {
        use crate::extensions::ExternalConfigChangeEffect::*;
        if old.source != new.source {
            return InvalidateRemote;
        }
        if old.external_agent == new.external_agent {
            return PreserveRemote;
        }
        self.extensions
            .require(&old.source)
            .map_or(InvalidateRemote, |driver| {
                driver.classify_config_change(
                    old.external_agent.as_deref(),
                    new.external_agent.as_deref(),
                )
            })
    }
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.ensure_driver(&config.source)?;
        self.validate_selection(config)
    }
    fn check_network(&self, name: &str) -> Result<(), Fault> {
        match self.networks.get(name) {
            Some(Ok(_)) => Ok(()),
            Some(Err(fault)) => Err(fault.clone()),
            None => Err(Fault::new(
                FaultKind::HostConfigInvalid,
                format!("network profile {name:?} is not configured"),
            )),
        }
    }

    fn apply_network_overrides(&self, providers: BTreeMap<String, String>) {
        let mut overrides = self
            .network_overrides
            .lock()
            .expect("network overrides mutex poisoned");
        *overrides = providers;
    }

    fn compaction_prompts(&self) -> CompactionPrompts {
        CompactionPrompts::new(
            self.prompts.effective_compaction(),
            self.prompts.effective_compaction_continuation(),
        )
    }

    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(self.prepare_turn(config, None))
    }

    fn resolve_for_turn<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> ResourceFuture<'a> {
        Box::pin(self.prepare_turn(config, Some(binding)))
    }
}

pub(crate) fn reasoning(value: ReasoningPreference) -> RuntimeReasoning {
    match value {
        ReasoningPreference::Auto => RuntimeReasoning::Auto,
        ReasoningPreference::Disabled => RuntimeReasoning::Disabled,
        ReasoningPreference::Low => RuntimeReasoning::Low,
        ReasoningPreference::Medium => RuntimeReasoning::Medium,
        ReasoningPreference::High => RuntimeReasoning::High,
        ReasoningPreference::XHigh => RuntimeReasoning::XHigh,
        ReasoningPreference::Max => RuntimeReasoning::Max,
        ReasoningPreference::Ultra => RuntimeReasoning::Ultra,
    }
}

pub(super) fn session_invalid(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::SessionConfigInvalid, message)
}

fn missing(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::SessionResourceMissing, message)
}

#[cfg(test)]
#[path = "resolver_tests.rs"]
mod tests;
