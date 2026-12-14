//! Resolve one immutable Session selection into Turn or compaction resources.
//! Turn preparation alone receives owner capabilities and executable tools;
//! compaction receives only model resources, declarations and a frozen prompt.
use crate::acp::{AgyQuotaReader, AgySessionManager};
use crate::local_tools::{BoundLocalTools, is_local_tool_name, local_tool_spec};
pub(super) use crate::runtime_resources::harness::PreparedModel;
use crate::runtime_resources::{
    approval,
    prompt::{BoundPrompt, SessionPrefixCache, TeamTailRegistry},
    workspaces::WorkspaceBindings,
};
use crate::tools::{AgentTool, ScopeManager, agent_tool_spec};
use crate::workspace::Workspace;
use crate::{
    BoundCompactionResources, BoundResources, CompactionPrompts, CompactionResourceFuture,
    HarnessResourceFuture, HostPrompts, PreparedTurnBinding, PromptRefreshFuture, QuotaAgentTarget,
    QuotaQueryFuture, ResourceFuture, ResourceResolver, UsageQuotaRequest,
};
use minicore_host_protocol::{
    AgentSource, Fault, FaultKind, ModelRef, ReasoningPreference, SessionConfig, SessionId,
    ToolBinding,
};
use minicore_host_provider::OutboundTransport;
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{Model, ReasoningPreference as RuntimeReasoning},
    tools::{ToolSet, ToolSpec},
};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

pub(crate) struct ProductionResources {
    pub(super) workspaces: Arc<WorkspaceBindings>,
    pub(super) models: BTreeMap<ModelRef, PreparedModel>,
    pub(super) model_providers: BTreeMap<ModelRef, String>,
    pub(super) default_networks: BTreeMap<ModelRef, String>,
    pub(super) networks: BTreeMap<String, Result<OutboundTransport, Fault>>,
    pub(super) network_overrides: Mutex<BTreeMap<String, String>>,
    pub(super) model_variants: Mutex<BTreeMap<(ModelRef, String), Arc<dyn Model>>>,
    pub(super) scopes: Arc<ScopeManager>,
    pub(super) enabled: std::collections::BTreeSet<String>,
    pub(super) prompts: HostPrompts,
    pub(super) model_retries: u8,
    pub(super) agy_sessions: AgySessionManager,
    pub(super) agy_quota: AgyQuotaReader,
    pub(super) team_tails: TeamTailRegistry,
    pub(super) session_prefixes: SessionPrefixCache,
}

impl ProductionResources {
    pub(super) fn builtin_spec(name: &str) -> Option<ToolSpec> {
        if name == "agent" {
            Some(agent_tool_spec())
        } else {
            local_tool_spec(name)
        }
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
            if selection.name == "agent" {
                builder.register(AgentTool::new(
                    binding.capability(),
                    Arc::clone(&self.scopes),
                ));
            } else if let Some(tool) = local.as_ref().and_then(|l| l.tool(&selection.name)) {
                builder.register(tool);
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
        let provider = self.model_providers.get(model)?;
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
        Ok(BoundResources { execution, options })
    }
}

impl ResourceResolver for ProductionResources {
    fn compact_external_session(
        self: Arc<Self>,
        request: crate::HarnessCompactionRequest,
    ) -> crate::HarnessCompactionFuture {
        Box::pin(async move { self.prepare_harness_compaction(request).await })
    }
    fn resolve_for_harness<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> HarnessResourceFuture<'a> {
        Box::pin(async move { self.prepare_harness_turn(config, binding).await })
    }

    fn close_external_session(&self, session_id: &SessionId) {
        self.agy_sessions.close_session(session_id);
        self.session_prefixes.invalidate(session_id);
        self.team_tails.remove(session_id);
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
            if !config.source.is_native() {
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

    fn query_quota<'a>(
        &'a self,
        request: UsageQuotaRequest,
        targets: Vec<QuotaAgentTarget>,
    ) -> QuotaQueryFuture<'a> {
        let reader = self.agy_quota.clone();
        Box::pin(async move { reader.query(request, targets).await })
    }

    fn shutdown(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(self.agy_sessions.shutdown_all())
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
                .map(|selection| {
                    Self::builtin_spec(&selection.name).ok_or_else(|| {
                        missing(format!("tool {} is not registered", selection.name))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            // Match ordinary ToolSet ordering without binding executable tools.
            tools.sort_by(|left, right| left.name().cmp(right.name()));
            let model = self.resolve_model(&config)?;
            Ok(BoundCompactionResources {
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

    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        config
            .validate()
            .map_err(|error| session_invalid(error.to_string()))?;
        let model = self.models.get(&config.model).ok_or_else(|| {
            let available: Vec<&str> = self
                .models
                .keys()
                .map(minicore_host_protocol::ModelRef::as_str)
                .collect();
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
        match (config.source, model.required_agent_source()) {
            (AgentSource::Native, Some(required)) => {
                return Err(session_invalid(format!(
                    "model {} requires an agent with source {:?} and cannot be used with native agents",
                    config.model,
                    required.as_str()
                )));
            }
            (source, required) if !source.is_native() && required != Some(source) => {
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
            // External harnesses call MCP directly, outside the native
            // per-invocation approval that enumerates every patch target.
            if tool.name == "apply_patch" && !config.source.is_native() {
                return Err(session_invalid("apply_patch requires a native agent"));
            }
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

    fn set_network_overrides(&self, providers: BTreeMap<String, String>) -> Result<(), Fault> {
        for name in providers.values() {
            self.check_network(name)?;
        }
        let mut overrides = self
            .network_overrides
            .lock()
            .expect("network overrides mutex poisoned");
        *overrides = providers;
        Ok(())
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

pub(super) fn reasoning(value: ReasoningPreference) -> RuntimeReasoning {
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
