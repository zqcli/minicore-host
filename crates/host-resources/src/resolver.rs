//! Resolve one immutable Session selection into Turn or compaction resources.
//! Turn preparation alone receives owner capabilities and executable tools;
//! compaction receives only model resources, declarations and a frozen prompt.
use crate::{
    approval,
    prompt::{
        BoundPrompt, build_external_harness_prompt, build_mcp_agent_context_note,
        load_workspace_agents_md,
    },
    workspaces::WorkspaceBindings,
};
use minicore_host_acp::{
    AgyHarnessConfig, AgyHarnessRunner, AgyQuotaReader, AgySessionManager, resolve_agy_launch,
};
use minicore_host_core::{
    BoundCompactionResources, BoundHarnessResources, BoundResources, CompactionPrompts,
    CompactionResourceFuture, HarnessResourceFuture, HostPrompts, PreparedTurnBinding,
    QuotaAgentTarget, QuotaQueryFuture, ResourceFuture, ResourceResolver, ToolOutputBinding,
    UsageQuotaRequest,
};
use minicore_host_protocol::{
    AgentSource, Fault, FaultKind, ModelRef, ReasoningPreference, SessionConfig, SessionId,
};
use minicore_host_provider::{OpenAiChatModel, OpenAiResponsesModel, OutboundTransport};
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{
        Model, ModelCredentialSource, ModelDescriptor, ModelUsageSource,
        ReasoningPreference as RuntimeReasoning,
    },
    tools::{ToolSet, ToolSpec},
};
use minicore_host_tools::{BoundLocalTools, CoreTurnPort, ToolRegistry};
use minicore_host_workspace::Workspace;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

pub(super) enum PreparedModel {
    Chat(Arc<OpenAiChatModel>),
    Responses(Arc<OpenAiResponsesModel>),
    Agy {
        descriptor: ModelDescriptor,
        provider: String,
        provider_model: String,
    },
}
impl PreparedModel {
    fn required_agent_source(&self) -> Option<AgentSource> {
        match self {
            Self::Chat(_) | Self::Responses(_) => None,
            Self::Agy { .. } => Some(AgentSource::Agy),
        }
    }
    fn as_model(&self) -> Result<Arc<dyn Model>, Fault> {
        match self {
            Self::Chat(model) => Ok(Arc::clone(model) as Arc<dyn Model>),
            Self::Responses(model) => Ok(Arc::clone(model) as Arc<dyn Model>),
            Self::Agy {
                descriptor,
                provider,
                ..
            } => Err(session_invalid(format!(
                "model {} uses external harness provider {:?} and requires an agent with source {:?}",
                descriptor.model_ref,
                provider,
                AgentSource::Agy.as_str()
            ))),
        }
    }
    fn descriptor(&self) -> &ModelDescriptor {
        match self {
            Self::Chat(model) => model.descriptor(),
            Self::Responses(model) => model.descriptor(),
            Self::Agy { descriptor, .. } => descriptor,
        }
    }
    fn with_outbound(&self, outbound: OutboundTransport) -> Result<Arc<dyn Model>, Fault> {
        match self {
            Self::Chat(model) => model
                .with_outbound(outbound)
                .map(|client| Arc::new(client) as Arc<dyn Model>)
                .map_err(|err| session_invalid(format!("network override failed: {err}"))),
            Self::Responses(model) => model
                .with_outbound(outbound)
                .map(|client| Arc::new(client) as Arc<dyn Model>)
                .map_err(|err| session_invalid(format!("network override failed: {err}"))),
            Self::Agy { .. } => self.as_model(),
        }
    }
}

pub(super) struct ProductionResources {
    pub(super) workspaces: Arc<WorkspaceBindings>,
    pub(super) models: BTreeMap<ModelRef, PreparedModel>,
    pub(super) model_providers: BTreeMap<ModelRef, String>,
    pub(super) default_networks: BTreeMap<ModelRef, String>,
    pub(super) networks: BTreeMap<String, Result<OutboundTransport, Fault>>,
    pub(super) network_overrides: Mutex<BTreeMap<String, String>>,
    pub(super) model_variants: Mutex<BTreeMap<(ModelRef, String), Arc<dyn Model>>>,
    pub(super) tools: Arc<ToolRegistry>,
    pub(super) enabled: std::collections::BTreeSet<String>,
    pub(super) prompts: HostPrompts,
    pub(super) model_retries: u8,
    pub(super) agy_sessions: AgySessionManager,
    pub(super) agy_quota: AgyQuotaReader,
}
impl ProductionResources {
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
        let is_delegated = binding
            .as_ref()
            .is_some_and(PreparedTurnBinding::is_delegated);
        let agent_binding = binding.as_ref().and_then(|binding| {
            let scopes = self.tools.builtin_agent_scopes()?;
            config
                .tools
                .iter()
                .any(|tool| tool.name == "agent")
                .then(|| (binding.source().clone(), binding.capability(), scopes))
        });
        let has_turn_binding = binding.is_some();
        let selected = if config.tools.is_empty() {
            ToolSet::default()
        } else {
            let binding = binding.ok_or_else(|| {
                session_invalid("selected tools require an owner-prepared Turn binding")
            })?;
            let port = CoreTurnPort::prepared(binding.clone());
            if self.tools.requires_local(&config.tools) {
                let local = BoundLocalTools::production(
                    binding,
                    workspace
                        .as_ref()
                        .expect("validated local workspace")
                        .as_ref()
                        .clone(),
                )?;
                self.tools.bind_with_local(&config.tools, port, &local)?
            } else {
                self.tools.bind(&config.tools, port)?
            }
        };
        let workspace_root = workspace
            .as_ref()
            .map(|workspace| workspace.root().to_path_buf());
        let workspace_agents_md = if has_turn_binding && !is_delegated {
            if let Some(root) = &workspace_root {
                load_workspace_agents_md(root.clone()).await
            } else {
                None
            }
        } else {
            None
        };
        let mut prompt = BoundPrompt::new(
            &self.prompts.host,
            &config.role.instructions,
            &config.instructions,
            workspace,
        )
        .with_workspace_agents_md(workspace_agents_md);
        if let Some((source, capability, scopes)) = agent_binding {
            let models: Vec<String> = self
                .models
                .keys()
                .map(|model| model.as_str().to_owned())
                .collect();
            prompt = prompt.with_agent_context(crate::prompt::AgentPromptContext::new(
                source,
                models,
                capability,
                scopes,
                Arc::from(self.prompts.effective_subagent()),
            ));
        }
        let model = self.resolve_model(config)?;
        let execution = ExecutionConfig::new(
            model,
            reasoning(config.reasoning),
            selected,
            Some(Arc::new(approval::Policy::new(
                config.execution.approval,
                self.tools.has_builtin_read(),
                self.tools.has_builtin_agent(),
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
        Ok(BoundResources { execution, options })
    }

    async fn prepare_harness_turn(
        &self,
        config: &SessionConfig,
        binding: PreparedTurnBinding,
    ) -> Result<Option<BoundHarnessResources>, Fault> {
        if config.source.is_native() {
            return Ok(None);
        }
        self.validate(config)?;
        let (descriptor, provider, provider_model) = match self.models.get(&config.model) {
            Some(PreparedModel::Agy {
                descriptor,
                provider,
                provider_model,
            }) => (descriptor.clone(), provider.clone(), provider_model.clone()),
            _ => {
                return Err(session_invalid(format!(
                    "agy agent requires a model backed by an agy provider (got {})",
                    config.model
                )));
            }
        };

        let workspace = match &config.workspace {
            Some(selection) => Some(self.workspaces.bind(selection).await?),
            None => None,
        };
        let workspace_cwd = match &workspace {
            Some(ws) => ws.root().to_path_buf(),
            None => std::env::current_dir().map_err(|err| {
                session_invalid(format!("failed to determine working directory: {err}"))
            })?,
        };

        let agent_context_params = self.tools.builtin_agent_scopes().and_then(|scopes| {
            config
                .tools
                .iter()
                .any(|tool| tool.name == "agent")
                .then(|| {
                    let models: Vec<String> =
                        self.models.keys().map(|m| m.as_str().to_owned()).collect();
                    (
                        binding.source().clone(),
                        models,
                        binding.capability(),
                        scopes,
                    )
                })
        });

        let selected = if config.tools.is_empty() {
            ToolSet::default()
        } else {
            let port = CoreTurnPort::prepared(binding.clone());
            if self.tools.requires_local(&config.tools) {
                let local = BoundLocalTools::production(
                    binding,
                    workspace
                        .as_ref()
                        .expect("validated local workspace")
                        .as_ref()
                        .clone(),
                )?;
                self.tools.bind_with_local(&config.tools, port, &local)?
            } else {
                self.tools.bind(&config.tools, port)?
            }
        };

        // Build MCP tool declarations lazily once the Turn capability is active,
        // appending concise agent directory metadata ONLY onto the MCP `agent`
        // tool description (never onto the external harness system prompt).
        let base_specs: Vec<ToolSpec> = selected.specs().to_vec();
        let mcp_specs_builder: Arc<dyn Fn() -> Vec<ToolSpec> + Send + Sync> = Arc::new(move || {
            let note = agent_context_params
                .as_ref()
                .map(|(source, models, capability, scopes)| {
                    build_mcp_agent_context_note(source, models, capability, scopes)
                });
            base_specs
                .iter()
                .map(|spec| {
                    if spec.name().as_str() == "agent"
                        && let Some(note) = &note
                    {
                        let combined = format!("{}{}", spec.description().as_str(), note);
                        ToolSpec::new(spec.name().clone(), combined, spec.input_schema().clone())
                            .unwrap_or_else(|_| spec.clone())
                    } else {
                        spec.clone()
                    }
                })
                .collect()
        });

        // Non-native prompt assembly: strictly `host` + non-empty `role` + non-empty `instructions`.
        let system_prompt_append = build_external_harness_prompt(
            &self.prompts.host,
            &config.role.instructions,
            &config.instructions,
        );

        let launch = resolve_agy_launch(config.harness.as_deref())?;
        let usage_source = ModelUsageSource {
            provider,
            credential: ModelCredentialSource::Profile(launch.profile_name),
        };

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

        let runner = Arc::new(AgyHarnessRunner::new(
            self.agy_sessions.clone(),
            AgyHarnessConfig {
                descriptor,
                provider_model,
                reasoning: config.reasoning,
                approval: config.execution.approval,
                harness: config.harness.as_deref().cloned(),
                workspace_cwd,
                system_prompt_append,
                usage_source,
                tools: selected,
                mcp_specs_builder,
                tool_timeout: options.tool_timeout,
                model_timeout: options.model_timeout,
            },
        ));
        Ok(Some(BoundHarnessResources { runner, options }))
    }
}
impl ResourceResolver for ProductionResources {
    fn resolve_for_harness<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> HarnessResourceFuture<'a> {
        Box::pin(async move { self.prepare_harness_turn(config, binding).await })
    }
    fn close_external_session(&self, session_id: &SessionId) {
        self.agy_sessions.close_session(session_id);
    }
    fn query_quota<'a>(
        &'a self,
        request: UsageQuotaRequest,
        targets: Vec<QuotaAgentTarget>,
    ) -> QuotaQueryFuture<'a> {
        let reader = self.agy_quota.clone();
        Box::pin(async move { reader.query(request, targets).await })
    }
    fn bind_tool_output(
        &self,
        execution: &ExecutionConfig,
        output: ToolOutputBinding,
    ) -> ExecutionConfig {
        execution.map_tools(|tool, spec| output.wrap(tool, spec.clone()))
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
                    self.tools.spec(&selection.name).cloned().ok_or_else(|| {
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
        if self.tools.requires_local(&config.tools) && config.workspace.is_none() {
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
mod tests {
    use super::*;
    use minicore_host_core::DIRECT_NETWORK;
    use minicore_host_protocol::{ToolBinding, WorkspaceRef};
    use minicore_host_provider::{OpenAiChatConfig, OpenAiChatModel, SecretApiKey};
    use minicore_host_runtime::model::{ModelDescriptor, ModelLimits, ModelMessage, ModelRequest};

    #[tokio::test]
    async fn production_compaction_resolver_normalizes_tools_and_rejects_invalid_selections() {
        let directory = tempfile::tempdir().unwrap();
        let mut registry = ToolRegistry::new();
        registry.register_local_tools().unwrap();
        let mut config = SessionConfig {
            workspace: Some(WorkspaceRef {
                path: directory.path().to_str().unwrap().into(),
            }),
            ..SessionConfig::default()
        };
        let descriptor = ModelDescriptor::new(
            config.model.as_str().parse().unwrap(),
            128_000,
            [RuntimeReasoning::Auto].into(),
            true,
        )
        .unwrap();
        // Production provider; resolution must not issue any HTTP requests.
        let model = OpenAiChatModel::new(
            OpenAiChatConfig::new("http://127.0.0.1:1", "fixture", descriptor),
            SecretApiKey::new("fixture-only").unwrap(),
        )
        .unwrap();
        let sorted = ["apply_patch", "bash", "edit", "read", "write"];
        let resources = Arc::new(ProductionResources {
            workspaces: Arc::default(),
            models: [(config.model.clone(), PreparedModel::Chat(Arc::new(model)))].into(),
            model_providers: [(config.model.clone(), "p".into())].into(),
            default_networks: [(config.model.clone(), DIRECT_NETWORK.to_owned())].into(),
            networks: [(
                DIRECT_NETWORK.to_owned(),
                Ok(OutboundTransport::direct().unwrap()),
            )]
            .into(),
            network_overrides: Mutex::new(BTreeMap::new()),
            model_variants: Mutex::new(BTreeMap::new()),
            tools: Arc::new(registry),
            enabled: sorted.iter().map(|name| (*name).into()).collect(),
            prompts: HostPrompts::default(),
            model_retries: 1,
            agy_sessions: AgySessionManager::new(),
            agy_quota: AgyQuotaReader::new(),
        });
        let mut expected = None;
        for names in [
            sorted,
            ["read", "write", "edit", "apply_patch", "bash"],
            ["write", "read", "edit", "bash", "apply_patch"],
        ] {
            config.tools = names
                .iter()
                .map(|name| ToolBinding {
                    name: (*name).into(),
                })
                .collect();
            let bound = resources
                .clone()
                .resolve_for_compaction(config.clone())
                .await
                .unwrap();
            assert_eq!(
                bound
                    .tools
                    .iter()
                    .map(|spec| spec.name().as_str())
                    .collect::<Vec<_>>(),
                sorted
            );
            if let Some(expected) = &expected {
                assert_eq!(
                    &bound.tools, expected,
                    "same complete schemas regardless of selection order"
                );
            } else {
                expected = Some(bound.tools.clone());
            }
            ModelRequest::new(
                vec![ModelMessage::User("fixture".into())],
                bound.tools,
                ModelLimits::default(),
                bound.reasoning,
            )
            .unwrap();
        }
        config.tools.push(config.tools[0].clone());
        let error = resources
            .clone()
            .resolve_for_compaction(config.clone())
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), Some(FaultKind::SessionConfigInvalid));
        config.tools = vec![ToolBinding {
            name: "unknown_tool".into(),
        }];
        let error = resources
            .resolve_for_compaction(config)
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), Some(FaultKind::SessionResourceMissing));
    }

    #[tokio::test]
    async fn production_resolver_supports_multi_provider_concurrent_networks_and_runtime_overrides()
    {
        let mut registry = ToolRegistry::new();
        registry.register_local_tools().unwrap();
        let model_a1: ModelRef = "provider_a/m1".parse().unwrap();
        let model_a2: ModelRef = "provider_a/m2".parse().unwrap();
        let model_b1: ModelRef = "provider_b/m1".parse().unwrap();

        let make_model = |m: &ModelRef| {
            let descriptor = ModelDescriptor::new(
                m.as_str().parse().unwrap(),
                128_000,
                [RuntimeReasoning::Auto].into(),
                true,
            )
            .unwrap();
            PreparedModel::Chat(Arc::new(
                OpenAiChatModel::new(
                    OpenAiChatConfig::new("http://127.0.0.1:1", m.as_str(), descriptor),
                    SecretApiKey::new("fixture-only").unwrap(),
                )
                .unwrap(),
            ))
        };
        let proxy_a = OutboundTransport::new(minicore_host_provider::OutboundConfig {
            proxy: Some("http://127.0.0.1:8080".into()),
            no_proxy: None,
            ca_pem: None,
            connect_timeout: Duration::from_secs(5),
            system_certs: true,
        })
        .unwrap();
        let proxy_b = OutboundTransport::new(minicore_host_provider::OutboundConfig {
            proxy: Some("http://127.0.0.1:8081".into()),
            no_proxy: None,
            ca_pem: None,
            connect_timeout: Duration::from_secs(5),
            system_certs: true,
        })
        .unwrap();
        let resources = Arc::new(ProductionResources {
            workspaces: Arc::default(),
            models: [
                (model_a1.clone(), make_model(&model_a1)),
                (model_a2.clone(), make_model(&model_a2)),
                (model_b1.clone(), make_model(&model_b1)),
            ]
            .into(),
            model_providers: [
                (model_a1.clone(), "provider_a".into()),
                (model_a2.clone(), "provider_a".into()),
                (model_b1.clone(), "provider_b".into()),
            ]
            .into(),
            default_networks: [
                (model_a1.clone(), "proxy_a".to_owned()),
                (model_a2.clone(), "proxy_a".to_owned()),
                (model_b1.clone(), "proxy_b".to_owned()),
            ]
            .into(),
            networks: [
                (
                    DIRECT_NETWORK.to_owned(),
                    Ok(OutboundTransport::direct().unwrap()),
                ),
                ("proxy_a".to_owned(), Ok(proxy_a)),
                ("proxy_b".to_owned(), Ok(proxy_b)),
                (
                    "broken_env".to_owned(),
                    Err(Fault::new(
                        FaultKind::HostConfigInvalid,
                        "network broken_env proxy: environment variable BROKEN_PROXY is unavailable",
                    )),
                ),
            ]
            .into(),
            network_overrides: Mutex::new(BTreeMap::new()),
            model_variants: Mutex::new(BTreeMap::new()),
            tools: Arc::new(registry),
            enabled: Default::default(),
            prompts: HostPrompts::default(),
            model_retries: 1,
            agy_sessions: AgySessionManager::new(),
            agy_quota: AgyQuotaReader::new(),
        });

        let session_a1 = SessionConfig {
            model: model_a1.clone(),
            ..SessionConfig::default()
        };
        let session_a2 = SessionConfig {
            model: model_a2.clone(),
            ..SessionConfig::default()
        };
        let session_b1 = SessionConfig {
            model: model_b1.clone(),
            ..SessionConfig::default()
        };

        // 1. Default state: concurrent sessions across different providers use their own base transports.
        let (res_a, res_b) = tokio::join!(
            resources.clone().resolve_for_compaction(session_a1.clone()),
            resources.clone().resolve_for_compaction(session_b1.clone()),
        );
        res_a.unwrap();
        res_b.unwrap();
        assert!(resources.model_variants.lock().unwrap().is_empty());

        // 2. Overriding provider_a to "direct" affects ALL models under provider_a (a1 & a2),
        //    while provider_b continues using its own "proxy_b" concurrently with zero variant!
        resources
            .set_network_overrides([("provider_a".into(), DIRECT_NETWORK.into())].into())
            .unwrap();
        let (res_a1, res_a2, res_b1) = tokio::join!(
            resources.clone().resolve_for_compaction(session_a1.clone()),
            resources.clone().resolve_for_compaction(session_a2.clone()),
            resources.clone().resolve_for_compaction(session_b1.clone()),
        );
        res_a1.unwrap();
        res_a2.unwrap();
        res_b1.unwrap();
        let variants = resources.model_variants.lock().unwrap();
        assert!(variants.contains_key(&(model_a1.clone(), DIRECT_NETWORK.to_owned())));
        assert!(variants.contains_key(&(model_a2.clone(), DIRECT_NETWORK.to_owned())));
        assert!(!variants.contains_key(&(model_b1.clone(), DIRECT_NETWORK.to_owned())));
        drop(variants);

        // 3. Unknown or broken profiles are rejected immediately when selecting overrides.
        let err = resources
            .set_network_overrides([("provider_a".into(), "does_not_exist".into())].into())
            .unwrap_err();
        assert_eq!(err.kind(), Some(FaultKind::HostConfigInvalid));
        let err = resources
            .set_network_overrides([("provider_a".into(), "broken_env".into())].into())
            .unwrap_err();
        assert_eq!(err.kind(), Some(FaultKind::HostConfigInvalid));
    }
}
