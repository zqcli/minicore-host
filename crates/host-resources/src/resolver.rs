//! Resolve one immutable Session selection into Turn or compaction resources.
//! Turn preparation alone receives owner capabilities and executable tools;
//! compaction receives only model resources, declarations and a frozen prompt.
use crate::{
    approval,
    prompt::{BoundPrompt, load_workspace_agents_md},
    workspaces::WorkspaceBindings,
};
use minicore_host_core::{
    BoundCompactionResources, BoundResources, CompactionResourceFuture, PreparedTurnBinding,
    ResourceFuture, ResourceResolver, ToolOutputBinding,
};
use minicore_host_protocol::{Fault, FaultKind, ModelRef, ReasoningPreference, SessionConfig};
use minicore_host_provider::{OpenAiChatModel, OpenAiResponsesModel, OutboundTransport};
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{Model, ReasoningPreference as RuntimeReasoning},
    tools::ToolSet,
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
}
impl PreparedModel {
    fn as_model(&self) -> Arc<dyn Model> {
        match self {
            Self::Chat(model) => Arc::clone(model) as Arc<dyn Model>,
            Self::Responses(model) => Arc::clone(model) as Arc<dyn Model>,
        }
    }
    fn descriptor(&self) -> &minicore_host_runtime::model::ModelDescriptor {
        match self {
            Self::Chat(model) => model.descriptor(),
            Self::Responses(model) => model.descriptor(),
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
        }
    }
}

#[derive(Default)]
pub(super) struct RuntimeNetworkOverrides {
    pub(super) global: Option<String>,
    pub(super) providers: BTreeMap<String, String>,
}

pub(super) struct ProductionResources {
    pub(super) workspaces: Arc<WorkspaceBindings>,
    pub(super) models: BTreeMap<ModelRef, PreparedModel>,
    pub(super) model_providers: BTreeMap<ModelRef, Option<String>>,
    pub(super) default_outbounds: BTreeMap<ModelRef, String>,
    pub(super) outbounds: BTreeMap<String, Result<OutboundTransport, Fault>>,
    pub(super) network_overrides: Mutex<RuntimeNetworkOverrides>,
    pub(super) model_variants: Mutex<BTreeMap<(ModelRef, String), Arc<dyn Model>>>,
    pub(super) tools: Arc<ToolRegistry>,
    pub(super) enabled: std::collections::BTreeSet<String>,
    pub(super) framework: String,
}
impl ProductionResources {
    fn active_override_for(&self, model: &ModelRef) -> Option<String> {
        let provider = self.model_providers.get(model).and_then(Option::as_deref);
        let overrides = self
            .network_overrides
            .lock()
            .expect("network overrides mutex poisoned");
        provider
            .and_then(|name| overrides.providers.get(name))
            .or(overrides.global.as_ref())
            .cloned()
    }

    fn resolve_model(&self, config: &SessionConfig) -> Result<Arc<dyn Model>, Fault> {
        let base = self
            .models
            .get(&config.model)
            .ok_or_else(|| missing(format!("model {} is not configured", config.model)))?;
        let Some(network) = self.active_override_for(&config.model) else {
            return Ok(base.as_model());
        };
        if self
            .default_outbounds
            .get(&config.model)
            .is_some_and(|default| default == &network)
        {
            return Ok(base.as_model());
        }
        let transport = match self.outbounds.get(&network) {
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
            &self.framework,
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
                source, models, capability, scopes,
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
            deadline: None,
            prompt_timeout: Duration::from_millis(settings.prompt_timeout_ms),
            model_timeout: Duration::from_millis(settings.model_timeout_ms),
            policy_timeout: Duration::from_millis(settings.policy_timeout_ms),
            tool_timeout: Duration::from_millis(settings.tool_timeout_ms),
            model_retry_attempts: settings.model_retry_attempts,
            model_retry_base_delay: Duration::from_millis(settings.model_retry_base_delay_ms),
        };
        options
            .validate()
            .map_err(|error| session_invalid(error.to_string()))?;
        Ok(BoundResources { execution, options })
    }
}
impl ResourceResolver for ProductionResources {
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
                    &self.framework,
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
        match self.outbounds.get(name) {
            Some(Ok(_)) => Ok(()),
            Some(Err(fault)) => Err(fault.clone()),
            None => Err(Fault::new(
                FaultKind::HostConfigInvalid,
                format!("network profile {name:?} is not configured"),
            )),
        }
    }
    fn set_network_overrides(
        &self,
        global: Option<String>,
        providers: BTreeMap<String, String>,
    ) -> Result<(), Fault> {
        if let Some(name) = global.as_deref() {
            self.check_network(name)?;
        }
        for name in providers.values() {
            self.check_network(name)?;
        }
        let mut overrides = self
            .network_overrides
            .lock()
            .expect("network overrides mutex poisoned");
        overrides.global = global;
        overrides.providers = providers;
        Ok(())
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
            model_providers: [(config.model.clone(), Some("p".into()))].into(),
            default_outbounds: [(config.model.clone(), DIRECT_NETWORK.to_owned())].into(),
            outbounds: [(
                DIRECT_NETWORK.to_owned(),
                Ok(OutboundTransport::direct().unwrap()),
            )]
            .into(),
            network_overrides: Mutex::new(RuntimeNetworkOverrides::default()),
            model_variants: Mutex::new(BTreeMap::new()),
            tools: Arc::new(registry),
            enabled: sorted.iter().map(|name| (*name).into()).collect(),
            framework: String::new(),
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
                (model_a1.clone(), Some("provider_a".into())),
                (model_a2.clone(), Some("provider_a".into())),
                (model_b1.clone(), Some("provider_b".into())),
            ]
            .into(),
            default_outbounds: [
                (model_a1.clone(), "proxy_a".to_owned()),
                (model_a2.clone(), "proxy_a".to_owned()),
                (model_b1.clone(), "proxy_b".to_owned()),
            ]
            .into(),
            outbounds: [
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
            network_overrides: Mutex::new(RuntimeNetworkOverrides::default()),
            model_variants: Mutex::new(BTreeMap::new()),
            tools: Arc::new(registry),
            enabled: Default::default(),
            framework: String::new(),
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
            .set_network_overrides(None, [("provider_a".into(), DIRECT_NETWORK.into())].into())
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
            .set_network_overrides(Some("does_not_exist".into()), BTreeMap::new())
            .unwrap_err();
        assert_eq!(err.kind(), Some(FaultKind::HostConfigInvalid));
        let err = resources
            .set_network_overrides(None, [("provider_a".into(), "broken_env".into())].into())
            .unwrap_err();
        assert_eq!(err.kind(), Some(FaultKind::HostConfigInvalid));
    }
}
