//! Resolve one immutable Session selection into Turn or compaction resources.
//! Turn preparation alone receives owner capabilities and executable tools;
//! compaction receives only model resources, declarations and a frozen prompt.
use crate::{
    approval,
    prompt::{AgentPromptContext, BoundPrompt, load_workspace_agents_md},
    workspaces::WorkspaceBindings,
};
use minicore_host_core::{
    BoundCompactionResources, BoundResources, CompactionResourceFuture, PreparedTurnBinding,
    ResourceFuture, ResourceResolver, ToolOutputBinding,
};
use minicore_host_protocol::{Fault, FaultKind, ReasoningPreference, SessionConfig};
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{Model, ReasoningPreference as RuntimeReasoning},
    tools::ToolSet,
};
use minicore_host_tools::{BoundLocalTools, CoreTurnPort, ToolRegistry};
use minicore_host_workspace::Workspace;
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};

pub(super) struct ProductionResources {
    pub(super) workspaces: Arc<WorkspaceBindings>,
    pub(super) models: BTreeMap<minicore_host_protocol::ModelRef, Arc<dyn Model>>,
    pub(super) tools: Arc<ToolRegistry>,
    pub(super) enabled: std::collections::BTreeSet<String>,
    pub(super) framework: String,
}
impl ProductionResources {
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
            prompt = prompt.with_agent_context(AgentPromptContext {
                source,
                models,
                capability,
                scopes,
            });
        }
        let execution = ExecutionConfig::new(
            self.models[&config.model].clone(),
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
            Ok(BoundCompactionResources {
                model: self.models[&config.model].clone(),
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
            models: [(config.model.clone(), Arc::new(model) as Arc<dyn Model>)].into(),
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
}
