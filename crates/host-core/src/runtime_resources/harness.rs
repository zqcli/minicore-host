//! Prepared model variants and Turn prompt/harness binding helpers for
//! `ProductionResources`.

use crate::acp::{AgyHarnessConfig, AgyHarnessRunner, resolve_agy_launch};
use crate::runtime_resources::{
    prompt::{
        AgentPromptContext, BoundPrompt, PrefixConfigKey, build_external_harness_agent_context,
        build_external_harness_prompt, build_mcp_agent_context_note, load_workspace_agents_md,
    },
    resolver::{ProductionResources, session_invalid},
};
use crate::workspace::Workspace;
use crate::{BoundHarnessResources, PreparedTurnBinding, ResourceResolver};
use minicore_host_protocol::{AgentSource, Fault, SessionConfig, SessionId};
use minicore_host_provider::{OpenAiChatModel, OpenAiResponsesModel, OutboundTransport};
use minicore_host_runtime::{
    ExecutionOptions,
    model::{Model, ModelCredentialSource, ModelDescriptor, ModelMessage, ModelUsageSource},
    tools::ToolSpec,
};
use std::{sync::Arc, time::Duration};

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
    pub(super) fn required_agent_source(&self) -> Option<AgentSource> {
        match self {
            Self::Chat(_) | Self::Responses(_) => None,
            Self::Agy { .. } => Some(AgentSource::Agy),
        }
    }

    pub(super) fn as_model(&self) -> Result<Arc<dyn Model>, Fault> {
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

    pub(super) fn descriptor(&self) -> &ModelDescriptor {
        match self {
            Self::Chat(model) => model.descriptor(),
            Self::Responses(model) => model.descriptor(),
            Self::Agy { descriptor, .. } => descriptor,
        }
    }

    pub(super) fn with_outbound(
        &self,
        outbound: OutboundTransport,
    ) -> Result<Arc<dyn Model>, Fault> {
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

impl ProductionResources {
    pub(super) async fn prepare_harness_compaction(
        &self,
        request: crate::HarnessCompactionRequest,
    ) -> Result<crate::HarnessCompactionResult, Fault> {
        self.validate(&request.config)?;
        let Some(PreparedModel::Agy {
            provider,
            provider_model,
            ..
        }) = self.models.get(&request.config.model)
        else {
            return Err(session_invalid("external compaction requires an agy model"));
        };
        let cwd = match &request.config.workspace {
            Some(selection) => self.workspaces.bind(selection).await?.root().to_path_buf(),
            None => std::env::current_dir().map_err(|error| {
                session_invalid(format!("failed to determine working directory: {error}"))
            })?,
        };
        self.agy_sessions
            .compact_session(request, cwd, provider.clone(), provider_model.clone())
            .await
    }

    pub(super) async fn build_native_prompt(
        &self,
        config: &SessionConfig,
        binding: Option<&PreparedTurnBinding>,
        workspace: Option<Arc<Workspace>>,
        use_cache: bool,
    ) -> (
        BoundPrompt,
        Option<(SessionId, PrefixConfigKey, Vec<ModelMessage>)>,
    ) {
        let is_delegated = binding.is_some_and(PreparedTurnBinding::is_delegated);
        let agent_binding = binding.and_then(|binding| {
            config
                .tools
                .iter()
                .any(|tool| tool.name == "agent")
                .then(|| {
                    (
                        binding.source().clone(),
                        binding.capability(),
                        Arc::clone(&self.scopes),
                    )
                })
        });
        let pin_target = binding.map(|b| {
            (
                b.source().session.session_id.clone(),
                PrefixConfigKey::from_config(config),
            )
        });
        let workspace_root = workspace
            .as_ref()
            .map(|workspace| workspace.root().to_path_buf());
        let (mut prompt, pending_pin) = if let Some((session_id, key)) = pin_target.as_ref() {
            if !use_cache {
                self.session_prefixes.invalidate(session_id);
            }
            if use_cache
                && let Some(pinned) = self.session_prefixes.get_native_prefix(session_id, key)
            {
                (BoundPrompt::from_prefix(pinned, workspace), None)
            } else {
                let workspace_agents_md = if !is_delegated {
                    if let Some(root) = &workspace_root {
                        load_workspace_agents_md(root.clone()).await
                    } else {
                        None
                    }
                } else {
                    None
                };
                let built = BoundPrompt::new(
                    &self.prompts.host,
                    &config.role.instructions,
                    &config.instructions,
                    workspace,
                )
                .with_workspace_agents_md(workspace_agents_md);
                let pin = Some((session_id.clone(), key.clone(), built.prefix().to_vec()));
                (built, pin)
            }
        } else {
            let built = BoundPrompt::new(
                &self.prompts.host,
                &config.role.instructions,
                &config.instructions,
                workspace,
            );
            (built, None)
        };
        if let Some((source, capability, scopes)) = agent_binding {
            let tail_session = source.session.clone();
            let tail_scopes = Arc::clone(&scopes);
            let tail_capability = capability.clone();
            if let Some(context) = pin_target.as_ref().and_then(|(session_id, key)| {
                self.session_prefixes
                    .get_native_agent_context(session_id, key)
            }) {
                prompt = prompt.with_pinned_agent_context(context);
            } else {
                let models = self
                    .models
                    .keys()
                    .map(|model| model.as_str().to_owned())
                    .collect();
                let mut context = AgentPromptContext::new(
                    source,
                    models,
                    capability,
                    scopes,
                    Arc::from(self.prompts.effective_subagent()),
                );
                if let Some((session_id, key)) = pin_target {
                    context =
                        context.with_prefix_pin(self.session_prefixes.clone(), session_id, key);
                }
                prompt = prompt.with_agent_context(context);
            }
            let session_id = tail_session.session_id.clone();
            let snapshot: Arc<dyn Fn() -> Option<String> + Send + Sync> = Arc::new(move || {
                tail_scopes.render_current_team_block(&tail_session, &tail_capability)
            });
            prompt = prompt.with_team_tail(session_id, self.team_tails.clone(), snapshot);
        }
        (prompt, pending_pin)
    }

    pub(super) async fn prepare_harness_turn(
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

        let harness_session_id = binding.source().session.session_id.clone();
        let agent_context_params =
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
                        Arc::clone(&self.scopes),
                    )
                });

        let harness_team_snapshot: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>> =
            agent_context_params
                .as_ref()
                .map(|(source, _, capability, scopes)| {
                    let tail_session = source.session.clone();
                    let tail_scopes = Arc::clone(scopes);
                    let tail_capability = capability.clone();
                    Arc::new(move || {
                        tail_scopes.render_current_team_block(&tail_session, &tail_capability)
                    }) as Arc<dyn Fn() -> Option<String> + Send + Sync>
                });

        let selected = self.bind_tools(&config.tools, binding, workspace.as_ref())?;

        // Build MCP tool declarations lazily once the Turn capability is active.
        // When the harness supports `systemPrompt.append`, collaboration context
        // lives in the system prompt instead of duplicating 2 KB inside `agent`'s
        // MCP description; harnesses without `systemPrompt.append` fall back to
        // appending the context note onto the MCP `agent` tool description.
        let base_specs: Vec<ToolSpec> = selected.specs().to_vec();
        let mcp_context_params = agent_context_params.clone();
        let mcp_specs_builder: Arc<dyn Fn(bool) -> Vec<ToolSpec> + Send + Sync> =
            Arc::new(move |include_agent_context| {
                let note = if include_agent_context {
                    mcp_context_params
                        .as_ref()
                        .map(|(source, models, capability, scopes)| {
                            build_mcp_agent_context_note(source, models, capability, scopes)
                        })
                } else {
                    None
                };
                base_specs
                    .iter()
                    .map(|spec| {
                        if spec.name().as_str() == "agent"
                            && let Some(note) = &note
                        {
                            let combined = format!("{}{}", spec.description().as_str(), note);
                            ToolSpec::new(
                                spec.name().clone(),
                                combined,
                                spec.input_schema().clone(),
                            )
                            .unwrap_or_else(|_| spec.clone())
                        } else {
                            spec.clone()
                        }
                    })
                    .collect()
            });

        // Non-native prompt assembly evaluated lazily once Turn capability is active:
        // `host` + non-empty `role` + non-empty `instructions` + live `available_agents`
        // (and child `delegation` + `subagent` protocol only when delegated).
        // Existing Sessions reuse their pinned prefix across reloads until compaction.
        let host_prompt = self.prompts.host.clone();
        let role_prompt = config.role.instructions.clone();
        let agent_instructions = config.instructions.clone();
        let subagent_prompt = self.prompts.effective_subagent().to_owned();
        let session_prefixes = self.session_prefixes.clone();
        let prefix_key = PrefixConfigKey::from_config(config);
        let system_prompt_append_builder: Arc<dyn Fn() -> String + Send + Sync> =
            Arc::new(move || {
                if let Some(cached) =
                    session_prefixes.get_external(&harness_session_id, &prefix_key)
                {
                    return cached;
                }
                let agent_ctx =
                    agent_context_params
                        .as_ref()
                        .map(|(source, models, capability, scopes)| {
                            build_external_harness_agent_context(
                                source,
                                models,
                                capability,
                                scopes,
                                &subagent_prompt,
                            )
                        });
                let built = build_external_harness_prompt(
                    &host_prompt,
                    &role_prompt,
                    &agent_instructions,
                    agent_ctx.as_deref(),
                );
                session_prefixes.set_external(
                    harness_session_id.clone(),
                    prefix_key.clone(),
                    built.clone(),
                );
                built
            });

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
                system_prompt_append_builder,
                team_snapshot_provider: harness_team_snapshot,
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
