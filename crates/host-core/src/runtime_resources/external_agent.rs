//! Prepared model variants and Turn prompt/external agent binding helpers for
//! `ProductionResources`.

use crate::extensions::ExternalDriverResolveRequest;
use crate::runtime_resources::{
    prompt::{
        AgentPromptContext, BoundPrompt, PrefixConfigKey, build_external_agent_context,
        build_external_agent_prompt, build_mcp_agent_context_note,
    },
    resolver::{ProductionResources, session_invalid},
};
use crate::workspace::Workspace;
use crate::{BoundExternalAgentResources, PreparedTurnBinding, ResourceResolver};
use minicore_host_protocol::{AgentSource, Fault, SessionConfig, SessionId};
use minicore_host_provider::{OpenAiChatModel, OpenAiResponsesModel, OutboundTransport};
use minicore_host_runtime::{
    ExecutionOptions,
    model::{
        Model, ModelCallContext, ModelDescriptor, ModelMessage, ModelRequest, ModelStartFuture,
        ModelUsageSource,
    },
    tools::ToolSpec,
};
use std::{sync::Arc, time::Duration};

struct BoundExtensionModel {
    model: Arc<dyn Model>,
    source: ModelUsageSource,
}

impl Model for BoundExtensionModel {
    fn descriptor(&self) -> &ModelDescriptor {
        self.model.descriptor()
    }

    fn usage_source(&self) -> Option<&ModelUsageSource> {
        Some(&self.source)
    }

    fn start<'a>(
        &'a self,
        request: ModelRequest,
        context: ModelCallContext,
    ) -> ModelStartFuture<'a> {
        self.model.start(request, context)
    }
}

pub(super) enum PreparedModel {
    Extension(Arc<dyn Model>),
    Chat(Arc<OpenAiChatModel>),
    Responses(Arc<OpenAiResponsesModel>),
    External {
        source: AgentSource,
        descriptor: ModelDescriptor,
        provider: String,
        provider_model: String,
    },
}

impl PreparedModel {
    pub(super) fn bind_extension(
        factory: &dyn crate::extensions::ModelProvider,
        provider_model: &str,
        descriptor: ModelDescriptor,
        source: ModelUsageSource,
    ) -> Result<Self, Fault> {
        let model = factory.bind(provider_model, descriptor.clone(), source.clone())?;
        if model.descriptor() != &descriptor {
            return Err(crate::config::invalid(
                "extension returned a mismatched model descriptor",
            ));
        }
        Ok(Self::Extension(Arc::new(BoundExtensionModel {
            model,
            source,
        })))
    }

    pub(super) fn required_agent_source(&self) -> Option<&AgentSource> {
        match self {
            Self::Chat(_) | Self::Responses(_) | Self::Extension(_) => None,
            Self::External { source, .. } => Some(source),
        }
    }

    pub(super) fn as_model(&self) -> Result<Arc<dyn Model>, Fault> {
        match self {
            Self::Chat(model) => Ok(Arc::clone(model) as Arc<dyn Model>),
            Self::Extension(model) => Ok(model.clone()),
            Self::Responses(model) => Ok(Arc::clone(model) as Arc<dyn Model>),
            Self::External {
                source,
                descriptor,
                provider,
                ..
            } => Err(session_invalid(format!(
                "model {} uses external agent provider {:?} and requires an agent with source {:?}",
                descriptor.model_ref,
                provider,
                source.as_str()
            ))),
        }
    }

    pub(super) fn descriptor(&self) -> &ModelDescriptor {
        match self {
            Self::Chat(model) => model.descriptor(),
            Self::Extension(model) => model.descriptor(),
            Self::Responses(model) => model.descriptor(),
            Self::External { descriptor, .. } => descriptor,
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
            Self::External { .. } | Self::Extension(_) => self.as_model(),
        }
    }
}

impl ProductionResources {
    pub(super) async fn validate_external_agent_compaction(
        &self,
        request: &crate::ExternalAgentCompactionRequest,
    ) -> Result<(std::path::PathBuf, String, String), Fault> {
        self.validate(&request.config)?;
        let Some(PreparedModel::External {
            source: AgentSource::External(_),
            provider,
            provider_model,
            ..
        }) = self.models.get(&request.config.model)
        else {
            return Err(session_invalid(
                "external compaction requires an external model",
            ));
        };
        let cwd = match &request.config.workspace {
            Some(selection) => self.workspaces.bind(selection).await?.root().to_path_buf(),
            None => std::env::current_dir().map_err(|error| {
                session_invalid(format!("failed to determine working directory: {error}"))
            })?,
        };
        let driver = self.extensions.require(&request.config.source)?;
        if request.external_session.external_agent != request.config.source
            || !driver.capabilities().compaction
        {
            return Err(session_invalid(
                "external session does not support this compaction request",
            ));
        }
        Ok((cwd, provider.clone(), provider_model.clone()))
    }

    pub(super) async fn prepare_external_agent_compaction(
        &self,
        request: crate::ExternalAgentCompactionRequest,
    ) -> Result<crate::ExternalAgentCompactionResult, Fault> {
        let (cwd, provider, provider_model) =
            self.validate_external_agent_compaction(&request).await?;
        let driver = self.extensions.require(&request.config.source)?;
        self.extensions
            .bind_session(driver, &request.host_incarnation, &request.session_id)?;
        driver
            .compact_session(request, cwd, provider, provider_model)
            .await
    }

    pub(super) fn build_native_prompt(
        &self,
        config: &SessionConfig,
        binding: Option<&PreparedTurnBinding>,
        workspace: Option<Arc<Workspace>>,
        use_cache: bool,
    ) -> (
        BoundPrompt,
        Option<(SessionId, PrefixConfigKey, Vec<ModelMessage>)>,
    ) {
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
        let pinned = pin_target.as_ref().and_then(|(session_id, key)| {
            if !use_cache {
                self.session_prefixes.invalidate(session_id);
                return None;
            }
            self.session_prefixes.get_native_prefix(session_id, key)
        });
        let (mut prompt, pending_pin) = if let Some(prefix) = pinned {
            (BoundPrompt::from_prefix(prefix, workspace), None)
        } else {
            let built = BoundPrompt::new(
                &self.prompts.host,
                &config.role.instructions,
                &config.instructions,
                workspace,
            );
            let pin = pin_target
                .as_ref()
                .map(|(id, key)| (id.clone(), key.clone(), built.prefix().to_vec()));
            (built, pin)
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

    pub(super) async fn prepare_external_agent_turn(
        &self,
        config: &SessionConfig,
        binding: PreparedTurnBinding,
    ) -> Result<Option<BoundExternalAgentResources>, Fault> {
        if config.source.is_native() {
            return Ok(None);
        }
        self.validate(config)?;
        let (descriptor, provider, provider_model) = match self.models.get(&config.model) {
            Some(PreparedModel::External {
                source: AgentSource::External(_),
                descriptor,
                provider,
                provider_model,
            }) => (descriptor.clone(), provider.clone(), provider_model.clone()),
            _ => {
                return Err(session_invalid(format!(
                    "external agent requires a matching external provider (got {})",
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

        let driver = self.extensions.require(&config.source)?;
        let key = self.extensions.bind_session(
            driver,
            &binding.source().host_incarnation,
            &binding.source().session.session_id,
        )?;
        let external_agent_session_id = binding.source().session.session_id.clone();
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

        let external_agent_team_snapshot: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>> =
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
        // When the external agent supports `systemPrompt.append`, collaboration context
        // lives in the system prompt instead of duplicating 2 KB inside `agent`'s
        // MCP description; external agents without `systemPrompt.append` fall back to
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
                    session_prefixes.get_external(&external_agent_session_id, &prefix_key)
                {
                    return cached;
                }
                let agent_ctx =
                    agent_context_params
                        .as_ref()
                        .map(|(source, models, capability, scopes)| {
                            build_external_agent_context(
                                source,
                                models,
                                capability,
                                scopes,
                                &subagent_prompt,
                            )
                        });
                let built = build_external_agent_prompt(
                    &host_prompt,
                    &role_prompt,
                    &agent_instructions,
                    agent_ctx.as_deref(),
                );
                session_prefixes.set_external(
                    external_agent_session_id.clone(),
                    prefix_key.clone(),
                    built.clone(),
                );
                built
            });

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

        let runner = driver
            .resolve_turn(ExternalDriverResolveRequest {
                key,
                provider,
                descriptor,
                provider_model,
                reasoning: config.reasoning,
                approval: config.execution.approval,
                external_agent: config.external_agent.as_deref().cloned(),
                workspace_cwd,
                system_prompt_append_builder,
                team_snapshot_provider: external_agent_team_snapshot,
                mcp_specs_builder,
                model_timeout: options.model_timeout,
            })
            .await?;
        Ok(Some(BoundExternalAgentResources {
            resume_domain: crate::extensions::ExternalResumeDomain::bind(driver),
            dynamic_prompt_fragments: driver.capabilities().dynamic_prompt_fragments,
            runner,
            tools: Some((
                selected,
                Arc::new(super::approval::Policy::new(
                    config.execution.approval,
                    true,
                    true,
                    workspace.as_ref().map(|ws| ws.root().to_path_buf()),
                )),
                super::resolver::reasoning(config.reasoning),
            )),
            options,
        }))
    }
}
