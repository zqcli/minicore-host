//! External agent turn and compaction bindings.
use super::model::PreparedModel;
use crate::extensions::{
    ExtensionRegistry, ExternalAgentDriver, ExternalDriverResolveRequest, ExternalSessionKey,
};
use crate::runtime_resources::{
    prompt::{PrefixConfigKey, build_external_agent_context, build_external_agent_prompt},
    resolver::{ProductionResources, session_invalid},
};
use crate::{
    BoundExternalAgentResources, ExternalAgentRunner, ExternalAgentTurnRequest,
    PreparedTurnBinding, ResourceResolver,
};
use futures_util::future::BoxFuture;
use minicore_host_protocol::{AgentSource, Fault, SessionConfig};
use minicore_host_runtime::{
    ExecutionOptions,
    model::{ModelDescriptor, ModelUsageSource},
};
use std::{sync::Arc, time::Duration};

/// Preparation can be discarded by revision, resume-domain or prompt checks.
/// Only a dispatched Turn may replace the physical close route.
struct BindingExternalAgentRunner {
    registry: Arc<ExtensionRegistry>,
    driver: Arc<dyn ExternalAgentDriver>,
    key: ExternalSessionKey,
    close_routes: Option<Arc<crate::configuration::ExternalCloseRoutes>>,
    inner: Arc<dyn ExternalAgentRunner>,
}

impl ExternalAgentRunner for BindingExternalAgentRunner {
    fn descriptor(&self) -> &ModelDescriptor {
        self.inner.descriptor()
    }
    fn usage_source(&self) -> Option<&ModelUsageSource> {
        self.inner.usage_source()
    }
    fn run_turn(
        self: Arc<Self>,
        request: ExternalAgentTurnRequest,
    ) -> BoxFuture<'static, Result<(), Fault>> {
        Box::pin(async move {
            let replaced = self.registry.commit_session_binding_with(
                &self.driver,
                self.key.clone(),
                self.close_routes.as_deref(),
            )?;
            drop(replaced);
            self.inner.clone().run_turn(request).await
        })
    }
}

impl ProductionResources {
    pub(super) async fn prepare_external_agent_compaction(
        &self,
        request: crate::ExternalAgentCompactionRequest,
    ) -> Result<crate::PreparedExternalCompaction, Fault> {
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
        let cwd = self.compaction_cwd(&request.config).await?;
        let driver = self.extensions.require(&request.config.source)?;
        if request.external_session.external_agent != request.config.source
            || !driver.capabilities().compaction
        {
            return Err(session_invalid(
                "external session does not support this compaction request",
            ));
        }
        Ok(crate::PreparedExternalCompaction {
            request,
            binding: Some((cwd, provider.clone(), provider_model.clone())),
            close_routes: None,
        })
    }

    async fn compaction_cwd(&self, config: &SessionConfig) -> Result<std::path::PathBuf, Fault> {
        Ok(match &config.workspace {
            Some(selection) => self.workspaces.bind(selection).await?.root().to_path_buf(),
            None => std::env::current_dir().map_err(|error| {
                session_invalid(format!("failed to determine working directory: {error}"))
            })?,
        })
    }

    pub(super) async fn dispatch_external_compaction(
        &self,
        prepared: crate::PreparedExternalCompaction,
    ) -> Result<crate::ExternalAgentCompactionResult, Fault> {
        let request = prepared.request;
        let (cwd, provider, provider_model) = prepared
            .binding
            .ok_or_else(|| session_invalid("external compaction binding missing"))?;
        if cwd != self.compaction_cwd(&request.config).await? {
            return Err(session_invalid("external compaction directory changed"));
        }
        if request.cancellation.is_cancelled() {
            return Err(Fault::new(
                minicore_host_protocol::FaultKind::SessionCompactionFailed,
                "external compaction cancelled",
            ));
        }
        let driver = self.extensions.require(&request.config.source)?;
        let key = self.extensions.prepare_session_key(
            driver,
            &request.host_incarnation,
            &request.session_id,
        )?;
        if let Some(process_driver) = self.extensions.process_driver(&request.config.source) {
            let registry = self.extensions.clone();
            let commit_driver = driver.clone();
            let commit_key = key;
            let commit_routes = prepared.close_routes;
            let on_dispatch = Box::new(move || {
                registry.commit_session_binding_with(
                    &commit_driver,
                    commit_key,
                    commit_routes.as_deref(),
                )
            });
            process_driver
                .compact_session_with_commit(
                    request,
                    cwd,
                    provider,
                    provider_model,
                    Some(on_dispatch),
                )
                .await
        } else {
            let replaced = self.extensions.commit_session_binding_with(
                driver,
                key,
                prepared.close_routes.as_deref(),
            )?;
            drop(replaced);
            driver
                .compact_session(request, cwd, provider, provider_model)
                .await
        }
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
        let key = self.extensions.prepare_session_key(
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
                    (
                        binding.source().clone(),
                        self.models.clone(),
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

        let environment_exclusions = binding.tool_environment_exclusions()?;
        let close_routes = binding.close_routes.clone();
        let selected = self.bind_tools(&config.tools, binding, workspace.as_ref())?;
        let tool_specs = selected.specs().to_vec();

        // Non-native prompt assembly evaluated lazily once Turn capability is active:
        // `host` + non-empty `role` + non-empty `instructions` + live `available_agents`
        // (and child `delegation` + `subagent` protocol only when delegated).
        // Existing Sessions reuse their pinned prefix across reloads until compaction.
        let prompts = self.prompts.clone();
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
                                models.names(),
                                capability,
                                scopes,
                                prompts.effective_subagent(),
                            )
                        });
                let built = build_external_agent_prompt(
                    &prompts.host,
                    &prefix_key.role.instructions,
                    &prefix_key.instructions,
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

        let resolve_req = ExternalDriverResolveRequest {
            environment_exclusions,
            key: key.clone(),
            provider,
            descriptor,
            provider_model,
            reasoning: config.reasoning,
            approval: config.execution.approval,
            external_agent: config.external_agent.as_deref().cloned(),
            workspace_cwd,
            system_prompt_append_builder,
            team_snapshot_provider: external_agent_team_snapshot,
            tool_specs,
            model_timeout: options.model_timeout,
        };
        // Process drivers defer Session close-route binding until stdin write
        // of driver.turn.start so pre-send cancellations keep the old route.
        let runner = if let Some(process_driver) = self.extensions.process_driver(&config.source) {
            let registry = self.extensions.clone();
            let commit_driver = driver.clone();
            let commit_key = key.clone();
            let commit_routes = close_routes.clone();
            let on_dispatch = Box::new(move || {
                registry.commit_session_binding_with(
                    &commit_driver,
                    commit_key,
                    commit_routes.as_deref(),
                )
            });
            process_driver
                .resolve_turn_with_commit(resolve_req, on_dispatch)
                .await?
        } else {
            let inner = driver.resolve_turn(resolve_req).await?;
            Arc::new(BindingExternalAgentRunner {
                registry: self.extensions.clone(),
                driver: driver.clone(),
                key,
                close_routes,
                inner,
            }) as Arc<dyn ExternalAgentRunner>
        };
        Ok(Some(BoundExternalAgentResources {
            resume_domain: crate::extensions::ExternalResumeDomain::bind(driver.as_ref()),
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
