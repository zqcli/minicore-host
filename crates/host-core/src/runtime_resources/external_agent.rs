//! External agent turn and compaction bindings.
use super::model::PreparedModel;
use crate::extensions::{
    ExternalAgentDriver, ExternalDriverResolveRequest, ExternalDriverRuntimeInspect,
    ExternalSessionKey,
};
use crate::resources::{ExternalPrepareOutcome, ExternalTurnSettlement};
use crate::runtime_resources::{
    approval_policy,
    prompt::{PrefixConfigKey, build_external_agent_context, build_external_agent_prompt},
    resolver::{ProductionResources, session_invalid},
};
use crate::{
    BoundExternalAgentResources, ExternalAgentRunner, ExternalAgentTurnRequest,
    PreparedTurnBinding, ResourceResolver,
};
use futures_util::future::BoxFuture;
use minicore_host_protocol::{AgentSource, Fault, SessionConfig};
use minicore_host_runtime::model::{ModelDescriptor, ModelUsageSource};
use std::{path::PathBuf, sync::Arc};

async fn inspect_runtime(
    driver: &dyn ExternalAgentDriver,
    config: &SessionConfig,
    exclusions: &crate::ToolEnvironmentExclusions,
) -> Result<ExternalDriverRuntimeInspect, Fault> {
    let raw = config.external_agent.as_deref();
    if driver.supports_async_config_inspect() {
        return driver.inspect_runtime_async(raw, exclusions).await;
    }
    Ok(ExternalDriverRuntimeInspect {
        recovery_scope: driver.recovery_scope(raw, exclusions)?,
        profile_name: None,
        idle_timeout: None,
    })
}

fn external_cwd(workspace: Option<&crate::workspace::Workspace>) -> Result<PathBuf, Fault> {
    match workspace {
        Some(ws) => Ok(ws.root().to_path_buf()),
        None => std::env::current_dir().map_err(|error| {
            session_invalid(format!("failed to determine working directory: {error}"))
        }),
    }
}

/// Preparation can be discarded by revision, resume-domain or prompt checks.
/// Only a dispatched Turn may replace the physical close route.
struct BindingExternalAgentRunner {
    routes: Arc<crate::configuration::ExternalCloseRoutes>,
    driver: Arc<dyn ExternalAgentDriver>,
    key: ExternalSessionKey,
    builder_id: u64,
    recovery_scope: Option<String>,
    inner: Arc<dyn ExternalAgentRunner>,
}

impl BindingExternalAgentRunner {
    fn bind(&self, request: &ExternalAgentTurnRequest) -> Result<(), Fault> {
        if request.session_id != self.key.session_id
            || request.remote_generation != self.key.remote_generation
        {
            return Err(session_invalid("external session identity changed"));
        }
        self.routes
            .commit_session(&self.driver, self.key.clone(), self.builder_id)?;
        Ok(())
    }
}

impl ExternalAgentRunner for BindingExternalAgentRunner {
    fn recovery_scope(&self) -> Option<&str> {
        self.recovery_scope.as_deref()
    }
    fn descriptor(&self) -> &ModelDescriptor {
        self.inner.descriptor()
    }
    fn usage_source(&self) -> Option<&ModelUsageSource> {
        self.inner.usage_source()
    }
    fn extension_instance_id(&self) -> Option<u64> {
        self.inner.extension_instance_id()
    }
    fn text_bootstrap_limit_bytes(&self) -> u64 {
        self.inner.text_bootstrap_limit_bytes()
    }
    fn write_text_bootstrap_frame(
        &self,
        turn_id: &minicore_host_protocol::TurnId,
        packed_prompt: &str,
        prompt_fragments: &[String],
        writer: &mut dyn std::io::Write,
    ) -> serde_json::Result<()> {
        self.inner
            .write_text_bootstrap_frame(turn_id, packed_prompt, prompt_fragments, writer)
    }
    fn prepare_session<'a>(
        &'a self,
        request: &'a ExternalAgentTurnRequest,
    ) -> BoxFuture<'a, ExternalPrepareOutcome> {
        Box::pin(async move {
            if let Err(fault) = self.bind(request) {
                return ExternalPrepareOutcome::Failed(fault);
            }
            self.inner.prepare_session(request).await
        })
    }
    fn run_turn(&self, request: ExternalAgentTurnRequest) -> BoxFuture<'_, ExternalTurnSettlement> {
        Box::pin(async move {
            if let Err(fault) = self.bind(&request) {
                return ExternalTurnSettlement::not_dispatched(fault);
            }
            self.inner.run_turn(request).await
        })
    }
}

impl ProductionResources {
    pub(super) fn external_resume_binding_impl(
        &self,
        source: &AgentSource,
    ) -> Option<(crate::ExternalAgentCapabilities, Option<u64>)> {
        let driver = self.extensions.require(source).ok()?;
        if !matches!(source,AgentSource::External(id) if id == driver.id()) {
            return None;
        }
        let instance = self
            .extensions
            .process_driver(source)
            .map(|d| d.extension_instance_id());
        Some((driver.capabilities(), instance))
    }

    fn check_external_compaction_binding(
        &self,
        request: &crate::ExternalAgentCompactionRequest,
    ) -> Result<(), Fault> {
        let source = &request.config.source;
        let domain = self.external_resume_domain(source);
        if !self
            .external_resume_binding_impl(source)
            .is_some_and(|(caps, instance)| {
                caps.compaction
                    && caps.accepts_checkpoint(
                        source,
                        &domain,
                        instance,
                        &request.external_session,
                        request.expected_instance_id,
                    )
            })
        {
            return Err(session_invalid(
                "external checkpoint does not match compaction driver",
            ));
        }
        Ok(())
    }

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
        self.check_external_compaction_binding(&request)?;
        let driver = self.extensions.require(&request.config.source)?;
        Ok(crate::PreparedExternalCompaction {
            recovery_scope: inspect_runtime(
                driver.as_ref(),
                &request.config,
                &request.environment_exclusions,
            )
            .await?
            .recovery_scope,
            request,
            binding: Some((cwd, provider.clone(), provider_model.clone())),
            close_routes: None,
        })
    }

    async fn compaction_cwd(&self, config: &SessionConfig) -> Result<PathBuf, Fault> {
        let workspace = self.bind_workspace(config.workspace.as_ref()).await?;
        external_cwd(workspace.as_deref())
    }

    pub(super) async fn dispatch_external_compaction(
        &self,
        mut prepared: crate::PreparedExternalCompaction,
    ) -> Result<crate::ExternalAgentCompactionResult, Fault> {
        let (cwd, provider, provider_model) = prepared
            .binding
            .take()
            .ok_or_else(|| session_invalid("external compaction binding missing"))?;
        let close_routes = prepared.close_routes.take();
        let request = prepared.into_request();
        if cwd != self.compaction_cwd(&request.config).await? {
            return Err(session_invalid("external compaction directory changed"));
        }
        if request.cancellation.is_cancelled() {
            return Err(Fault::new(
                minicore_host_protocol::FaultKind::SessionCompactionFailed,
                "external compaction cancelled",
            ));
        }
        self.check_external_compaction_binding(&request)?;
        let driver = self.extensions.require(&request.config.source)?;
        let runtime = inspect_runtime(
            driver.as_ref(),
            &request.config,
            &request.environment_exclusions,
        )
        .await?;
        if runtime.recovery_scope != request.recovery_scope {
            return Err(session_invalid("external compaction profile changed"));
        }
        let local_routes = self.extensions.direct_session_routes();
        let builder_id = local_routes.id();
        let routes = close_routes.unwrap_or_else(|| local_routes.clone());
        let key = routes.prepare_key(
            driver.as_ref(),
            &request.host_incarnation,
            &request.session_id,
            request.remote_generation,
        )?;
        if let Some(process_driver) = self.extensions.process_driver(&request.config.source) {
            let commit_driver = driver.clone();
            let on_dispatch =
                Box::new(move || routes.commit_session(&commit_driver, key, builder_id));
            process_driver
                .compact_session_with_commit(
                    request,
                    cwd,
                    provider,
                    provider_model,
                    Some(on_dispatch),
                    runtime,
                )
                .await
        } else {
            drop(routes.commit_session(driver, key, builder_id)?);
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

        let workspace = self.bind_workspace(config.workspace.as_ref()).await?;
        let workspace_cwd = external_cwd(workspace.as_deref())?;

        let driver = self.extensions.require(&config.source)?;
        let local_routes = self.extensions.direct_session_routes();
        let builder_id = local_routes.id();
        let routes = binding
            .close_routes
            .clone()
            .unwrap_or_else(|| local_routes.clone());
        let key = routes.prepare_key(
            driver.as_ref(),
            &binding.source().host_incarnation,
            &binding.source().session.session_id,
            binding.remote_generation,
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
        let selected = self.bind_tools(
            &config.tools,
            descriptor.supports_tools,
            binding,
            workspace.as_ref(),
        )?;
        let policy = approval_policy(config.execution.approval, workspace.as_deref(), &selected);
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

        let options = self.execution_options(&config.execution)?;

        let runtime = inspect_runtime(driver.as_ref(), config, &environment_exclusions).await?;
        let resolve_req = ExternalDriverResolveRequest {
            recovery_scope: runtime.recovery_scope.clone(),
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
        // A setup RPC needs a cleanup route before admission. Combined turns
        // defer binding until the writer commits driver.turn.start.
        let runner = if let Some(process_driver) = self.extensions.process_driver(&config.source) {
            let commit_driver = driver.clone();
            let commit_key = key.clone();
            let commit_routes = routes.clone();
            let on_dispatch = Box::new(move || {
                commit_routes.commit_session(&commit_driver, commit_key, builder_id)
            });
            let on_abort = Box::new(move || {
                routes.close_session_generation(&key.session_id, key.remote_generation);
            });
            process_driver
                .resolve_turn_with_commit(resolve_req, on_dispatch, on_abort, runtime)
                .await?
        } else {
            let recovery_scope = resolve_req.recovery_scope.clone();
            let inner = driver.resolve_turn(resolve_req).await?;
            Arc::new(BindingExternalAgentRunner {
                recovery_scope,
                routes,
                driver: driver.clone(),
                key,
                builder_id,
                inner,
            }) as Arc<dyn ExternalAgentRunner>
        };
        Ok(Some(BoundExternalAgentResources {
            resume_domain: crate::extensions::ExternalResumeDomain::bind(driver.as_ref()),
            capabilities: driver.capabilities(),
            runner,
            tools: Some((selected, policy, config.reasoning)),
            options,
        }))
    }
}
