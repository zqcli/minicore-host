//! Prepare immutable Host resource candidates outside owner locks.
//! One builder shares the collaboration TeamManager and weak Workspace
//! bindings across reloads; only explicitly configured credential sources are read.
use crate::config::invalid;
use crate::extensions::{AutomationRpcDispatcher, ExtensionRegistry};
use crate::runtime_resources::{
    outbound::{prepare_network, prepare_provider_headers},
    prompt::{SessionPrefixCache, TeamTailRegistry},
    resolver::{PreparedModel, ProductionResources},
    workspaces::WorkspaceBindings,
};
use crate::team::TeamManager;
use crate::{
    DIRECT_NETWORK, HostConfig, HostConfigurationFuture, HostConfigurationPreparer,
    PreparedHostConfiguration, ProviderApi, ToolEnvironmentExclusions,
};
use minicore_host_protocol::{AgentSource, Fault, ReplayApiFamily, ReplayOrigin, WebSearchMode};
use minicore_host_provider::{
    CustomHeaders, OpenAiChatConfig, OpenAiChatModel, OpenAiResponsesConfig, OpenAiResponsesModel,
    OutboundTransport, SecretApiKey,
};
use minicore_host_runtime::model::{ModelCredentialSource, ModelDescriptor, ModelUsageSource};
use minicore_host_runtime::tools::ToolSpec;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

impl ProductionResources {
    pub(super) fn tool_spec(extensions: &ExtensionRegistry, name: &str) -> Option<ToolSpec> {
        if name == crate::FIND_HISTORY_TOOL_NAME {
            Some(crate::history_tool::find_history_tool_spec())
        } else if name == "agent" {
            Some(crate::team::agent_tool_spec())
        } else {
            crate::local_tools::local_tool_spec(name)
                .or_else(|| extensions.tools.get(name).map(|(_, spec, _)| spec.clone()))
        }
    }
}

/// The deployment's statically compiled registry. Keep one builder across
/// reloads: agent-tool delegation scopes remain owned across public Turns.
#[derive(Clone)]
pub struct HostResourceBuilder {
    automation_dispatcher: Option<Arc<dyn AutomationRpcDispatcher>>,
    scopes: Arc<TeamManager>,
    workspaces: Arc<WorkspaceBindings>,
    extensions: ExtensionRegistry,
    environment: ToolEnvironmentExclusions,
    team_tails: TeamTailRegistry,
    session_prefixes: SessionPrefixCache,
}
/// Explicit private inputs, for embedding and isolated tests. Never serialized.
pub struct HostCredentials {
    pub provider_keys: BTreeMap<String, SecretApiKey>,
    pub remote_access_key: Option<String>,
}
impl std::fmt::Debug for HostCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HostCredentials([REDACTED])")
    }
}

enum PreparedProvider {
    Extension(Arc<dyn crate::extensions::ModelProvider>),
    Http {
        api: ProviderApi,
        endpoint: String,
        key: SecretApiKey,
        headers: CustomHeaders,
        transport: OutboundTransport,
        network_name: String,
        request_timeout: Option<Duration>,
    },
    External(AgentSource),
}

impl PreparedProvider {
    fn replay_origin(&self, provider_id: &str, provider_model: &str) -> Option<ReplayOrigin> {
        // HTTP endpoints come exclusively from config::provider_endpoint: normalized
        // URL without userinfo, query or fragment. No headers or transport state.
        let (api_family, compatibility_domain) = match self {
            Self::Extension(factory) => (
                ReplayApiFamily::ExtensionModel,
                format!("ext:{}", factory.extension_id()),
            ),
            Self::Http {
                api: ProviderApi::ChatCompletions,
                endpoint,
                ..
            } => (ReplayApiFamily::ChatCompletions, endpoint.clone()),
            Self::Http {
                api: ProviderApi::Responses,
                endpoint,
                ..
            } => (ReplayApiFamily::Responses, endpoint.clone()),
            _ => return None,
        };
        Some(ReplayOrigin {
            api_family,
            provider_id: provider_id.to_owned(),
            provider_model: provider_model.to_owned(),
            compatibility_domain,
        })
    }
}

impl HostResourceBuilder {
    pub fn with_automation_dispatcher(
        mut self,
        dispatcher: Arc<dyn AutomationRpcDispatcher>,
    ) -> Self {
        self.automation_dispatcher = Some(dispatcher);
        self
    }

    /// Bind a fresh builder to the target Host before preparing process extensions.
    /// Existing explicit exclusions immediately join the shared set.
    pub fn with_environment_exclusions(mut self, exclusions: ToolEnvironmentExclusions) -> Self {
        exclusions.include(self.environment.names());
        self.environment = exclusions;
        self
    }

    /// Exclude embedding-owned credential names from child environments, starting
    /// with the first process launch. Builder clones and reloads share this policy.
    pub fn with_excluded_env_names(self, names: impl IntoIterator<Item = String>) -> Self {
        self.environment.include(names);
        self
    }

    pub fn with_extension(
        mut self,
        package: impl crate::extensions::ExtensionPackage,
    ) -> Result<Self, Fault> {
        self.extensions.register_package(&package)?;
        Ok(self)
    }
    /// Replace the complete registry, including external drivers and hooks.
    pub fn with_extensions(mut self, extensions: ExtensionRegistry) -> Self {
        self.extensions = extensions;
        self
    }
    pub fn with_hooks(mut self, hooks: Arc<crate::HookRegistry>) -> Result<Self, Fault> {
        self.extensions.merge_hooks(hooks)?;
        Ok(self)
    }
    pub fn builtins() -> Result<Self, Fault> {
        Ok(Self::new(ExtensionRegistry::default()))
    }
    pub fn new(extensions: ExtensionRegistry) -> Self {
        Self {
            automation_dispatcher: None,
            scopes: TeamManager::new(),
            workspaces: Arc::default(),
            environment: Default::default(),
            extensions,
            team_tails: TeamTailRegistry::default(),
            session_prefixes: SessionPrefixCache::default(),
        }
    }

    /// Gracefully shuts down all registered extensions.
    pub async fn shutdown(&self) -> Result<(), Fault> {
        self.extensions.shutdown().await
    }
    /// Explicitly read only the credential environment names in this candidate.
    /// Calling this method does not apply the result to any Host.
    pub async fn prepare(&self, config: HostConfig) -> Result<PreparedHostConfiguration, Fault> {
        let plan = config.validate_candidate()?;
        let mut provider_keys = BTreeMap::new();
        let mut credential_sources = BTreeMap::new();
        for (name, provider) in &config.providers {
            if !provider.api.uses_http() {
                continue;
            }
            let (key, credential) = match config.inline_secrets.provider_key(name) {
                Some(value) => (SecretApiKey::new(value), ModelCredentialSource::Inline),
                None => (
                    SecretApiKey::from_env(&provider.api_key_env),
                    ModelCredentialSource::Environment(provider.api_key_env.clone()),
                ),
            };
            let key = key.map_err(|error| invalid(format!("provider {name}: {error}")))?;
            provider_keys.insert(name.clone(), key);
            credential_sources.insert(name.clone(), credential);
        }
        let remote_access_key = config
            .remote
            .access_key_env
            .as_ref()
            .map(|name| {
                std::env::var(name)
                    .map_err(|_| invalid("configured remote access key is unavailable"))
            })
            .transpose()?;
        self.prepare_with_sources(
            config,
            plan,
            HostCredentials {
                provider_keys,
                remote_access_key,
            },
            credential_sources,
        )
        .await
    }
    /// Override private inputs for this candidate only. The bound production
    /// reload preparer still reads the configured environment sources. An
    /// embedding with another credential source binds its own preparer before
    /// Host construction through PreparedHostConfiguration::with_preparer.
    pub async fn prepare_with_credentials(
        &self,
        config: HostConfig,
        credentials: HostCredentials,
    ) -> Result<PreparedHostConfiguration, Fault> {
        let plan = config.validate_candidate()?;
        self.prepare_with_sources(config, plan, credentials, BTreeMap::new())
            .await
    }

    async fn prepare_with_sources(
        &self,
        config: HostConfig,
        plan: crate::config::ExtensionPlan,
        credentials: HostCredentials,
        credential_sources: BTreeMap<String, ModelCredentialSource>,
    ) -> Result<PreparedHostConfiguration, Fault> {
        if self.automation_dispatcher.is_none() && config.automation_grants().next().is_some() {
            return Err(invalid(
                "automation extension grants require an automation dispatcher",
            ));
        }
        let mut extensions = self.extensions.candidate(&config)?;
        let launched = extensions
            .launch_processes(&config, &plan, &self.environment)
            .await;
        let processes = extensions.pending_processes();
        let result = match launched {
            Ok(()) => {
                self.assemble(config, plan, credentials, credential_sources, extensions)
                    .await
            }
            Err(error) => Err(error),
        };
        match result {
            Ok(mut candidate) => {
                if let Some(dispatcher) = &self.automation_dispatcher {
                    candidate = candidate.with_automation_dispatcher(dispatcher.clone());
                }
                candidate.environment = self.environment.clone();
                if let Some(processes) = processes {
                    for process in &processes.instances {
                        candidate = candidate.with_extension_instance(process.clone());
                    }
                    candidate.pending_processes = Some(processes);
                }
                Ok(candidate)
            }
            Err(fault) => {
                if let Some(processes) = processes {
                    processes.abort().await?;
                }
                Err(fault)
            }
        }
    }

    async fn assemble(
        &self,
        config: HostConfig,
        plan: crate::config::ExtensionPlan,
        mut credentials: HostCredentials,
        credential_sources: BTreeMap<String, ModelCredentialSource>,
        extensions: ExtensionRegistry,
    ) -> Result<PreparedHostConfiguration, Fault> {
        let scopes = Arc::clone(&self.scopes);
        let preparer = Arc::new(self.clone());
        let workspaces = Arc::clone(&self.workspaces);
        let hooks = extensions.hooks.clone();
        let team_tails = self.team_tails.clone();
        let session_prefixes = self.session_prefixes.clone();
        tokio::task::spawn_blocking(move || {
            let mut networks: BTreeMap<String, Result<OutboundTransport, Fault>> = BTreeMap::new();
            networks.insert(
                DIRECT_NETWORK.to_owned(),
                Ok(prepare_network(&config, DIRECT_NETWORK)?),
            );
            let mut prepared_providers = BTreeMap::new();
            for (name, provider) in &config.providers {
                if let ProviderApi::Extension(id) = &provider.api {
                    prepared_providers.insert(
                        name.as_str(),
                        PreparedProvider::Extension(extensions.model_provider(id)?),
                    );
                    continue;
                }
                if let Some(source) = provider.api.required_agent_source() {
                    if !extensions.dormant_source(&source) {
                        extensions
                            .require(&source)
                            .map_err(|e| invalid(format!("provider {name}: {}", e.message())))?;
                    }
                    prepared_providers.insert(name.as_str(), PreparedProvider::External(source));
                    continue;
                }
                let key = credentials
                    .provider_keys
                    .remove(name)
                    .ok_or_else(|| invalid(format!("provider {name} credential is missing")))?;
                let endpoint = provider
                    .endpoint()
                    .ok_or_else(|| invalid(format!("provider {name} has an invalid baseurl")))?;
                let network_name = config
                    .effective_provider_network(provider)
                    .ok_or_else(|| invalid("expected HTTP provider"))?
                    .to_owned();
                let transport = match networks.get(&network_name) {
                    Some(Ok(transport)) => transport.clone(),
                    Some(Err(fault)) => return Err(fault.clone()),
                    None => {
                        let built = prepare_network(&config, &network_name)?;
                        networks.insert(network_name.clone(), Ok(built.clone()));
                        built
                    }
                };
                let headers = prepare_provider_headers(&config, name, provider)?;
                prepared_providers.insert(
                    name.as_str(),
                    PreparedProvider::Http {
                        api: provider.api.clone(),
                        endpoint,
                        key,
                        headers,
                        transport,
                        network_name,
                        request_timeout: provider.request_timeout_ms.map(Duration::from_millis),
                    },
                );
            }
            if !credentials.provider_keys.is_empty() {
                return Err(invalid("credentials include an unconfigured provider name"));
            }
            let mut models = BTreeMap::new();
            let mut replay_origins = BTreeMap::new();
            let mut http_model_providers = BTreeMap::new();
            let mut default_networks = BTreeMap::new();
            for settings in &config.models {
                let provider = prepared_providers
                    .get(settings.provider.as_str())
                    .ok_or_else(|| {
                        invalid(format!(
                            "model {} references unknown provider {:?}",
                            settings.model, settings.provider
                        ))
                    })?;
                let descriptor = ModelDescriptor::new(
                    settings.model.clone(),
                    settings.context_window,
                    settings.supported_reasoning.iter().copied().collect(),
                    settings.supports_tools,
                )
                .map_err(|_| invalid("model capabilities are invalid"))?;
                let usage_source = ModelUsageSource {
                    provider: settings.provider.clone(),
                    credential: credential_sources
                        .get(&settings.provider)
                        .cloned()
                        .unwrap_or(ModelCredentialSource::External),
                };
                let (model, network_name) = match provider {
                    PreparedProvider::Extension(factory) => (
                        PreparedModel::bind_extension(
                            factory.as_ref(),
                            &settings.provider_model,
                            descriptor,
                            usage_source,
                        )?,
                        None,
                    ),
                    PreparedProvider::External(source) => (
                        PreparedModel::External {
                            source: source.clone(),
                            descriptor,
                            provider: settings.provider.clone(),
                            provider_model: settings.provider_model.clone(),
                        },
                        None,
                    ),
                    PreparedProvider::Http {
                        api: ProviderApi::ChatCompletions,
                        endpoint,
                        key,
                        headers,
                        transport,
                        network_name,
                        request_timeout,
                    } => {
                        let mut connection = OpenAiChatConfig::new(
                            endpoint.clone(),
                            settings.provider_model.clone(),
                            descriptor,
                        );
                        connection.request_timeout = *request_timeout;
                        connection.outbound = Some(transport.clone());
                        connection.headers = headers.clone();
                        let built = OpenAiChatModel::new(connection, key.clone())
                            .map(|model| {
                                PreparedModel::Chat(Arc::new(model.with_usage_source(usage_source)))
                            })
                            .map_err(|error| {
                                invalid(format!("model {}: {error}", settings.model))
                            })?;
                        (built, Some(network_name.clone()))
                    }
                    PreparedProvider::Http {
                        api: ProviderApi::Responses,
                        endpoint,
                        key,
                        headers,
                        transport,
                        network_name,
                        request_timeout,
                    } => {
                        let mut connection = OpenAiResponsesConfig::new(
                            endpoint.clone(),
                            settings.provider_model.clone(),
                            descriptor,
                        );
                        connection.request_timeout = *request_timeout;
                        connection.use_websocket = config.effective_model_stream(settings)
                            == Some(crate::ResponsesStream::Wss);
                        connection.web_search = match settings.web_search {
                            Some(WebSearchMode::Live) => Some(true),
                            Some(WebSearchMode::Cached) => Some(false),
                            Some(WebSearchMode::Off) | None => None,
                        };
                        connection.outbound = Some(transport.clone());
                        connection.headers = headers.clone();
                        let built = OpenAiResponsesModel::new(connection, key.clone())
                            .map(|model| {
                                PreparedModel::Responses(Arc::new(
                                    model.with_usage_source(usage_source),
                                ))
                            })
                            .map_err(|error| {
                                invalid(format!("model {}: {error}", settings.model))
                            })?;
                        (built, Some(network_name.clone()))
                    }
                    PreparedProvider::Http { .. } => {
                        unreachable!("external agents do not use HTTP providers")
                    }
                };
                if let Some(network_name) = network_name {
                    http_model_providers.insert(settings.model.clone(), settings.provider.clone());
                    default_networks.insert(settings.model.clone(), network_name);
                }
                if let Some(origin) =
                    provider.replay_origin(&settings.provider, &settings.provider_model)
                {
                    replay_origins.insert(settings.model.clone(), origin);
                }
                models.insert(settings.model.clone(), model);
            }
            // Prepare all declared network profiles so runtime `network.select`
            // can switch providers without reloading config. Unreferenced
            // profiles with unset optional env vars retain their preparation
            // error for `network.list` and reject selection cleanly.
            for name in config.network.keys() {
                if !networks.contains_key(name) {
                    let result = prepare_network(&config, name);
                    if config.default_network.as_deref() == Some(name.as_str()) {
                        let transport = result?;
                        networks.insert(name.clone(), Ok(transport));
                    } else {
                        networks.insert(name.clone(), result);
                    }
                }
            }
            let access_key = credentials.remote_access_key;
            let models = Arc::new(super::model::ModelCatalog::new(models));
            let extensions = Arc::new(extensions);
            let resources = Arc::new(ProductionResources {
                workspaces,
                models,
                replay_origins,
                http_model_providers,
                default_networks,
                networks,
                network_overrides: std::sync::Mutex::new(BTreeMap::new()),
                model_variants: std::sync::Mutex::new(BTreeMap::new()),
                scopes,
                enabled: config.tools.iter().map(|tool| tool.name.clone()).collect(),
                prompts: Arc::new(config.prompts.clone()),
                model_retries: config.model_retries,
                extensions: Arc::clone(&extensions),
                team_tails,
                session_prefixes,
            });
            let selected_specs = super::effective_tool_names(
                &config.tools,
                config.models.iter().any(|m| m.supports_tools),
                resources.as_ref(),
            )
            .into_iter()
            .map(|name| {
                ProductionResources::tool_spec(&extensions, name)
                    .ok_or_else(|| invalid(format!("tool {name} is not registered")))
            })
            .collect::<Result<_, _>>()?;
            let candidate = PreparedHostConfiguration::from_validated(
                config,
                plan,
                resources,
                selected_specs,
                access_key,
                Some(extensions),
            )?;
            Ok(candidate.with_hooks(hooks)?.with_preparer(preparer))
        })
        .await
        .map_err(|_| invalid("resource preparation worker did not finish"))?
    }
}

impl HostConfigurationPreparer for HostResourceBuilder {
    fn prepare(&self, config: HostConfig) -> HostConfigurationFuture<'_> {
        Box::pin(HostResourceBuilder::prepare(self, config))
    }
}

#[cfg(test)]
#[path = "production_concurrency_tests.rs"]
mod production_concurrency_tests;
