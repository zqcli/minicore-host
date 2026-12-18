//! Prepare immutable Host resource candidates outside owner locks.
//! One builder shares the collaboration ScopeManager and weak Workspace
//! bindings across reloads; only explicitly configured credential sources are read.
use crate::extensions::ExtensionRegistry;
use crate::runtime_resources::{
    prompt::{SessionPrefixCache, TeamTailRegistry},
    resolver::{PreparedModel, ProductionResources, reasoning},
    workspaces::WorkspaceBindings,
};
use crate::tools::ScopeManager;
use crate::{
    DIRECT_NETWORK, DollarValue, HeaderStringSource, HeaderValueSource, HostConfig,
    HostConfigurationFuture, HostConfigurationPreparer, PreparedHostConfiguration, ProviderApi,
    ProviderHeaderEntry, ProviderSettings, parse_dollar_value,
};
use minicore_host_protocol::{AgentSource, Fault, FaultKind, WebSearchMode};
use minicore_host_provider::{
    CustomHeaders, DEFAULT_CONNECT_TIMEOUT, OpenAiChatConfig, OpenAiChatModel,
    OpenAiResponsesConfig, OpenAiResponsesModel, OutboundConfig, OutboundTransport, SecretApiKey,
};
use minicore_host_runtime::model::{ModelCredentialSource, ModelDescriptor, ModelUsageSource};
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};

/// The deployment's statically compiled registry. Keep one builder across
/// reloads: agent-tool delegation scopes remain owned across public Turns.
#[derive(Clone)]
pub struct HostResourceBuilder {
    scopes: Arc<ScopeManager>,
    workspaces: Arc<WorkspaceBindings>,
    extensions: ExtensionRegistry,
    environment: crate::ToolEnvironmentExclusions,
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

impl HostResourceBuilder {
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
            scopes: ScopeManager::new(),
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
        config.validate()?;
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
        config.validate()?;
        self.prepare_with_sources(config, credentials, BTreeMap::new())
            .await
    }

    async fn prepare_with_sources(
        &self,
        config: HostConfig,
        credentials: HostCredentials,
        credential_sources: BTreeMap<String, ModelCredentialSource>,
    ) -> Result<PreparedHostConfiguration, Fault> {
        let mut extensions = self.extensions.candidate(&config)?;
        let launched = extensions
            .launch_processes(&config, &self.environment)
            .await;
        let processes = extensions.pending_processes();
        let result = match launched {
            Ok(()) => {
                self.assemble(config, credentials, credential_sources, extensions)
                    .await
            }
            Err(error) => Err(error),
        };
        match result {
            Ok(mut candidate) => {
                candidate.environment = self.environment.clone();
                if let Some(processes) = processes {
                    for process in &processes.instances {
                        candidate = candidate.with_extension_instance(process.clone(), None);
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
            let mut selected_specs = Vec::new();
            for selection in &config.tools {
                if extensions.dormant_tool(&selection.name) {
                    continue;
                }
                let spec = ProductionResources::tool_spec(&extensions, &selection.name)
                    .ok_or_else(|| invalid(format!("tool {} is not registered", selection.name)))?;
                selected_specs.push(spec);
            }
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
                let network_name = config.effective_provider_network(provider).to_owned();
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
            let mut model_providers = BTreeMap::new();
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
                    settings
                        .supported_reasoning
                        .iter()
                        .copied()
                        .map(reasoning)
                        .collect(),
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
                        DIRECT_NETWORK.to_owned(),
                    ),
                    PreparedProvider::External(source) => (
                        PreparedModel::External {
                            source: source.clone(),
                            descriptor,
                            provider: settings.provider.clone(),
                            provider_model: settings.provider_model.clone(),
                        },
                        DIRECT_NETWORK.to_owned(),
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
                        (built, network_name.clone())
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
                        (built, network_name.clone())
                    }
                    PreparedProvider::Http { .. } => {
                        unreachable!("external agents do not use HTTP providers")
                    }
                };
                model_providers.insert(settings.model.clone(), settings.provider.clone());
                default_networks.insert(settings.model.clone(), network_name);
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
            let resources = Arc::new(ProductionResources {
                workspaces,
                models,
                model_providers,
                default_networks,
                networks,
                network_overrides: std::sync::Mutex::new(BTreeMap::new()),
                model_variants: std::sync::Mutex::new(BTreeMap::new()),
                scopes,
                enabled: config.tools.iter().map(|tool| tool.name.clone()).collect(),
                prompts: config.prompts.clone(),
                model_retries: config.model_retries,
                extensions,
                team_tails,
                session_prefixes,
            });
            let candidate =
                PreparedHostConfiguration::new(config, resources, selected_specs, access_key)?;
            Ok(candidate.with_hooks(hooks)?.with_preparer(preparer))
        })
        .await
        .map_err(|_| invalid("resource preparation worker did not finish"))?
    }
}

fn prepare_network(config: &HostConfig, name: &str) -> Result<OutboundTransport, Fault> {
    if name == DIRECT_NETWORK {
        return OutboundTransport::direct()
            .map_err(|err| invalid(format!("network {DIRECT_NETWORK}: {err}")));
    }
    let settings = config.network.get(name).ok_or_else(|| {
        invalid(format!(
            "network profile {name:?} is not defined in network"
        ))
    })?;

    let proxy = match config
        .inline_secrets
        .network_proxy(name)
        .or(settings.proxy.as_deref())
    {
        None => None,
        Some(raw) => {
            let resolved = resolve_dollar_field(raw, &format!("network {name} proxy"))?;
            let trimmed = resolved.trim();
            if trimmed.is_empty() {
                return Err(invalid(format!("network {name}: proxy value is empty")));
            }
            Some(trimmed.to_owned())
        }
    };

    let no_proxy = match settings.no_proxy.as_deref() {
        None => None,
        Some(raw) => {
            let resolved = resolve_dollar_field(raw, &format!("network {name} no_proxy"))?;
            if resolved.chars().any(char::is_control) {
                return Err(invalid(format!(
                    "network {name}: no_proxy contains control characters"
                )));
            }
            let trimmed = resolved.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        }
    };

    let ca_pem = match settings.ca_cert_file.as_deref() {
        None => None,
        Some(raw) => {
            let resolved = resolve_dollar_field(raw, &format!("network {name} ca_cert_file"))?;
            let trimmed = resolved.trim();
            if trimmed.is_empty() || trimmed.contains('\0') || !Path::new(trimmed).is_absolute() {
                return Err(invalid(format!(
                    "network {name}: ca_cert_file must resolve to an absolute file path"
                )));
            }
            let bytes = std::fs::read(trimmed).map_err(|err| {
                invalid(format!(
                    "network {name}: cannot read ca_cert_file {trimmed}: {err}"
                ))
            })?;
            Some(bytes)
        }
    };

    let connect_timeout = settings
        .connect_timeout_ms
        .map(Duration::from_millis)
        .unwrap_or(DEFAULT_CONNECT_TIMEOUT);

    OutboundTransport::new(OutboundConfig {
        proxy,
        no_proxy,
        ca_pem,
        connect_timeout,
        system_certs: true,
    })
    .map(|transport| transport.with_name(name))
    .map_err(|err| invalid(format!("network {name}: {err}")))
}

fn prepare_provider_headers(
    config: &HostConfig,
    provider_name: &str,
    provider: &ProviderSettings,
) -> Result<CustomHeaders, Fault> {
    let mut headers = CustomHeaders::new();
    for entry in &provider.headers {
        match entry {
            ProviderHeaderEntry::Pair { name, value } => {
                let resolved_name = match name {
                    HeaderStringSource::Literal(lit) => lit.clone(),
                    HeaderStringSource::Env(env) => std::env::var(env).map_err(|_| {
                        invalid(format!(
                            "provider {provider_name}: header key environment variable {env} is unavailable"
                        ))
                    })?,
                };
                let (resolved_value, sensitive) = match value {
                    HeaderValueSource::Inline(index) => {
                        let lit = config.inline_secrets.header_literal(*index).ok_or_else(
                            || {
                                invalid(format!(
                                    "provider {provider_name}: inline header value is unavailable"
                                ))
                            },
                        )?;
                        (lit.to_owned(), false)
                    }
                    HeaderValueSource::Env(env) => {
                        let val = std::env::var(env).map_err(|_| {
                            invalid(format!(
                                "provider {provider_name}: header environment variable {env} is unavailable"
                            ))
                        })?;
                        (val, true)
                    }
                };
                headers
                    .insert(&resolved_name, &resolved_value, sensitive)
                    .map_err(|err| invalid(format!("provider {provider_name}: {err}")))?;
            }
            ProviderHeaderEntry::EnvLine { env } => {
                let line = std::env::var(env).map_err(|_| {
                    invalid(format!(
                        "provider {provider_name}: header environment variable {env} is unavailable"
                    ))
                })?;
                let (raw_name, raw_val) = line.split_once(':').ok_or_else(|| {
                    invalid(format!(
                        "provider {provider_name}: header environment variable {env} must use \"Name: Value\" format"
                    ))
                })?;
                headers
                    .insert(raw_name, raw_val, true)
                    .map_err(|err| invalid(format!("provider {provider_name}: {err}")))?;
            }
        }
    }
    Ok(headers)
}

fn resolve_dollar_field(raw: &str, label: &str) -> Result<String, Fault> {
    match parse_dollar_value(raw.trim()).map_err(|err| invalid(format!("{label}: {err}")))? {
        DollarValue::Literal(lit) => Ok(lit.into_owned()),
        DollarValue::Env(env) => std::env::var(env).map_err(|_| {
            invalid(format!(
                "{label}: environment variable {env} is unavailable"
            ))
        }),
    }
}

impl HostConfigurationPreparer for HostResourceBuilder {
    fn prepare(&self, config: HostConfig) -> HostConfigurationFuture<'_> {
        Box::pin(HostResourceBuilder::prepare(self, config))
    }
}

fn invalid(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::HostConfigInvalid, message)
}

#[cfg(test)]
#[path = "production_concurrency_tests.rs"]
mod production_concurrency_tests;
