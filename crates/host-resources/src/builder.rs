//! Prepare immutable Host resource candidates outside owner locks.
//! One builder shares the compiled tool registry and weak Workspace bindings
//! across reloads; only explicitly configured credential sources are read.
use crate::{
    resolver::{PreparedModel, ProductionResources, reasoning},
    workspaces::WorkspaceBindings,
};
use minicore_host_core::{
    DIRECT_NETWORK, DollarValue, HeaderStringSource, HeaderValueSource, HostConfig,
    HostConfigurationFuture, HostConfigurationPreparer, ModelHeaderEntry, OpenAiModelApi,
    OpenAiModelSettings, OpenAiWebSearch, PreparedHostConfiguration, parse_dollar_value,
};
use minicore_host_protocol::{Fault, FaultKind};
use minicore_host_provider::{
    CustomHeaders, DEFAULT_CONNECT_TIMEOUT, OpenAiChatConfig, OpenAiChatModel,
    OpenAiResponsesConfig, OpenAiResponsesModel, OutboundConfig, OutboundTransport, SecretApiKey,
};
use minicore_host_runtime::model::ModelDescriptor;
use minicore_host_tools::{ScopeManager, ToolRegistry};
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};

/// The deployment's statically compiled registry. Keep one builder across
/// reloads: agent-tool delegation scopes remain owned across public Turns.
#[derive(Clone)]
pub struct HostResourceBuilder {
    tools: Arc<ToolRegistry>,
    workspaces: Arc<WorkspaceBindings>,
}
/// Explicit private inputs, for embedding and isolated tests. Never serialized.
pub struct HostCredentials {
    pub model_keys: BTreeMap<minicore_host_protocol::ModelRef, SecretApiKey>,
    pub network_access_key: Option<String>,
}
impl std::fmt::Debug for HostCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HostCredentials([REDACTED])")
    }
}

impl HostResourceBuilder {
    pub fn new(tools: Arc<ToolRegistry>) -> Self {
        Self {
            tools,
            workspaces: Arc::default(),
        }
    }
    pub fn builtins() -> Result<Self, Fault> {
        let mut tools = ToolRegistry::new();
        tools.register_agent_tool(ScopeManager::new())?;
        tools.register_local_tools()?;
        Ok(Self::new(Arc::new(tools)))
    }
    /// Explicitly read only the credential environment names in this candidate.
    /// Calling this method does not apply the result to any Host.
    pub async fn prepare(&self, config: HostConfig) -> Result<PreparedHostConfiguration, Fault> {
        config.validate()?;
        let mut model_keys = BTreeMap::new();
        for model in &config.models {
            model_keys.insert(
                model.model.clone(),
                match config.inline_model_keys.get(&model.model) {
                    Some(value) => SecretApiKey::new(value),
                    None => SecretApiKey::from_env(&model.api_key_env),
                }
                .map_err(|error| invalid(format!("model {}: {error}", model.model)))?,
            );
        }
        let network_access_key = config
            .remote
            .access_key_env
            .as_ref()
            .map(|name| {
                std::env::var(name)
                    .map_err(|_| invalid("configured remote access key is unavailable"))
            })
            .transpose()?;
        self.prepare_with_credentials(
            config,
            HostCredentials {
                model_keys,
                network_access_key,
            },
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
        mut credentials: HostCredentials,
    ) -> Result<PreparedHostConfiguration, Fault> {
        config.validate()?;
        let tools = Arc::clone(&self.tools);
        let preparer = Arc::new(self.clone());
        let workspaces = Arc::clone(&self.workspaces);
        tokio::task::spawn_blocking(move || {
            let mut selected_specs = Vec::new();
            for selection in &config.tools {
                let spec = tools.spec(&selection.name).ok_or_else(|| {
                    invalid(format!(
                        "tool {} is not statically registered",
                        selection.name
                    ))
                })?;
                selected_specs.push(spec.clone());
            }
            let mut outbounds: BTreeMap<String, Result<OutboundTransport, Fault>> = BTreeMap::new();
            outbounds.insert(
                DIRECT_NETWORK.to_owned(),
                Ok(prepare_outbound(&config, DIRECT_NETWORK)?),
            );
            let mut models = BTreeMap::new();
            let mut model_providers = BTreeMap::new();
            let mut default_outbounds = BTreeMap::new();
            for settings in &config.models {
                let descriptor = ModelDescriptor::new(
                    settings
                        .model
                        .as_str()
                        .parse()
                        .map_err(|_| invalid("model reference is invalid"))?,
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
                let key = credentials
                    .model_keys
                    .remove(&settings.model)
                    .ok_or_else(|| {
                        invalid(format!("model {} credential is missing", settings.model))
                    })?;
                let outbound_name = config.effective_network(settings);
                let outbound = match outbounds.get(outbound_name) {
                    Some(Ok(transport)) => transport.clone(),
                    Some(Err(fault)) => return Err(fault.clone()),
                    None => {
                        let built = prepare_outbound(&config, outbound_name)?;
                        outbounds.insert(outbound_name.to_owned(), Ok(built.clone()));
                        built
                    }
                };
                let headers = prepare_model_headers(&config, settings)?;
                let timeout = settings.request_timeout_ms.map(Duration::from_millis);
                let model = match settings.api {
                    OpenAiModelApi::ChatCompletions => {
                        let mut connection = OpenAiChatConfig::new(
                            settings.endpoint.clone(),
                            settings.provider_model.clone(),
                            descriptor,
                        );
                        connection.request_timeout = timeout;
                        connection.outbound = Some(outbound);
                        connection.headers = headers;
                        OpenAiChatModel::new(connection, key)
                            .map(|model| PreparedModel::Chat(Arc::new(model)))
                    }
                    OpenAiModelApi::Responses => {
                        let mut connection = OpenAiResponsesConfig::new(
                            settings.endpoint.clone(),
                            settings.provider_model.clone(),
                            descriptor,
                        );
                        connection.request_timeout = timeout;
                        connection.prefer_websocket = settings
                            .stream
                            .is_some_and(|mode| mode == minicore_host_core::ResponsesStream::Wss);
                        connection.web_search = settings
                            .web_search
                            .map(|mode| mode == OpenAiWebSearch::Live);
                        connection.outbound = Some(outbound);
                        connection.headers = headers;
                        OpenAiResponsesModel::new(connection, key)
                            .map(|model| PreparedModel::Responses(Arc::new(model)))
                    }
                }
                .map_err(|error| invalid(format!("model {}: {error}", settings.model)))?;
                model_providers.insert(settings.model.clone(), settings.provider.clone());
                default_outbounds.insert(settings.model.clone(), outbound_name.to_owned());
                models.insert(settings.model.clone(), model);
            }
            if !credentials.model_keys.is_empty() {
                return Err(invalid(
                    "credentials include an unconfigured model reference",
                ));
            }
            // Prepare all declared network profiles so runtime `network.select`
            // can switch providers or Host traffic without reloading config.
            // Unreferenced profiles with unset optional env vars retain their
            // preparation error for `network.list` and reject selection cleanly.
            for name in config.network.keys() {
                if !outbounds.contains_key(name) {
                    let result = prepare_outbound(&config, name);
                    if config.default_network.as_deref() == Some(name.as_str()) {
                        let transport = result?;
                        outbounds.insert(name.clone(), Ok(transport));
                    } else {
                        outbounds.insert(name.clone(), result);
                    }
                }
            }
            let access_key = credentials.network_access_key;
            let resources = Arc::new(ProductionResources {
                workspaces,
                models,
                model_providers,
                default_outbounds,
                outbounds,
                network_overrides: std::sync::Mutex::new(Default::default()),
                model_variants: std::sync::Mutex::new(BTreeMap::new()),
                tools,
                enabled: config.tools.iter().map(|tool| tool.name.clone()).collect(),
                framework: config.instructions.clone(),
            });
            PreparedHostConfiguration::new(config, resources, selected_specs, access_key)
                .map(|candidate| candidate.with_preparer(preparer))
        })
        .await
        .map_err(|_| invalid("resource preparation worker did not finish"))?
    }
}

fn prepare_outbound(config: &HostConfig, name: &str) -> Result<OutboundTransport, Fault> {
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
        .inline_model_keys
        .outbound_proxy(name)
        .or(settings.proxy.as_deref())
    {
        None => None,
        Some(raw) => {
            let resolved = resolve_dollar_field(raw, &format!("outbound {name} proxy"))?;
            let trimmed = resolved.trim();
            if trimmed.is_empty() {
                return Err(invalid(format!("outbound {name}: proxy value is empty")));
            }
            Some(trimmed.to_owned())
        }
    };

    let no_proxy = match settings.no_proxy.as_deref() {
        None => None,
        Some(raw) => {
            let resolved = resolve_dollar_field(raw, &format!("outbound {name} no_proxy"))?;
            if resolved.chars().any(char::is_control) {
                return Err(invalid(format!(
                    "outbound {name}: no_proxy contains control characters"
                )));
            }
            let trimmed = resolved.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        }
    };

    let ca_pem = match settings.ca_cert_file.as_deref() {
        None => None,
        Some(raw) => {
            let resolved = resolve_dollar_field(raw, &format!("outbound {name} ca_cert_file"))?;
            let trimmed = resolved.trim();
            if trimmed.is_empty() || trimmed.contains('\0') || !Path::new(trimmed).is_absolute() {
                return Err(invalid(format!(
                    "outbound {name}: ca_cert_file must resolve to an absolute file path"
                )));
            }
            let bytes = std::fs::read(trimmed).map_err(|err| {
                invalid(format!(
                    "outbound {name}: cannot read ca_cert_file {trimmed}: {err}"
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
    .map_err(|err| invalid(format!("outbound {name}: {err}")))
}

fn prepare_model_headers(
    config: &HostConfig,
    settings: &OpenAiModelSettings,
) -> Result<CustomHeaders, Fault> {
    let mut headers = CustomHeaders::new();
    for entry in &settings.headers {
        match entry {
            ModelHeaderEntry::Pair { name, value } => {
                let resolved_name = match name {
                    HeaderStringSource::Literal(lit) => lit.clone(),
                    HeaderStringSource::Env(env) => std::env::var(env).map_err(|_| {
                        invalid(format!(
                            "model {}: header key environment variable {env} is unavailable",
                            settings.model
                        ))
                    })?,
                };
                let (resolved_value, sensitive) =
                    match value {
                        HeaderValueSource::Inline(index) => {
                            let lit = config.inline_model_keys.header_literal(*index).ok_or_else(
                                || {
                                    invalid(format!(
                                        "model {}: inline header value is unavailable",
                                        settings.model
                                    ))
                                },
                            )?;
                            (lit.to_owned(), false)
                        }
                        HeaderValueSource::Env(env) => {
                            let val = std::env::var(env).map_err(|_| {
                                invalid(format!(
                                    "model {}: header environment variable {env} is unavailable",
                                    settings.model
                                ))
                            })?;
                            (val, true)
                        }
                    };
                headers
                    .insert(&resolved_name, &resolved_value, sensitive)
                    .map_err(|err| invalid(format!("model {}: {err}", settings.model)))?;
            }
            ModelHeaderEntry::EnvLine { env } => {
                let line = std::env::var(env).map_err(|_| {
                    invalid(format!(
                        "model {}: header environment variable {env} is unavailable",
                        settings.model
                    ))
                })?;
                let (raw_name, raw_val) = line.split_once(':').ok_or_else(|| {
                    invalid(format!(
                        "model {}: header environment variable {env} must use \"Name: Value\" format",
                        settings.model
                    ))
                })?;
                headers
                    .insert(raw_name, raw_val, true)
                    .map_err(|err| invalid(format!("model {}: {err}", settings.model)))?;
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
