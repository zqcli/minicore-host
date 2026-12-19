//! File declarations normalize directly into canonical provider & model settings.
use crate::config::{
    DollarValue, HeaderStringSource, HeaderValueSource, HeadersConfig, InlineSecrets,
    ModelSettings, NetworkProfile, ProviderApi, ProviderHeaderEntry, ProviderSettings,
    ResponsesStream, invalid, is_valid_env_identifier, parse_dollar_value,
    validate_provider_network, validate_proxy_literal,
};
use minicore_host_protocol::{Fault, ModelRef, ReasoningPreference, WebSearchMode};
use minicore_host_provider::{validate_http_header_name, validate_http_header_value};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProviderFile {
    #[serde(default)]
    pub(crate) baseurl: String,
    pub(crate) api: ProviderApi,
    #[serde(default)]
    pub(crate) api_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) stream: Option<ResponsesStream>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) request_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) network: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) headers: Option<HeadersConfig>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ModelFile {
    pub(crate) name: ModelRef,
    pub(crate) provider: String,
    pub(crate) model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) stream: Option<ResponsesStream>,
    pub(crate) context_window: u64,
    pub(crate) reasoning: Vec<ReasoningPreference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) default_reasoning: Option<ReasoningPreference>,
    pub(crate) supports_tools: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) web_search: Option<WebSearchMode>,
}

pub(crate) struct ExpandedProviders {
    pub(crate) providers: BTreeMap<String, ProviderSettings>,
    pub(crate) models: Vec<ModelSettings>,
    pub(crate) inline_secrets: InlineSecrets,
}

pub(crate) fn expand(
    providers: &BTreeMap<String, ProviderFile>,
    models: Vec<ModelFile>,
    network: &mut BTreeMap<String, NetworkProfile>,
) -> Result<ExpandedProviders, Fault> {
    let mut secrets = InlineSecrets::default();
    redact_network_proxies(network, &mut secrets)?;

    let sanitized_providers = providers
        .iter()
        .map(|(name, provider)| {
            provider
                .to_settings(name, &mut secrets)
                .map(|settings| (name.clone(), settings))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;

    let models = models.into_iter().map(ModelFile::into_settings).collect();
    Ok(ExpandedProviders {
        providers: sanitized_providers,
        models,
        inline_secrets: secrets,
    })
}

fn redact_network_proxies(
    network: &mut BTreeMap<String, NetworkProfile>,
    secrets: &mut InlineSecrets,
) -> Result<(), Fault> {
    for (name, profile) in network.iter_mut() {
        let Some(raw_proxy) = profile.proxy.as_deref() else {
            continue;
        };
        if let DollarValue::Literal(lit) = parse_dollar_value(raw_proxy.trim())
            .map_err(|err| invalid(format!("network {name}: proxy: {}", err.message())))?
        {
            let mut url = validate_proxy_literal(&lit)
                .map_err(|err| invalid(format!("network {name}: {err}")))?;
            if !url.username().is_empty() || url.password().is_some() {
                url.set_username("")
                    .and_then(|()| url.set_password(None))
                    .map_err(|()| {
                        invalid(format!("network {name}: cannot strip proxy credentials"))
                    })?;
                let mut redacted = String::from(url);
                if !lit.ends_with('/') && redacted.ends_with('/') {
                    redacted.pop();
                }
                secrets.insert_network_proxy(name.clone(), redacted.clone(), lit.into_owned());
                profile.proxy = Some(redacted);
            }
        }
    }
    Ok(())
}

impl ProviderFile {
    fn to_settings(
        &self,
        name: &str,
        secrets: &mut InlineSecrets,
    ) -> Result<ProviderSettings, Fault> {
        validate_provider_network(
            &self.api,
            name,
            self.network.as_deref(),
            self.request_timeout_ms,
        )?;
        let api_key_env = resolve_provider_api_key(name, &self.api, &self.api_key, secrets)?;
        let mut headers = Vec::new();
        if let Some(decl) = &self.headers {
            append_headers(&mut headers, secrets, decl, &format!("provider {name:?}"))?;
        }
        Ok(ProviderSettings {
            baseurl: self.baseurl.clone(),
            api: self.api.clone(),
            api_key_env,
            stream: self.stream,
            request_timeout_ms: self.request_timeout_ms,
            network: self.network.clone(),
            headers,
        })
    }
}

impl ModelFile {
    fn into_settings(self) -> ModelSettings {
        ModelSettings {
            model: self.name,
            provider: self.provider,
            provider_model: self.model,
            stream: self.stream,
            context_window: self.context_window,
            supported_reasoning: self.reasoning,
            default_reasoning: self.default_reasoning,
            supports_tools: self.supports_tools,
            web_search: self.web_search,
        }
    }
}

fn resolve_provider_api_key(
    name: &str,
    api: &ProviderApi,
    api_key: &str,
    secrets: &mut InlineSecrets,
) -> Result<String, Fault> {
    if !api.uses_http() {
        if !api_key.is_empty() {
            return Err(invalid(format!(
                "provider {name:?}: non-HTTP provider does not accept api_key"
            )));
        }
        return Ok(String::new());
    }
    match api_key.strip_prefix('$') {
        Some(env_name) if is_valid_env_identifier(env_name) => Ok(env_name.to_owned()),
        Some(_) => Err(invalid(format!(
            "provider {name:?} has an invalid API key environment reference"
        ))),
        None if !api_key.is_empty() && api_key.bytes().all(|b| (0x21..=0x7e).contains(&b)) => {
            secrets.insert_provider_key(name.to_owned(), Arc::<str>::from(api_key));
            Ok(String::new())
        }
        None => Err(invalid(format!(
            "provider {name:?} has an invalid API key literal"
        ))),
    }
}

fn append_headers(
    out: &mut Vec<ProviderHeaderEntry>,
    secrets: &mut InlineSecrets,
    decl: &HeadersConfig,
    scope: &str,
) -> Result<(), Fault> {
    match decl {
        HeadersConfig::Map(map) => {
            for (raw_name, raw_val) in map {
                let entry = parse_header_pair(raw_name, raw_val, secrets, scope)?;
                push_or_overwrite_static(out, entry);
            }
        }
        HeadersConfig::List(list) => {
            for raw_item in list {
                let trimmed = raw_item.trim();
                if let Some((left, right)) = trimmed.split_once(':') {
                    let entry = parse_header_pair(left.trim(), right.trim(), secrets, scope)?;
                    push_or_overwrite_static(out, entry);
                } else if !trimmed.starts_with("$$")
                    && let Some(env) = trimmed.strip_prefix('$')
                    && is_valid_env_identifier(env)
                {
                    out.push(ProviderHeaderEntry::EnvLine {
                        env: env.to_owned(),
                    });
                } else {
                    return Err(invalid(format!(
                        "{scope}: header list entry must be \"Name: Value\" or \"$ENV_VAR\""
                    )));
                }
            }
        }
    }
    Ok(())
}

fn parse_header_pair(
    raw_name: &str,
    raw_val: &str,
    secrets: &mut InlineSecrets,
    scope: &str,
) -> Result<ProviderHeaderEntry, Fault> {
    let name = match parse_dollar_value(raw_name.trim())
        .map_err(|err| invalid(format!("{scope}: header name: {}", err.message())))?
    {
        DollarValue::Env(env) => HeaderStringSource::Env(env.to_owned()),
        DollarValue::Literal(lit) => {
            let trimmed = lit.trim();
            validate_http_header_name(trimmed).map_err(|err| invalid(format!("{scope}: {err}")))?;
            HeaderStringSource::Literal(trimmed.to_owned())
        }
    };
    let value = match parse_dollar_value(raw_val.trim())
        .map_err(|err| invalid(format!("{scope}: header value: {}", err.message())))?
    {
        DollarValue::Env(env) => HeaderValueSource::Env(env.to_owned()),
        DollarValue::Literal(lit) => {
            let trimmed = lit.trim();
            validate_http_header_value(trimmed)
                .map_err(|err| invalid(format!("{scope}: {err}")))?;
            let index = secrets.push_header_literal(trimmed);
            HeaderValueSource::Inline(index)
        }
    };
    Ok(ProviderHeaderEntry::Pair { name, value })
}

fn push_or_overwrite_static(out: &mut Vec<ProviderHeaderEntry>, entry: ProviderHeaderEntry) {
    if let ProviderHeaderEntry::Pair {
        name: HeaderStringSource::Literal(ref new_name),
        ..
    } = entry
        && let Some(pos) = out.iter().rposition(|existing| {
            matches!(
                existing,
                ProviderHeaderEntry::Pair {
                    name: HeaderStringSource::Literal(old_name),
                    ..
                } if old_name.eq_ignore_ascii_case(new_name)
            )
        })
        && out[pos + 1..].iter().all(|later| {
            matches!(
                later,
                ProviderHeaderEntry::Pair {
                    name: HeaderStringSource::Literal(_),
                    ..
                }
            )
        })
    {
        out[pos] = entry;
        return;
    }
    out.push(entry);
}
