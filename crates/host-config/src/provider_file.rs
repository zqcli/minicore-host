//! File declarations normalize directly into canonical provider & model settings.
use crate::{
    DollarValue, HeaderStringSource, HeaderValueSource, HeadersConfig, InlineSecrets,
    ModelSettings, NetworkProfile, ProviderApi, ProviderHeaderEntry, ProviderSettings,
    ResponsesStream, invalid, is_valid_env_identifier, parse_dollar_value, provider_endpoint,
    validate_literal_header_name, validate_literal_header_value, validate_proxy_literal,
};
use minicore_host_protocol::{Fault, ModelRef, ReasoningPreference, WebSearchMode};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProviderFile {
    pub(crate) baseurl: String,
    pub(crate) api: ProviderApi,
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

    for (name, profile) in network.iter_mut() {
        if let Some(raw_proxy) = profile.proxy.as_deref() {
            let trimmed = raw_proxy.trim();
            if let DollarValue::Literal(lit) = parse_dollar_value(trimmed)? {
                let mut url = validate_proxy_literal(&lit)
                    .map_err(|err| invalid(format!("network {name}: {err}")))?;
                if !url.username().is_empty() || url.password().is_some() {
                    secrets.insert_network_proxy(name.clone(), Arc::<str>::from(lit.as_ref()));
                    let _ = url.set_password(None);
                    let _ = url.set_username("REDACTED");
                    let mut redacted = String::from(url);
                    if !lit.ends_with('/') && redacted.ends_with('/') {
                        redacted.pop();
                    }
                    profile.proxy = Some(redacted);
                }
            }
        }
    }

    let mut sanitized_providers = BTreeMap::new();
    for (name, provider) in providers {
        if name.is_empty() || name.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
            return Err(invalid("invalid provider name"));
        }
        let env = match provider.api_key.strip_prefix('$') {
            Some(env_name) if is_valid_env_identifier(env_name) => env_name.to_owned(),
            Some(_) => {
                return Err(invalid(format!(
                    "provider {name} has an invalid API key environment reference"
                )));
            }
            None if !provider.api_key.is_empty()
                && provider.api_key.bytes().all(|b| (0x21..=0x7e).contains(&b)) =>
            {
                secrets
                    .insert_provider_key(name.clone(), Arc::<str>::from(provider.api_key.as_str()));
                String::new()
            }
            None => {
                return Err(invalid(format!(
                    "provider {name} has an invalid API key literal"
                )));
            }
        };
        if provider.stream.is_some() && !provider.api.supports_stream_transport() {
            return Err(invalid(format!(
                "provider {name}: stream requires a provider protocol that supports selectable stream transport"
            )));
        }
        if provider.request_timeout_ms == Some(0) {
            return Err(invalid(format!(
                "provider {name} has an invalid request timeout"
            )));
        }
        if provider_endpoint(&provider.baseurl, provider.api).is_none() {
            return Err(invalid(format!("provider {name} has an invalid baseurl")));
        }
        let mut headers = Vec::new();
        if let Some(decl) = &provider.headers {
            append_headers(
                &mut headers,
                &mut secrets,
                decl,
                &format!("provider {name}"),
            )?;
        }
        sanitized_providers.insert(
            name.clone(),
            ProviderSettings {
                baseurl: provider.baseurl.clone(),
                api: provider.api,
                api_key_env: env,
                stream: provider.stream,
                request_timeout_ms: provider.request_timeout_ms,
                network: provider.network.clone(),
                headers,
            },
        );
    }

    let models = models
        .into_iter()
        .map(|model| {
            if !sanitized_providers.contains_key(model.provider.as_str()) {
                return Err(invalid(format!(
                    "model {} references an unknown provider",
                    model.name
                )));
            }
            Ok(ModelSettings {
                model: model.name,
                provider: model.provider,
                provider_model: model.model,
                context_window: model.context_window,
                supported_reasoning: model.reasoning,
                default_reasoning: model.default_reasoning,
                supports_tools: model.supports_tools,
                web_search: model.web_search,
            })
        })
        .collect::<Result<Vec<_>, Fault>>()?;
    Ok(ExpandedProviders {
        providers: sanitized_providers,
        models,
        inline_secrets: secrets,
    })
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
        .map_err(|err| invalid(format!("{scope}: {err}")))?
    {
        DollarValue::Env(env) => HeaderStringSource::Env(env.to_owned()),
        DollarValue::Literal(lit) => {
            let trimmed = lit.trim();
            validate_literal_header_name(trimmed)
                .map_err(|err| invalid(format!("{scope}: {err}")))?;
            HeaderStringSource::Literal(trimmed.to_owned())
        }
    };
    let value = match parse_dollar_value(raw_val.trim())
        .map_err(|err| invalid(format!("{scope}: {err}")))?
    {
        DollarValue::Env(env) => HeaderValueSource::Env(env.to_owned()),
        DollarValue::Literal(lit) => {
            let trimmed = lit.trim();
            validate_literal_header_value(trimmed)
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
