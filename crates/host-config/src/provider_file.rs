//! File declarations expand to the existing effective model catalog.
use crate::{
    DollarValue, HeaderStringSource, HeaderValueSource, HeadersConfig, InlineModelKeys,
    ModelHeaderEntry, NetworkProfile, OpenAiModelApi, OpenAiModelSettings, OpenAiWebSearch,
    ProviderSettings, ResponsesStream, invalid, is_valid_env_identifier, parse_dollar_value,
    validate_literal_header_name, validate_literal_header_value, validate_proxy_literal,
};
use minicore_host_protocol::{Fault, ModelRef, ReasoningPreference};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProviderFile {
    pub(crate) baseurl: String,
    pub(crate) api: OpenAiModelApi,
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
    pub(crate) web_search: Option<OpenAiWebSearch>,
}

pub(crate) struct ExpandedProviders {
    pub(crate) providers: BTreeMap<String, ProviderSettings>,
    pub(crate) models: Vec<OpenAiModelSettings>,
    pub(crate) inline_model_keys: InlineModelKeys,
}

pub(crate) fn expand(
    providers: &BTreeMap<String, ProviderFile>,
    models: Vec<ModelFile>,
    network: &mut BTreeMap<String, NetworkProfile>,
) -> Result<ExpandedProviders, Fault> {
    let mut keys = InlineModelKeys::default();

    for (name, profile) in network.iter_mut() {
        if let Some(raw_proxy) = profile.proxy.as_deref() {
            let trimmed = raw_proxy.trim();
            if let DollarValue::Literal(lit) = parse_dollar_value(trimmed)? {
                let mut url = validate_proxy_literal(&lit)
                    .map_err(|err| invalid(format!("network {name}: {err}")))?;
                if !url.username().is_empty() || url.password().is_some() {
                    keys.insert_outbound_proxy(name.clone(), Arc::<str>::from(lit.as_ref()));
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
    let mut expanded_providers = BTreeMap::new();
    for (name, provider) in providers {
        if name.is_empty() || name.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
            return Err(invalid("invalid provider name"));
        }
        let (env, literal) = match provider.api_key.strip_prefix('$') {
            Some(env_name) if is_valid_env_identifier(env_name) => (env_name.to_owned(), None),
            Some(_) => {
                return Err(invalid(format!(
                    "provider {name} has an invalid API key environment reference"
                )));
            }
            None if !provider.api_key.is_empty()
                && provider.api_key.bytes().all(|b| (0x21..=0x7e).contains(&b)) =>
            {
                (
                    String::new(),
                    Some(Arc::<str>::from(provider.api_key.as_str())),
                )
            }
            None => {
                return Err(invalid(format!(
                    "provider {name} has an invalid API key literal"
                )));
            }
        };
        if provider.stream.is_some() && provider.api != OpenAiModelApi::Responses {
            return Err(invalid(format!(
                "provider {name}: stream requires the Responses API"
            )));
        }
        if provider.request_timeout_ms == Some(0) {
            return Err(invalid(format!(
                "provider {name} has an invalid request timeout"
            )));
        }
        let endpoint = endpoint(&provider.baseurl, provider.api)
            .ok_or_else(|| invalid(format!("provider {name} has an invalid baseurl")))?;
        let mut headers = Vec::new();
        if let Some(decl) = &provider.headers {
            append_headers(&mut headers, &mut keys, decl, &format!("provider {name}"))?;
        }
        sanitized_providers.insert(
            name.clone(),
            ProviderSettings {
                baseurl: provider.baseurl.clone(),
                api: provider.api,
                api_key_env: env.clone(),
                stream: provider.stream,
                request_timeout_ms: provider.request_timeout_ms,
                network: provider.network.clone(),
                headers: headers.clone(),
            },
        );
        expanded_providers.insert(name.as_str(), (provider, endpoint, env, literal, headers));
    }

    let models = models
        .into_iter()
        .map(|model| {
            let (provider, endpoint, env, literal, headers) = expanded_providers
                .get(model.provider.as_str())
                .ok_or_else(|| {
                    invalid(format!(
                        "model {} references an unknown provider",
                        model.name
                    ))
                })?;
            if let Some(secret) = literal {
                keys.insert(model.name.clone(), Arc::clone(secret));
            }
            Ok(OpenAiModelSettings {
                model: model.name,
                provider: Some(model.provider),
                api: provider.api,
                endpoint: endpoint.clone(),
                provider_model: model.model,
                api_key_env: env.clone(),
                context_window: model.context_window,
                supported_reasoning: model.reasoning,
                default_reasoning: model.default_reasoning,
                supports_tools: model.supports_tools,
                request_timeout_ms: provider.request_timeout_ms,
                stream: provider.stream,
                web_search: model.web_search,
                network: provider.network.clone(),
                headers: headers.clone(),
            })
        })
        .collect::<Result<Vec<_>, Fault>>()?;
    Ok(ExpandedProviders {
        providers: sanitized_providers,
        models,
        inline_model_keys: keys,
    })
}

fn append_headers(
    out: &mut Vec<ModelHeaderEntry>,
    keys: &mut InlineModelKeys,
    decl: &HeadersConfig,
    scope: &str,
) -> Result<(), Fault> {
    match decl {
        HeadersConfig::Map(map) => {
            for (raw_name, raw_val) in map {
                let entry = parse_header_pair(raw_name, raw_val, keys, scope)?;
                push_or_overwrite_static(out, entry);
            }
        }
        HeadersConfig::List(list) => {
            for raw_item in list {
                let trimmed = raw_item.trim();
                if let Some((left, right)) = trimmed.split_once(':') {
                    let entry = parse_header_pair(left.trim(), right.trim(), keys, scope)?;
                    push_or_overwrite_static(out, entry);
                } else if !trimmed.starts_with("$$")
                    && let Some(env) = trimmed.strip_prefix('$')
                    && is_valid_env_identifier(env)
                {
                    out.push(ModelHeaderEntry::EnvLine {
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
    keys: &mut InlineModelKeys,
    scope: &str,
) -> Result<ModelHeaderEntry, Fault> {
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
            let index = keys.push_header_literal(trimmed);
            HeaderValueSource::Inline(index)
        }
    };
    Ok(ModelHeaderEntry::Pair { name, value })
}

fn push_or_overwrite_static(out: &mut Vec<ModelHeaderEntry>, entry: ModelHeaderEntry) {
    if let ModelHeaderEntry::Pair {
        name: HeaderStringSource::Literal(ref new_name),
        ..
    } = entry
        && let Some(pos) = out.iter().rposition(|existing| {
            matches!(
                existing,
                ModelHeaderEntry::Pair {
                    name: HeaderStringSource::Literal(old_name),
                    ..
                } if old_name.eq_ignore_ascii_case(new_name)
            )
        })
        && out[pos + 1..].iter().all(|later| {
            matches!(
                later,
                ModelHeaderEntry::Pair {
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

fn endpoint(base: &str, api: OpenAiModelApi) -> Option<String> {
    let mut url = url::Url::parse(base).ok()?;
    let allowed = match url.scheme() {
        "https" => true,
        "http" => url.host().is_some_and(|host| match host {
            url::Host::Ipv4(ip) => ip.is_loopback(),
            url::Host::Ipv6(ip) => ip.is_loopback(),
            url::Host::Domain(_) => false,
        }),
        _ => false,
    };
    if !allowed
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let mut segments = url.path_segments_mut().ok()?;
    segments.pop_if_empty();
    match api {
        OpenAiModelApi::ChatCompletions => segments.extend(["chat", "completions"]),
        OpenAiModelApi::Responses => segments.push("responses"),
    };
    drop(segments);
    Some(url.into())
}
