//! Resolve HTTP transport settings and headers for a prepared candidate.
use crate::config::invalid;
use crate::{
    DIRECT_NETWORK, DollarValue, HeaderStringSource, HeaderValueSource, HostConfig,
    ProviderHeaderEntry, ProviderSettings, parse_dollar_value,
};
use minicore_host_protocol::Fault;
use minicore_host_provider::{
    CustomHeaders, DEFAULT_CONNECT_TIMEOUT, OutboundConfig, OutboundTransport,
};
use std::{path::Path, time::Duration};

pub(super) fn prepare_network(config: &HostConfig, name: &str) -> Result<OutboundTransport, Fault> {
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
        .network_proxy(name, settings.proxy.as_deref())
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

pub(super) fn prepare_provider_headers(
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
                        (lit.to_owned(), true)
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
