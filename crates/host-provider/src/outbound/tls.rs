use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    path::Path,
};

use percent_encoding::percent_decode_str;
use reqwest::Url;
use tokio_rustls::rustls::{
    RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};

use crate::ProviderConfigError;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ProxyScheme {
    Http,
    Https,
    Socks5,
    Socks5h,
}

#[derive(Clone)]
pub(super) struct ParsedProxy {
    pub scheme: ProxyScheme,
    pub host: String,
    pub port: u16,
    pub auth: Option<(String, String)>,
}

impl ParsedProxy {
    pub(super) fn from_url(url: &Url) -> Result<Self, ProviderConfigError> {
        let scheme = match url.scheme() {
            "http" => ProxyScheme::Http,
            "https" => ProxyScheme::Https,
            "socks5" => ProxyScheme::Socks5,
            "socks5h" => ProxyScheme::Socks5h,
            _ => return Err(ProviderConfigError::InvalidProxy),
        };
        if url.query().is_some() || url.fragment().is_some() || !matches!(url.path(), "" | "/") {
            return Err(ProviderConfigError::InvalidProxy);
        }
        let host = url
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or(ProviderConfigError::InvalidProxy)?
            .trim_matches(['[', ']'])
            .to_owned();
        let port = url
            .port()
            .or(match scheme {
                ProxyScheme::Http => Some(80),
                ProxyScheme::Https => Some(443),
                ProxyScheme::Socks5 | ProxyScheme::Socks5h => Some(1080),
            })
            .ok_or(ProviderConfigError::InvalidProxy)?;

        let auth = if !url.username().is_empty() || url.password().is_some() {
            let user = percent_decode_str(url.username())
                .decode_utf8()
                .map_err(|_| ProviderConfigError::InvalidProxy)?
                .into_owned();
            let pass = percent_decode_str(url.password().unwrap_or(""))
                .decode_utf8()
                .map_err(|_| ProviderConfigError::InvalidProxy)?
                .into_owned();
            if user.chars().any(char::is_control) || pass.chars().any(char::is_control) {
                return Err(ProviderConfigError::InvalidProxy);
            }
            if matches!(scheme, ProxyScheme::Socks5 | ProxyScheme::Socks5h)
                && (user.is_empty() || user.len() > 255 || pass.len() > 255)
            {
                return Err(ProviderConfigError::InvalidProxy);
            }
            Some((user, pass))
        } else {
            None
        };

        Ok(Self {
            scheme,
            host,
            port,
            auth,
        })
    }
}

/// Load OS native root certificates merged with bundled `webpki-roots` fallback
/// and an optional custom PEM CA certificate bundle file.
pub fn load_rustls_root_store(
    ca_pem_path: Option<&Path>,
) -> Result<RootCertStore, ProviderConfigError> {
    let ca_pem = ca_pem_path
        .map(std::fs::read)
        .transpose()
        .map_err(|_| ProviderConfigError::InvalidCaCertificate)?;
    build_root_store(true, ca_pem.as_deref())
}

/// Validate an explicit `http://`, `https://`, `socks5://`, or `socks5h://`
/// proxy URL without leaking embedded credentials in error messages.
pub fn validate_proxy_url(raw: &str) -> Result<Url, ProviderConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return Err(ProviderConfigError::InvalidProxy);
    }
    let url = Url::parse(trimmed).map_err(|_| ProviderConfigError::InvalidProxy)?;
    let _ = ParsedProxy::from_url(&url)?;
    Ok(url)
}

pub(super) fn build_root_store(
    system_certs: bool,
    ca_pem: Option<&[u8]>,
) -> Result<RootCertStore, ProviderConfigError> {
    let mut store = RootCertStore::empty();
    if system_certs {
        let native = rustls_native_certs::load_native_certs();
        for cert in native.certs {
            // System stores may include legacy roots without X.509v3 extensions;
            // skip unparseable entries rather than failing startup.
            let _ = store.add(cert);
        }
    }
    store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(pem) = ca_pem {
        let certs = CertificateDer::pem_slice_iter(pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| ProviderConfigError::InvalidCaCertificate)?;
        if certs.is_empty() {
            return Err(ProviderConfigError::InvalidCaCertificate);
        }
        for cert in certs {
            store
                .add(cert)
                .map_err(|_| ProviderConfigError::InvalidCaCertificate)?;
        }
    }
    Ok(store)
}

#[derive(Clone, Default)]
pub(super) struct NoProxyMatcher {
    wildcard: bool,
    rules: Vec<NoProxyRule>,
}

#[derive(Clone)]
enum NoProxyRule {
    Ip { addr: IpAddr, port: Option<u16> },
    CidrV4 { net: u32, mask: u32 },
    CidrV6 { net: u128, mask: u128 },
    Domain { suffix: String, port: Option<u16> },
}

impl NoProxyMatcher {
    pub(super) fn parse(raw: &str) -> Self {
        let mut wildcard = false;
        let mut rules = Vec::new();
        for item in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            if item == "*" {
                wildcard = true;
                continue;
            }
            if let Some((ip_part, prefix_part)) = item.split_once('/')
                && let Ok(prefix) = prefix_part.parse::<u32>()
            {
                let clean_ip = ip_part.trim_matches(['[', ']']);
                if let Ok(v4) = clean_ip.parse::<Ipv4Addr>()
                    && prefix <= 32
                {
                    let mask = if prefix == 0 {
                        0
                    } else {
                        u32::MAX << (32 - prefix)
                    };
                    rules.push(NoProxyRule::CidrV4 {
                        net: u32::from(v4) & mask,
                        mask,
                    });
                    continue;
                }
                if let Ok(v6) = clean_ip.parse::<Ipv6Addr>()
                    && prefix <= 128
                {
                    let mask = if prefix == 0 {
                        0
                    } else {
                        u128::MAX << (128 - prefix)
                    };
                    rules.push(NoProxyRule::CidrV6 {
                        net: u128::from(v6) & mask,
                        mask,
                    });
                    continue;
                }
            }

            let (host_part, port) = split_host_port(item);
            let host_clean = host_part.trim_matches(['[', ']']);
            if let Ok(addr) = host_clean.parse::<IpAddr>() {
                rules.push(NoProxyRule::Ip { addr, port });
            } else {
                let suffix = host_clean.trim_start_matches('.').to_ascii_lowercase();
                if !suffix.is_empty() {
                    rules.push(NoProxyRule::Domain { suffix, port });
                }
            }
        }
        Self { wildcard, rules }
    }

    pub(super) fn matches(&self, host: &str, port: u16) -> bool {
        if self.wildcard {
            return true;
        }
        let host_clean = host.trim_matches(['[', ']']);
        let parsed_ip = host_clean.parse::<IpAddr>().ok();
        for rule in &self.rules {
            match rule {
                NoProxyRule::Ip {
                    addr,
                    port: rule_port,
                } => {
                    if parsed_ip == Some(*addr) && rule_port.is_none_or(|p| p == port) {
                        return true;
                    }
                }
                NoProxyRule::CidrV4 { net, mask } => {
                    if let Some(IpAddr::V4(v4)) = parsed_ip
                        && (u32::from(v4) & mask) == *net
                    {
                        return true;
                    }
                }
                NoProxyRule::CidrV6 { net, mask } => {
                    if let Some(IpAddr::V6(v6)) = parsed_ip
                        && (u128::from(v6) & mask) == *net
                    {
                        return true;
                    }
                }
                NoProxyRule::Domain {
                    suffix,
                    port: rule_port,
                } => {
                    if parsed_ip.is_none()
                        && rule_port.is_none_or(|p| p == port)
                        && domain_matches(host_clean, suffix)
                    {
                        return true;
                    }
                }
            }
        }
        false
    }
}

fn split_host_port(item: &str) -> (&str, Option<u16>) {
    if let Some(rest) = item.strip_prefix('[')
        && let Some((ipv6, tail)) = rest.split_once(']')
    {
        if let Some(port_str) = tail.strip_prefix(':')
            && let Ok(port) = port_str.parse::<u16>()
        {
            return (ipv6, Some(port));
        }
        return (ipv6, None);
    }
    if item.bytes().filter(|&b| b == b':').count() == 1
        && let Some((host, port_str)) = item.rsplit_once(':')
        && let Ok(port) = port_str.parse::<u16>()
    {
        return (host, Some(port));
    }
    (item, None)
}

fn domain_matches(host: &str, suffix: &str) -> bool {
    if host.eq_ignore_ascii_case(suffix) {
        return true;
    }
    host.len() > suffix.len()
        && host.as_bytes()[host.len() - suffix.len() - 1] == b'.'
        && host[host.len() - suffix.len()..].eq_ignore_ascii_case(suffix)
}
