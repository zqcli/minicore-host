//! Outbound TLS root stores, explicit HTTP/HTTPS/SOCKS5 proxy dialing, and
//! `no_proxy` bypass matching shared by HTTP/SSE (`reqwest`) and Responses WSS.

use std::{fmt, io, sync::Arc, time::Duration};

use reqwest::Url;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
};
use tokio_rustls::{
    TlsConnector,
    rustls::{ClientConfig, crypto::ring::default_provider, pki_types::ServerName},
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{
        Error as WsError,
        handshake::client::{Request, Response},
    },
};

use crate::ProviderConfigError;

mod proxy;
mod tls;

#[cfg(test)]
mod tests;

use tls::{NoProxyMatcher, ParsedProxy, build_root_store};
pub use tls::{load_rustls_root_store, validate_proxy_url};

pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Private outbound profile configuration for model transports.
///
/// Always ignores ambient OS proxy environment variables (`HTTP_PROXY`,
/// `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY`); only explicit fields apply.
#[derive(Clone)]
pub struct OutboundConfig {
    pub proxy: Option<String>,
    pub no_proxy: Option<String>,
    pub ca_pem: Option<Vec<u8>>,
    pub connect_timeout: Duration,
    pub system_certs: bool,
}

impl Default for OutboundConfig {
    fn default() -> Self {
        Self {
            proxy: None,
            no_proxy: None,
            ca_pem: None,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            system_certs: true,
        }
    }
}

impl fmt::Debug for OutboundConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutboundConfig")
            .field("has_proxy", &self.proxy.is_some())
            .field("has_no_proxy", &self.no_proxy.is_some())
            .field("has_ca_pem", &self.ca_pem.is_some())
            .field("connect_timeout", &self.connect_timeout)
            .field("system_certs", &self.system_certs)
            .finish()
    }
}

/// Validated, shareable outbound transport (root store, proxy rules, dialer).
///
/// Construct once per outbound profile during resource preparation and clone
/// cheaply across all models referencing that profile.
#[derive(Clone)]
pub struct OutboundTransport {
    inner: Arc<OutboundInner>,
    name: Option<Arc<str>>,
}

struct OutboundInner {
    connect_timeout: Duration,
    http_tls: ClientConfig,
    ws_tls: Arc<ClientConfig>,
    reqwest_proxy: Option<reqwest::Proxy>,
    ws_proxy: Option<ParsedProxy>,
    no_proxy: NoProxyMatcher,
}

impl fmt::Debug for OutboundTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutboundTransport")
            .field("connect_timeout", &self.inner.connect_timeout)
            .field("proxied", &self.inner.ws_proxy.is_some())
            .finish()
    }
}

pub(crate) trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncStream for T {}
pub(crate) type BoxStream = Box<dyn AsyncStream>;

pub(crate) enum WsDialError {
    Http(Box<tokio_tungstenite::tungstenite::http::Response<Option<Vec<u8>>>>),
    Tls(&'static str),
    Transport(String),
}

fn io_transport_error(prefix: &str, error: &io::Error) -> WsDialError {
    let message = match crate::error::describe_io_kind(error.kind()) {
        Some(detail) => format!("{prefix} ({detail})"),
        None => prefix.to_owned(),
    };
    WsDialError::Transport(message)
}

impl OutboundTransport {
    /// Build the default direct outbound profile using OS system roots + webpki roots.
    pub fn direct() -> Result<Self, ProviderConfigError> {
        Ok(Self::new(OutboundConfig::default())?.with_name("direct"))
    }

    /// Attach the configured profile name (e.g. `"direct"` or `"corp"`) for
    /// non-secret transport diagnostics.
    pub fn with_name(mut self, name: impl Into<Arc<str>>) -> Self {
        self.name = Some(name.into());
        self
    }

    pub(crate) fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Validate proxy URL, `no_proxy` rules, and CA PEM certificates, and
    /// assemble the shared TLS configurations.
    pub fn new(config: OutboundConfig) -> Result<Self, ProviderConfigError> {
        if config.connect_timeout.is_zero() {
            return Err(ProviderConfigError::InvalidConfiguration);
        }
        let no_proxy_raw = config
            .no_proxy
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if no_proxy_raw.is_some_and(|s| s.chars().any(char::is_control)) {
            return Err(ProviderConfigError::InvalidConfiguration);
        }
        let no_proxy = NoProxyMatcher::parse(no_proxy_raw.unwrap_or(""));

        let (reqwest_proxy, ws_proxy) = match config.proxy.as_deref() {
            None => (None, None),
            Some(raw) => {
                let url = validate_proxy_url(raw)?;
                let parsed = ParsedProxy::from_url(&url)?;
                let mut proxy =
                    reqwest::Proxy::all(url).map_err(|_| ProviderConfigError::InvalidProxy)?;
                if let Some(list) = no_proxy_raw {
                    proxy = proxy.no_proxy(reqwest::NoProxy::from_string(list));
                }
                (Some(proxy), Some(parsed))
            }
        };

        let roots = Arc::new(build_root_store(
            config.system_certs,
            config.ca_pem.as_deref(),
        )?);
        let provider = Arc::new(default_provider());
        let ws_tls = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|_| ProviderConfigError::ClientBuild)?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut http_tls = ws_tls.clone();
        // `reqwest` is built without the `http2` feature (`default-features = false`).
        // Advertising `h2` here causes `hyper-util` to panic whenever an upstream
        // server (e.g. Cloudflare / OpenAI) negotiates HTTP/2 over ALPN.
        http_tls.alpn_protocols = vec![b"http/1.1".to_vec()];

        Ok(Self {
            inner: Arc::new(OutboundInner {
                connect_timeout: config.connect_timeout,
                http_tls,
                ws_tls: Arc::new(ws_tls),
                reqwest_proxy,
                ws_proxy,
                no_proxy,
            }),
            name: None,
        })
    }

    pub(crate) fn connect_timeout(&self) -> Duration {
        self.inner.connect_timeout
    }

    pub(crate) fn build_http_client(
        &self,
        request_timeout: Option<Duration>,
    ) -> Result<reqwest::Client, ProviderConfigError> {
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .use_preconfigured_tls(self.inner.http_tls.clone())
            .redirect(reqwest::redirect::Policy::none())
            // reqwest's default policy can retry protocol NACKs. Disable it:
            // only Runtime has the evidence and budgets to authorize retries.
            .retry(reqwest::retry::never())
            .connect_timeout(self.inner.connect_timeout)
            .user_agent(concat!(
                "minicore-host-provider/",
                env!("CARGO_PKG_VERSION")
            ));
        if let Some(proxy) = &self.inner.reqwest_proxy {
            builder = builder.proxy(proxy.clone());
        }
        if let Some(timeout) = request_timeout {
            builder = builder.timeout(timeout);
        }
        builder
            .build()
            .map_err(|_| ProviderConfigError::ClientBuild)
    }

    pub(crate) async fn connect_websocket(
        &self,
        endpoint: &Url,
        request: Request,
    ) -> Result<(WebSocketStream<BoxStream>, Response), WsDialError> {
        let host = endpoint
            .host_str()
            .ok_or_else(|| WsDialError::Transport("WebSocket URL is missing host".into()))?
            .trim_matches(['[', ']'])
            .to_owned();
        let default_port = match endpoint.scheme() {
            "wss" => 443,
            "ws" => 80,
            _ => {
                return Err(WsDialError::Transport(
                    "unsupported WebSocket URL scheme".into(),
                ));
            }
        };
        let port = endpoint.port().unwrap_or(default_port);

        let stream = match &self.inner.ws_proxy {
            Some(proxy) if !self.inner.no_proxy.matches(&host, port) => {
                proxy::dial_via_proxy(proxy, &self.inner.ws_tls, &host, port).await?
            }
            _ => {
                let tcp = TcpStream::connect((host.as_str(), port))
                    .await
                    .map_err(|error| io_transport_error("WebSocket TCP connect failed", &error))?;
                let _ = tcp.set_nodelay(true);
                Box::new(tcp) as BoxStream
            }
        };

        let stream: BoxStream = if endpoint.scheme() == "wss" {
            let server_name = ServerName::try_from(host)
                .map_err(|_| WsDialError::Tls("invalid TLS server name"))?;
            let tls = TlsConnector::from(Arc::clone(&self.inner.ws_tls))
                .connect(server_name, stream)
                .await
                .map_err(|_| WsDialError::Tls("WebSocket TLS handshake failed"))?;
            Box::new(tls)
        } else {
            stream
        };

        client_async(request, stream)
            .await
            .map_err(|error| match error {
                WsError::Http(response) => WsDialError::Http(response),
                WsError::Tls(_) => WsDialError::Tls("WebSocket TLS handshake failed"),
                WsError::Io(io) => io_transport_error("WebSocket handshake failed", &io),
                _ => WsDialError::Transport("WebSocket handshake failed".into()),
            })
    }
}
