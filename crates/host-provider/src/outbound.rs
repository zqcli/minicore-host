//! Outbound TLS root stores, explicit HTTP/HTTPS/SOCKS5 proxy dialing, and
//! `no_proxy` bypass matching shared by HTTP/SSE (`reqwest`) and Responses WSS.

use std::{
    fmt, io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use percent_encoding::percent_decode_str;
use reqwest::Url;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::TcpStream,
};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore,
        crypto::ring::default_provider,
        pki_types::{CertificateDer, ServerName, pem::PemObject},
    },
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{
        Error as WsError,
        handshake::client::{Request, Response},
    },
};

use crate::ProviderConfigError;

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

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProxyScheme {
    Http,
    Https,
    Socks5,
    Socks5h,
}

#[derive(Clone)]
struct ParsedProxy {
    scheme: ProxyScheme,
    host: String,
    port: u16,
    auth: Option<(String, String)>,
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
    let message = match crate::error::classify_io_kind(error.kind()) {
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
                let trimmed = raw.trim();
                let parsed = ParsedProxy::parse(trimmed)?;
                let mut proxy =
                    reqwest::Proxy::all(trimmed).map_err(|_| ProviderConfigError::InvalidProxy)?;
                if let Some(list) = no_proxy_raw {
                    proxy = proxy.no_proxy(reqwest::NoProxy::from_string(list));
                }
                (Some(proxy), Some(parsed))
            }
        };

        let roots = build_root_store(config.system_certs, config.ca_pem.as_deref())?;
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
                dial_via_proxy(proxy, &self.inner.ws_tls, &host, port).await?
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

fn build_root_store(
    system_certs: bool,
    ca_pem: Option<&[u8]>,
) -> Result<Arc<RootCertStore>, ProviderConfigError> {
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
    Ok(Arc::new(store))
}

impl ParsedProxy {
    fn parse(raw: &str) -> Result<Self, ProviderConfigError> {
        if raw.is_empty() || raw.chars().any(char::is_control) {
            return Err(ProviderConfigError::InvalidProxy);
        }
        let url = Url::parse(raw).map_err(|_| ProviderConfigError::InvalidProxy)?;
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

async fn dial_via_proxy(
    proxy: &ParsedProxy,
    tls_config: &Arc<ClientConfig>,
    target_host: &str,
    target_port: u16,
) -> Result<BoxStream, WsDialError> {
    let tcp = TcpStream::connect((proxy.host.as_str(), proxy.port))
        .await
        .map_err(|error| io_transport_error("proxy TCP connect failed", &error))?;
    let _ = tcp.set_nodelay(true);

    match proxy.scheme {
        ProxyScheme::Http => http_connect(Box::new(tcp), proxy, target_host, target_port).await,
        ProxyScheme::Https => {
            let server_name = ServerName::try_from(proxy.host.clone())
                .map_err(|_| WsDialError::Tls("invalid proxy TLS server name"))?;
            let tls = TlsConnector::from(Arc::clone(tls_config))
                .connect(server_name, tcp)
                .await
                .map_err(|_| WsDialError::Tls("proxy TLS handshake failed"))?;
            http_connect(Box::new(tls), proxy, target_host, target_port).await
        }
        ProxyScheme::Socks5 => socks5_connect(tcp, proxy, target_host, target_port, false).await,
        ProxyScheme::Socks5h => socks5_connect(tcp, proxy, target_host, target_port, true).await,
    }
}

async fn http_connect(
    mut stream: BoxStream,
    proxy: &ParsedProxy,
    target_host: &str,
    target_port: u16,
) -> Result<BoxStream, WsDialError> {
    let authority = if target_host.contains(':') {
        format!("[{target_host}]:{target_port}")
    } else {
        format!("{target_host}:{target_port}")
    };
    let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if let Some((user, pass)) = &proxy.auth {
        let encoded = BASE64.encode(format!("{user}:{pass}"));
        req.push_str(&format!("Proxy-Authorization: Basic {encoded}\r\n"));
    }
    req.push_str("\r\n");

    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|error| io_transport_error("HTTP proxy CONNECT write failed", &error))?;
    stream
        .flush()
        .await
        .map_err(|error| io_transport_error("HTTP proxy CONNECT flush failed", &error))?;

    const MAX_CONNECT_HEADER_BYTES: usize = 16 * 1024;
    let mut buf = Vec::with_capacity(256);
    let mut chunk = [0_u8; 512];
    let header_end = loop {
        if let Some(pos) = find_double_crlf(&buf) {
            break pos;
        }
        if buf.len() >= MAX_CONNECT_HEADER_BYTES {
            return Err(WsDialError::Transport(
                "HTTP proxy CONNECT response headers exceeded limit".into(),
            ));
        }
        let read = stream
            .read(&mut chunk)
            .await
            .map_err(|error| io_transport_error("HTTP proxy CONNECT read failed", &error))?;
        if read == 0 {
            return Err(WsDialError::Transport(
                "HTTP proxy closed connection during CONNECT".into(),
            ));
        }
        buf.extend_from_slice(&chunk[..read]);
    };

    let header_bytes = &buf[..header_end];
    let header_str = std::str::from_utf8(header_bytes).map_err(|_| {
        WsDialError::Transport("HTTP proxy CONNECT returned non-UTF-8 headers".into())
    })?;
    let status_line = header_str.lines().next().ok_or_else(|| {
        WsDialError::Transport("HTTP proxy CONNECT returned empty response".into())
    })?;
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| {
            WsDialError::Transport("HTTP proxy CONNECT returned malformed status line".into())
        })?;
    if !(200..300).contains(&status_code) {
        return Err(WsDialError::Transport(format!(
            "HTTP proxy CONNECT rejected (HTTP {status_code})"
        )));
    }

    let trailing = buf[header_end + 4..].to_vec();
    if trailing.is_empty() {
        Ok(stream)
    } else {
        Ok(Box::new(PrefixedStream {
            prefix: trailing,
            offset: 0,
            inner: stream,
        }))
    }
}

fn find_double_crlf(bytes: &[u8]) -> Option<usize> {
    bytes.windows(4).position(|window| window == b"\r\n\r\n")
}

struct PrefixedStream {
    prefix: Vec<u8>,
    offset: usize,
    inner: BoxStream,
}

impl AsyncRead for PrefixedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.offset < self.prefix.len() {
            let remaining = &self.prefix[self.offset..];
            let count = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..count]);
            self.offset += count;
            if self.offset == self.prefix.len() {
                self.prefix = Vec::new();
                self.offset = 0;
            }
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut *self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for PrefixedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_shutdown(cx)
    }
}

async fn socks5_connect(
    mut stream: TcpStream,
    proxy: &ParsedProxy,
    target_host: &str,
    target_port: u16,
    remote_dns: bool,
) -> Result<BoxStream, WsDialError> {
    let greeting: &[u8] = if proxy.auth.is_some() {
        &[0x05, 0x02, 0x00, 0x02]
    } else {
        &[0x05, 0x01, 0x00]
    };
    stream
        .write_all(greeting)
        .await
        .map_err(|error| io_transport_error("SOCKS5 proxy handshake write failed", &error))?;
    stream
        .flush()
        .await
        .map_err(|error| io_transport_error("SOCKS5 proxy handshake flush failed", &error))?;

    let mut method_reply = [0_u8; 2];
    stream
        .read_exact(&mut method_reply)
        .await
        .map_err(|error| io_transport_error("SOCKS5 proxy handshake read failed", &error))?;
    if method_reply[0] != 0x05 {
        return Err(WsDialError::Transport(
            "SOCKS5 proxy returned unsupported version".into(),
        ));
    }
    match method_reply[1] {
        0x00 => {}
        0x02 => {
            let (user, pass) = proxy.auth.as_ref().ok_or_else(|| {
                WsDialError::Transport("SOCKS5 proxy requires authentication".into())
            })?;
            let mut auth_req = Vec::with_capacity(3 + user.len() + pass.len());
            auth_req.push(0x01);
            auth_req.push(u8::try_from(user.len()).map_err(|_| {
                WsDialError::Transport("SOCKS5 proxy username exceeds protocol limit".into())
            })?);
            auth_req.extend_from_slice(user.as_bytes());
            auth_req.push(u8::try_from(pass.len()).map_err(|_| {
                WsDialError::Transport("SOCKS5 proxy password exceeds protocol limit".into())
            })?);
            auth_req.extend_from_slice(pass.as_bytes());
            stream
                .write_all(&auth_req)
                .await
                .map_err(|error| io_transport_error("SOCKS5 proxy auth write failed", &error))?;
            stream
                .flush()
                .await
                .map_err(|error| io_transport_error("SOCKS5 proxy auth flush failed", &error))?;

            let mut auth_reply = [0_u8; 2];
            stream
                .read_exact(&mut auth_reply)
                .await
                .map_err(|error| io_transport_error("SOCKS5 proxy auth read failed", &error))?;
            if auth_reply != [0x01, 0x00] {
                return Err(WsDialError::Transport(
                    "SOCKS5 proxy authentication failed".into(),
                ));
            }
        }
        method => {
            return Err(WsDialError::Transport(format!(
                "SOCKS5 proxy rejected auth methods (method 0x{method:02x})"
            )));
        }
    }

    let mut connect_req = Vec::with_capacity(32);
    connect_req.extend_from_slice(&[0x05, 0x01, 0x00]);
    if let Ok(ip) = target_host.parse::<IpAddr>() {
        append_socks_ip(&mut connect_req, ip);
    } else if remote_dns {
        let len = u8::try_from(target_host.len()).map_err(|_| {
            WsDialError::Transport("SOCKS5 target hostname exceeds protocol limit".into())
        })?;
        connect_req.push(0x03);
        connect_req.push(len);
        connect_req.extend_from_slice(target_host.as_bytes());
    } else {
        let resolved = tokio::net::lookup_host((target_host, target_port))
            .await
            .map_err(|error| io_transport_error("DNS resolution failed", &error))?
            .next()
            .ok_or_else(|| WsDialError::Transport("DNS resolution returned no addresses".into()))?;
        append_socks_ip(&mut connect_req, resolved.ip());
    }
    connect_req.extend_from_slice(&target_port.to_be_bytes());

    stream
        .write_all(&connect_req)
        .await
        .map_err(|error| io_transport_error("SOCKS5 proxy connect write failed", &error))?;
    stream
        .flush()
        .await
        .map_err(|error| io_transport_error("SOCKS5 proxy connect flush failed", &error))?;

    let mut header = [0_u8; 4];
    stream
        .read_exact(&mut header)
        .await
        .map_err(|error| io_transport_error("SOCKS5 proxy connect read failed", &error))?;
    if header[0] != 0x05 {
        return Err(WsDialError::Transport(
            "SOCKS5 proxy returned unsupported reply version".into(),
        ));
    }
    if header[1] != 0x00 {
        return Err(WsDialError::Transport(format!(
            "SOCKS5 proxy rejected connection (code 0x{:02x})",
            header[1]
        )));
    }
    match header[3] {
        0x01 => {
            let mut tail = [0_u8; 6];
            stream
                .read_exact(&mut tail)
                .await
                .map_err(|error| io_transport_error("SOCKS5 proxy reply read failed", &error))?;
        }
        0x04 => {
            let mut tail = [0_u8; 18];
            stream
                .read_exact(&mut tail)
                .await
                .map_err(|error| io_transport_error("SOCKS5 proxy reply read failed", &error))?;
        }
        0x03 => {
            let mut len = [0_u8; 1];
            stream
                .read_exact(&mut len)
                .await
                .map_err(|error| io_transport_error("SOCKS5 proxy reply read failed", &error))?;
            let mut tail = vec![0_u8; usize::from(len[0]) + 2];
            stream
                .read_exact(&mut tail)
                .await
                .map_err(|error| io_transport_error("SOCKS5 proxy reply read failed", &error))?;
        }
        _ => {
            return Err(WsDialError::Transport(
                "SOCKS5 proxy returned unsupported address type".into(),
            ));
        }
    }

    Ok(Box::new(stream))
}

fn append_socks_ip(buf: &mut Vec<u8>, ip: IpAddr) {
    match ip {
        IpAddr::V4(v4) => {
            buf.push(0x01);
            buf.extend_from_slice(&v4.octets());
        }
        IpAddr::V6(v6) => {
            buf.push(0x04);
            buf.extend_from_slice(&v6.octets());
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct NoProxyMatcher {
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
    pub(crate) fn parse(raw: &str) -> Self {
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

    pub(crate) fn matches(&self, host: &str, port: u16) -> bool {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_proxy_matches_domains_ips_cidrs_and_ports() {
        let matcher = NoProxyMatcher::parse(
            "127.0.0.1, [::1]:8443, 10.0.0.0/8, .internal.corp, gateway.local:9000",
        );
        assert!(matcher.matches("127.0.0.1", 443));
        assert!(matcher.matches("::1", 8443));
        assert!(!matcher.matches("::1", 443));
        assert!(matcher.matches("10.24.3.9", 443));
        assert!(!matcher.matches("11.0.0.1", 443));
        assert!(matcher.matches("internal.corp", 443));
        assert!(matcher.matches("api.internal.corp", 443));
        assert!(!matcher.matches("notinternal.corp", 443));
        assert!(matcher.matches("gateway.local", 9000));
        assert!(!matcher.matches("gateway.local", 443));
    }

    #[test]
    fn proxy_validation_accepts_supported_schemes_and_rejects_bad_urls() {
        for valid in [
            "http://127.0.0.1:8080",
            "https://user:p%40ss@proxy.example.com:8443",
            "socks5://127.0.0.1:1080",
            "socks5h://alice:secret@127.0.0.1:1080",
        ] {
            let cfg = OutboundConfig {
                proxy: Some(valid.to_owned()),
                ..OutboundConfig::default()
            };
            assert!(
                OutboundTransport::new(cfg).is_ok(),
                "expected valid: {valid}"
            );
        }
        for invalid in [
            "",
            "ftp://127.0.0.1:21",
            "socks4://127.0.0.1:1080",
            "http://127.0.0.1:8080/custom/path",
            "http://127.0.0.1:8080?token=1",
        ] {
            let cfg = OutboundConfig {
                proxy: Some(invalid.to_owned()),
                ..OutboundConfig::default()
            };
            assert_eq!(
                OutboundTransport::new(cfg).unwrap_err(),
                ProviderConfigError::InvalidProxy,
                "expected invalid: {invalid}"
            );
        }
    }
}
