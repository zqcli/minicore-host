//! TLS/WebSocket framing only; RPC semantics and ownership stay shared.
use crate::rpc::{Initialization, RpcClient, serve_frames};
use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use minicore_host_core::Host;
use minicore_host_protocol::{CallError, ConnectionInfo};
use minicore_host_runtime::framing::{FrameReadError, FrameReader, FrameWriteError, FrameWriter};
use std::{
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, ready},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    task::JoinSet,
};
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{ClientConfig, ServerConfig, pki_types::ServerName},
};
use tokio_tungstenite::{
    WebSocketStream, accept_async_with_config, client_async_with_config,
    tungstenite::{Error, Message, client::IntoClientRequest, protocol::WebSocketConfig},
};

/// Maximum incoming wire bytes permitted per accepted WS/WSS connection before
/// `initialize` authentication succeeds (`64 KiB`).
pub const MAX_PREAUTH_WIRE_BYTES: usize = 64 * 1024;

/// Zero-lock pre-authentication incoming byte limiter wrapping an accepted
/// server socket (`AsyncRead + AsyncWrite + Unpin`). Once `authenticated` flips
/// to `true` upon `initialize` success, reads bypass the counter with a single
/// acquire load.
struct PreAuthLimitedIo<S> {
    inner: S,
    authenticated: Arc<AtomicBool>,
    preauth_bytes: usize,
}
impl<S> PreAuthLimitedIo<S> {
    fn new(inner: S, authenticated: Arc<AtomicBool>) -> Self {
        Self {
            inner,
            authenticated,
            preauth_bytes: 0,
        }
    }
}
impl<S: AsyncRead + Unpin> AsyncRead for PreAuthLimitedIo<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.authenticated.load(Ordering::Acquire) {
            return Pin::new(&mut self.inner).poll_read(cx, buf);
        }
        if self.preauth_bytes > MAX_PREAUTH_WIRE_BYTES {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "pre-authentication frame limit exceeded",
            )));
        }
        let before = buf.filled().len();
        ready!(Pin::new(&mut self.inner).poll_read(cx, buf))?;
        let read = buf.filled().len() - before;
        if read > 0 {
            self.preauth_bytes = self.preauth_bytes.saturating_add(read);
            if self.preauth_bytes > MAX_PREAUTH_WIRE_BYTES {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "pre-authentication frame limit exceeded",
                )));
            }
        }
        Poll::Ready(Ok(()))
    }
}
impl<S: AsyncWrite + Unpin> AsyncWrite for PreAuthLimitedIo<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }
    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

/// RFC/TLS validation remains enabled. Once authenticated, the application
/// imposes no frame, message, or write-buffer quota, including the library's
/// defaults; unauthenticated sockets remain bounded by `MAX_PREAUTH_WIRE_BYTES`.
fn websocket_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .write_buffer_size(0)
        .max_write_buffer_size(usize::MAX)
        .max_message_size(None)
        .max_frame_size(None)
}

struct WebSocketReader<S>(SplitStream<WebSocketStream<S>>);
struct WebSocketWriter<S>(SplitSink<WebSocketStream<S>, Message>);
fn split<S: AsyncRead + AsyncWrite + Unpin>(
    socket: WebSocketStream<S>,
) -> (WebSocketReader<S>, WebSocketWriter<S>) {
    let (writer, reader) = socket.split();
    (WebSocketReader(reader), WebSocketWriter(writer))
}
impl<S: AsyncRead + AsyncWrite + Unpin + Send> FrameReader for WebSocketReader<S> {
    async fn read(&mut self) -> Result<Option<Vec<u8>>, FrameReadError> {
        while let Some(message) = self.0.next().await {
            match message.map_err(websocket_error)? {
                Message::Text(text) => return Ok(Some(text.as_bytes().to_vec())),
                Message::Close(_) => return Ok(None),
                Message::Ping(_) | Message::Pong(_) => {}
                Message::Binary(_) | Message::Frame(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "JSON-RPC requires a WebSocket text message",
                    )
                    .into());
                }
            }
        }
        Ok(None)
    }
}
impl<S: AsyncRead + AsyncWrite + Unpin + Send> FrameWriter for WebSocketWriter<S> {
    async fn write(&mut self, bytes: Vec<u8>) -> Result<(), FrameWriteError> {
        let text = String::from_utf8(bytes).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "JSON-RPC output is not UTF-8")
        })?;
        self.0
            .send(Message::Text(text.into()))
            .await
            .map_err(websocket_error)?;
        Ok(())
    }
    async fn close(&mut self) -> Result<(), FrameWriteError> {
        self.0.close().await.map_err(websocket_error)?;
        Ok(())
    }
}
fn websocket_error(error: Error) -> io::Error {
    // Do not expose protocol frame contents, headers or authentication input.
    match error {
        Error::Io(error) => error,
        Error::ConnectionClosed | Error::AlreadyClosed => io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "WebSocket connection closed",
        ),
        _ => io::Error::new(io::ErrorKind::InvalidData, "WebSocket protocol failure"),
    }
}
fn connection_error(error: impl std::fmt::Display) -> CallError {
    CallError::Connection {
        message: error.to_string(),
    }
}
fn protocol(message: &str) -> CallError {
    CallError::Protocol {
        message: message.into(),
    }
}

/// Load OS system root certificates merged with bundled `webpki-roots` and an
/// optional custom CA PEM file into a rustls `ClientConfig`.
pub fn load_tls_client_config(
    ca_cert: Option<&std::path::Path>,
) -> Result<Arc<ClientConfig>, &'static str> {
    use tokio_rustls::rustls::crypto::ring::default_provider;
    let store = minicore_host_provider::load_rustls_root_store(ca_cert)
        .map_err(|_| "cannot load TLS CA certificate bundle")?;
    let config = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|_| "cannot initialize TLS protocol versions")?
        .with_root_certificates(store)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

/// Load a PEM certificate chain and private key into a rustls `ServerConfig`.
pub fn load_tls_server_config(
    cert: &std::path::Path,
    key: &std::path::Path,
) -> Result<Arc<ServerConfig>, &'static str> {
    use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
    let certs = CertificateDer::pem_file_iter(cert)
        .map_err(|_| "cannot read TLS certificate chain")?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "invalid TLS certificate chain")?;
    if certs.is_empty() {
        return Err("TLS certificate chain is empty");
    }
    let key = PrivateKeyDer::from_pem_file(key).map_err(|_| "cannot read TLS private key")?;
    ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map(Arc::new)
        .map_err(|_| "TLS certificate and key are invalid or mismatched")
}

async fn serve_stream<S>(host: Arc<Host>, stream: S) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let authenticated = Arc::new(AtomicBool::new(false));
    let limited = PreAuthLimitedIo::new(stream, Arc::clone(&authenticated));
    let socket = accept_async_with_config(limited, Some(websocket_config()))
        .await
        .map_err(websocket_error)?;
    let (reader, writer) = split(socket);
    serve_frames(host, reader, writer, Initialization::Network(authenticated)).await
}

/// Serve authenticated WSS over a listener and TLS configuration supplied by a
/// trusted embedding process. Host network access must be explicitly configured
/// before this call. This does not assemble a process, load credentials, expose
/// HTTP-RPC, or invent default network settings.
///
/// Every connection, including loopback, must send the setup request
/// `initialize` with exactly `{ "access_key": "..." }`. Authentication and
/// registration are one Host boundary; no business reads or subscriptions are
/// dispatched beforehand. Dropping this server closes its connections, while
/// work already accepted by business owners continues.
pub async fn serve_wss(
    host: Arc<Host>,
    listener: TcpListener,
    tls: Arc<ServerConfig>,
) -> Result<(), CallError> {
    host.require_network_access()?;
    let acceptor = TlsAcceptor::from(tls);
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (socket, _) = accepted.map_err(connection_error)?;
                let host = Arc::clone(&host);
                let acceptor = acceptor.clone();
                connections.spawn(async move {
                    let tls = acceptor.accept(socket).await?;
                    serve_stream(host, tls).await
                });
            }
            Some(joined) = connections.join_next(), if !connections.is_empty() => {
                // A peer's malformed handshake or disconnect belongs to that
                // connection. It never disables access for other peers.
                let _connection_result = joined.map_err(|_| connection_error("WSS connection task terminated unexpectedly"))?;
            }
        }
    }
}

/// Serve authenticated plain WebSocket over a TCP listener (IPv4 or IPv6),
/// intended for loopback or reverse-proxy / edge TLS termination (such as
/// Cloudflare orange cloud terminating WSS to a local WS origin). Host network
/// access must be explicitly configured before this call; every connection
/// still requires `initialize { "access_key": "..." }`.
pub async fn serve_ws(host: Arc<Host>, listener: TcpListener) -> Result<(), CallError> {
    host.require_network_access()?;
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (socket, _) = accepted.map_err(connection_error)?;
                let host = Arc::clone(&host);
                connections.spawn(async move { serve_stream(host, socket).await });
            }
            Some(joined) = connections.join_next(), if !connections.is_empty() => {
                let _connection_result = joined.map_err(|_| connection_error("WS connection task terminated unexpectedly"))?;
            }
        }
    }
}

pub(crate) async fn connect(
    url: &str,
    tls: Arc<ClientConfig>,
    access_key: &str,
) -> Result<(RpcClient, ConnectionInfo), CallError> {
    let request = url
        .into_client_request()
        .map_err(|_| protocol("invalid WSS address"))?;
    if request.uri().scheme_str() != Some("wss")
        || request
            .uri()
            .authority()
            .is_some_and(|authority| authority.as_str().contains('@'))
    {
        return Err(protocol(
            "a WSS address without embedded credentials is required",
        ));
    }
    let hostname = request
        .uri()
        .host()
        .ok_or_else(|| protocol("WSS address requires a host"))?
        .trim_matches(['[', ']'])
        .to_owned();
    let port = request.uri().port_u16().unwrap_or(443);
    let server_name =
        ServerName::try_from(hostname.clone()).map_err(|_| protocol("invalid TLS server name"))?;
    let socket = TcpStream::connect((hostname.as_str(), port))
        .await
        .map_err(connection_error)?;
    let tls = TlsConnector::from(tls)
        .connect(server_name, socket)
        .await
        .map_err(connection_error)?;
    let (socket, _) = client_async_with_config(request, tls, Some(websocket_config()))
        .await
        .map_err(|error| connection_error(websocket_error(error)))?;
    let (reader, writer) = split(socket);
    let client = RpcClient::start_frames(reader, writer);
    let initial = client.authenticate(access_key).await?;
    Ok((client, initial))
}

#[cfg(test)]
mod tests {
    use super::*;
    use minicore_host_core::{BoundResources, Host, ResourceFuture, ResourceResolver};
    use minicore_host_protocol::{Fault, FaultKind, SessionConfig};
    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    struct UnusedResources;
    impl ResourceResolver for UnusedResources {
        fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
            Ok(())
        }
        fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
            Box::pin(async {
                Err::<BoundResources, _>(Fault::new(
                    FaultKind::SessionResourceMissing,
                    "no execution requested in wss unit test",
                ))
            })
        }
    }

    #[test]
    fn websocket_quotas_are_disabled_without_weakening_protocol_checks() {
        let config = websocket_config();
        assert_eq!(config.max_frame_size, None);
        assert_eq!(config.max_message_size, None);
        assert_eq!(config.max_write_buffer_size, usize::MAX);
        assert!(!config.accept_unmasked_frames);
    }

    #[tokio::test]
    async fn preauth_io_enforces_byte_limit_until_authenticated() {
        let (mut writer, reader) = tokio::io::duplex(MAX_PREAUTH_WIRE_BYTES * 2);
        let authenticated = Arc::new(AtomicBool::new(false));
        let mut limited = PreAuthLimitedIo::new(reader, Arc::clone(&authenticated));

        let exact = vec![b'a'; MAX_PREAUTH_WIRE_BYTES];
        writer.write_all(&exact).await.unwrap();
        let mut buf = vec![0u8; MAX_PREAUTH_WIRE_BYTES];
        limited.read_exact(&mut buf).await.unwrap();
        assert_eq!(buf.len(), MAX_PREAUTH_WIRE_BYTES);

        writer.write_all(b"b").await.unwrap();
        let mut one = [0u8; 1];
        let error = limited.read_exact(&mut one).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        authenticated.store(true, Ordering::Release);
        let large = vec![b'c'; MAX_PREAUTH_WIRE_BYTES * 2];
        writer.write_all(&large).await.unwrap();
        let mut out = vec![0u8; MAX_PREAUTH_WIRE_BYTES * 2];
        limited.read_exact(&mut out).await.unwrap();
        assert_eq!(out, large);
    }

    #[tokio::test]
    async fn unauthenticated_client_exceeding_preauth_cap_disconnects_while_authenticated_allows_large_frames()
     {
        let host = Host::memory(Arc::new(UnusedResources)).unwrap();
        host.configure_network_access(Some("secret".into()))
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_ws(host, listener));

        // 1. Unauthenticated connection sending > 64 KiB before initialize is disconnected.
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut unauth, _) =
            client_async_with_config(format!("ws://{addr}/"), tcp, Some(websocket_config()))
                .await
                .unwrap();
        let oversized = "x".repeat(MAX_PREAUTH_WIRE_BYTES + 4096);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "host.info",
            "params": { "padding": oversized },
        })
        .to_string();
        let _ = unauth.send(Message::Text(payload.into())).await;
        match tokio::time::timeout(std::time::Duration::from_secs(5), unauth.next())
            .await
            .expect("unauthenticated oversized frame should disconnect promptly")
        {
            None | Some(Err(_)) | Some(Ok(Message::Close(_))) => {}
            Some(Ok(other)) => {
                panic!("expected disconnect for unauthenticated >64 KiB frame, got {other:?}")
            }
        }

        // 2. Authenticated connection succeeds and can exchange > 64 KiB payloads after initialize.
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut auth, _) =
            client_async_with_config(format!("ws://{addr}/"), tcp, Some(websocket_config()))
                .await
                .unwrap();
        auth.send(Message::Text(
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "access_key": "secret" },
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let init_reply: Value = match auth.next().await.unwrap().unwrap() {
            Message::Text(text) => serde_json::from_str(&text).unwrap(),
            other => panic!("unexpected initialize reply: {other:?}"),
        };
        assert!(init_reply.get("result").is_some(), "{init_reply}");

        let large_id = "y".repeat(MAX_PREAUTH_WIRE_BYTES * 2);
        auth.send(Message::Text(
            json!({
                "jsonrpc": "2.0",
                "id": large_id,
                "method": "host.info",
                "params": {},
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let info_reply: Value = match auth.next().await.unwrap().unwrap() {
            Message::Text(text) => serde_json::from_str(&text).unwrap(),
            other => panic!("unexpected host.info reply: {other:?}"),
        };
        assert_eq!(info_reply["id"].as_str(), Some(large_id.as_str()));
        assert_eq!(info_reply["result"]["lifecycle"], "running");

        server.abort();
    }
}
