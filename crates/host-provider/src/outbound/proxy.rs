use std::{
    io,
    net::IpAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::TcpStream,
};
use tokio_rustls::{
    TlsConnector,
    rustls::{ClientConfig, pki_types::ServerName},
};

use super::{
    BoxStream, WsDialError, io_transport_error,
    tls::{ParsedProxy, ProxyScheme},
};

pub(super) async fn dial_via_proxy(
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
