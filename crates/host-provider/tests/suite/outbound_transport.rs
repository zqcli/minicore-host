//! Real loopback TLS + HTTP CONNECT + SOCKS5 proxy integration tests for
//! `OutboundTransport`, custom CA PEM trust, `no_proxy`, and `CustomHeaders`.

use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use futures_util::{SinkExt, StreamExt};
use minicore_host_provider::{
    CustomHeaders, OpenAiChatConfig, OpenAiChatModel, OpenAiResponsesConfig, OpenAiResponsesModel,
    OutboundConfig, OutboundTransport, SecretApiKey,
};
use minicore_host_runtime::{
    LoopId,
    model::{
        Model, ModelCallParams, ModelDescriptor, ModelDriver, ModelDriverConfig, ModelErrorKind,
        ModelLimits, ModelMessage, ModelRequest, ReasoningPreference,
    },
};
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{self, ServerConfig, pki_types::PrivatePkcs8KeyDer},
};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request as WsRequest, Response as WsResponse},
    },
};
use tokio_util::sync::CancellationToken;

fn der_to_pem(der: &[u8]) -> Vec<u8> {
    let encoded = BASE64.encode(der);
    let mut pem = String::from("-----BEGIN CERTIFICATE-----\n");
    for line in encoded.as_bytes().chunks(64) {
        pem.push_str(std::str::from_utf8(line).unwrap());
        pem.push('\n');
    }
    pem.push_str("-----END CERTIFICATE-----\n");
    pem.into_bytes()
}

fn generate_test_tls() -> (Arc<ServerConfig>, Vec<u8>) {
    let generated =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let cert_der = generated.cert.der().clone();
    let ca_pem = der_to_pem(cert_der.as_ref());
    let key_der = PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der());
    let mut server =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der.into())
            .unwrap();
    // Advertise h2 ahead of http/1.1 (matching Cloudflare/OpenAI upstreams) to
    // verify the client negotiates HTTP/1.1 without triggering a hyper-util h2 panic.
    server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    (Arc::new(server), ca_pem)
}

fn sample_request() -> ModelRequest {
    ModelRequest::new(
        vec![
            ModelMessage::system("System prompt").unwrap(),
            ModelMessage::user("Hello").unwrap(),
        ],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap()
}

async fn run_once(model: &dyn Model) -> minicore_host_runtime::model::ModelCallReport {
    ModelDriver::new(
        model,
        ModelDriverConfig::new(Duration::from_secs(5), 1, Duration::from_millis(1)),
    )
    .unwrap()
    .call(
        sample_request(),
        ModelCallParams {
            loop_id: LoopId::new().unwrap(),
            request_index: 0,
            cancellation: CancellationToken::new(),
            deadline: None,
            session_id: None,
            prior_tool_call_ids: None,
        },
        &mut |_| {},
    )
    .await
}

async fn start_http_connect_proxy(
    expected_basic_auth: &'static str,
) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let expected_header = format!("basic {}", BASE64.encode(expected_basic_auth));
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let hits = Arc::clone(&hits_clone);
            let expected_header = expected_header.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0_u8; 512];
                let end = loop {
                    let n = client.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos;
                    }
                };
                let head = std::str::from_utf8(&buf[..end]).unwrap();
                let mut lines = head.lines();
                let req_line = lines.next().unwrap();
                let target = req_line.split_whitespace().nth(1).unwrap();
                let authed = lines.any(|line| {
                    line.split_once(':').is_some_and(|(k, v)| {
                        k.trim().eq_ignore_ascii_case("proxy-authorization")
                            && v.trim().eq_ignore_ascii_case(&expected_header)
                    })
                });
                if !authed {
                    let _ = client
                        .write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
                        .await;
                    return;
                }
                hits.fetch_add(1, Ordering::SeqCst);
                let mut upstream = TcpStream::connect(target).await.unwrap();
                client
                    .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    .await
                    .unwrap();
                let rem = &buf[end + 4..];
                if !rem.is_empty() {
                    upstream.write_all(rem).await.unwrap();
                }
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            });
        }
    });
    (addr, hits)
}

async fn start_socks5_proxy(
    expected_user: &'static str,
    expected_pass: &'static str,
) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let hits = Arc::clone(&hits_clone);
            tokio::spawn(async move {
                let mut ver_nmethods = [0_u8; 2];
                if client.read_exact(&mut ver_nmethods).await.is_err() || ver_nmethods[0] != 0x05 {
                    return;
                }
                let mut methods = vec![0_u8; usize::from(ver_nmethods[1])];
                client.read_exact(&mut methods).await.unwrap();
                assert!(methods.contains(&0x02));
                client.write_all(&[0x05, 0x02]).await.unwrap();

                let mut auth_head = [0_u8; 2];
                client.read_exact(&mut auth_head).await.unwrap();
                assert_eq!(auth_head[0], 0x01);
                let mut u = vec![0_u8; usize::from(auth_head[1])];
                client.read_exact(&mut u).await.unwrap();
                let mut plen = [0_u8; 1];
                client.read_exact(&mut plen).await.unwrap();
                let mut p = vec![0_u8; usize::from(plen[0])];
                client.read_exact(&mut p).await.unwrap();
                if u != expected_user.as_bytes() || p != expected_pass.as_bytes() {
                    let _ = client.write_all(&[0x01, 0x01]).await;
                    return;
                }
                client.write_all(&[0x01, 0x00]).await.unwrap();

                let mut req_head = [0_u8; 4];
                client.read_exact(&mut req_head).await.unwrap();
                assert_eq!(&req_head[..3], &[0x05, 0x01, 0x00]);
                let host = match req_head[3] {
                    0x01 => {
                        let mut ip = [0_u8; 4];
                        client.read_exact(&mut ip).await.unwrap();
                        std::net::Ipv4Addr::from(ip).to_string()
                    }
                    0x03 => {
                        let mut dlen = [0_u8; 1];
                        client.read_exact(&mut dlen).await.unwrap();
                        let mut d = vec![0_u8; usize::from(dlen[0])];
                        client.read_exact(&mut d).await.unwrap();
                        String::from_utf8(d).unwrap()
                    }
                    other => panic!("unexpected ATYP {other}"),
                };
                let mut port_bytes = [0_u8; 2];
                client.read_exact(&mut port_bytes).await.unwrap();
                let port = u16::from_be_bytes(port_bytes);

                hits.fetch_add(1, Ordering::SeqCst);
                let mut upstream = TcpStream::connect((host.as_str(), port)).await.unwrap();
                client
                    .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
                    .await
                    .unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            });
        }
    });
    (addr, hits)
}

#[tokio::test]
async fn custom_ca_proxies_no_proxy_and_headers_work_across_sse_and_wss() {
    let (server_tls, ca_pem) = generate_test_tls();
    let acceptor = TlsAcceptor::from(server_tls);

    // 1. HTTPS SSE upstream server (also returns a 401 echoing secret header on `/reject`)
    let sse_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sse_addr = sse_listener.local_addr().unwrap();
    let sse_headers_seen: Arc<Mutex<Vec<BTreeMap<String, String>>>> =
        Arc::new(Mutex::new(Vec::new()));
    let sse_seen_clone = Arc::clone(&sse_headers_seen);
    let sse_acceptor = acceptor.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = sse_listener.accept().await {
            let acceptor = sse_acceptor.clone();
            let seen = Arc::clone(&sse_seen_clone);
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let mut buf = Vec::new();
                let mut tmp = [0_u8; 1024];
                let end = loop {
                    let n = tls.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos;
                    }
                };
                let head = std::str::from_utf8(&buf[..end]).unwrap();
                let mut lines = head.lines();
                let req_line = lines.next().unwrap().to_owned();
                let mut headers = BTreeMap::new();
                let mut content_length = 0_usize;
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        let key = k.trim().to_ascii_lowercase();
                        let val = v.trim().to_owned();
                        if key == "content-length" {
                            content_length = val.parse().unwrap_or(0);
                        }
                        headers.insert(key, val);
                    }
                }
                while buf.len() < end + 4 + content_length {
                    let n = tls.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }
                seen.lock().unwrap().push(headers.clone());

                if req_line.contains("/reject") {
                    let echoed = headers.get("x-cf-secret").cloned().unwrap_or_default();
                    let body = json!({
                        "error": {
                            "type": "authentication_error",
                            "code": "invalid_api_key",
                            "message": format!("bad gateway token {echoed}")
                        }
                    })
                    .to_string();
                    let resp = format!(
                        "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = tls.write_all(resp.as_bytes()).await;
                } else {
                    let sse = "data: {\"id\":\"chat-1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello-sse\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{sse}",
                        sse.len()
                    );
                    let _ = tls.write_all(resp.as_bytes()).await;
                }
                let _ = tls.shutdown().await;
            });
        }
    });

    // 2. WSS Responses upstream server
    let wss_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let wss_addr = wss_listener.local_addr().unwrap();
    let wss_headers_seen: Arc<Mutex<Vec<BTreeMap<String, String>>>> =
        Arc::new(Mutex::new(Vec::new()));
    let wss_seen_clone = Arc::clone(&wss_headers_seen);
    tokio::spawn(async move {
        while let Ok((tcp, _)) = wss_listener.accept().await {
            let acceptor = acceptor.clone();
            let seen = Arc::clone(&wss_seen_clone);
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let mut captured = BTreeMap::new();
                // The WebSocket handshake API fixes the callback error type.
                #[allow(clippy::result_large_err)]
                let Ok(mut ws) = accept_hdr_async(tls, |req: &WsRequest, resp: WsResponse| {
                    for (k, v) in req.headers() {
                        if let Ok(s) = v.to_str() {
                            captured.insert(k.as_str().to_owned(), s.to_owned());
                        }
                    }
                    Ok(resp)
                })
                .await
                else {
                    return;
                };
                seen.lock().unwrap().push(captured);
                let _ = ws.next().await;
                for (seq, mut event) in [
                    json!({"type":"response.created","response":{"id":"resp_1","status":"in_progress","output":[]}}),
                    json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_1","role":"assistant","status":"in_progress","content":[]}}),
                    json!({"type":"response.content_part.added","output_index":0,"content_index":0,"item_id":"msg_1","part":{"type":"output_text","text":""}}),
                    json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"item_id":"msg_1","delta":"hello-wss"}),
                    json!({"type":"response.output_text.done","output_index":0,"content_index":0,"item_id":"msg_1","text":"hello-wss"}),
                    json!({"type":"response.content_part.done","output_index":0,"content_index":0,"item_id":"msg_1","part":{"type":"output_text","text":"hello-wss"}}),
                    json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hello-wss"}]}}),
                    json!({"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[{"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hello-wss"}]}]}}),
                ]
                .into_iter()
                .enumerate()
                {
                    event["sequence_number"] = json!(seq);
                    ws.send(Message::Text(event.to_string().into()))
                        .await
                        .unwrap();
                }
                let _ = ws.close(None).await;
            });
        }
    });

    let descriptor = || {
        ModelDescriptor::new(
            "fixture/model".parse().unwrap(),
            128_000,
            BTreeSet::from([ReasoningPreference::Auto]),
            true,
        )
        .unwrap()
    };

    // Case A: Without `ca_pem`, custom-CA server is rejected for both SSE and WSS!
    let untrusted_chat = OpenAiChatModel::new(
        OpenAiChatConfig::new(
            format!("https://localhost:{}/v1/chat/completions", sse_addr.port()),
            "test-chat",
            descriptor(),
        ),
        SecretApiKey::new("fixture-api-key").unwrap(),
    )
    .unwrap();
    assert_eq!(
        run_once(&untrusted_chat)
            .await
            .outcome
            .unwrap_err()
            .error()
            .kind(),
        ModelErrorKind::TransportUnavailable
    );

    let mut untrusted_ws_cfg = OpenAiResponsesConfig::new(
        format!("wss://localhost:{}/v1/responses", wss_addr.port()),
        "test-ws",
        descriptor(),
    );
    untrusted_ws_cfg.use_websocket = true;
    let untrusted_ws = OpenAiResponsesModel::new(
        untrusted_ws_cfg,
        SecretApiKey::new("fixture-api-key").unwrap(),
    )
    .unwrap();
    let untrusted_failure = run_once(&untrusted_ws).await.outcome.unwrap_err();
    assert_eq!(
        untrusted_failure.error().kind(),
        ModelErrorKind::TransportUnavailable
    );
    assert_eq!(
        untrusted_failure.error().retry_hint(),
        &minicore_host_runtime::model::RetryHint::Never
    );

    // Build custom headers with User-Agent override + sensitive secret header.
    let mut custom_headers = CustomHeaders::new();
    custom_headers
        .insert("User-Agent", "MiniCore-Gateway/2.0", false)
        .unwrap();
    custom_headers
        .insert("X-Route", "provider-default", false)
        .unwrap();
    custom_headers
        .insert("x-route", "model-override", false)
        .unwrap();
    custom_headers
        .insert("X-CF-Secret", "cf-super-secret-token-99", true)
        .unwrap();

    // Case B: HTTP CONNECT proxy with auth + custom CA PEM routes BOTH SSE and WSS!
    let (http_proxy_addr, http_proxy_hits) = start_http_connect_proxy("proxyuser:proxypass").await;
    let http_outbound = OutboundTransport::new(OutboundConfig {
        proxy: Some(format!("http://proxyuser:proxypass@{http_proxy_addr}")),
        no_proxy: None,
        ca_pem: Some(ca_pem.clone()),
        connect_timeout: Duration::from_secs(5),
        system_certs: true,
    })
    .unwrap();

    let mut chat_cfg = OpenAiChatConfig::new(
        format!("https://localhost:{}/v1/chat/completions", sse_addr.port()),
        "test-chat",
        descriptor(),
    );
    chat_cfg.outbound = Some(http_outbound.clone());
    chat_cfg.headers = custom_headers.clone();
    let chat_model =
        OpenAiChatModel::new(chat_cfg, SecretApiKey::new("fixture-api-key").unwrap()).unwrap();
    assert!(run_once(&chat_model).await.outcome.is_ok());
    assert_eq!(http_proxy_hits.load(Ordering::SeqCst), 1);

    let mut ws_cfg = OpenAiResponsesConfig::new(
        format!("wss://localhost:{}/v1/responses", wss_addr.port()),
        "test-ws",
        descriptor(),
    );
    ws_cfg.use_websocket = true;
    ws_cfg.outbound = Some(http_outbound.clone());
    ws_cfg.headers = custom_headers.clone();
    let ws_model =
        OpenAiResponsesModel::new(ws_cfg, SecretApiKey::new("fixture-api-key").unwrap()).unwrap();
    assert!(run_once(&ws_model).await.outcome.is_ok());
    assert_eq!(http_proxy_hits.load(Ordering::SeqCst), 2);

    let last_sse_headers = sse_headers_seen.lock().unwrap().last().cloned().unwrap();
    assert_eq!(last_sse_headers["user-agent"], "MiniCore-Gateway/2.0");
    assert_eq!(last_sse_headers["x-route"], "model-override");
    assert_eq!(last_sse_headers["x-cf-secret"], "cf-super-secret-token-99");

    let last_wss_headers = wss_headers_seen.lock().unwrap().last().cloned().unwrap();
    assert_eq!(last_wss_headers["user-agent"], "MiniCore-Gateway/2.0");
    assert_eq!(last_wss_headers["x-route"], "model-override");
    assert_eq!(last_wss_headers["x-cf-secret"], "cf-super-secret-token-99");

    // Case C: SOCKS5 (`socks5h://`) proxy with auth + custom CA PEM routes BOTH SSE and WSS!
    let (socks_addr, socks_hits) = start_socks5_proxy("socksuser", "sockspass").await;
    let socks_outbound = OutboundTransport::new(OutboundConfig {
        proxy: Some(format!("socks5h://socksuser:sockspass@{socks_addr}")),
        no_proxy: None,
        ca_pem: Some(ca_pem.clone()),
        connect_timeout: Duration::from_secs(5),
        system_certs: true,
    })
    .unwrap();

    let mut socks_chat_cfg = OpenAiChatConfig::new(
        format!("https://localhost:{}/v1/chat/completions", sse_addr.port()),
        "test-chat",
        descriptor(),
    );
    socks_chat_cfg.outbound = Some(socks_outbound.clone());
    socks_chat_cfg.headers = custom_headers.clone();
    let socks_chat = OpenAiChatModel::new(
        socks_chat_cfg,
        SecretApiKey::new("fixture-api-key").unwrap(),
    )
    .unwrap();
    assert!(run_once(&socks_chat).await.outcome.is_ok());
    assert_eq!(socks_hits.load(Ordering::SeqCst), 1);

    let mut socks_ws_cfg = OpenAiResponsesConfig::new(
        format!("wss://localhost:{}/v1/responses", wss_addr.port()),
        "test-ws",
        descriptor(),
    );
    socks_ws_cfg.use_websocket = true;
    socks_ws_cfg.outbound = Some(socks_outbound);
    socks_ws_cfg.headers = custom_headers.clone();
    let socks_ws =
        OpenAiResponsesModel::new(socks_ws_cfg, SecretApiKey::new("fixture-api-key").unwrap())
            .unwrap();
    assert!(run_once(&socks_ws).await.outcome.is_ok());
    assert_eq!(socks_hits.load(Ordering::SeqCst), 2);

    // Case D: `no_proxy` bypasses proxy for matching domain on both SSE and WSS,
    // and upstream error messages echoing a sensitive custom header are redacted!
    let bypass_outbound = OutboundTransport::new(OutboundConfig {
        proxy: Some(format!("http://proxyuser:proxypass@{http_proxy_addr}")),
        no_proxy: Some("localhost, 127.0.0.1".into()),
        ca_pem: Some(ca_pem),
        connect_timeout: Duration::from_secs(5),
        system_certs: true,
    })
    .unwrap();

    let mut reject_cfg = OpenAiChatConfig::new(
        format!("https://localhost:{}/reject", sse_addr.port()),
        "test-chat",
        descriptor(),
    );
    reject_cfg.outbound = Some(bypass_outbound.clone());
    reject_cfg.headers = custom_headers;
    let reject_model =
        OpenAiChatModel::new(reject_cfg, SecretApiKey::new("fixture-api-key").unwrap()).unwrap();
    let err = run_once(&reject_model).await.outcome.unwrap_err();
    assert_eq!(err.error().kind(), ModelErrorKind::AuthRejected);
    let diag = err.error().diagnostic().message().as_str();
    assert!(!diag.contains("cf-super-secret-token-99"));
    assert!(diag.contains("[REDACTED]"));
    // Proxy hit count stayed at 2 because `no_proxy` bypassed it!
    assert_eq!(http_proxy_hits.load(Ordering::SeqCst), 2);
}
