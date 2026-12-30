use std::{
    collections::BTreeSet,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    task::{Context, Poll},
};

use futures_util::{SinkExt, StreamExt};
use minicore_host_runtime::{
    LoopId,
    diagnostics::{Options, Output, ShutdownOutcome, prepare},
    model::{
        DeliveryState, ModelCallParams, ModelCallReport, ModelDescriptor, ModelDriver,
        ModelDriverConfig, ModelLimits, ModelMessage, ModelRequest, ReasoningPreference, RetryHint,
    },
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{
    WebSocketStream, accept_async, client_async,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        protocol::{CloseFrame, Role, frame::coding::CloseCode},
    },
};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::{OpenAiResponsesConfig, OpenAiResponsesModel, SecretApiKey, outbound::BoxStream};

const SESSION: &str = "ws-session";

fn model(addr: SocketAddr) -> OpenAiResponsesModel {
    let descriptor = ModelDescriptor::new(
        "fixture/responses".parse().unwrap(),
        128_000,
        BTreeSet::from([ReasoningPreference::Auto]),
        true,
    )
    .unwrap();
    let mut config =
        OpenAiResponsesConfig::new(format!("ws://{addr}/v1/responses"), "fixture", descriptor);
    config.use_websocket = true;
    OpenAiResponsesModel::new(config, SecretApiKey::new("fixture-key").unwrap()).unwrap()
}

async fn call(model: &OpenAiResponsesModel, input: &str) -> ModelCallReport {
    let request = ModelRequest::new(
        vec![ModelMessage::user(input).unwrap()],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    let params = ModelCallParams {
        loop_id: LoopId::new().unwrap(),
        request_index: 0,
        cancellation: CancellationToken::new(),
        deadline: None,
        session_id: Some(Arc::from(SESSION)),
        prior_tool_call_ids: None,
    };
    // Allow a retry so that an unsafe retry hint actually replays the request.
    let report = ModelDriver::new(
        model,
        ModelDriverConfig::new(Duration::from_secs(5), 2, Duration::from_millis(1)),
    )
    .unwrap()
    .call(request, params, &mut |_| {})
    .await;
    assert_eq!(report.attempts, 1);
    report
}

async fn accept(listener: &TcpListener) -> WebSocketStream<TcpStream> {
    accept_async(listener.accept().await.unwrap().0)
        .await
        .unwrap()
}

async fn receive(ws: &mut WebSocketStream<TcpStream>) -> String {
    let message = ws.next().await.unwrap().unwrap();
    let request: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
    assert_eq!(request["type"], "response.create");
    request["input"][0]["content"][0]["text"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn complete(ws: &mut WebSocketStream<TcpStream>) {
    let event = json!({
        "type": "response.completed",
        "response": {"id": "resp_ok", "status": "completed", "output": [{
            "type": "message", "id": "msg_ok", "role": "assistant",
            "content": [{"type": "output_text", "text": "ok"}]
        }]}
    });
    ws.send(Message::Text(event.to_string().into()))
        .await
        .unwrap();
}

async fn transport_logs(run: impl Future<Output = ()>) -> Vec<Value> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ws.jsonl");
    let mut options = Options::new("ws-test");
    options.level = tracing::Level::DEBUG;
    options.output = Output::File(path.clone());
    let (dispatch, guard) = prepare(options).unwrap();
    let scoped = tracing::dispatcher::set_default(&dispatch);
    run.await;
    drop(scoped);
    assert_eq!(
        guard.shutdown(Duration::from_secs(5)),
        ShutdownOutcome::Flushed
    );
    let logs = std::fs::read_to_string(path).unwrap();
    assert!(!logs.contains("fixture-key"));
    assert!(!logs.contains("private-"));
    logs.lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|row| row["event"] == "model.transport_finished")
        .map(|mut row| row["attributes"].take())
        .collect()
}

#[tokio::test]
async fn reused_normal_close_before_first_frame_never_replays_and_evicts() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = model(listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        let first = receive(&mut ws).await;
        complete(&mut ws).await;
        let second = receive(&mut ws).await;
        ws.close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: "private-close-reason".into(),
        }))
        .await
        .unwrap();
        let mut fresh = accept(&listener).await;
        let third = receive(&mut fresh).await;
        complete(&mut fresh).await;
        [first, second, third]
    });
    let logs = transport_logs(async {
        call(&model, "first").await.outcome.unwrap();
        let failure = call(&model, "private-second").await.outcome.unwrap_err();
        assert_eq!(failure.error().kind(), ModelErrorKind::IncompleteResponse);
        assert_eq!(failure.error().delivery(), DeliveryState::Unknown);
        assert_eq!(failure.error().retry_hint(), &RetryHint::Never);
        assert!(model.websocket_pool.state.lock().unwrap().slots.is_empty());
        call(&model, "third").await.outcome.unwrap();
    })
    .await;
    assert_eq!(server.await.unwrap(), ["first", "private-second", "third"]);
    assert_eq!(logs.len(), 3);
    for fresh in [&logs[0], &logs[2]] {
        assert_eq!(fresh["reused"], false);
        assert_eq!(fresh["received_app_frame"], true);
        assert!(fresh.get("idle_ms").is_none());
        assert!(fresh.get("error_stage").is_none());
        assert!(fresh.get("close_code").is_none());
    }
    let failed = &logs[1];
    assert_eq!(failed["reused"], true);
    let age = failed["connection_age_ms"].as_u64().unwrap();
    assert!(age >= failed["idle_ms"].as_u64().unwrap());
    assert_eq!(failed["error_stage"], "stream");
    assert_eq!(failed["received_app_frame"], false);
    assert_eq!(failed["close_code"], 1000);
    assert_eq!(failed["delivery"], "unknown");
}

fn pool_socket(pool: &Arc<SessionPool>, socket: Socket) {
    let AcquireOutcome::Dial { slot: Some(slot) } = pool.acquire(Some(SESSION)) else {
        panic!("first acquire must reserve a slot");
    };
    SocketLease::new(socket, error::ResponseContext::fixture(101), Some(slot)).return_to_pool();
}

struct PartialWriteResetStream {
    inner: TcpStream,
    armed: Arc<AtomicBool>,
    allow_bytes: usize,
}

impl AsyncRead for PartialWriteResetStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for PartialWriteResetStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if !self.armed.load(Ordering::Acquire) {
            return Pin::new(&mut self.inner).poll_write(cx, buf);
        }
        if self.allow_bytes == 0 {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "connection reset after partial frame write",
            )));
        }
        let limit = buf.len().min(self.allow_bytes);
        match Pin::new(&mut self.inner).poll_write(cx, &buf[..limit]) {
            Poll::Ready(Ok(n)) => {
                self.allow_bytes -= n;
                Poll::Ready(Ok(n))
            }
            other => other,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[tokio::test]
async fn reset_during_reused_payload_write_has_unknown_delivery() {
    // Deliver a real 128-byte WebSocket frame prefix to the peer and then
    // deterministically fail the next write with ConnectionReset regardless of
    // platform loopback socket buffer sizing (Windows ignores small SO_SNDBUF).
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let model = model(addr);
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        assert_eq!(receive(&mut ws).await, "warmup");
        complete(&mut ws).await;
        let mut prefix = [0; 128];
        ws.get_mut().read_exact(&mut prefix).await.unwrap();
        assert_eq!(prefix[0], 0x81); // FIN + text
        drop(ws);
    });
    let armed = Arc::new(AtomicBool::new(false));
    let stream: BoxStream = Box::new(PartialWriteResetStream {
        inner: TcpStream::connect(addr).await.unwrap(),
        armed: Arc::clone(&armed),
        allow_bytes: 128,
    });
    let (socket, _) = client_async(format!("ws://{addr}/v1/responses"), stream)
        .await
        .unwrap();
    pool_socket(&model.websocket_pool, socket);
    call(&model, "warmup").await.outcome.unwrap();
    armed.store(true, Ordering::Release);
    let logs = transport_logs(async {
        let failure = call(&model, &"x".repeat(4096)).await.outcome.unwrap_err();
        assert_eq!(
            failure.error().kind(),
            ModelErrorKind::RequestOutcomeUnknown
        );
        assert_eq!(failure.error().delivery(), DeliveryState::Unknown);
        assert_eq!(failure.error().retry_hint(), &RetryHint::Never);
        assert!(model.websocket_pool.state.lock().unwrap().slots.is_empty());
    })
    .await;
    server.await.unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0]["reused"], true);
    assert_eq!(logs[0]["error_stage"], "send");
    assert_eq!(logs[0]["received_app_frame"], false);
    assert!(logs[0].get("close_code").is_none());
}

#[tokio::test]
async fn queued_idle_close_is_replaced_before_sending() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let model = model(addr);
    let (client, mut peer) = tokio::join!(connect_pair(addr), accept(&listener));
    peer.close(None).await.unwrap();
    // Queue the actual peer Close in tungstenite's read buffer without a
    // sleep or a race against the reactor's next readability notification.
    let mut tcp = client.into_inner();
    let mut close = vec![0; 2];
    tcp.read_exact(&mut close).await.unwrap();
    assert_eq!(close, [0x88, 0]);
    let idle = Socket::from_partially_read(tcp, close, Role::Client, None).await;
    pool_socket(&model.websocket_pool, idle);
    let server = tokio::spawn(async move {
        let mut fresh = accept(&listener).await;
        assert_eq!(receive(&mut fresh).await, "new-connection");
        complete(&mut fresh).await;
    });
    call(&model, "new-connection").await.outcome.unwrap();
    server.await.unwrap();
}

async fn connect_pair(addr: SocketAddr) -> Socket {
    let url = reqwest::Url::parse(&format!("ws://{addr}/v1/responses")).unwrap();
    let outbound = crate::OutboundTransport::direct().unwrap();
    let req = url.as_str().into_client_request().unwrap();
    let (socket, _) = outbound
        .connect_websocket(&url, req)
        .await
        .ok()
        .expect("loopback WebSocket connect");
    socket
}

#[tokio::test]
async fn pool_expires_idle_sockets_after_idle_ttl() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_server = Arc::clone(&accepts);
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let mut ws = accept(&listener).await;
            accepts_server.fetch_add(1, Ordering::SeqCst);
            // Drain until client drops the expired socket.
            while ws.next().await.is_some() {}
        }
    });

    let pool = Arc::new(SessionPool::with_timeouts(
        Duration::from_millis(35),
        Duration::from_secs(60),
    ));
    pool_socket(&pool, connect_pair(addr).await);
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(80)).await;
    let AcquireOutcome::Dial { slot } = pool.acquire(Some(SESSION)) else {
        panic!("expired idle socket must not be reused");
    };
    tokio::time::resume();
    let socket2 = connect_pair(addr).await;
    drop((socket2, slot));
    server.await.unwrap();
    assert_eq!(accepts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn pool_drops_socket_once_max_age_elapses() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        while ws.next().await.is_some() {}
    });

    let pool = Arc::new(SessionPool::with_timeouts(
        Duration::from_secs(60),
        Duration::from_millis(35),
    ));
    pool_socket(&pool, connect_pair(addr).await);
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(60)).await;
    assert!(matches!(
        pool.acquire(Some(SESSION)),
        AcquireOutcome::Dial { slot: Some(_) }
    ));
    server.await.unwrap();
}
