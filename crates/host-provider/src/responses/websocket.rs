//! Per-session persistent Responses WebSocket pool and transport.
//!
//! Matches `pi`'s `openai-codex-responses.ts` pooling lifecycle (5-minute idle
//! TTL, 45-minute max connection age, ephemeral fallback when a session socket
//! is busy, immediate eviction on error/cancel/close) while keeping stateless
//! full-`input` requests so Host history remains the single source of truth.

use std::{
    collections::HashMap,
    io::ErrorKind,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use futures_util::{FutureExt, SinkExt, StreamExt};
use minicore_host_runtime::model::{ModelCallContext, ModelError, ModelErrorKind};
use reqwest::header::{AUTHORIZATION, HeaderValue, USER_AGENT};
use tokio::{task::AbortHandle, time::Instant};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Error as WsError, Message, client::IntoClientRequest},
};
use tokio_util::sync::CancellationToken;

use crate::{
    OpenAiChatModel, apply_session_headers, clamp_prompt_cache_key, diagnostics,
    error::{self, FrameError, TimeoutScope},
    outbound::{BoxStream, WsDialError},
};

pub(super) type Socket = WebSocketStream<BoxStream>;

/// Close idle pooled WebSockets after 5 minutes (matching `pi`'s
/// `SESSION_WEBSOCKET_CACHE_TTL_MS`).
pub(super) const SESSION_WEBSOCKET_IDLE_TTL: Duration = Duration::from_secs(5 * 60);

/// Open a fresh socket once a pooled socket reaches 45 minutes of age (matching
/// `pi`'s `SESSION_WEBSOCKET_MAX_AGE_MS`, leaving 15 minutes before OpenAI's
/// 60-minute forced close).
pub(super) const SESSION_WEBSOCKET_MAX_AGE: Duration = Duration::from_secs(45 * 60);

const MAX_IDLE_CONTROL_FRAMES: usize = 16;

pub(super) struct SessionPool {
    idle_ttl: Duration,
    max_age: Duration,
    state: Mutex<PoolState>,
}

#[derive(Default)]
struct PoolState {
    next_id: u64,
    slots: HashMap<Arc<str>, Slot>,
}

enum Slot {
    Busy { id: u64 },
    Idle(Box<IdleSocket>),
}

struct IdleTimerGuard(AbortHandle);

impl Drop for IdleTimerGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct IdleSocket {
    id: u64,
    socket: Box<Socket>,
    error_context: error::ResponseContext,
    created_at: Instant,
    last_used: Instant,
    _idle_timer: Option<IdleTimerGuard>,
}

impl IdleSocket {
    fn is_expired(&self, now: Instant, idle_ttl: Duration, max_age: Duration) -> bool {
        now.saturating_duration_since(self.last_used) >= idle_ttl
            || now.saturating_duration_since(self.created_at) >= max_age
    }
}

impl SessionPool {
    pub(super) fn new() -> Self {
        Self::with_timeouts(SESSION_WEBSOCKET_IDLE_TTL, SESSION_WEBSOCKET_MAX_AGE)
    }

    pub(super) fn with_timeouts(idle_ttl: Duration, max_age: Duration) -> Self {
        Self {
            idle_ttl,
            max_age,
            state: Mutex::new(PoolState::default()),
        }
    }

    fn acquire(self: &Arc<Self>, session_key: Option<&str>) -> AcquireOutcome {
        let Some(key) = session_key else {
            return AcquireOutcome::Dial { slot: None };
        };
        let now = Instant::now();
        let mut stale_socket: Option<Box<IdleSocket>> = None;
        let outcome = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            match state.slots.remove_entry(key) {
                Some((existing_key, Slot::Idle(entry))) => {
                    if entry.is_expired(now, self.idle_ttl, self.max_age) {
                        stale_socket = Some(entry);
                        state.next_id = state.next_id.wrapping_add(1);
                        let id = state.next_id;
                        state
                            .slots
                            .insert(Arc::clone(&existing_key), Slot::Busy { id });
                        AcquireOutcome::Dial {
                            slot: Some(SlotReservation {
                                slot: Some(PoolSlot {
                                    pool: Arc::clone(self),
                                    key: existing_key,
                                    id,
                                }),
                            }),
                        }
                    } else {
                        let id = entry.id;
                        state
                            .slots
                            .insert(Arc::clone(&existing_key), Slot::Busy { id });
                        let IdleSocket {
                            socket,
                            error_context,
                            created_at,
                            _idle_timer,
                            ..
                        } = *entry;
                        drop(_idle_timer);
                        AcquireOutcome::Reused(SocketLease {
                            socket: Some(socket),
                            error_context,
                            created_at,
                            slot: Some(PoolSlot {
                                pool: Arc::clone(self),
                                key: existing_key,
                                id,
                            }),
                        })
                    }
                }
                Some((existing_key, Slot::Busy { id })) => {
                    // Put the active slot back untouched and dial an ephemeral
                    // socket for this concurrent request (matching `pi`).
                    state.slots.insert(existing_key, Slot::Busy { id });
                    AcquireOutcome::Dial { slot: None }
                }
                None => {
                    let key: Arc<str> = Arc::from(key);
                    state.next_id = state.next_id.wrapping_add(1);
                    let id = state.next_id;
                    state.slots.insert(Arc::clone(&key), Slot::Busy { id });
                    AcquireOutcome::Dial {
                        slot: Some(SlotReservation {
                            slot: Some(PoolSlot {
                                pool: Arc::clone(self),
                                key,
                                id,
                            }),
                        }),
                    }
                }
            }
        };
        // Drop any expired socket outside the mutex lock.
        drop(stale_socket);
        outcome
    }

    fn release_idle(
        self: &Arc<Self>,
        key: Arc<str>,
        id: u64,
        socket: Box<Socket>,
        error_context: error::ResponseContext,
        created_at: Instant,
    ) {
        let now = Instant::now();
        if now.saturating_duration_since(created_at) >= self.max_age {
            self.evict_busy(&key, id);
            drop(socket);
            return;
        }
        let weak_pool = Arc::downgrade(self);
        let timer_key = Arc::clone(&key);
        let idle_ttl = self.idle_ttl;
        let idle_timer = tokio::runtime::Handle::try_current().ok().map(|handle| {
            IdleTimerGuard(
                handle
                    .spawn(async move {
                        tokio::time::sleep(idle_ttl).await;
                        if let Some(pool) = weak_pool.upgrade() {
                            pool.expire_idle(&timer_key, id);
                        }
                    })
                    .abort_handle(),
            )
        });
        let entry = Box::new(IdleSocket {
            id,
            socket,
            error_context,
            created_at,
            last_used: now,
            _idle_timer: idle_timer,
        });
        let replaced = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            match state.slots.get(&key) {
                Some(Slot::Busy { id: current }) if *current == id => {
                    state.slots.insert(key, Slot::Idle(entry))
                }
                _ => {
                    // Slot was already replaced or removed; drop outside lock.
                    Some(Slot::Idle(entry))
                }
            }
        };
        drop(replaced);
    }

    fn evict_busy(&self, key: &str, expected_id: u64) {
        let removed = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            match state.slots.get(key) {
                Some(Slot::Busy { id }) if *id == expected_id => state.slots.remove(key),
                _ => None,
            }
        };
        drop(removed);
    }

    fn expire_idle(&self, key: &str, expected_id: u64) {
        let expired = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            match state.slots.get(key) {
                Some(Slot::Idle(entry)) if entry.id == expected_id => state.slots.remove(key),
                _ => None,
            }
        };
        drop(expired);
    }
}

enum AcquireOutcome {
    Reused(SocketLease),
    Dial { slot: Option<SlotReservation> },
}

struct PoolSlot {
    pool: Arc<SessionPool>,
    key: Arc<str>,
    id: u64,
}

/// RAII reservation of a `Slot::Busy` entry while dialing a new socket.
struct SlotReservation {
    slot: Option<PoolSlot>,
}

impl SlotReservation {
    fn into_slot(mut self) -> Option<PoolSlot> {
        self.slot.take()
    }
}

impl Drop for SlotReservation {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            slot.pool.evict_busy(&slot.key, slot.id);
        }
    }
}

/// Active lease on either a pooled per-session socket or an ephemeral socket.
///
/// Only `return_to_pool` (invoked after a validated `response.completed`)
/// returns the socket as `Idle`. Any failure, cancellation, timeout, or drop
/// evicts the slot and closes the socket so a desynchronized stream is never
/// reused.
pub(super) struct SocketLease {
    socket: Option<Box<Socket>>,
    error_context: error::ResponseContext,
    created_at: Instant,
    slot: Option<PoolSlot>,
}

impl SocketLease {
    pub(super) fn socket_mut(&mut self) -> Option<&mut Socket> {
        self.socket.as_deref_mut()
    }

    pub(super) fn error_context(&self) -> &error::ResponseContext {
        &self.error_context
    }

    pub(super) fn return_to_pool(&mut self) {
        let Some(socket) = self.socket.take() else {
            return;
        };
        let Some(slot) = self.slot.take() else {
            drop(socket);
            return;
        };
        slot.pool.release_idle(
            slot.key,
            slot.id,
            socket,
            self.error_context.clone(),
            self.created_at,
        );
    }

    pub(super) fn discard(&mut self) {
        self.socket.take();
        if let Some(slot) = self.slot.take() {
            slot.pool.evict_busy(&slot.key, slot.id);
        }
    }

    /// Drop the dead socket while keeping the `Slot::Busy` reservation to dial
    /// a fresh replacement connection.
    fn take_slot_as_reservation(mut self) -> Option<SlotReservation> {
        self.socket.take();
        self.slot
            .take()
            .map(|slot| SlotReservation { slot: Some(slot) })
    }
}

impl Drop for SocketLease {
    fn drop(&mut self) {
        self.discard();
    }
}

/// Mirror `pi`'s `isWebSocketReusable` (`readyState === OPEN`) for passive
/// `tokio-tungstenite` streams: poll without blocking to detect server
/// Close/EOF queued while idle and reply to any idle server Pings before send.
async fn probe_idle_socket(
    socket: &mut Socket,
    cancellation: &CancellationToken,
    deadline: Instant,
) -> bool {
    for _ in 0..MAX_IDLE_CONTROL_FRAMES {
        match socket.next().now_or_never() {
            None => return true,
            Some(Some(Ok(Message::Ping(_)))) => {
                let flushed = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return false,
                    _ = tokio::time::sleep_until(deadline) => return false,
                    res = socket.flush() => res.is_ok(),
                };
                if !flushed {
                    return false;
                }
            }
            Some(Some(Ok(Message::Pong(_)))) => {}
            Some(_) => return false,
        }
    }
    false
}

fn is_stale_reused_send_error(error: &WsError) -> bool {
    match error {
        WsError::ConnectionClosed | WsError::AlreadyClosed => true,
        WsError::Io(io) => matches!(
            io.kind(),
            ErrorKind::BrokenPipe
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::NotConnected
                | ErrorKind::UnexpectedEof
        ),
        _ => false,
    }
}

#[allow(clippy::too_many_arguments)]
async fn dial(
    connection: &OpenAiChatModel,
    endpoint: &reqwest::Url,
    session_key: Option<&str>,
    context: &ModelCallContext,
    deadline: Instant,
    timeout_scope: TimeoutScope,
    diagnostic: &mut diagnostics::Request,
) -> Result<(Socket, error::ResponseContext), ModelError> {
    let mut request = endpoint.as_str().into_client_request().map_err(|_| {
        error::local_with_message(
            ModelErrorKind::InvalidRequest,
            "failed to build WebSocket request",
        )
    })?;
    request.headers_mut().insert(
        USER_AGENT,
        HeaderValue::from_static(concat!(
            "minicore-host-provider/",
            env!("CARGO_PKG_VERSION")
        )),
    );
    request
        .headers_mut()
        .insert(AUTHORIZATION, connection.authorization.clone());
    // Match `pi`'s `buildWebSocketHeaders`: carry session-id and
    // x-client-request-id on the WS handshake (falling back to a per-call ID
    // when no session key is present), then let explicit custom headers win.
    let fallback_request_id = context.loop_id.to_string();
    apply_session_headers(
        request.headers_mut(),
        endpoint,
        session_key,
        Some(fallback_request_id.as_str()),
        false,
    );
    for (name, value) in connection.custom_headers.iter() {
        request.headers_mut().insert(name.clone(), value.clone());
    }
    let connect_timeout = connection.outbound.connect_timeout();
    let connect_instant = Instant::now() + connect_timeout;
    let (connect_deadline, connect_scope) = if connect_instant < deadline {
        (connect_instant, TimeoutScope::Connect(connect_timeout))
    } else {
        (deadline, timeout_scope)
    };
    let opened = tokio::select! {
        biased;
        _ = context.cancellation.cancelled() => {
            return Err(error::local_with_message(
                ModelErrorKind::Cancelled,
                "WebSocket connection cancelled",
            ));
        }
        _ = tokio::time::sleep_until(connect_deadline) => {
            return Err(error::retryable_with_message(
                ModelErrorKind::Timeout,
                None,
                connect_scope.describe("WebSocket connect"),
            ));
        }
        opened = connection.outbound.connect_websocket(endpoint, request) => opened,
    };
    let response_context = |status, headers| {
        error::ResponseContext::from_headers(status, headers, &connection.secrets)
    };
    let (socket, response) = match opened {
        Ok(opened) => opened,
        Err(WsDialError::Http(response)) => {
            let status = response.status().as_u16();
            let ctx = response_context(status, response.headers());
            diagnostic.response(status, ctx.request_id());
            return Err(error::http_rejection(
                ctx,
                response.body().as_deref().unwrap_or_default(),
            ));
        }
        // No response.create was sent. Connection failures can be retried by
        // Runtime; TLS configuration/certificate failures are not transient.
        Err(WsDialError::Transport(reason)) => {
            return Err(error::connect_unavailable_with_message(reason));
        }
        Err(WsDialError::Tls(reason)) => {
            return Err(error::local_with_message(
                ModelErrorKind::TransportUnavailable,
                reason,
            ));
        }
    };
    let status = response.status().as_u16();
    let error_context = response_context(status, response.headers());
    diagnostic.response(status, error_context.request_id());
    Ok((socket, error_context))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn start(
    pool: &Arc<SessionPool>,
    connection: &OpenAiChatModel,
    endpoint: &reqwest::Url,
    body: Vec<u8>,
    context: &ModelCallContext,
    deadline: Instant,
    timeout_scope: TimeoutScope,
    diagnostic: &mut diagnostics::Request,
) -> Result<SocketLease, ModelError> {
    let body = String::from_utf8(body).map_err(|_| {
        error::local_with_message(
            ModelErrorKind::InvalidRequest,
            "encoded WebSocket request body is not valid UTF-8",
        )
    })?;
    let session_key = clamp_prompt_cache_key(context.session_id.as_deref());
    let (mut lease, reused) = match pool.acquire(session_key) {
        AcquireOutcome::Reused(mut lease) => {
            let alive = match lease.socket_mut() {
                Some(socket) => probe_idle_socket(socket, &context.cancellation, deadline).await,
                None => false,
            };
            if alive {
                diagnostic.response(lease.error_context.status, lease.error_context.request_id());
                (lease, true)
            } else {
                let slot = lease.take_slot_as_reservation();
                let (socket, error_context) = dial(
                    connection,
                    endpoint,
                    session_key,
                    context,
                    deadline,
                    timeout_scope,
                    diagnostic,
                )
                .await?;
                (
                    SocketLease {
                        socket: Some(Box::new(socket)),
                        error_context,
                        created_at: Instant::now(),
                        slot: slot.and_then(SlotReservation::into_slot),
                    },
                    false,
                )
            }
        }
        AcquireOutcome::Dial { slot } => {
            let (socket, error_context) = dial(
                connection,
                endpoint,
                session_key,
                context,
                deadline,
                timeout_scope,
                diagnostic,
            )
            .await?;
            (
                SocketLease {
                    socket: Some(Box::new(socket)),
                    error_context,
                    created_at: Instant::now(),
                    slot: slot.and_then(SlotReservation::into_slot),
                },
                false,
            )
        }
    };
    let error_context = lease.error_context.clone();
    let socket = lease.socket_mut().expect("active WebSocket lease");
    tokio::select! {
        biased;
        _ = context.cancellation.cancelled() => {
            return Err(error_context.attach(error::unknown_with_message(
                ModelErrorKind::Cancelled,
                "model request cancelled while sending WebSocket payload",
            )));
        }
        _ = tokio::time::sleep_until(deadline) => {
            return Err(error_context.attach(error::unknown_with_message(
                ModelErrorKind::Timeout,
                timeout_scope.describe("WebSocket request send"),
            )));
        }
        sent = socket.send(Message::Text(body.into())) => {
            if let Err(err) = sent {
                if reused && is_stale_reused_send_error(&err) {
                    return Err(error_context.attach(error::retryable_with_message(
                        ModelErrorKind::TransportUnavailable,
                        None,
                        "reused WebSocket connection closed before sending request",
                    )));
                }
                return Err(error_context.attach(error::unknown_with_message(
                    ModelErrorKind::RequestOutcomeUnknown,
                    "WebSocket connection closed while sending request",
                )));
            }
        }
    }
    Ok(lease)
}

pub(super) async fn frame(socket: &mut Socket) -> Result<Bytes, FrameError> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => return Ok(text.into()),
            Some(Ok(Message::Ping(_))) => socket.flush().await.map_err(|_| {
                FrameError::new(
                    ModelErrorKind::StreamInterrupted,
                    "WebSocket stream interrupted while replying to ping",
                )
            })?,
            Some(Ok(Message::Pong(_))) => {}
            Some(Ok(Message::Close(Some(close)))) => {
                let code = u16::from(close.code);
                let reason = close.reason.trim();
                let message = if reason.is_empty() {
                    format!("WebSocket closed before completion (code {code})")
                } else {
                    format!("WebSocket closed before completion (code {code}: {reason})")
                };
                return Err(FrameError::new(ModelErrorKind::IncompleteResponse, message));
            }
            Some(Ok(Message::Close(None))) | None => {
                return Err(FrameError::new(
                    ModelErrorKind::IncompleteResponse,
                    "WebSocket closed before completion",
                ));
            }
            Some(Ok(Message::Binary(_))) => {
                return Err(FrameError::new(
                    ModelErrorKind::InvalidProviderResponse,
                    "unexpected binary WebSocket frame",
                ));
            }
            Some(Ok(_)) => {
                return Err(FrameError::new(
                    ModelErrorKind::InvalidProviderResponse,
                    "unexpected WebSocket frame type",
                ));
            }
            Some(Err(err)) => {
                let message = match err {
                    WsError::Io(io) => match error::classify_io_kind(io.kind()) {
                        Some(cause) => format!("WebSocket stream interrupted ({cause})"),
                        None => "WebSocket stream interrupted".to_owned(),
                    },
                    WsError::Protocol(_) => "WebSocket protocol error during stream".to_owned(),
                    _ => "WebSocket stream interrupted".to_owned(),
                };
                return Err(FrameError::new(ModelErrorKind::StreamInterrupted, message));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    async fn connect_pair(addr: std::net::SocketAddr) -> Socket {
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
                let (tcp, _) = listener.accept().await.unwrap();
                accepts_server.fetch_add(1, Ordering::SeqCst);
                let mut ws = accept_async(tcp).await.unwrap();
                // Drain until client drops the expired socket.
                while ws.next().await.is_some() {}
            }
        });

        let pool = Arc::new(SessionPool::with_timeouts(
            Duration::from_millis(35),
            Duration::from_secs(60),
        ));
        let AcquireOutcome::Dial { slot } = pool.acquire(Some("sess-idle")) else {
            panic!("first acquire must dial");
        };
        let socket = connect_pair(addr).await;
        let mut lease = SocketLease {
            socket: Some(Box::new(socket)),
            error_context: error::ResponseContext::fixture(101),
            created_at: Instant::now(),
            slot: slot.and_then(SlotReservation::into_slot),
        };
        lease.return_to_pool();

        tokio::time::sleep(Duration::from_millis(80)).await;
        let AcquireOutcome::Dial { slot } = pool.acquire(Some("sess-idle")) else {
            panic!("expired idle socket must not be reused");
        };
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
        let AcquireOutcome::Dial { slot } = pool.acquire(Some("sess-age")) else {
            panic!("first acquire must dial");
        };
        let socket = connect_pair(addr).await;
        let mut lease = SocketLease {
            socket: Some(Box::new(socket)),
            error_context: error::ResponseContext::fixture(101),
            created_at: Instant::now(),
            slot: slot.and_then(SlotReservation::into_slot),
        };
        lease.return_to_pool();

        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(matches!(
            pool.acquire(Some("sess-age")),
            AcquireOutcome::Dial { slot: Some(_) }
        ));
        server.await.unwrap();
    }
}
