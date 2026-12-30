//! Per-session persistent Responses WebSocket pool and transport.
//!
//! Matches `pi`'s `openai-codex-responses.ts` pooling lifecycle (5-minute idle
//! TTL, 45-minute max connection age, ephemeral fallback when a session socket
//! is busy, immediate eviction on error/cancel/close) while keeping stateless
//! full-`input` requests so Host history remains the single source of truth.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use minicore_host_runtime::model::{ModelCallContext, ModelError, ModelErrorKind};
use tokio::{task::AbortHandle, time::Instant};

use super::ws_transport::{self, Socket};
use crate::{
    OpenAiConnection, clamp_prompt_cache_key,
    diagnostics::{self, WebSocketConnection, WebSocketStage},
    error::{self, TimeoutScope},
};

#[cfg(test)]
#[path = "websocket_tests.rs"]
mod tests;

/// Close idle pooled WebSockets after 5 minutes (matching `pi`'s
/// `SESSION_WEBSOCKET_CACHE_TTL_MS`).
pub(super) const SESSION_WEBSOCKET_IDLE_TTL: Duration = Duration::from_secs(5 * 60);

/// Open a fresh socket once a pooled socket reaches 45 minutes of age (matching
/// `pi`'s `SESSION_WEBSOCKET_MAX_AGE_MS`, leaving 15 minutes before OpenAI's
/// 60-minute forced close).
pub(super) const SESSION_WEBSOCKET_MAX_AGE: Duration = Duration::from_secs(45 * 60);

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
                            last_used,
                            _idle_timer,
                            ..
                        } = *entry;
                        drop(_idle_timer);
                        AcquireOutcome::Reused(SocketLease {
                            socket: Some(socket),
                            error_context,
                            created_at,
                            connection: Arc::new(WebSocketConnection::new(
                                now.saturating_duration_since(created_at),
                                Some(now.saturating_duration_since(last_used)),
                            )),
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

impl AcquireOutcome {
    async fn probe(self, context: &ModelCallContext, deadline: Instant) -> Self {
        let Self::Reused(mut lease) = self else {
            return self;
        };
        if let Some(socket) = lease.socket.as_deref_mut()
            && ws_transport::probe_idle_socket(socket, &context.cancellation, deadline).await
        {
            Self::Reused(lease)
        } else {
            Self::Dial {
                slot: lease.take_slot_as_reservation(),
            }
        }
    }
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
/// Only `return_to_pool` (invoked after a validated `response.completed`,
/// `response.done`, or `response.incomplete` with `max_output_tokens` mapped to
/// `Length`) returns the socket as `Idle`. Any failure, cancellation, timeout, or drop
/// evicts the slot and closes the socket so a desynchronized stream is never
/// reused.
pub(super) struct SocketLease {
    socket: Option<Box<Socket>>,
    error_context: error::ResponseContext,
    created_at: Instant,
    connection: Arc<WebSocketConnection>,
    slot: Option<PoolSlot>,
}

impl SocketLease {
    fn new(
        socket: Socket,
        error_context: error::ResponseContext,
        slot: Option<SlotReservation>,
    ) -> Self {
        Self {
            socket: Some(Box::new(socket)),
            error_context,
            created_at: Instant::now(),
            connection: Arc::new(WebSocketConnection::new(Duration::ZERO, None)),
            slot: slot.and_then(SlotReservation::into_slot),
        }
    }

    pub(super) async fn frame(&mut self) -> Result<bytes::Bytes, error::FrameError> {
        let Some(socket) = self.socket.as_deref_mut() else {
            return Err(error::FrameError::new(
                ModelErrorKind::IncompleteResponse,
                "WebSocket already released",
            ));
        };
        let data = ws_transport::frame(socket, &self.connection).await?;
        // A data frame is observable even if the decoder ignores its event.
        self.connection.app_frame();
        Ok(data)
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

#[allow(clippy::too_many_arguments)]
pub(super) async fn start(
    pool: &Arc<SessionPool>,
    connection: &OpenAiConnection,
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
    let mut lease = match pool.acquire(session_key).probe(context, deadline).await {
        AcquireOutcome::Reused(lease) => {
            diagnostic.response(lease.error_context.status, lease.error_context.request_id());
            lease
        }
        AcquireOutcome::Dial { slot } => {
            let (socket, error_context) = ws_transport::dial(
                connection,
                endpoint,
                session_key,
                context,
                deadline,
                timeout_scope,
                diagnostic,
            )
            .await?;
            SocketLease::new(socket, error_context, slot)
        }
    };
    diagnostic.websocket = Some(WebSocketStage::Send(Arc::clone(&lease.connection)));
    ws_transport::send_payload(
        lease.socket.as_deref_mut().expect("active WebSocket lease"),
        &lease.error_context,
        body,
        &context.cancellation,
        deadline,
        timeout_scope,
    )
    .await?;
    diagnostic.websocket = Some(WebSocketStage::Stream(Arc::clone(&lease.connection)));
    Ok(lease)
}
