mod automation;
mod io;
mod model;
mod route;

use super::{fault::RemoteError, logging::ProcessLogger, protocol::*};
use crate::extensions::ExtensionHealth;
use io::encode;
use minicore_host_protocol::{
    ExtensionHealthState, Fault, FaultKind, JsonRpcVersion, RpcNotification, RpcRequest, SessionId,
};
use minicore_host_runtime::tools::ToolContext;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::value::RawValue;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    time::{Instant, sleep_until, timeout},
};
use tokio_util::sync::CancellationToken;

pub(super) const LONG_CANCEL_GRACE: Duration = Duration::from_millis(2000);
pub(super) const SHORT_CANCEL_GRACE: Duration = Duration::from_millis(500);

#[derive(Debug, Eq, PartialEq)]
pub(super) enum CloseOutcome {
    Enqueued,
    Stopped,
    Saturated,
}

#[derive(Clone, Debug, thiserror::Error)]
pub(super) enum Failure {
    #[error("extension process stopped")]
    Stopped,
    #[error("extension process I/O failed")]
    Io,
    #[error("invalid extension protocol frame")]
    Protocol,
    #[error("extension frame exceeds byte limit")]
    Oversized,
    #[error("extension request timed out")]
    Timeout,
    #[error("extension request cancelled before send")]
    CancelledBeforeSend,
    #[error("{}", .0.message())]
    Conflict(Fault),
    #[error("extension returned an RPC error")]
    Remote(Box<RemoteError>),
    #[error("extension request did not stop after cancellation")]
    CancelTimeout,
    #[error("extension process kill or reap failed")]
    ReapFailed,
}

pub(super) fn fault(reason: impl ToString) -> Fault {
    Fault::new(FaultKind::HostLifecycleUnavailable, reason.to_string())
}

pub(crate) type OnDispatch = Box<
    dyn FnOnce() -> Result<Option<Arc<dyn crate::extensions::ExternalAgentDriver>>, Fault> + Send,
>;

type Activation = (String, Box<dyn FnOnce() + Send>);
type Reply = Result<Box<RawValue>, Failure>;
// A reservation is single-use. Abandoning it leaves a harmless gap in the RPC sequence.
pub(super) struct ReservedRequestId(u64);
impl ReservedRequestId {
    pub(super) fn request<P>(
        &self,
        method: &'static str,
        params: P,
    ) -> RpcRequest<P, u64, &'static str> {
        RpcRequest {
            jsonrpc: JsonRpcVersion::V2,
            method,
            id: self.0,
            params,
        }
    }
}
#[derive(Default)]
struct RequestContext {
    reserved: Option<ReservedRequestId>,
    output: Option<ToolContext>,
    activate_route: Option<Activation>,
    on_dispatch: Option<OnDispatch>,
    model: Option<model::Window>,
}

struct Pending {
    activate_route: Option<Activation>,
    on_dispatch: Option<OnDispatch>,
    model: Option<model::Window>,
    reply: oneshot::Sender<Reply>,
    _permit: OwnedSemaphorePermit,
    output: Option<ToolContext>,
    started: bool,
    cancel_deadline: Option<Instant>,
}

#[derive(Default)]
struct State {
    callbacks: BTreeMap<String, route::Window>,
    pending: BTreeMap<u64, Pending>,
    failure: Option<Failure>,
}

struct Shared {
    automation: Arc<automation::Automation>,
    replies: mpsc::Sender<Vec<u8>>,
    rejections: mpsc::Sender<Vec<u8>>,
    state: Mutex<State>,
    slots: Arc<Semaphore>,
    turn_slots: Arc<Semaphore>,
    cancellation: Notify,
    shutdown: CancellationToken,
    failed: CancellationToken,
}

impl Shared {
    // The supervisor checks deadlines independently of stdin backpressure.
    // A response removes the entry; a stale wake-up just rechecks the map.
    async fn cancellation_expired(&self) {
        loop {
            let deadline = self
                .state
                .lock()
                .unwrap()
                .pending
                .values()
                .filter_map(|entry| entry.cancel_deadline)
                .min();
            match deadline {
                Some(at) if at <= Instant::now() => return,
                Some(at) => tokio::select! {
                    _ = sleep_until(at) => (),
                    _ = self.cancellation.notified() => (),
                },
                None => self.cancellation.notified().await,
            }
        }
    }

    fn stop(&self, reason: Failure) -> Option<Instant> {
        self.automation.deactivate();
        let pending = {
            let mut state = self.state.lock().unwrap();
            state.failure.get_or_insert_with(|| reason.clone());
            state.callbacks.clear();
            std::mem::take(&mut state.pending)
        };
        self.slots.close();
        self.turn_slots.close();
        let deadline = pending
            .values()
            .filter_map(|entry| entry.cancel_deadline)
            .min();
        for entry in pending.into_values() {
            let _ = entry.reply.send(Err(reason.clone()));
        }
        deadline
    }

    fn fail(&self, reason: Failure) {
        tracing::warn!(%reason, "extension process failed");
        self.stop(reason);
        self.failed.cancel();
    }

    // Return at most one pre-admission rejection for the reader to retry.
    fn dispatch(
        &self,
        incoming: Incoming,
        logger: Option<&mut ProcessLogger>,
    ) -> Result<Option<Vec<u8>>, Failure> {
        match incoming {
            Incoming::ModelEvent(params, size) => self.dispatch_model(&params, size),
            Incoming::Callback(callback, size) => self.dispatch_callback(callback, size),
            Incoming::HostRpc {
                id: Some(id),
                method,
                params,
                size,
            } => return self.automation.admit(id, method, params, size),
            Incoming::HostRpc { id: None, .. } => (),
            Incoming::Log(params) => {
                if let (Some(logger), Some(raw)) = (logger, params) {
                    logger.emit(&raw);
                }
            }
            Incoming::Response { id, result } => {
                let entry = self
                    .state
                    .lock()
                    .unwrap()
                    .pending
                    .remove(&id)
                    .filter(|entry| entry.started)
                    .ok_or(Failure::Protocol)?;
                let _ = entry
                    .reply
                    .send(result.map_err(|e| Failure::Remote(Box::new(e.into()))));
            }
            Incoming::Output(output) => {
                let ctx = {
                    let state = self.state.lock().unwrap();
                    let entry = state
                        .pending
                        .get(&output.invocation_id)
                        .filter(|p| p.started)
                        .ok_or(Failure::Protocol)?;
                    if entry.reply.is_closed() || entry.cancel_deadline.is_some() {
                        return Ok(None);
                    }
                    entry.output.clone().ok_or(Failure::Protocol)?
                };
                let stream = match output.stream {
                    Stream::Stdout => "stdout",
                    Stream::Stderr => "stderr",
                };
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    ctx.emit_output(stream, &output.chunk);
                }))
                .map_err(|_| Failure::Io)?;
            }
        }
        Ok(None)
    }
}

/// Dropping an execution future (including the outer hook deadline) cancels it too.
struct CancelOnDrop<T: std::ops::Deref<Target = ProcessTransport>> {
    transport: T,
    grace: Duration,
    id: u64,
}
impl<T: std::ops::Deref<Target = ProcessTransport>> Drop for CancelOnDrop<T> {
    fn drop(&mut self) {
        let _ = self.transport.begin_cancel(self.id, self.grace);
    }
}

pub struct ProcessTransport {
    shared: Arc<Shared>,
    requests: mpsc::Sender<(u64, Vec<u8>)>,
    closes: mpsc::Sender<(SessionId, u64)>,
    cancel: mpsc::Sender<u64>,
    next: AtomicU64,
    pub(super) call_timeout: Duration,
    reaped: watch::Receiver<Option<Result<(), Fault>>>,
}

impl Drop for ProcessTransport {
    fn drop(&mut self) {
        self.shared.shutdown.cancel();
    }
}

impl ProcessTransport {
    pub(super) fn send_turn_notification(
        &self,
        method: &'static str,
        params: impl Serialize,
    ) -> Result<(), Failure> {
        let frame = encode(&RpcNotification {
            jsonrpc: JsonRpcVersion::V2,
            method,
            params,
        })?;
        self.shared.replies.try_send(frame).map_err(|_| Failure::Io)
    }

    pub(super) fn close_session(
        &self,
        session_id: &SessionId,
        remote_generation: u64,
    ) -> CloseOutcome {
        if self.shared.shutdown.is_cancelled() || self.shared.failed.is_cancelled() {
            return CloseOutcome::Stopped;
        }
        match self
            .closes
            .try_send((session_id.clone(), remote_generation))
        {
            Ok(()) => CloseOutcome::Enqueued,
            Err(mpsc::error::TrySendError::Closed(_)) => CloseOutcome::Stopped,
            Err(mpsc::error::TrySendError::Full(_)) => {
                tracing::warn!(%session_id, remote_generation, method = "driver.session.close", "local authority revoked; close queue saturated, remote cleanup unconfirmed");
                CloseOutcome::Saturated
            }
        }
    }

    pub fn health(&self) -> ExtensionHealth {
        let state = match self.reaped.borrow().as_ref() {
            Some(Err(_)) => ExtensionHealthState::Degraded,
            Some(Ok(())) => ExtensionHealthState::Stopped,
            None if self.shared.state.lock().unwrap().failure.is_some() => {
                ExtensionHealthState::Degraded
            }
            None => ExtensionHealthState::Ready,
        };
        ExtensionHealth { state }
    }

    #[cfg(test)]
    pub(super) fn failure(&self) -> Option<Failure> {
        self.shared.state.lock().unwrap().failure.clone()
    }

    #[cfg(test)]
    pub(super) fn take_all_slots(&self, is_turn: bool) -> Vec<OwnedSemaphorePermit> {
        let slots = if is_turn {
            &self.shared.turn_slots
        } else {
            &self.shared.slots
        };
        let mut permits = Vec::new();
        while let Ok(permit) = slots.clone().try_acquire_owned() {
            permits.push(permit);
        }
        permits
    }

    pub(super) fn force_stop(&self) {
        self.shared.fail(Failure::Stopped);
    }

    pub async fn shutdown(&self) -> Result<(), Fault> {
        self.shared.shutdown.cancel();
        self.wait_reaped().await
    }

    pub(super) async fn wait_reaped(&self) -> Result<(), Fault> {
        let mut rx = self.reaped.clone();
        let result = rx
            .wait_for(Option::is_some)
            .await
            .map_err(|_| fault("extension supervisor lost"))?;
        result.clone().unwrap()
    }

    pub(super) fn invalid_response(&self) -> Failure {
        self.shared.fail(Failure::Protocol);
        Failure::Protocol
    }

    pub(super) async fn short_request<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        method: &'static str,
        params: &P,
        output: Option<ToolContext>,
    ) -> Result<R, Failure> {
        self.request(
            method,
            params,
            output,
            Some(self.call_timeout),
            SHORT_CANCEL_GRACE,
        )
        .await
    }

    fn begin_cancel(&self, id: u64, grace: Duration) -> bool {
        let mut state = self.shared.state.lock().unwrap();
        let Some(entry) = state.pending.get_mut(&id) else {
            // Entry was already removed by dispatch or stop; caller must still
            // await rx to receive the terminal reply or wait for process reap.
            return true;
        };
        if !entry.started {
            state.pending.remove(&id);
            return false;
        }
        if entry.cancel_deadline.is_some() {
            return true;
        }
        // A cancelled JSON-RPC request still receives a terminal response. Keep
        // its ID reserved until then, with a hard bound on unresponsive peers.
        let output = entry.output.take();
        entry.model.take();
        entry.cancel_deadline = Some(Instant::now() + grace);
        drop(state);
        if self.cancel.try_send(id).is_err() {
            self.shared.fail(Failure::Io);
        } else {
            self.shared.cancellation.notify_one();
        }
        drop(output);
        true
    }

    pub(super) fn reserve_request_id(&self) -> ReservedRequestId {
        ReservedRequestId(self.next.fetch_add(1, Ordering::Relaxed))
    }

    pub(super) async fn driver_request<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        method: &'static str,
        params: &P,
        cancel: CancellationToken,
        activate_route: Option<Activation>,
        on_dispatch: Option<OnDispatch>,
    ) -> Result<R, Failure> {
        self.driver_request_with_id(
            self.reserve_request_id(),
            method,
            params,
            cancel,
            activate_route,
            on_dispatch,
        )
        .await
    }

    pub(super) async fn driver_request_with_id<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        reserved: ReservedRequestId,
        method: &'static str,
        params: &P,
        cancel: CancellationToken,
        activate_route: Option<Activation>,
        on_dispatch: Option<OnDispatch>,
    ) -> Result<R, Failure> {
        self.send_call(
            method,
            params,
            RequestContext {
                reserved: Some(reserved),
                output: None,
                activate_route,
                on_dispatch,
                model: None,
            },
            LONG_CANCEL_GRACE,
            Some(&cancel),
        )
        .await
    }

    pub(super) async fn request<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        method: &'static str,
        params: &P,
        output: Option<ToolContext>,
        budget: Option<Duration>,
        cancel_grace: Duration,
    ) -> Result<R, Failure> {
        let call = self.send_call(
            method,
            params,
            RequestContext {
                reserved: None,
                output,
                activate_route: None,
                on_dispatch: None,
                model: None,
            },
            cancel_grace,
            None,
        );
        match budget {
            Some(limit) => timeout(limit, call).await.map_err(|_| Failure::Timeout)?,
            None => call.await,
        }
    }

    async fn send_call<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        method: &'static str,
        params: &P,
        context: RequestContext,
        cancel_grace: Duration,
        cancel: Option<&CancellationToken>,
    ) -> Result<R, Failure> {
        let reap_on_failure = cancel.is_some();
        let (guard, mut rx) =
            Self::enqueue_request(self, method, |_| params, context, cancel_grace, cancel).await?;
        let raw = match cancel {
            Some(token) => tokio::select! {
                biased;
                res = &mut rx => res,
                _ = token.cancelled() => {
                    if self.begin_cancel(guard.id, cancel_grace) {
                        rx.await
                    } else {
                        return Err(Failure::CancelledBeforeSend);
                    }
                }
            },
            None => rx.await,
        };
        let reason = match raw {
            Ok(Ok(raw)) => match serde_json::from_str(raw.get()) {
                Ok(value) => return Ok(value),
                Err(_) => self.invalid_response(),
            },
            Ok(Err(Failure::Remote(err))) => return Err(Failure::Remote(err)),
            Ok(Err(Failure::Conflict(fault))) => return Err(Failure::Conflict(fault)),
            Ok(Err(reason)) => reason,
            Err(_) => Failure::Stopped,
        };
        if reap_on_failure && self.wait_reaped().await.is_err() {
            return Err(Failure::ReapFailed);
        }
        Err(reason)
    }

    async fn enqueue_request<T: std::ops::Deref<Target = Self>, P: Serialize>(
        transport: T,
        method: &'static str,
        params: impl FnOnce(u64) -> P,
        context: RequestContext,
        cancel_grace: Duration,
        cancel: Option<&CancellationToken>,
    ) -> Result<(CancelOnDrop<T>, oneshot::Receiver<Reply>), Failure> {
        let reap_on_failure = cancel.is_some();
        // A Turn can await a tool and its gate on this very connection.
        let slots = if method == "driver.turn.start" {
            &transport.shared.turn_slots
        } else {
            &transport.shared.slots
        };
        let permit = match cancel {
            Some(token) => tokio::select! {
                biased;
                _ = token.cancelled() => return Err(Failure::CancelledBeforeSend),
                permit = slots.clone().acquire_owned() => permit.map_err(|_| Failure::Stopped)?,
            },
            None => slots
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| Failure::Stopped)?,
        };
        let reserved = context
            .reserved
            .unwrap_or_else(|| transport.reserve_request_id());
        let id = reserved.0;
        let frame = encode(&reserved.request(method, params(id)))?;
        let (reply, rx) = oneshot::channel();
        let failed = {
            let mut state = transport.shared.state.lock().unwrap();
            if let Some(reason) = state.failure.clone() {
                Some(reason)
            } else {
                state.pending.insert(
                    id,
                    Pending {
                        activate_route: context.activate_route,
                        on_dispatch: context.on_dispatch,
                        model: context.model,
                        reply,
                        _permit: permit,
                        output: context.output,
                        started: false,
                        cancel_deadline: None,
                    },
                );
                None
            }
        };
        if let Some(reason) = failed {
            if reap_on_failure && transport.wait_reaped().await.is_err() {
                return Err(Failure::ReapFailed);
            }
            return Err(reason);
        }
        let guard = CancelOnDrop {
            transport,
            grace: cancel_grace,
            id,
        };
        let sent = match cancel {
            Some(token) => tokio::select! {
                biased;
                _ = token.cancelled() => return Err(Failure::CancelledBeforeSend),
                sent = guard.transport.requests.send((id, frame)) => sent,
            },
            None => guard.transport.requests.send((id, frame)).await,
        };
        if sent.is_err() {
            if reap_on_failure && guard.transport.wait_reaped().await.is_err() {
                return Err(Failure::ReapFailed);
            }
            return Err(Failure::Stopped);
        }
        Ok((guard, rx))
    }
}
