mod automation;
mod cancel;
mod delegate;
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
pub(super) use route::Admitted;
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
    time::{Instant, timeout},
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
    delegation: Option<delegate::InvocationLease>,
}

struct Pending {
    activate_route: Option<Activation>,
    on_dispatch: Option<OnDispatch>,
    model: Option<model::Window>,
    reply: oneshot::Sender<Reply>,
    _permit: OwnedSemaphorePermit,
    output: Option<ToolContext>,
    delegation: Option<delegate::InvocationLease>,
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
    in_flight: Arc<cancel::InFlight>,
    automation: Arc<automation::Automation>,
    replies: mpsc::Sender<Vec<u8>>,
    rejections: mpsc::Sender<Vec<u8>>,
    state: Mutex<State>,
    slots: Arc<Semaphore>,
    turn_slots: Arc<Semaphore>,
    inspect_slots: Arc<Semaphore>,
    cancellation: Notify,
    shutdown: CancellationToken,
    failed: CancellationToken,
}

impl Shared {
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
        self.inspect_slots.close();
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
            Incoming::CancelRequest { id, callback_token } => {
                self.in_flight
                    .cancel_in_flight(&id, callback_token.as_deref());
            }
            Incoming::ModelEvent(params, size) => self.dispatch_model(&params, size),
            Incoming::Callback(callback, size) => self.dispatch_callback(callback, size),
            Incoming::HostRpc {
                id: Some(id),
                method,
                params,
                size,
            } => return self.automation.admit(id, method, params, size, Some(self)),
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

    fn slots_for(&self, method: &str) -> &Arc<Semaphore> {
        // Turns can await tools on this connection. Inspection must also make
        // progress while a tool or compaction holds the last ordinary permit.
        match method {
            "driver.turn.start" => &self.shared.turn_slots,
            "driver.config.inspect" => &self.shared.inspect_slots,
            _ => &self.shared.slots,
        }
    }

    #[cfg(test)]
    pub(super) fn take_all_slots(&self, method: &str) -> Vec<OwnedSemaphorePermit> {
        let slots = self.slots_for(method);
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

    pub(super) async fn tool_request<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        params: &P,
        output: ToolContext,
        origin: Option<(crate::TurnCapability, minicore_host_protocol::ToolCallRef)>,
    ) -> Result<R, Failure> {
        let delegation = origin
            .map(|(turn, origin)| delegate::InvocationLease::new(turn, origin, output.clone()));
        timeout(
            self.call_timeout,
            self.send_call(
                "tools.call",
                params,
                RequestContext {
                    output: Some(output),
                    delegation,
                    ..Default::default()
                },
                SHORT_CANCEL_GRACE,
                None,
            ),
        )
        .await
        .map_err(|_| Failure::Timeout)?
    }

    pub(super) fn reserve_request_id(&self) -> ReservedRequestId {
        ReservedRequestId(self.next.fetch_add(1, Ordering::Relaxed))
    }

    pub(super) async fn driver_request<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        method: &'static str,
        params: &P,
        cancel: impl Into<cancel::DriverCancel>,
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
        cancel: impl Into<cancel::DriverCancel>,
        activate_route: Option<Activation>,
        on_dispatch: Option<OnDispatch>,
    ) -> Result<R, Failure> {
        let cancel = cancel.into();
        self.send_call(
            method,
            params,
            RequestContext {
                reserved: Some(reserved),
                output: None,
                activate_route,
                on_dispatch,
                model: None,
                delegation: None,
            },
            cancel.grace,
            Some(&cancel.token),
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
                delegation: None,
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
        let slots = transport.slots_for(method);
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
                        delegation: context.delegation,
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
