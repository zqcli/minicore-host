mod io;
mod model;
mod route;

use super::{fault::RemoteError, logging::ProcessLogger, protocol::*};
use crate::extensions::ExtensionHealth;
use io::{encode, supervise, writer};
use minicore_host_protocol::{ExtensionHealthState, Fault, FaultKind};
use minicore_host_runtime::tools::ToolContext;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{json, value::RawValue};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    process::Command,
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    time::{Instant, sleep_until, timeout},
};
use tokio_util::sync::CancellationToken;

pub(super) const LONG_CANCEL_GRACE: Duration = Duration::from_millis(2000);
pub(super) const SHORT_CANCEL_GRACE: Duration = Duration::from_millis(500);

#[derive(Clone)]
pub struct ProcessLaunchConfig {
    pub command: String,
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub env: BTreeMap<String, String>,
    pub startup_timeout: Duration,
    pub call_timeout: Duration,
    pub max_concurrency: usize,
    pub shutdown_timeout: Duration,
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

type Reply = Result<Box<RawValue>, Failure>;
struct Pending {
    activate_route: Option<(String, oneshot::Sender<()>)>,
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
        self.stop(reason);
        self.failed.cancel();
    }

    fn dispatch(
        &self,
        incoming: Incoming,
        logger: Option<&mut ProcessLogger>,
    ) -> Result<(), Failure> {
        match incoming {
            Incoming::ModelEvent(params, size) => self.dispatch_model(&params, size),
            Incoming::Callback(callback, size) => self.dispatch_callback(callback, size),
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
                        return Ok(());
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
        Ok(())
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
    pub(super) fn spawn(
        config: &ProcessLaunchConfig,
        excluded_env_names: &[String],
        params: &InitializeParams,
    ) -> Result<Self, Fault> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&config.max_concurrency) {
            return Err(crate::extensions::invalid("invalid extension concurrency"));
        }
        let mut cmd = Command::new(&config.command);
        cmd.args(&config.args)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if let Some(path) = &config.cwd {
            cmd.current_dir(path);
        }
        for name in excluded_env_names {
            cmd.env_remove(name);
        }
        for (name, value) in &config.env {
            if name.is_empty()
                || name.contains(['=', '\0'])
                || excluded_env_names
                    .iter()
                    .any(|key| key.eq_ignore_ascii_case(name))
            {
                return Err(crate::extensions::invalid(
                    "invalid or excluded extension environment key",
                ));
            }
            cmd.env(name, value);
        }
        let mut child = cmd
            .spawn()
            .map_err(|_| fault("extension process spawn failed"))?;
        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let (replies, responses) = mpsc::channel(32);
        let (rejections, stale) = mpsc::channel(4);
        let logger = ProcessLogger::new(params);
        let shared = Arc::new(Shared {
            rejections,
            replies,
            state: Mutex::default(),
            slots: Arc::new(Semaphore::new(config.max_concurrency)),
            turn_slots: Arc::new(Semaphore::new(config.max_concurrency)),
            cancellation: Notify::new(),
            shutdown: CancellationToken::new(),
            failed: CancellationToken::new(),
        });
        let (requests, rx) = mpsc::channel(config.max_concurrency);
        // Both pools can cancel all outstanding requests at once.
        let (cancel, controls) = mpsc::channel(
            config
                .max_concurrency
                .saturating_mul(2)
                .min(Semaphore::MAX_PERMITS),
        );
        let (finished, reaped) = watch::channel(None);
        let grace = config.shutdown_timeout;
        let owner = shared.clone();
        tokio::spawn(async move {
            let result = supervise(
                &owner,
                child,
                stdout,
                writer(&owner, stdin, rx, controls, responses, stale),
                logger,
                grace,
            )
            .await;
            finished.send_replace(Some(result));
        });
        Ok(Self {
            shared,
            requests,
            cancel,
            next: AtomicU64::new(1),
            call_timeout: config.call_timeout,
            reaped,
        })
    }

    pub(super) fn send_turn_notification(
        &self,
        method: &'static str,
        params: impl Serialize,
    ) -> Result<(), Failure> {
        let frame = encode(&Notification {
            jsonrpc: "2.0",
            method,
            params,
        })?;
        self.shared.replies.try_send(frame).map_err(|_| Failure::Io)
    }

    pub(super) fn close_session(&self, session_id: &minicore_host_protocol::SessionId) {
        let _ =
            self.send_turn_notification("driver.session.close", json!({"session_id":session_id}));
    }

    pub fn health(&self) -> ExtensionHealth {
        let failure = self.shared.state.lock().unwrap().failure.clone();
        let (state, detail) = match self.reaped.borrow().as_ref() {
            Some(Err(_)) => (
                ExtensionHealthState::Degraded,
                Some("extension process reap failed".into()),
            ),
            Some(Ok(())) => (
                ExtensionHealthState::Stopped,
                failure.map(|e| e.to_string()),
            ),
            None if failure.is_some() => (
                ExtensionHealthState::Degraded,
                failure.map(|e| e.to_string()),
            ),
            None => (ExtensionHealthState::Ready, None),
        };
        ExtensionHealth { state, detail }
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

    pub(super) async fn driver_request<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        method: &'static str,
        params: &P,
        cancel: CancellationToken,
        activate_route: Option<(String, oneshot::Sender<()>)>,
    ) -> Result<R, Failure> {
        self.send_call(
            method,
            params,
            None,
            LONG_CANCEL_GRACE,
            Some(&cancel),
            activate_route,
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
        let call = self.send_call(method, params, output, cancel_grace, None, None);
        match budget {
            Some(limit) => timeout(limit, call).await.map_err(|_| Failure::Timeout)?,
            None => call.await,
        }
    }

    async fn send_call<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        method: &'static str,
        params: &P,
        output: Option<ToolContext>,
        cancel_grace: Duration,
        cancel: Option<&CancellationToken>,
        activate_route: Option<(String, oneshot::Sender<()>)>,
    ) -> Result<R, Failure> {
        let reap_on_failure = cancel.is_some();
        // A Turn can await a tool and its gate on this very connection.
        let slots = if method == "driver.turn.start" {
            &self.shared.turn_slots
        } else {
            &self.shared.slots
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
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let frame = encode(&Request {
            jsonrpc: "2.0",
            method,
            id,
            params,
        })?;
        let (reply, mut rx) = oneshot::channel();
        let failed = {
            let mut state = self.shared.state.lock().unwrap();
            if let Some(reason) = state.failure.clone() {
                Some(reason)
            } else {
                state.pending.insert(
                    id,
                    Pending {
                        activate_route,
                        model: None,
                        reply,
                        _permit: permit,
                        output,
                        started: false,
                        cancel_deadline: None,
                    },
                );
                None
            }
        };
        if let Some(reason) = failed {
            if reap_on_failure && self.wait_reaped().await.is_err() {
                return Err(Failure::ReapFailed);
            }
            return Err(reason);
        }
        let _cancel = CancelOnDrop {
            transport: self,
            grace: cancel_grace,
            id,
        };
        let sent = match cancel {
            Some(token) => tokio::select! {
                biased;
                _ = token.cancelled() => return Err(Failure::CancelledBeforeSend),
                sent = self.requests.send((id, frame)) => sent,
            },
            None => self.requests.send((id, frame)).await,
        };
        if sent.is_err() {
            if reap_on_failure && self.wait_reaped().await.is_err() {
                return Err(Failure::ReapFailed);
            }
            return Err(Failure::Stopped);
        }
        let raw = match cancel {
            Some(token) => tokio::select! {
                biased;
                res = &mut rx => res,
                _ = token.cancelled() => {
                    if self.begin_cancel(id, cancel_grace) {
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
            Ok(Err(reason)) => reason,
            Err(_) => Failure::Stopped,
        };
        if reap_on_failure && self.wait_reaped().await.is_err() {
            return Err(Failure::ReapFailed);
        }
        Err(reason)
    }
}
