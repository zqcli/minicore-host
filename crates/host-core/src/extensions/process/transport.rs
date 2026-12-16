use super::protocol::*;
use crate::extensions::ExtensionHealth;
use minicore_host_protocol::{ExtensionHealthState, Fault, FaultKind};
use minicore_host_runtime::tools::ToolContext;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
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
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    time::{Instant, sleep_until, timeout},
};
use tokio_util::sync::CancellationToken;

const CANCEL_GRACE: Duration = Duration::from_millis(500);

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

#[derive(Clone, Copy, Debug, thiserror::Error)]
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
    #[error("extension returned an RPC error")]
    Remote,
    #[error("extension request did not stop after cancellation")]
    CancelTimeout,
}

pub(super) fn fault(reason: impl ToString) -> Fault {
    Fault::new(FaultKind::HostLifecycleUnavailable, reason.to_string())
}

type Reply = Result<Box<RawValue>, Failure>;
struct Pending {
    reply: oneshot::Sender<Reply>,
    _permit: OwnedSemaphorePermit,
    output: Option<ToolContext>,
    started: bool,
    cancel_deadline: Option<Instant>,
}

#[derive(Default)]
struct State {
    callbacks: BTreeMap<String, mpsc::Sender<Callback>>,
    pending: BTreeMap<u64, Pending>,
    failure: Option<Failure>,
}

struct Shared {
    replies: mpsc::Sender<Vec<u8>>,
    state: Mutex<State>,
    slots: Arc<Semaphore>,
    turn_slots: Arc<Semaphore>,
    cancellation: Notify,
    shutdown: CancellationToken,
    failed: CancellationToken,
}

impl Shared {
    fn reject(&self, id: Option<&RpcId>) -> Result<(), Failure> {
        if let Some(id) = id {
            let frame = encode(&json!({"jsonrpc":"2.0","id":id,
                "error":{"code":-32602,"message":"Turn callback rejected"}}))?;
            self.replies.try_send(frame).map_err(|_| Failure::Io)?;
        }
        Ok(())
    }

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
                Some(at) => sleep_until(at).await,
                None => self.cancellation.notified().await,
            }
        }
    }

    fn stop(&self, reason: Failure) -> Option<Instant> {
        let pending = {
            let mut state = self.state.lock().unwrap();
            state.failure.get_or_insert(reason);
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
            let _ = entry.reply.send(Err(reason));
        }
        deadline
    }

    fn fail(&self, reason: Failure) {
        self.stop(reason);
        self.failed.cancel();
    }

    fn dispatch(&self, incoming: Incoming) -> Result<(), Failure> {
        match incoming {
            Incoming::Callback(callback) => {
                #[derive(Deserialize)]
                struct Route {
                    callback_token: String,
                }
                let route = serde_json::from_str::<Route>(callback.params.get()).ok();
                let state = self.state.lock().unwrap();
                if let Some(tx) = route.and_then(|r| state.callbacks.get(&r.callback_token)) {
                    // Never block stdout behind an approval or a nested tool RPC.
                    tx.try_send(callback).map_err(|_| Failure::Protocol)?;
                } else {
                    self.reject(callback.id.as_ref())?;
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
                let _ = entry.reply.send(result.ok_or(Failure::Remote));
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
struct CancelOnDrop<'a> {
    transport: &'a ProcessTransport,
    id: u64,
}
impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        let shared = &self.transport.shared;
        let mut state = shared.state.lock().unwrap();
        let Some(entry) = state.pending.get_mut(&self.id) else {
            return;
        };
        if !entry.started {
            state.pending.remove(&self.id);
            return;
        }
        // A cancelled JSON-RPC request still receives a terminal response. Keep
        // its ID reserved until then, with a hard bound on unresponsive peers.
        let output = entry.output.take();
        entry.cancel_deadline = Some(Instant::now() + CANCEL_GRACE);
        drop(state);
        if self.transport.cancel.try_send(self.id).is_err() {
            shared.fail(Failure::Io);
        } else {
            shared.cancellation.notify_one();
        }
        drop(output);
    }
}

pub(super) struct TurnRoute<'a> {
    shared: &'a Shared,
    pub token: String,
    pub rx: mpsc::Receiver<Callback>,
}

impl Drop for TurnRoute<'_> {
    fn drop(&mut self) {
        self.shared
            .state
            .lock()
            .unwrap()
            .callbacks
            .remove(&self.token);
        while let Ok(callback) = self.rx.try_recv() {
            if self.shared.reject(callback.id.as_ref()).is_err() {
                self.shared.fail(Failure::Io);
                break;
            }
        }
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
        let shared = Arc::new(Shared {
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
                writer(&owner, stdin, rx, controls, responses),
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

    pub(super) fn turn_route(&self) -> Result<TurnRoute<'_>, Fault> {
        use minicore_host_protocol::OperationId;
        // Two independent OS-random 100-bit identifiers, never logged.
        let token = format!(
            "{}{}",
            OperationId::new().map_err(fault)?,
            OperationId::new().map_err(fault)?
        );
        let (tx, rx) = mpsc::channel(32);
        let mut state = self.shared.state.lock().unwrap();
        if state.failure.is_some() || state.callbacks.contains_key(&token) {
            return Err(fault(Failure::Stopped));
        }
        state.callbacks.insert(token.clone(), tx);
        Ok(TurnRoute {
            shared: &self.shared,
            token,
            rx,
        })
    }

    pub(super) fn reply(
        &self,
        id: &RpcId,
        result: Option<serde_json::Value>,
    ) -> Result<(), Failure> {
        let Some(result) = result else {
            return self.shared.reject(Some(id));
        };
        let frame = encode(&json!({"jsonrpc":"2.0","id":id,"result":result}))?;
        self.shared.replies.try_send(frame).map_err(|_| Failure::Io)
    }

    pub(super) fn close_session(&self, session_id: &minicore_host_protocol::SessionId) {
        if let Ok(frame) = encode(&Notification {
            jsonrpc: "2.0",
            method: "driver.session.close",
            params: json!({"session_id":session_id}),
        }) {
            let _ = self.shared.replies.try_send(frame);
        }
    }

    pub fn health(&self) -> ExtensionHealth {
        let failure = self.shared.state.lock().unwrap().failure;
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

    pub(super) async fn request<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        method: &'static str,
        params: &P,
        output: Option<ToolContext>,
        budget: Duration,
    ) -> Result<R, Failure> {
        timeout(budget, async {
            // A Turn can await a tool and its gate on this very connection.
            let slots = if method == "driver.turn.start" {
                &self.shared.turn_slots
            } else {
                &self.shared.slots
            };
            let permit = slots
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| Failure::Stopped)?;
            let id = self.next.fetch_add(1, Ordering::Relaxed);
            let frame = encode(&Request {
                jsonrpc: "2.0",
                method,
                id,
                params,
            })?;
            let (reply, rx) = oneshot::channel();
            {
                let mut state = self.shared.state.lock().unwrap();
                if let Some(reason) = state.failure {
                    return Err(reason);
                }
                state.pending.insert(
                    id,
                    Pending {
                        reply,
                        _permit: permit,
                        output,
                        started: false,
                        cancel_deadline: None,
                    },
                );
            }
            let _cancel = CancelOnDrop {
                transport: self,
                id,
            };
            self.requests
                .send((id, frame))
                .await
                .map_err(|_| Failure::Stopped)?;
            let result = rx.await.map_err(|_| Failure::Stopped)??;
            serde_json::from_str(result.get()).map_err(|_| self.invalid_response())
        })
        .await
        .map_err(|_| Failure::Timeout)?
    }
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, Failure> {
    let mut bytes = serde_json::to_vec(value).map_err(|_| Failure::Protocol)?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(Failure::Oversized);
    }
    bytes.push(b'\n');
    Ok(bytes)
}

async fn writer(
    shared: &Shared,
    mut stdin: ChildStdin,
    mut requests: mpsc::Receiver<(u64, Vec<u8>)>,
    mut controls: mpsc::Receiver<u64>,
    mut replies: mpsc::Receiver<Vec<u8>>,
) -> Result<(), Failure> {
    loop {
        let bytes = tokio::select! {
            biased;
            _ = shared.shutdown.cancelled() => break,
            Some(id) = controls.recv() => encode(&Notification { jsonrpc: "2.0", method: "$/cancelRequest", params: json!({"id":id}) })?,
            Some(frame) = replies.recv() => frame,
            Some((id, frame)) = requests.recv() => {
                let mut state = shared.state.lock().unwrap();
                let Some(entry) = state.pending.get_mut(&id) else { continue; };
                entry.started = true;
                frame
            }
        };
        stdin.write_all(&bytes).await.map_err(|_| Failure::Io)?;
    }
    let bytes = encode(&Notification {
        jsonrpc: "2.0",
        method: "ext.shutdown",
        params: json!({}),
    })?;
    stdin.write_all(&bytes).await.map_err(|_| Failure::Io)
}

async fn reader(shared: &Shared, stdout: ChildStdout) -> Result<(), Failure> {
    let mut input = BufReader::new(stdout);
    let mut bytes = Vec::new();
    loop {
        bytes.clear();
        let n = (&mut input)
            .take((MAX_FRAME_BYTES + 1) as u64)
            .read_until(b'\n', &mut bytes)
            .await
            .map_err(|_| Failure::Io)?;
        if n == 0 {
            return Err(Failure::Stopped);
        }
        if bytes.pop() != Some(b'\n') {
            return Err(if n > MAX_FRAME_BYTES {
                Failure::Oversized
            } else {
                Failure::Protocol
            });
        }
        shared.dispatch(decode(&bytes).ok_or(Failure::Protocol)?)?;
    }
}

async fn supervise(
    shared: &Shared,
    mut child: Child,
    stdout: ChildStdout,
    write: impl Future<Output = Result<(), Failure>>,
    grace: Duration,
) -> Result<(), Fault> {
    tokio::pin!(write);
    let mut write_finished = false;
    tokio::select! {
        biased;
        _ = shared.failed.cancelled() => (),
        _ = shared.cancellation_expired() => shared.fail(Failure::CancelTimeout),
        _ = shared.shutdown.cancelled() => (),
        result = reader(shared, stdout) => shared.fail(result.err().unwrap_or(Failure::Stopped)),
        result = &mut write => {
            write_finished = true;
            if !shared.shutdown.is_cancelled() {
                shared.fail(result.err().unwrap_or(Failure::Io));
            }
        }
        result = child.wait() => {
            shared.fail(Failure::Stopped);
            if result.is_ok() { return Ok(()); }
        }
    }
    if !shared.failed.is_cancelled() {
        let grace = shared.stop(Failure::Stopped).map_or(grace, |cancel| {
            grace.min(cancel.saturating_duration_since(Instant::now()))
        });
        let graceful = async {
            if !write_finished {
                let _ = write.await;
            }
            child.wait().await
        };
        tokio::select! {
            _ = shared.failed.cancelled() => (),
            result = timeout(grace, graceful) => {
                if let Ok(Ok(_)) = result { return Ok(()); }
            }
        }
    }
    child
        .kill()
        .await
        .map_err(|_| fault("extension process kill or reap failed"))
}
