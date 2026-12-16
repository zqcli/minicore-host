//! Bidirectional stdio JSON-RPC 2.0 framing, child reader/writer loops, and
//! request/notification multiplexing for ACP.

use super::types::{PermissionHandler, RpcErrorPayload};
use minicore_host_protocol::{Fault, FaultKind};
use serde_json::{Value, json};
use std::time::Duration;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStderr, ChildStdin, ChildStdout},
    sync::{Mutex as AsyncMutex, Notify, mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;

const MAX_STDOUT_LINE_BYTES: usize = 16 * 1024 * 1024;
const MAX_STDERR_TAIL_BYTES: usize = 8 * 1024;

#[derive(Clone)]
pub(super) struct TurnPermissionBinding {
    pub(super) handler: PermissionHandler,
    pub(super) detached: CancellationToken,
}

pub(super) struct SessionListener {
    pub(super) updates: mpsc::UnboundedSender<Value>,
    pub(super) permission: TurnPermissionBinding,
}

pub(super) struct ClientInner {
    pub(super) auth_message: &'static str,
    pub(super) auth_prefix: Option<&'static str>,
    pub(super) force_cancel: CancellationToken,
    pub(super) stdin: AsyncMutex<ChildStdin>,
    pub(super) child: AsyncMutex<Option<Child>>,
    pub(super) io_tasks: AsyncMutex<Vec<tokio::task::JoinHandle<()>>>,
    pub(super) next_id: AtomicU64,
    pub(super) pending: Mutex<HashMap<u64, oneshot::Sender<Result<Value, RpcErrorPayload>>>>,
    pub(super) listeners: Mutex<HashMap<String, SessionListener>>,
    /// Only the initial (session/new or load) generation is replayable.
    /// None permanently closes the setup window for this session ID.
    pub(super) buffered_usage_updates: Mutex<HashMap<String, Option<Value>>>,
    /// Command catalogs can arrive during session creation/resume, before any
    /// listener exists, and remain valid until replaced by another announcement.
    pub(super) session_commands: Mutex<HashMap<String, Vec<String>>>,
    pub(super) session_commands_changed: Notify,
    pub(super) stderr_tail: Mutex<String>,
    pub(super) closed: AtomicBool,
    pub(super) auth_prompt_seen: AtomicBool,
}

pub(super) fn spawn_io_loops(
    inner: &Arc<ClientInner>,
    stdout: ChildStdout,
    stderr: Option<ChildStderr>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let mut tasks = Vec::with_capacity(2);
    if let Some(stderr) = stderr {
        let err_inner = Arc::clone(inner);
        tasks.push(tokio::spawn(async move {
            stderr_loop(err_inner, stderr).await;
        }));
    }

    let read_inner = Arc::clone(inner);
    tasks.push(tokio::spawn(async move {
        tokio::select! {
            _ = read_inner.force_cancel.cancelled() => {},
            _ = stdout_loop(read_inner.clone(), stdout) => {},
        }
        let _ = reap(&read_inner).await;
    }));
    tasks
}

async fn stderr_loop(inner: Arc<ClientInner>, stderr: ChildStderr) {
    let mut reader = BufReader::new(stderr);
    let mut line = String::new();
    while let Ok(n) = reader.read_line(&mut line).await {
        if n == 0 {
            break;
        }
        {
            let mut tail = inner
                .stderr_tail
                .lock()
                .expect("stderr tail mutex poisoned");
            tail.push_str(&line);
            if tail.len() > MAX_STDERR_TAIL_BYTES {
                let mut cut = tail.len() - MAX_STDERR_TAIL_BYTES;
                while !tail.is_char_boundary(cut) {
                    cut += 1;
                }
                tail.drain(..cut);
            }
        }
        line.clear();
    }
}

pub(super) async fn write_json_line(inner: &ClientInner, value: &Value) -> Result<(), Fault> {
    let mut bytes = serde_json::to_vec(value).map_err(|err| {
        Fault::new(
            FaultKind::SessionInternalUnexpected,
            format!("failed to encode ACP JSON-RPC frame: {err}"),
        )
    })?;
    bytes.push(b'\n');
    // Dropping a write future may leave a partial JSON line in the pipe.
    struct Writing<'a>(Option<&'a ClientInner>);
    impl Drop for Writing<'_> {
        fn drop(&mut self) {
            if let Some(inner) = self.0 {
                force_close(inner);
            }
        }
    }
    let write = async {
        let mut stdin = inner.stdin.lock().await;
        let mut guard = Writing(Some(inner));
        if inner.force_cancel.is_cancelled() {
            return Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe));
        }
        stdin.write_all(&bytes).await?;
        stdin.flush().await?;
        guard.0 = None;
        Ok(())
    };
    let result = tokio::select! {
        biased;
        _ = inner.force_cancel.cancelled() => Err(std::io::Error::from(std::io::ErrorKind::Interrupted)),
        res = tokio::time::timeout(Duration::from_secs(5), write) => {
            res.unwrap_or_else(|_| Err(std::io::Error::from(std::io::ErrorKind::TimedOut)))
        }
    };
    result.map_err(|err| {
        force_close(inner);
        Fault::new(
            FaultKind::TurnModelRequestFailed,
            format!("failed to write ACP stdin: {err}"),
        )
    })
}

pub(super) fn force_close(inner: &ClientInner) {
    inner.closed.store(true, Ordering::SeqCst);
    inner.force_cancel.cancel();
    fail_all_pending(inner, -32001, "ACP transport closed");
}

pub(super) async fn reap(inner: &ClientInner) -> Result<(), Fault> {
    let mut child = inner.child.lock().await;
    let Some(process) = child.as_mut() else {
        return Ok(());
    };
    if let Ok(Some(_)) = process.try_wait() {
        child.take();
        return Ok(());
    }
    if let Err(err) = process.start_kill() {
        if let Ok(Some(_)) = process.try_wait() {
            child.take();
            return Ok(());
        }
        tracing::error!(%err, "failed to kill ACP process");
        return Err(Fault::new(
            FaultKind::HostInternalUnexpected,
            format!("failed to kill ACP process: {err}"),
        ));
    }
    match tokio::time::timeout(Duration::from_secs(3), process.wait()).await {
        Ok(Ok(_)) => {
            child.take();
            Ok(())
        }
        Ok(Err(err)) => {
            tracing::error!(%err, "failed to reap ACP process");
            Err(Fault::new(
                FaultKind::HostInternalUnexpected,
                format!("failed to reap ACP process: {err}"),
            ))
        }
        Err(_) => {
            tracing::error!("timed out reaping ACP process");
            Err(Fault::new(
                FaultKind::HostInternalUnexpected,
                "timed out reaping ACP process",
            ))
        }
    }
}

pub(super) fn fail_all_pending(inner: &ClientInner, code: i64, message: &str) {
    inner.session_commands_changed.notify_waiters();
    let waiters: Vec<_> = inner
        .pending
        .lock()
        .expect("pending mutex poisoned")
        .drain()
        .collect();
    for (_, tx) in waiters {
        let _ = tx.send(Err(RpcErrorPayload {
            code,
            message: message.to_owned(),
        }));
    }
}

async fn stdout_loop(inner: Arc<ClientInner>, stdout: ChildStdout) {
    let mut reader = BufReader::new(stdout);
    let mut buf = Vec::with_capacity(4096);
    loop {
        buf.clear();
        match reader.read_until(b'\n', &mut buf).await {
            Ok(0) => break,
            Ok(_) => {
                if buf.len() > MAX_STDOUT_LINE_BYTES {
                    tracing::warn!("ACP stdout line exceeded limit; closing transport");
                    break;
                }
                let Ok(line) = std::str::from_utf8(&buf) else {
                    continue;
                };
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if inner
                    .auth_prefix
                    .is_some_and(|prefix| trimmed.starts_with(prefix))
                {
                    inner.auth_prompt_seen.store(true, Ordering::SeqCst);
                    fail_all_pending(
                        &inner,
                        -32000,
                        "Authentication required (OAuth sign-in link printed to stdout)",
                    );
                    continue;
                }
                if !trimmed.starts_with('{') {
                    continue;
                }
                let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
                    tracing::debug!("dropped malformed ACP JSON line");
                    continue;
                };
                dispatch_frame(&inner, msg);
            }
            Err(_) => break,
        }
    }
    inner.closed.store(true, Ordering::SeqCst);
    inner.force_cancel.cancel();
    fail_all_pending(&inner, -32001, "ACP stdout stream closed");
}

fn dispatch_frame(inner: &Arc<ClientInner>, mut msg: Value) {
    let has_method = msg.get("method").and_then(Value::as_str).is_some();
    let has_id = msg.get("id").is_some_and(|v| !v.is_null());

    if !has_method && has_id {
        // Response to one of our outgoing requests.
        if let Some(id) = msg.get("id").and_then(Value::as_u64) {
            let sender = inner
                .pending
                .lock()
                .expect("pending mutex poisoned")
                .remove(&id);
            if let Some(tx) = sender {
                if let Some(error) = msg.get("error") {
                    let code = error.get("code").and_then(Value::as_i64).unwrap_or(-32000);
                    let message = error
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown ACP error")
                        .to_owned();
                    let _ = tx.send(Err(RpcErrorPayload { code, message }));
                } else {
                    let result = msg
                        .get_mut("result")
                        .map(Value::take)
                        .unwrap_or(Value::Null);
                    let _ = tx.send(Ok(result));
                }
            }
        }
        return;
    }

    let Some(Value::String(method)) = msg.get_mut("method").map(Value::take) else {
        return;
    };
    let mut params = msg
        .get_mut("params")
        .map(Value::take)
        .unwrap_or(Value::Null);

    if has_id {
        // Server-initiated request (e.g., `session/request_permission`).
        let id = msg.get_mut("id").map(Value::take).unwrap_or(Value::Null);
        let sid = params
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let binding = inner
            .listeners
            .lock()
            .expect("listeners mutex poisoned")
            .get(sid)
            .map(|l| l.permission.clone());
        let inner_clone = Arc::clone(inner);
        tokio::spawn(async move {
            let reply = if method == "session/request_permission" {
                let cancelled = || json!({"outcome":{"outcome":"cancelled"}});
                let result = match binding {
                    Some(binding) => tokio::select! {
                        biased;
                        _ = binding.detached.cancelled() => cancelled(),
                        _ = inner_clone.force_cancel.cancelled() => return,
                        reply = async { (binding.handler)(params).await } => reply,
                    },
                    None => cancelled(),
                };
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": result,
                })
            } else {
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {
                        "code": -32601,
                        "message": format!("method `{method}` is not supported by MiniCore"),
                    }
                })
            };
            let _ = write_json_line(&inner_clone, &reply).await;
        });
    } else if method == "session/update" {
        let Some(update) = params.get_mut("update").map(Value::take) else {
            return;
        };
        let sid = params
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !sid.is_empty()
            && update.get("sessionUpdate").and_then(Value::as_str)
                == Some("available_commands_update")
            && let Some(commands) = update.get("availableCommands").and_then(Value::as_array)
        {
            inner
                .session_commands
                .lock()
                .expect("session commands mutex poisoned")
                .insert(
                    sid.to_owned(),
                    commands
                        .iter()
                        .filter_map(|command| command.get("name").and_then(Value::as_str))
                        .map(str::to_owned)
                        .collect(),
                );
            inner.session_commands_changed.notify_waiters();
        }
        let tx = {
            let listeners = inner.listeners.lock().expect("listeners mutex poisoned");
            if let Some(listener) = listeners.get(sid) {
                listener.updates.clone()
            } else {
                if !sid.is_empty()
                    && update.get("sessionUpdate").and_then(Value::as_str) == Some("usage_update")
                {
                    let mut usage = inner
                        .buffered_usage_updates
                        .lock()
                        .expect("buffered usage updates mutex poisoned");
                    if !matches!(usage.get(sid), Some(None)) {
                        usage.insert(sid.to_owned(), Some(update));
                    }
                }
                return;
            }
        };
        let _ = tx.send(update);
    }
}

#[cfg(test)]
#[path = "transport_tests.rs"]
mod tests;
