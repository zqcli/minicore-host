//! Pure-Rust Agent Client Protocol (ACP) v1 JSON-RPC 2.0 client over stdio.

use minicore_host_protocol::{Fault, FaultKind};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    path::Path,
    pin::Pin,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, Command},
    sync::{Mutex as AsyncMutex, mpsc, oneshot},
};

const MAX_STDOUT_LINE_BYTES: usize = 16 * 1024 * 1024;
const MAX_STDERR_TAIL_BYTES: usize = 8 * 1024;
const AUTH_STDOUT_PREFIX: &str = "Open the following link to authenticate the ACP server:";

/// Handler invoked when the ACP server sends `session/request_permission`.
pub type PermissionHandler =
    Arc<dyn Fn(Value) -> Pin<Box<dyn Future<Output = Value> + Send>> + Send + Sync + 'static>;

#[derive(Clone)]
struct SessionListener {
    updates: mpsc::UnboundedSender<Value>,
    permission: PermissionHandler,
}

/// Usage counters returned on an ACP `session/prompt` response.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpUsage {
    #[serde(default)]
    pub input_tokens: Option<u64>,
    #[serde(default)]
    pub output_tokens: Option<u64>,
    #[serde(default)]
    pub thought_tokens: Option<u64>,
    #[serde(default)]
    pub cached_read_tokens: Option<u64>,
    #[serde(default)]
    pub cached_write_tokens: Option<u64>,
    #[serde(default)]
    pub total_tokens: Option<u64>,
}

/// Structured result of an ACP `session/prompt` request.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpPromptResult {
    #[serde(default)]
    pub stop_reason: Option<String>,
    #[serde(default)]
    pub usage: Option<AcpUsage>,
}

/// Selectable session configuration option (`model`, `thought_level`, etc.).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpConfigOption {
    pub id: String,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub current_value: Option<String>,
    #[serde(default)]
    pub options: Vec<AcpConfigChoiceEntry>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum AcpConfigChoiceEntry {
    Choice {
        value: String,
    },
    Group {
        #[serde(default)]
        options: Vec<AcpConfigChoice>,
    },
}

#[derive(Clone, Debug, Deserialize)]
pub struct AcpConfigChoice {
    pub value: String,
}

impl AcpConfigOption {
    pub fn values(&self) -> Vec<String> {
        let mut out = Vec::new();
        for entry in &self.options {
            match entry {
                AcpConfigChoiceEntry::Choice { value, .. } => out.push(value.clone()),
                AcpConfigChoiceEntry::Group { options } => {
                    for opt in options {
                        out.push(opt.value.clone());
                    }
                }
            }
        }
        out
    }
}

/// Parsed response of `session/new` or `session/resume`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpSessionOpened {
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub config_options: Vec<AcpConfigOption>,
}

/// Parsed `initialize` result (tolerant of extension fields).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpInitializeResult {
    #[serde(default)]
    pub agent_capabilities: Value,
}

impl AcpInitializeResult {
    pub fn supports_system_prompt_append(&self) -> bool {
        self.agent_capabilities
            .pointer("/_meta/antigravity/systemPrompt/append")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    pub fn supports_http_mcp(&self) -> bool {
        self.agent_capabilities
            .pointer("/mcpCapabilities/http")
            .or_else(|| self.agent_capabilities.pointer("/mcp_capabilities/http"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }
}

#[derive(Debug)]
struct RpcErrorPayload {
    code: i64,
    message: String,
}

struct ClientInner {
    stdin: AsyncMutex<ChildStdin>,
    child: AsyncMutex<Option<Child>>,
    next_id: AtomicU64,
    pending: Mutex<HashMap<u64, oneshot::Sender<Result<Value, RpcErrorPayload>>>>,
    listeners: Mutex<HashMap<String, SessionListener>>,
    /// Latest `usage_update` received for a session while no turn listener was attached
    /// (for example during `session/new`, `session/resume`, or config updates).
    buffered_usage_updates: Mutex<HashMap<String, Value>>,
    stderr_tail: Mutex<String>,
    closed: AtomicBool,
    auth_prompt_seen: AtomicBool,
}

/// An already-transmitted JSON-RPC request waiting for its server response.
pub struct PendingRequest {
    client: AcpClient,
    id: u64,
    method: &'static str,
    rx: oneshot::Receiver<Result<Value, RpcErrorPayload>>,
}

impl PendingRequest {
    pub async fn wait(self, timeout: Option<Duration>) -> Result<Value, Fault> {
        let response = match timeout {
            Some(dur) => match tokio::time::timeout(dur, self.rx).await {
                Ok(res) => res,
                Err(_) => {
                    self.client
                        .inner
                        .pending
                        .lock()
                        .expect("pending mutex poisoned")
                        .remove(&self.id);
                    return Err(Fault::new(
                        FaultKind::TurnModelRequestFailed,
                        format!(
                            "ACP request `{}` timed out after {}s",
                            self.method,
                            dur.as_secs()
                        ),
                    ));
                }
            },
            None => self.rx.await,
        };

        match response {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(rpc_err)) => Err(map_rpc_error(self.method, &rpc_err)),
            Err(_) => Err(self.client.closed_fault(self.method)),
        }
    }
}

/// An already-transmitted `session/prompt` request waiting for its response.
pub struct PendingPrompt {
    inner: PendingRequest,
}

impl PendingPrompt {
    pub async fn wait(self, timeout: Option<Duration>) -> Result<AcpPromptResult, Fault> {
        let raw = self.inner.wait(timeout).await?;
        serde_json::from_value(raw).map_err(|err| {
            Fault::new(
                FaultKind::TurnModelUpstreamUnclassified,
                format!("invalid ACP session/prompt response: {err}"),
            )
        })
    }
}

/// Live stdio JSON-RPC 2.0 connection to a spawned ACP process (`agy acp`).
#[derive(Clone)]
pub struct AcpClient {
    inner: Arc<ClientInner>,
}

impl AcpClient {
    pub fn spawn(
        command: &str,
        args: &[String],
        cwd: &Path,
        env: &BTreeMap<String, String>,
    ) -> Result<Self, Fault> {
        let mut cmd = Command::new(command);
        cmd.args(args)
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .env_clear()
            .envs(env);

        let mut child = cmd.spawn().map_err(|err| {
            Fault::new(
                FaultKind::SessionResourceMissing,
                format!("failed to launch `{command}` ACP server: {err}"),
            )
        })?;
        let stdin = child.stdin.take().ok_or_else(|| {
            Fault::new(
                FaultKind::SessionInternalUnexpected,
                "ACP child stdin was not piped",
            )
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            Fault::new(
                FaultKind::SessionInternalUnexpected,
                "ACP child stdout was not piped",
            )
        })?;
        let stderr = child.stderr.take();

        let inner = Arc::new(ClientInner {
            stdin: AsyncMutex::new(stdin),
            child: AsyncMutex::new(Some(child)),
            next_id: AtomicU64::new(1),
            pending: Mutex::new(HashMap::new()),
            listeners: Mutex::new(HashMap::new()),
            buffered_usage_updates: Mutex::new(HashMap::new()),
            stderr_tail: Mutex::new(String::new()),
            closed: AtomicBool::new(false),
            auth_prompt_seen: AtomicBool::new(false),
        });

        if let Some(stderr) = stderr {
            let err_inner = Arc::clone(&inner);
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr);
                let mut line = String::new();
                while let Ok(n) = reader.read_line(&mut line).await {
                    if n == 0 {
                        break;
                    }
                    {
                        let mut tail = err_inner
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
            });
        }

        let read_inner = Arc::clone(&inner);
        tokio::spawn(async move {
            stdout_loop(read_inner, stdout).await;
        });

        Ok(Self { inner })
    }

    pub fn is_alive(&self) -> bool {
        !self.inner.closed.load(Ordering::SeqCst)
    }

    pub fn attach_session(
        &self,
        session_id: String,
        updates: mpsc::UnboundedSender<Value>,
        permission: PermissionHandler,
    ) {
        let buffered = {
            let mut listeners = self
                .inner
                .listeners
                .lock()
                .expect("listeners mutex poisoned");
            let buffered = self
                .inner
                .buffered_usage_updates
                .lock()
                .expect("buffered usage updates mutex poisoned")
                .remove(&session_id);
            listeners.insert(
                session_id,
                SessionListener {
                    updates: updates.clone(),
                    permission,
                },
            );
            buffered
        };
        if let Some(update) = buffered {
            let _ = updates.send(update);
        }
    }

    pub fn detach_session(&self, session_id: &str) {
        self.inner
            .listeners
            .lock()
            .expect("listeners mutex poisoned")
            .remove(session_id);
    }

    pub async fn initialize(
        &self,
        client_name: &str,
        client_version: &str,
        timeout: Duration,
    ) -> Result<AcpInitializeResult, Fault> {
        let value = self
            .request(
                "initialize",
                json!({
                    "protocolVersion": 1,
                    "clientInfo": {
                        "name": client_name,
                        "version": client_version,
                    },
                    "clientCapabilities": {
                        "fs": {
                            "readTextFile": false,
                            "writeTextFile": false,
                        },
                        "terminal": false,
                    }
                }),
                Some(timeout),
            )
            .await?;
        serde_json::from_value(value).map_err(|err| {
            Fault::new(
                FaultKind::TurnModelUpstreamUnclassified,
                format!("invalid ACP initialize response: {err}"),
            )
        })
    }

    pub async fn session_new(
        &self,
        params: Value,
        timeout: Duration,
    ) -> Result<AcpSessionOpened, Fault> {
        let value = self.request("session/new", params, Some(timeout)).await?;
        serde_json::from_value(value).map_err(|err| {
            Fault::new(
                FaultKind::TurnModelUpstreamUnclassified,
                format!("invalid ACP session/new response: {err}"),
            )
        })
    }

    pub async fn session_resume(
        &self,
        params: Value,
        timeout: Duration,
    ) -> Result<AcpSessionOpened, Fault> {
        let value = self
            .request("session/resume", params, Some(timeout))
            .await?;
        serde_json::from_value(value).map_err(|err| {
            Fault::new(
                FaultKind::TurnModelUpstreamUnclassified,
                format!("invalid ACP session/resume response: {err}"),
            )
        })
    }

    pub async fn session_set_config_option(
        &self,
        session_id: &str,
        config_id: &str,
        value: &str,
        timeout: Duration,
    ) -> Result<Vec<AcpConfigOption>, Fault> {
        let raw = self
            .request(
                "session/set_config_option",
                json!({
                    "sessionId": session_id,
                    "configId": config_id,
                    "value": value,
                }),
                Some(timeout),
            )
            .await?;
        let options = raw
            .get("configOptions")
            .cloned()
            .unwrap_or(Value::Array(Vec::new()));
        serde_json::from_value(options).map_err(|err| {
            Fault::new(
                FaultKind::TurnModelUpstreamUnclassified,
                format!("invalid ACP session/set_config_option response: {err}"),
            )
        })
    }

    /// Writes a `session/prompt` request on stdin before returning so callers can
    /// preserve strict wire ordering across sequential steer dispatches while
    /// awaiting responses concurrently.
    pub async fn start_session_prompt(
        &self,
        session_id: &str,
        text: &str,
    ) -> Result<PendingPrompt, Fault> {
        let inner = self
            .start_request(
                "session/prompt",
                json!({
                    "sessionId": session_id,
                    "prompt": [{ "type": "text", "text": text }],
                }),
            )
            .await?;
        Ok(PendingPrompt { inner })
    }

    pub async fn session_cancel(&self, session_id: &str) {
        let _ = self
            .notify("session/cancel", json!({ "sessionId": session_id }))
            .await;
    }

    pub async fn session_close(&self, session_id: &str) {
        self.detach_session(session_id);
        self.inner
            .buffered_usage_updates
            .lock()
            .expect("buffered usage updates mutex poisoned")
            .remove(session_id);
        if !self.is_alive() {
            return;
        }
        let _ = self
            .request(
                "session/close",
                json!({ "sessionId": session_id }),
                Some(Duration::from_secs(5)),
            )
            .await;
    }

    pub async fn shutdown(&self) {
        self.inner.closed.store(true, Ordering::SeqCst);
        fail_all_pending(&self.inner, -32001, "ACP client shutting down");
        let mut child_guard = self.inner.child.lock().await;
        if let Some(mut child) = child_guard.take() {
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(3), child.wait()).await;
        }
    }

    pub async fn notify(&self, method: &str, params: Value) -> Result<(), Fault> {
        if !self.is_alive() {
            return Err(Fault::new(
                FaultKind::TurnModelRequestFailed,
                "ACP process is no longer running",
            ));
        }
        let payload = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        write_json_line(&self.inner, &payload).await
    }

    pub async fn start_request(
        &self,
        method: &'static str,
        params: Value,
    ) -> Result<PendingRequest, Fault> {
        if !self.is_alive() {
            return Err(self.closed_fault(method));
        }
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.inner
            .pending
            .lock()
            .expect("pending mutex poisoned")
            .insert(id, tx);

        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        if let Err(err) = write_json_line(&self.inner, &payload).await {
            self.inner
                .pending
                .lock()
                .expect("pending mutex poisoned")
                .remove(&id);
            return Err(err);
        }

        Ok(PendingRequest {
            client: self.clone(),
            id,
            method,
            rx,
        })
    }

    pub async fn request(
        &self,
        method: &'static str,
        params: Value,
        timeout: Option<Duration>,
    ) -> Result<Value, Fault> {
        self.start_request(method, params)
            .await?
            .wait(timeout)
            .await
    }

    fn closed_fault(&self, method: &str) -> Fault {
        if self.inner.auth_prompt_seen.load(Ordering::SeqCst) {
            return Fault::new(
                FaultKind::TurnModelUpstreamAuthenticationFailed,
                "Antigravity authentication required (run `agy acp --login` or sign in to this profile)",
            );
        }
        let tail = self
            .inner
            .stderr_tail
            .lock()
            .expect("stderr tail mutex poisoned")
            .trim()
            .to_owned();
        if tail.is_empty() {
            Fault::new(
                FaultKind::TurnModelRequestFailed,
                format!("ACP connection closed during `{method}`"),
            )
        } else {
            let excerpt: String = tail
                .lines()
                .rev()
                .take(4)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect::<Vec<_>>()
                .join(" | ");
            Fault::new(
                FaultKind::TurnModelRequestFailed,
                format!("ACP connection closed during `{method}`: {excerpt}"),
            )
        }
    }
}

fn map_rpc_error(method: &str, err: &RpcErrorPayload) -> Fault {
    let lower = err.message.to_ascii_lowercase();
    let kind = if err.code == -32000
        || lower.contains("authentication required")
        || lower.contains("no browser is available")
    {
        FaultKind::TurnModelUpstreamAuthenticationFailed
    } else if err.code == -32602 {
        FaultKind::SessionConfigInvalid
    } else if lower.contains("rate limit") || lower.contains("429") || lower.contains("quota") {
        FaultKind::TurnModelUpstreamRateLimited
    } else {
        FaultKind::TurnModelRequestFailed
    };
    let msg = if kind == FaultKind::TurnModelUpstreamAuthenticationFailed {
        format!(
            "Antigravity authentication required during `{method}` ({}): sign in via `agy` or `agy acp --login`",
            err.message
        )
    } else {
        format!("ACP `{method}` failed (code {}): {}", err.code, err.message)
    };
    Fault::new(kind, msg)
}

async fn write_json_line(inner: &ClientInner, value: &Value) -> Result<(), Fault> {
    let mut bytes = serde_json::to_vec(value).map_err(|err| {
        Fault::new(
            FaultKind::SessionInternalUnexpected,
            format!("failed to encode ACP JSON-RPC frame: {err}"),
        )
    })?;
    bytes.push(b'\n');
    let mut stdin = inner.stdin.lock().await;
    stdin.write_all(&bytes).await.map_err(|err| {
        Fault::new(
            FaultKind::TurnModelRequestFailed,
            format!("failed to write to ACP stdin: {err}"),
        )
    })?;
    stdin.flush().await.map_err(|err| {
        Fault::new(
            FaultKind::TurnModelRequestFailed,
            format!("failed to flush ACP stdin: {err}"),
        )
    })?;
    Ok(())
}

fn fail_all_pending(inner: &ClientInner, code: i64, message: &str) {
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

async fn stdout_loop(inner: Arc<ClientInner>, stdout: tokio::process::ChildStdout) {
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
                if trimmed.starts_with(AUTH_STDOUT_PREFIX) {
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
    fail_all_pending(&inner, -32001, "ACP stdout stream closed");
}

fn dispatch_frame(inner: &Arc<ClientInner>, msg: Value) {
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
                    let result = msg.get("result").cloned().unwrap_or(Value::Null);
                    let _ = tx.send(Ok(result));
                }
            }
        }
        return;
    }

    let Some(method) = msg.get("method").and_then(Value::as_str) else {
        return;
    };
    let params = msg.get("params").cloned().unwrap_or(Value::Null);

    if has_id {
        // Server-initiated request (e.g., `session/request_permission`).
        let id = msg.get("id").cloned().unwrap_or(Value::Null);
        let inner_clone = Arc::clone(inner);
        let method_owned = method.to_owned();
        tokio::spawn(async move {
            let reply = if method_owned == "session/request_permission" {
                let sid = params
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let handler = inner_clone
                    .listeners
                    .lock()
                    .expect("listeners mutex poisoned")
                    .get(sid)
                    .map(|l| Arc::clone(&l.permission));
                let result = match handler {
                    Some(h) => h(params).await,
                    None => json!({ "outcome": { "outcome": "cancelled" } }),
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
                        "message": format!("method `{method_owned}` is not supported by MiniCore"),
                    }
                })
            };
            let _ = write_json_line(&inner_clone, &reply).await;
        });
    } else if method == "session/update" {
        let sid = params
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if let Some(update) = params.get("update").cloned() {
            let tx = {
                let listeners = inner.listeners.lock().expect("listeners mutex poisoned");
                if let Some(listener) = listeners.get(sid) {
                    Some(listener.updates.clone())
                } else {
                    if !sid.is_empty()
                        && update.get("sessionUpdate").and_then(Value::as_str)
                            == Some("usage_update")
                    {
                        inner
                            .buffered_usage_updates
                            .lock()
                            .expect("buffered usage updates mutex poisoned")
                            .insert(sid.to_owned(), update.clone());
                    }
                    None
                }
            };
            if let Some(tx) = tx {
                let _ = tx.send(update);
            }
        }
    }
}
