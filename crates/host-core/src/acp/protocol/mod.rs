//! Pure-Rust Agent Client Protocol (ACP) v1 JSON-RPC 2.0 client over stdio.

mod transport;
mod types;

pub use types::{
    AcpConfigOption, AcpInitializeResult, AcpPromptResult, AcpRequestError, AcpRpcError,
    AcpSessionOpened, AcpUsage, PermissionHandler,
};

use minicore_host_protocol::{Fault, FaultKind};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    process::Command,
    sync::{Mutex as AsyncMutex, mpsc, oneshot},
};
use transport::{ClientInner, SessionListener, fail_all_pending, spawn_io_loops, write_json_line};
use types::{RpcErrorPayload, map_rpc_error};

/// An already-transmitted JSON-RPC request waiting for its server response.
pub struct PendingRequest {
    client: AcpClient,
    id: u64,
    method: &'static str,
    rx: oneshot::Receiver<Result<Value, RpcErrorPayload>>,
}

impl PendingRequest {
    pub async fn wait_structured(
        self,
        timeout: Option<Duration>,
    ) -> Result<Value, AcpRequestError> {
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
                    return Err(AcpRequestError::Fault(Fault::new(
                        FaultKind::TurnModelRequestFailed,
                        format!(
                            "ACP request `{}` timed out after {}s",
                            self.method,
                            dur.as_secs()
                        ),
                    )));
                }
            },
            None => self.rx.await,
        };

        match response {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(rpc_err)) => Err(AcpRequestError::Rpc(Box::new(AcpRpcError {
                method: self.method,
                fault: map_rpc_error(self.method, &rpc_err),
                code: rpc_err.code,
                message: rpc_err.message,
            }))),
            Err(_) => Err(AcpRequestError::Fault(
                self.client.closed_fault(self.method),
            )),
        }
    }

    pub async fn wait(self, timeout: Option<Duration>) -> Result<Value, Fault> {
        self.wait_structured(timeout)
            .await
            .map_err(AcpRequestError::into_fault)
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

        spawn_io_loops(&inner, stdout, stderr);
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
    ) -> Result<AcpSessionOpened, AcpRequestError> {
        let value = self
            .start_request("session/resume", params)
            .await?
            .wait_structured(Some(timeout))
            .await?;
        serde_json::from_value(value).map_err(|err| {
            AcpRequestError::Fault(Fault::new(
                FaultKind::TurnModelUpstreamUnclassified,
                format!("invalid ACP session/resume response: {err}"),
            ))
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
