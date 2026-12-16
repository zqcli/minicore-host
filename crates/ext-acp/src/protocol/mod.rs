//! Pure-Rust Agent Client Protocol (ACP) v1 JSON-RPC 2.0 client over stdio.

mod transport;
mod types;

pub use types::{
    AcpConfigOption, AcpInitializeResult, AcpPromptResult, AcpSessionOpened, AcpUsage,
    PermissionHandler,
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
    sync::{Mutex as AsyncMutex, Notify, mpsc, oneshot},
};
use transport::{ClientInner, SessionListener, spawn_io_loops, write_json_line};
use types::{RpcErrorPayload, map_rpc_error};

/// An already-transmitted JSON-RPC request waiting for its server response.
pub struct PendingRequest {
    client: AcpClient,
    id: u64,
    method: &'static str,
    rx: oneshot::Receiver<Result<Value, RpcErrorPayload>>,
}

impl Drop for PendingRequest {
    fn drop(&mut self) {
        self.client
            .inner
            .pending
            .lock()
            .expect("pending mutex poisoned")
            .remove(&self.id);
    }
}

impl PendingRequest {
    pub async fn wait(mut self, timeout: Option<Duration>) -> Result<Value, Fault> {
        let response = match timeout {
            Some(dur) => match tokio::time::timeout(dur, &mut self.rx).await {
                Ok(res) => res,
                Err(_) => {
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
            None => (&mut self.rx).await,
        };

        match response {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(rpc_err)) => Err(map_rpc_error(
                self.method,
                &rpc_err,
                self.client.inner.auth_message,
            )),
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
        let result: AcpPromptResult = serde_json::from_value(raw).map_err(|err| {
            Fault::new(
                FaultKind::TurnModelUpstreamUnclassified,
                format!("invalid ACP session/prompt response: {err}"),
            )
        })?;
        if result
            .stop_reason
            .as_deref()
            .is_none_or(|reason| reason.trim().is_empty())
        {
            return Err(Fault::new(
                FaultKind::TurnModelUpstreamUnclassified,
                "ACP session/prompt response omitted its stopReason",
            ));
        }
        Ok(result)
    }
}

/// Live stdio JSON-RPC 2.0 connection to a spawned ACP process (ACP).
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
        auth_message: &'static str,
        auth_prefix: Option<&'static str>,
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
            auth_message,
            auth_prefix,
            stdin: AsyncMutex::new(stdin),
            force_cancel: Default::default(),
            child: AsyncMutex::new(Some(child)),
            io_tasks: AsyncMutex::new(Vec::new()),
            next_id: AtomicU64::new(1),
            pending: Mutex::new(HashMap::new()),
            listeners: Mutex::new(HashMap::new()),
            buffered_usage_updates: Mutex::new(HashMap::new()),
            session_commands: Mutex::new(HashMap::new()),
            session_commands_changed: Notify::new(),
            stderr_tail: Mutex::new(String::new()),
            closed: AtomicBool::new(false),
            auth_prompt_seen: AtomicBool::new(false),
        });

        let tasks = spawn_io_loops(&inner, stdout, stderr);
        if let Ok(mut guard) = inner.io_tasks.try_lock() {
            *guard = tasks;
        }
        Ok(Self { inner })
    }

    pub fn is_alive(&self) -> bool {
        !self.inner.closed.load(Ordering::SeqCst)
    }

    /// Latest advertised commands, including announcements before a turn listener
    /// was attached. `None` means the server has not supplied a command catalog.
    pub fn supports_command(&self, session_id: &str, command: &str) -> Option<bool> {
        self.inner
            .session_commands
            .lock()
            .expect("session commands mutex poisoned")
            .get(session_id)
            .map(|commands| commands.iter().any(|name| name == command))
    }

    /// A command catalog may follow the session-open response. Wait for the
    /// first catalog instead of treating an unannounced capability as absent.
    pub async fn wait_for_command(
        &self,
        session_id: &str,
        command: &str,
        timeout: Duration,
    ) -> Result<bool, Fault> {
        let wait = async {
            loop {
                let changed = self.inner.session_commands_changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if !self.is_alive() || self.inner.auth_prompt_seen.load(Ordering::SeqCst) {
                    return Err(self.closed_fault("available_commands_update"));
                }
                if let Some(supported) = self.supports_command(session_id, command) {
                    return Ok(supported);
                }
                changed.await;
            }
        };
        tokio::time::timeout(timeout, wait).await.map_err(|_| {
            Fault::new(
                FaultKind::TurnModelRequestFailed,
                "ACP timed out waiting for the session command catalog",
            )
        })?
    }

    pub fn attach_session(
        &self,
        session_id: String,
        updates: mpsc::UnboundedSender<Value>,
        permission: PermissionHandler,
    ) {
        let mut listeners = self
            .inner
            .listeners
            .lock()
            .expect("listeners mutex poisoned");
        if let Some(Some(update)) = self
            .inner
            .buffered_usage_updates
            .lock()
            .expect("usage mutex poisoned")
            .insert(session_id.clone(), None)
        {
            let _ = updates.send(update);
        }
        if let Some(old) = listeners.insert(
            session_id,
            SessionListener {
                updates,
                permission: transport::TurnPermissionBinding {
                    handler: permission,
                    detached: Default::default(),
                },
            },
        ) {
            old.permission.detached.cancel();
        }
    }

    pub fn detach_session(&self, session_id: &str) {
        let mut listeners = self
            .inner
            .listeners
            .lock()
            .expect("listeners mutex poisoned");
        if let Some(listener) = listeners.remove(session_id) {
            listener.permission.detached.cancel();
        }
        self.inner
            .buffered_usage_updates
            .lock()
            .expect("usage mutex poisoned")
            .insert(session_id.to_owned(), None);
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
                        "session": { "compaction": {} },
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
        let mut raw = self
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
            .get_mut("configOptions")
            .map(Value::take)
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
            .session_commands
            .lock()
            .expect("session commands mutex poisoned")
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

    pub(super) fn force_close(&self) {
        transport::force_close(&self.inner);
    }

    pub async fn shutdown(&self) -> Result<(), Fault> {
        self.force_close();
        let mut first_err = transport::reap(&self.inner).await.err();
        let tasks = std::mem::take(&mut *self.inner.io_tasks.lock().await);
        for mut task in tasks {
            match tokio::time::timeout(Duration::from_secs(3), &mut task).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    first_err.get_or_insert_with(|| {
                        Fault::new(
                            FaultKind::HostInternalUnexpected,
                            format!("ACP I/O task failed during shutdown: {err}"),
                        )
                    });
                }
                Err(_) => {
                    task.abort();
                    let _ = task.await;
                    first_err.get_or_insert_with(|| {
                        Fault::new(
                            FaultKind::HostInternalUnexpected,
                            "timed out waiting for ACP I/O task shutdown",
                        )
                    });
                }
            }
        }
        first_err.map_or(Ok(()), Err)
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
        let pending = PendingRequest {
            client: self.clone(),
            id,
            method,
            rx,
        };
        write_json_line(&self.inner, &payload).await?;
        Ok(pending)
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
                self.inner.auth_message,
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
