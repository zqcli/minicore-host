//! Minimal loopback Streamable HTTP MCP server exposing MiniCore's bound
//! `ToolSet` (`read`, `write`, `edit`, `apply_patch`, `bash`, `glob`, `grep`,
//! `agent`, etc.) directly to external ACP harnesses without leaving the Host
//! process.

use minicore_host_protocol::{Fault, FaultKind};
use minicore_host_runtime::{
    ToolCallId,
    tools::{
        ToolContext, ToolExecutionOutcome, ToolInvocation, ToolName, ToolOutput, ToolProgressSink,
        ToolResultOutcome, ToolSet, ToolSpec,
    },
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::Notify,
};
use tokio_util::sync::CancellationToken;

/// Name under which MiniCore registers its loopback MCP server with ACP.
pub const MINICORE_MCP_SERVER_NAME: &str = "minicore";
const MCP_PROTOCOL_VERSION: &str = "2025-03-26";
const MAX_HTTP_BODY_BYTES: usize = 8 * 1024 * 1024;
const SSE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
const MCP_CANCEL_CLEANUP_GRACE: Duration = Duration::from_secs(5);

/// Completed result captured directly from MiniCore's native tool execution.
#[derive(Clone, Debug)]
pub struct NativeMcpToolResult {
    pub tool_name: String,
    pub outcome: ToolResultOutcome,
    pub output: ToolOutput,
}

#[derive(Clone, Debug)]
struct PendingAcpCall {
    acp_call_id: String,
    tool_name: String,
    arguments: Value,
}

/// Correlates ACP `tool_call` notifications with in-process MCP `tools/call`
/// executions so MiniCore renders a single native-grade tool card with real
/// streaming output and `DelegationAssociation`s (never duplicate cards).
#[derive(Default)]
pub struct McpCallCorrelator {
    inner: Mutex<CorrelatorState>,
    acp_registered: Notify,
}

#[derive(Default)]
struct CorrelatorState {
    pending_acp: VecDeque<PendingAcpCall>,
    completed_native: HashMap<String, NativeMcpToolResult>,
    active_calls: HashMap<String, CancellationToken>,
    cancelled_before_register: std::collections::HashSet<String>,
    fallback_seq: u64,
}

impl McpCallCorrelator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a MiniCore MCP tool call reported by ACP (called AFTER
    /// `HarnessTurnSink::start_tool_call` has registered the `ToolRecord`).
    pub fn register_acp_call(&self, acp_call_id: String, tool_name: String, arguments: Value) {
        self.inner
            .lock()
            .expect("correlator mutex poisoned")
            .pending_acp
            .push_back(PendingAcpCall {
                acp_call_id,
                tool_name,
                arguments,
            });
        self.acp_registered.notify_waiters();
    }

    fn try_claim_locked(
        state: &mut CorrelatorState,
        tool_name: &str,
        arguments: &Value,
    ) -> Option<String> {
        let pos = state
            .pending_acp
            .iter()
            .position(|entry| entry.tool_name == tool_name && &entry.arguments == arguments)
            .or_else(|| {
                state
                    .pending_acp
                    .iter()
                    .position(|entry| entry.tool_name == tool_name)
            })?;
        Some(
            state
                .pending_acp
                .remove(pos)
                .expect("valid index")
                .acp_call_id,
        )
    }

    /// Claims the matching ACP `toolCallId` immediately if already registered,
    /// otherwise waits up to `timeout` for the ACP stdio `tool_call` notification
    /// (which can trail loopback HTTP `tools/call` by a few milliseconds).
    pub async fn claim_call_id_wait(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> String {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.acp_registered.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.inner.lock().expect("correlator mutex poisoned");
                if let Some(id) = Self::try_claim_locked(&mut state, tool_name, arguments) {
                    return id;
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                let mut state = self.inner.lock().expect("correlator mutex poisoned");
                if let Some(id) = Self::try_claim_locked(&mut state, tool_name, arguments) {
                    return id;
                }
                state.fallback_seq += 1;
                return format!("mcp_{}_{}", tool_name, state.fallback_seq);
            }
            let _ = tokio::time::timeout(deadline - now, notified).await;
        }
    }

    /// Synchronous immediate claim (used by unit tests).
    #[cfg(test)]
    pub fn claim_call_id(&self, tool_name: &str, arguments: &Value) -> String {
        let mut state = self.inner.lock().expect("correlator mutex poisoned");
        if let Some(id) = Self::try_claim_locked(&mut state, tool_name, arguments) {
            return id;
        }
        state.fallback_seq += 1;
        format!("mcp_{}_{}", tool_name, state.fallback_seq)
    }

    /// Stores the native MiniCore `ToolResult` for the projector to commit.
    pub fn record_native_result(&self, call_id: String, result: NativeMcpToolResult) {
        self.inner
            .lock()
            .expect("correlator mutex poisoned")
            .completed_native
            .insert(call_id, result);
    }

    /// Takes the native MiniCore result when ACP finishes the correlated call.
    pub fn take_native_result(&self, call_id: &str) -> Option<NativeMcpToolResult> {
        self.inner
            .lock()
            .expect("correlator mutex poisoned")
            .completed_native
            .remove(call_id)
    }

    /// Registers a per-call cancellation token for an active MCP tool call.
    /// If ACP already settled/cancelled this `call_id` before registration,
    /// the token is cancelled immediately.
    pub fn register_active_call(&self, call_id: String, token: CancellationToken) {
        let mut state = self.inner.lock().expect("correlator mutex poisoned");
        if state.cancelled_before_register.remove(&call_id) {
            token.cancel();
            return;
        }
        state.active_calls.insert(call_id, token);
    }

    /// Unregisters the active MCP call token once execution finishes.
    pub fn unregister_active_call(&self, call_id: &str) {
        let mut state = self.inner.lock().expect("correlator mutex poisoned");
        state.active_calls.remove(call_id);
        state.cancelled_before_register.remove(call_id);
    }

    /// Cancels an in-flight MCP tool execution when ACP settles/cancels its
    /// call (e.g. client-side MCP timeout) so subprocesses and output leases
    /// clean up immediately.
    pub fn cancel_call(&self, call_id: &str) {
        let mut state = self.inner.lock().expect("correlator mutex poisoned");
        if let Some(token) = state.active_calls.remove(call_id) {
            token.cancel();
        } else if !state.completed_native.contains_key(call_id) {
            state.cancelled_before_register.insert(call_id.to_owned());
        }
    }
}

/// Active Turn bindings mounted into a persistent MCP tenant during `session/prompt`.
#[derive(Clone)]
pub struct ActiveTurnMcpSlot {
    pub tools: ToolSet,
    pub tool_timeout: Duration,
    pub cancellation: CancellationToken,
    pub correlator: Arc<McpCallCorrelator>,
    /// Returns a fresh `<current-team>` block whenever the collaboration team
    /// state changed since the last block sent to this AGY session.
    pub team_tail_appender: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>>,
}

struct TenantState {
    secret: String,
    specs: Mutex<Vec<ToolSpec>>,
    active_turn: Mutex<Option<ActiveTurnMcpSlot>>,
    tools_listed: Arc<Notify>,
    tools_listed_count: AtomicU64,
    roots_ready: Arc<Notify>,
}

/// Handle to one Session's registered MCP tenant; unregisters automatically on Drop.
pub struct McpTenantHandle {
    server: McpServer,
    tenant_key: String,
    secret: String,
    state: Arc<TenantState>,
}

impl McpTenantHandle {
    pub fn url(&self) -> String {
        format!("http://{}/{}", self.server.addr, self.tenant_key)
    }

    pub fn bearer_header(&self) -> String {
        format!("Bearer {}", self.secret)
    }

    pub fn mcp_server_entry(&self) -> Value {
        json!({
            "type": "http",
            "name": MINICORE_MCP_SERVER_NAME,
            "url": self.url(),
            "headers": [
                { "name": "Authorization", "value": self.bearer_header() }
            ]
        })
    }

    pub fn update_specs(&self, specs: Vec<ToolSpec>) {
        *self.state.specs.lock().expect("specs mutex poisoned") = specs;
    }

    pub fn install_turn(&self, slot: ActiveTurnMcpSlot) {
        *self
            .state
            .active_turn
            .lock()
            .expect("active_turn mutex poisoned") = Some(slot);
    }

    pub fn clear_turn(&self) {
        *self
            .state
            .active_turn
            .lock()
            .expect("active_turn mutex poisoned") = None;
    }

    /// Waits briefly until AGY has fetched `tools/list` on this tenant so the
    /// first `session/prompt` never races tool discovery.
    pub async fn wait_for_tools_listed(&self, timeout: Duration) -> bool {
        if self.state.tools_listed_count.load(Ordering::SeqCst) > 0 {
            return true;
        }
        let notified = self.state.tools_listed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.state.tools_listed_count.load(Ordering::SeqCst) > 0 {
            return true;
        }
        if tokio::time::timeout(timeout, notified).await.is_err() {
            return false;
        }
        // Give AGY a brief settle window after `tools/list` / `roots/list_changed`.
        let roots = self.state.roots_ready.notified();
        let _ = tokio::time::timeout(Duration::from_millis(600), roots).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        true
    }
}

impl Drop for McpTenantHandle {
    fn drop(&mut self) {
        self.server
            .tenants
            .lock()
            .expect("tenants mutex poisoned")
            .remove(&self.tenant_key);
    }
}

/// Shared loopback Streamable HTTP MCP server hosted inside `minicore-host`.
#[derive(Clone)]
pub struct McpServer {
    addr: SocketAddr,
    tenants: Arc<Mutex<HashMap<String, Arc<TenantState>>>>,
    shutdown: CancellationToken,
}

impl McpServer {
    pub async fn bind() -> Result<Self, Fault> {
        let listener = TcpListener::bind("127.0.0.1:0").await.map_err(|err| {
            Fault::new(
                FaultKind::SessionResourceMissing,
                format!("failed to bind loopback MCP server: {err}"),
            )
        })?;
        let addr = listener.local_addr().map_err(|err| {
            Fault::new(
                FaultKind::SessionResourceMissing,
                format!("failed to query loopback MCP server address: {err}"),
            )
        })?;
        let tenants: Arc<Mutex<HashMap<String, Arc<TenantState>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let shutdown = CancellationToken::new();

        let accept_tenants = Arc::clone(&tenants);
        let accept_shutdown = shutdown.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = accept_shutdown.cancelled() => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _)) => {
                                let tenants = Arc::clone(&accept_tenants);
                                let shutdown = accept_shutdown.clone();
                                tokio::spawn(async move {
                                    let _ = handle_connection(stream, tenants, shutdown).await;
                                });
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
        });

        Ok(Self {
            addr,
            tenants,
            shutdown,
        })
    }

    pub fn register_tenant(&self, specs: Vec<ToolSpec>) -> Result<McpTenantHandle, Fault> {
        let tenant_key = random_hex(16)?;
        let secret = random_hex(32)?;
        let state = Arc::new(TenantState {
            secret: secret.clone(),
            specs: Mutex::new(specs),
            active_turn: Mutex::new(None),
            tools_listed: Arc::new(Notify::new()),
            tools_listed_count: AtomicU64::new(0),
            roots_ready: Arc::new(Notify::new()),
        });
        self.tenants
            .lock()
            .expect("tenants mutex poisoned")
            .insert(tenant_key.clone(), Arc::clone(&state));
        Ok(McpTenantHandle {
            server: self.clone(),
            tenant_key,
            secret,
            state,
        })
    }

    pub fn shutdown(&self) {
        self.shutdown.cancel();
    }
}

fn random_hex(bytes_len: usize) -> Result<String, Fault> {
    let mut buf = vec![0u8; bytes_len];
    getrandom::fill(&mut buf).map_err(|err| {
        Fault::new(
            FaultKind::SessionInternalUnexpected,
            format!("random token generation failed: {err}"),
        )
    })?;
    let mut out = String::with_capacity(bytes_len * 2);
    for b in buf {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    Ok(out)
}

async fn handle_connection(
    stream: TcpStream,
    tenants: Arc<Mutex<HashMap<String, Arc<TenantState>>>>,
    shutdown: CancellationToken,
) -> std::io::Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let Some((method, path, headers)) = read_http_head(&mut reader).await? else {
        return Ok(());
    };
    if method != "POST" {
        write_simple_response(&mut write_half, 405, "Method Not Allowed", b"").await?;
        return Ok(());
    }

    let tenant_key = path.trim_start_matches('/').split('?').next().unwrap_or("");
    let tenant = tenants
        .lock()
        .expect("tenants mutex poisoned")
        .get(tenant_key)
        .cloned();
    let Some(tenant) = tenant else {
        write_simple_response(&mut write_half, 404, "Not Found", b"").await?;
        return Ok(());
    };

    let expected_auth = format!("Bearer {}", tenant.secret);
    let authorized = headers
        .get("authorization")
        .is_some_and(|got| bool::from(got.as_bytes().ct_eq(expected_auth.as_bytes())));
    if !authorized {
        write_simple_response(&mut write_half, 401, "Unauthorized", b"").await?;
        return Ok(());
    }

    let body = read_http_body(&mut reader, &headers).await?;
    let Ok(msg) = serde_json::from_slice::<Value>(&body) else {
        let err = json!({
            "jsonrpc": "2.0",
            "id": Value::Null,
            "error": { "code": -32700, "message": "Parse error" }
        });
        write_json_response(&mut write_half, &err).await?;
        return Ok(());
    };

    let rpc_method = msg.get("method").and_then(Value::as_str).unwrap_or("");
    let rpc_id = msg.get("id").cloned();

    // JSON-RPC notifications (no `id`) get HTTP 202 Accepted.
    if rpc_id.is_none() || rpc_id.as_ref().is_some_and(Value::is_null) {
        if rpc_method == "notifications/roots/list_changed" {
            tenant.roots_ready.notify_waiters();
        }
        write_simple_response(&mut write_half, 202, "Accepted", b"").await?;
        return Ok(());
    }
    let id = rpc_id.unwrap_or(Value::Null);

    match rpc_method {
        "initialize" => {
            let version = msg
                .pointer("/params/protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or(MCP_PROTOCOL_VERSION);
            let reply = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": version,
                    "capabilities": {
                        "tools": { "listChanged": false }
                    },
                    "serverInfo": {
                        "name": MINICORE_MCP_SERVER_NAME,
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                    "instructions": "MiniCore host tools. Execute all workspace and agent collaboration actions through this MCP server."
                }
            });
            write_json_response(&mut write_half, &reply).await?;
        }
        "ping" => {
            write_json_response(
                &mut write_half,
                &json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
            )
            .await?;
        }
        "tools/list" => {
            let tools: Vec<Value> = tenant
                .specs
                .lock()
                .expect("specs mutex poisoned")
                .iter()
                .map(|spec| {
                    json!({
                        "name": spec.name().as_str(),
                        "description": spec.description().as_str(),
                        "inputSchema": flatten_mcp_input_schema(spec.input_schema()),
                        "_meta": {
                            "antigravity/alwaysLoad": true
                        }
                    })
                })
                .collect();
            let reply = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "tools": tools }
            });
            write_json_response(&mut write_half, &reply).await?;
            tenant.tools_listed_count.fetch_add(1, Ordering::SeqCst);
            tenant.tools_listed.notify_waiters();
        }
        "resources/list" => {
            write_json_response(
                &mut write_half,
                &json!({ "jsonrpc": "2.0", "id": id, "result": { "resources": [] } }),
            )
            .await?;
        }
        "resources/templates/list" => {
            write_json_response(
                &mut write_half,
                &json!({ "jsonrpc": "2.0", "id": id, "result": { "resourceTemplates": [] } }),
            )
            .await?;
        }
        "prompts/list" => {
            write_json_response(
                &mut write_half,
                &json!({ "jsonrpc": "2.0", "id": id, "result": { "prompts": [] } }),
            )
            .await?;
        }
        "tools/call" => {
            handle_tool_call(&mut reader, &mut write_half, &tenant, id, &msg, shutdown).await?;
        }
        other => {
            let reply = json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {
                    "code": -32601,
                    "message": format!("Method not found: {other}")
                }
            });
            write_json_response(&mut write_half, &reply).await?;
        }
    }

    Ok(())
}

async fn handle_tool_call(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    write_half: &mut tokio::net::tcp::OwnedWriteHalf,
    tenant: &Arc<TenantState>,
    id: Value,
    msg: &Value,
    shutdown: CancellationToken,
) -> std::io::Result<()> {
    // Streamable HTTP SSE keeps long-running `bash` / `agent(wait)` calls alive.
    let head = concat!(
        "HTTP/1.1 200 OK\r\n",
        "Content-Type: text/event-stream\r\n",
        "Cache-Control: no-cache, no-transform\r\n",
        "Connection: close\r\n\r\n"
    );
    write_half.write_all(head.as_bytes()).await?;
    write_half.flush().await?;

    let params = msg.get("params").cloned().unwrap_or(Value::Null);
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let arguments = params
        .get("arguments")
        .cloned()
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    let progress_token = params.pointer("/_meta/progressToken").cloned();

    let slot = tenant
        .active_turn
        .lock()
        .expect("active_turn mutex poisoned")
        .clone();
    let Some(slot) = slot else {
        let reply = json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "content": [{ "type": "text", "text": "No active MiniCore Turn is mounted for this session" }],
                "isError": true
            }
        });
        write_sse_event(write_half, &reply).await?;
        return Ok(());
    };

    struct CancelOnDrop(CancellationToken);
    impl Drop for CancelOnDrop {
        fn drop(&mut self) {
            self.0.cancel();
        }
    }

    let call_cancel = slot.cancellation.child_token();
    let _cancel_guard = CancelOnDrop(call_cancel.clone());
    let call_fut = execute_minicore_tool(slot, name, arguments, call_cancel.clone());
    tokio::pin!(call_fut);

    let mut interval = tokio::time::interval(SSE_KEEPALIVE_INTERVAL);
    interval.tick().await;
    let mut ticks: u64 = 0;
    let mut eof_buf = [0_u8; 1];

    let result_value = loop {
        tokio::select! {
            res = &mut call_fut => break res,
            read_res = reader.read(&mut eof_buf) => {
                // Peer closed the HTTP connection (e.g. AGY client-side MCP timeout).
                // Cancel the per-call token immediately and give the tool a bounded
                // cleanup window so child processes and output leases release cleanly.
                if matches!(read_res, Ok(0) | Err(_)) {
                    call_cancel.cancel();
                    let _ = tokio::time::timeout(MCP_CANCEL_CLEANUP_GRACE, &mut call_fut).await;
                    return Ok(());
                }
            }
            _ = shutdown.cancelled() => {
                call_cancel.cancel();
                let _ = tokio::time::timeout(MCP_CANCEL_CLEANUP_GRACE, &mut call_fut).await;
                break json!({
                    "content": [{ "type": "text", "text": "MiniCore host shutting down" }],
                    "isError": true
                });
            }
            _ = interval.tick() => {
                ticks += 1;
                if write_half.write_all(b": keepalive\n\n").await.is_err() {
                    call_cancel.cancel();
                    let _ = tokio::time::timeout(MCP_CANCEL_CLEANUP_GRACE, &mut call_fut).await;
                    return Ok(());
                }
                if let Some(token) = &progress_token {
                    let note = json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/progress",
                        "params": {
                            "progressToken": token,
                            "progress": ticks,
                            "message": "MiniCore tool is running"
                        }
                    });
                    if write_sse_event(write_half, &note).await.is_err() {
                        call_cancel.cancel();
                        let _ = tokio::time::timeout(MCP_CANCEL_CLEANUP_GRACE, &mut call_fut).await;
                        return Ok(());
                    }
                }
                let _ = write_half.flush().await;
            }
        }
    };

    let reply = json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result_value,
    });
    write_sse_event(write_half, &reply).await?;
    write_half.flush().await
}

async fn execute_minicore_tool(
    slot: ActiveTurnMcpSlot,
    name: String,
    arguments: Value,
    call_cancel: CancellationToken,
) -> Value {
    let call_id_str = slot
        .correlator
        .claim_call_id_wait(&name, &arguments, Duration::from_secs(3))
        .await;
    struct UnregisterActiveCall {
        correlator: Arc<McpCallCorrelator>,
        call_id: String,
    }
    impl Drop for UnregisterActiveCall {
        fn drop(&mut self) {
            self.correlator.unregister_active_call(&self.call_id);
        }
    }
    slot.correlator
        .register_active_call(call_id_str.clone(), call_cancel.clone());
    let _unregister = UnregisterActiveCall {
        correlator: Arc::clone(&slot.correlator),
        call_id: call_id_str.clone(),
    };
    let Ok(tool_name) = name.parse::<ToolName>() else {
        return mcp_error(&format!("invalid MiniCore tool name `{name}`"));
    };
    let Some(tool) = slot.tools.get(&tool_name) else {
        return mcp_error(&format!("tool `{name}` is not enabled for this agent"));
    };
    let Ok(call_id) = call_id_str.parse::<ToolCallId>() else {
        return mcp_error("invalid correlated tool call ID");
    };
    let invocation = match ToolInvocation::new(call_id, tool_name, arguments) {
        Ok(inv) => inv,
        Err(err) => return mcp_error(&format!("invalid tool invocation: {err}")),
    };
    let ctx = ToolContext {
        cancellation: call_cancel,
        deadline: Instant::now() + slot.tool_timeout,
        progress: ToolProgressSink::default(),
    };

    let exec_result = tokio::time::timeout(slot.tool_timeout, tool.execute(invocation, ctx)).await;
    let (outcome, output, is_error) = match exec_result {
        Ok(Ok(ToolExecutionOutcome::Completed(output))) => {
            (ToolResultOutcome::Success, output, false)
        }
        Ok(Ok(ToolExecutionOutcome::Failed(output))) => (ToolResultOutcome::Failed, output, true),
        Ok(Ok(ToolExecutionOutcome::RequestInput(_))) => {
            let output = safe_tool_output("interactive tool input is not supported over MCP");
            (ToolResultOutcome::Failed, output, true)
        }
        Ok(Err(err)) => {
            let outcome = match err.kind() {
                minicore_host_runtime::tools::ToolErrorKind::Cancelled => {
                    ToolResultOutcome::Cancelled
                }
                _ => ToolResultOutcome::Failed,
            };
            let output = safe_tool_output(&err.to_string());
            (outcome, output, true)
        }
        Err(_) => {
            let output = safe_tool_output("tool execution timed out");
            (ToolResultOutcome::Failed, output, true)
        }
    };

    let mut text = output.content().as_str().to_owned();
    slot.correlator.record_native_result(
        call_id_str,
        NativeMcpToolResult {
            tool_name: name,
            outcome,
            output,
        },
    );
    if let Some(appender) = &slot.team_tail_appender
        && let Some(team_block) = appender()
    {
        if text.is_empty() {
            text = team_block;
        } else {
            text.push_str("\n\n");
            text.push_str(&team_block);
        }
    }

    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": is_error,
    })
}

fn mcp_error(message: &str) -> Value {
    json!({
        "content": [{ "type": "text", "text": message }],
        "isError": true,
    })
}

/// Sanitizes arbitrary text into a valid runtime `ToolOutput`.
pub fn safe_tool_output(raw: &str) -> ToolOutput {
    if let Ok(out) = ToolOutput::new(raw) {
        return out;
    }
    let cleaned: String = raw
        .chars()
        .filter(|&c| c == '\n' || c == '\r' || c == '\t' || !c.is_control())
        .collect();
    ToolOutput::new(&cleaned)
        .unwrap_or_else(|_| ToolOutput::new("").expect("empty string is valid tool output"))
}

async fn read_http_head(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> std::io::Result<Option<(String, String, HashMap<String, String>)>> {
    let mut request_line = String::new();
    let n = reader.read_line(&mut request_line).await?;
    if n == 0 {
        return Ok(None);
    }
    let parts: Vec<&str> = request_line.split_whitespace().collect();
    if parts.len() < 2 {
        return Ok(None);
    }
    let method = parts[0].to_owned();
    let path = parts[1].to_owned();

    let mut headers = HashMap::new();
    let mut line = String::new();
    loop {
        line.clear();
        let read = reader.read_line(&mut line).await?;
        if read == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    Ok(Some((method, path, headers)))
}

async fn read_http_body(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    headers: &HashMap<String, String>,
) -> std::io::Result<Vec<u8>> {
    if headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"))
    {
        let mut out = Vec::new();
        let mut size_line = String::new();
        loop {
            size_line.clear();
            if reader.read_line(&mut size_line).await? == 0 {
                break;
            }
            let hex = size_line.trim().split(';').next().unwrap_or("0");
            let len = usize::from_str_radix(hex, 16).unwrap_or(0);
            if len == 0 {
                let mut trailer = String::new();
                let _ = reader.read_line(&mut trailer).await;
                break;
            }
            if out.len().saturating_add(len) > MAX_HTTP_BODY_BYTES {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "chunked HTTP body exceeded limit",
                ));
            }
            let mut chunk = vec![0u8; len];
            reader.read_exact(&mut chunk).await?;
            out.extend_from_slice(&chunk);
            let mut crlf = [0u8; 2];
            let _ = reader.read_exact(&mut crlf).await;
        }
        return Ok(out);
    }

    let content_length = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    if content_length > MAX_HTTP_BODY_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "HTTP body exceeded limit",
        ));
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body).await?;
    }
    Ok(body)
}

async fn write_simple_response(
    write_half: &mut tokio::net::tcp::OwnedWriteHalf,
    status: u16,
    reason: &str,
    body: &[u8],
) -> std::io::Result<()> {
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    write_half.write_all(head.as_bytes()).await?;
    if !body.is_empty() {
        write_half.write_all(body).await?;
    }
    write_half.flush().await
}

async fn write_json_response(
    write_half: &mut tokio::net::tcp::OwnedWriteHalf,
    value: &Value,
) -> std::io::Result<()> {
    let body = serde_json::to_vec(value).unwrap_or_default();
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    write_half.write_all(head.as_bytes()).await?;
    write_half.write_all(&body).await?;
    write_half.flush().await
}

async fn write_sse_event(
    write_half: &mut tokio::net::tcp::OwnedWriteHalf,
    value: &Value,
) -> std::io::Result<()> {
    let payload = serde_json::to_string(value).unwrap_or_default();
    let frame = format!("event: message\ndata: {payload}\n\n");
    write_half.write_all(frame.as_bytes()).await
}

/// Flattens top-level `oneOf` tool schemas (such as `agent`) into a standard
/// single-object JSON Schema for MCP `tools/list` export.
///
/// External ACP harnesses like Antigravity inject a required top-level
/// `toolSummary` field into eager MCP tools and validate arguments locally
/// before stripping it. A top-level `oneOf` schema (where each branch carries
/// its own `additionalProperties: false` and lacks `toolSummary`) deadlocks
/// that validator and inflates eager prompt budget; flattening preserves every
/// parameter's structure while MiniCore's Rust tool parser remains the
/// authoritative validator on `tools/call`.
pub(crate) fn flatten_mcp_input_schema(schema: &Value) -> Value {
    let Some(branches) = schema.get("oneOf").and_then(Value::as_array) else {
        return schema.clone();
    };
    if branches.is_empty() {
        return schema.clone();
    }
    let defs = schema.get("$defs").and_then(Value::as_object);

    let mut merged_props = serde_json::Map::new();
    for branch in branches {
        let Some(props) = branch.get("properties").and_then(Value::as_object) else {
            continue;
        };
        for (key, prop_schema) in props {
            let normalized = normalize_single_property(prop_schema, defs);
            match merged_props.remove(key) {
                Some(existing) => {
                    merged_props.insert(
                        key.clone(),
                        merge_property_schema(existing, normalized, defs),
                    );
                }
                None => {
                    merged_props.insert(key.clone(), normalized);
                }
            }
        }
    }

    let common_required = intersect_required(branches);

    let mut out = serde_json::Map::new();
    out.insert("type".into(), json!("object"));
    if let Some(defs_map) = defs {
        let pruned = prune_unused_defs(&Value::Object(merged_props.clone()), defs_map);
        if !pruned.is_empty() {
            out.insert("$defs".into(), Value::Object(pruned));
        }
    }
    out.insert("properties".into(), Value::Object(merged_props));
    if !common_required.is_empty() {
        out.insert(
            "required".into(),
            Value::Array(common_required.into_iter().map(Value::String).collect()),
        );
    }
    Value::Object(out)
}

fn intersect_required(branches: &[Value]) -> Vec<String> {
    let Some(first) = branches
        .first()
        .and_then(|b| b.get("required"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    first
        .iter()
        .filter_map(Value::as_str)
        .filter(|req| {
            branches[1..].iter().all(|branch| {
                branch
                    .get("required")
                    .and_then(Value::as_array)
                    .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(*req)))
            })
        })
        .map(ToOwned::to_owned)
        .collect()
}

fn normalize_single_property(prop: &Value, defs: Option<&serde_json::Map<String, Value>>) -> Value {
    // Flatten nested `oneOf` of objects (e.g. `send.target`) immediately so
    // even a single-branch union becomes a clean object schema.
    if prop.get("oneOf").and_then(Value::as_array).is_some()
        && let Some(leaves) = collect_object_leaves(prop, defs, 0)
    {
        return merge_object_leaves(&leaves, defs);
    }
    prop.clone()
}

fn merge_property_schema(
    existing: Value,
    incoming: Value,
    defs: Option<&serde_json::Map<String, Value>>,
) -> Value {
    if existing == incoming {
        return existing;
    }
    if let (Some(mut vals), Some(more)) = (
        extract_string_literals(&existing),
        extract_string_literals(&incoming),
    ) {
        for v in more {
            if !vals.contains(&v) {
                vals.push(v);
            }
        }
        return json!({
            "type": "string",
            "enum": vals,
        });
    }
    if is_boolean_schema(&existing) && is_boolean_schema(&incoming) {
        if incoming.get("type").and_then(Value::as_str) == Some("boolean") {
            return incoming;
        }
        if existing.get("type").and_then(Value::as_str) == Some("boolean") {
            return existing;
        }
        return json!({ "type": "boolean" });
    }
    if let (Some(mut leaves_a), Some(leaves_b)) = (
        collect_object_leaves(&existing, defs, 0),
        collect_object_leaves(&incoming, defs, 0),
    ) {
        leaves_a.extend(leaves_b);
        return merge_object_leaves(&leaves_a, defs);
    }
    if existing.get("const").is_some() && incoming.get("const").is_none() {
        return incoming;
    }
    existing
}

fn extract_string_literals(val: &Value) -> Option<Vec<String>> {
    let obj = val.as_object()?;
    if let Some(s) = obj.get("const").and_then(Value::as_str) {
        return Some(vec![s.to_owned()]);
    }
    if let Some(arr) = obj.get("enum").and_then(Value::as_array) {
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            out.push(item.as_str()?.to_owned());
        }
        return Some(out);
    }
    None
}

fn is_boolean_schema(val: &Value) -> bool {
    let Some(obj) = val.as_object() else {
        return false;
    };
    obj.get("type").and_then(Value::as_str) == Some("boolean")
        || obj.get("const").is_some_and(Value::is_boolean)
}

fn collect_object_leaves(
    val: &Value,
    defs: Option<&serde_json::Map<String, Value>>,
    depth: usize,
) -> Option<Vec<serde_json::Map<String, Value>>> {
    if depth > 6 {
        return None;
    }
    let obj = val.as_object()?;
    if let Some(ref_path) = obj.get("$ref").and_then(Value::as_str) {
        let name = ref_path.strip_prefix("#/$defs/")?;
        let target = defs?.get(name)?;
        return collect_object_leaves(target, defs, depth + 1);
    }
    if let Some(variants) = obj.get("oneOf").and_then(Value::as_array) {
        let mut leaves = Vec::new();
        for variant in variants {
            leaves.extend(collect_object_leaves(variant, defs, depth + 1)?);
        }
        return (!leaves.is_empty()).then_some(leaves);
    }
    if obj.get("type").and_then(Value::as_str) == Some("object")
        && let Some(props) = obj.get("properties").and_then(Value::as_object)
    {
        return Some(vec![props.clone()]);
    }
    None
}

fn merge_object_leaves(
    leaves: &[serde_json::Map<String, Value>],
    defs: Option<&serde_json::Map<String, Value>>,
) -> Value {
    let mut props = serde_json::Map::new();
    for leaf in leaves {
        for (k, v) in leaf {
            let normalized = normalize_single_property(v, defs);
            match props.remove(k) {
                Some(existing) => {
                    props.insert(k.clone(), merge_property_schema(existing, normalized, defs));
                }
                None => {
                    props.insert(k.clone(), normalized);
                }
            }
        }
    }
    json!({
        "type": "object",
        "properties": Value::Object(props),
    })
}

fn prune_unused_defs(
    root: &Value,
    defs: &serde_json::Map<String, Value>,
) -> serde_json::Map<String, Value> {
    let mut used = std::collections::HashSet::new();
    let mut queue = VecDeque::new();
    collect_def_refs(root, &mut used, &mut queue);
    while let Some(name) = queue.pop_front() {
        if let Some(def_val) = defs.get(&name) {
            collect_def_refs(def_val, &mut used, &mut queue);
        }
    }
    let mut out = serde_json::Map::new();
    for (k, v) in defs {
        if used.contains(k) {
            out.insert(k.clone(), v.clone());
        }
    }
    out
}

fn collect_def_refs(
    value: &Value,
    used: &mut std::collections::HashSet<String>,
    queue: &mut VecDeque<String>,
) {
    match value {
        Value::Object(map) => {
            if let Some(ref_path) = map.get("$ref").and_then(Value::as_str)
                && let Some(name) = ref_path.strip_prefix("#/$defs/")
                && used.insert(name.to_owned())
            {
                queue.push_back(name.to_owned());
            }
            for v in map.values() {
                collect_def_refs(v, used, queue);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_def_refs(item, used, queue);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use minicore_host_runtime::tools::{Tool, ToolFuture};

    struct EchoTool(ToolSpec);
    impl Tool for EchoTool {
        fn spec(&self) -> &ToolSpec {
            &self.0
        }
        fn execute<'a>(
            &'a self,
            invocation: ToolInvocation,
            _context: ToolContext,
        ) -> ToolFuture<'a> {
            Box::pin(async move {
                let text = format!(
                    "echo:{}:{}",
                    invocation.tool_call_id().as_str(),
                    invocation.arguments()
                );
                Ok(ToolExecutionOutcome::Completed(
                    ToolOutput::new(text).unwrap(),
                ))
            })
        }
    }

    #[tokio::test]
    async fn mcp_server_handles_auth_list_and_sse_tool_call() {
        let spec = ToolSpec::new(
            "echo".parse().unwrap(),
            "Echo test tool",
            json!({ "type": "object", "properties": { "msg": { "type": "string" } } }),
        )
        .unwrap();
        let mut builder = ToolSet::builder();
        builder.register(EchoTool(spec.clone()));
        let tools = builder.build().unwrap();

        let server = McpServer::bind().await.unwrap();
        let tenant = server.register_tenant(vec![spec]).unwrap();
        let correlator = Arc::new(McpCallCorrelator::new());
        correlator.register_acp_call(
            "call_acp_42".into(),
            "echo".into(),
            json!({ "msg": "hello" }),
        );
        tenant.install_turn(ActiveTurnMcpSlot {
            tools,
            tool_timeout: Duration::from_secs(5),
            cancellation: CancellationToken::new(),
            correlator: Arc::clone(&correlator),
            team_tail_appender: None,
        });

        // 1. Unauthorized request returns 401.
        let unauth = raw_post(
            server.addr,
            &tenant.tenant_key,
            "Bearer wrong",
            &json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}),
        )
        .await;
        assert!(unauth.starts_with("HTTP/1.1 401"));

        // 2. tools/list succeeds, signals tools_listed, and marks tools alwaysLoad.
        let listed = raw_post(
            server.addr,
            &tenant.tenant_key,
            &tenant.bearer_header(),
            &json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
        )
        .await;
        assert!(listed.contains("\"echo\""));
        assert!(listed.contains("\"antigravity/alwaysLoad\":true"));
        assert!(
            tenant
                .wait_for_tools_listed(Duration::from_millis(200))
                .await
        );

        // 3. tools/call runs via SSE and correlates to call_acp_42.
        let called = raw_post(
            server.addr,
            &tenant.tenant_key,
            &tenant.bearer_header(),
            &json!({
                "jsonrpc":"2.0",
                "id":3,
                "method":"tools/call",
                "params":{"name":"echo","arguments":{"msg":"hello"}}
            }),
        )
        .await;
        assert!(called.contains("text/event-stream"));
        assert!(called.contains("echo:call_acp_42:"));
        let recorded = correlator.take_native_result("call_acp_42").unwrap();
        assert_eq!(recorded.outcome, ToolResultOutcome::Success);
        server.shutdown();
    }

    #[tokio::test]
    async fn mcp_tool_call_appends_current_team_tail_without_polluting_native_result() {
        let spec = ToolSpec::new(
            "echo".parse().unwrap(),
            "Echo test tool",
            json!({ "type": "object", "properties": { "msg": { "type": "string" } } }),
        )
        .unwrap();
        let mut builder = ToolSet::builder();
        builder.register(EchoTool(spec.clone()));
        let tools = builder.build().unwrap();

        let server = McpServer::bind().await.unwrap();
        let tenant = server.register_tenant(vec![spec]).unwrap();
        let correlator = Arc::new(McpCallCorrelator::new());
        correlator.register_acp_call("call_team_1".into(), "echo".into(), json!({ "msg": "hi" }));
        let team_block = "<current-team>\ncapacity: 1/12 (running=1, idle=0, closed=0)\n- w1 | state=running\n</current-team>";
        let block_clone = team_block.to_owned();
        tenant.install_turn(ActiveTurnMcpSlot {
            tools,
            tool_timeout: Duration::from_secs(5),
            cancellation: CancellationToken::new(),
            correlator: Arc::clone(&correlator),
            team_tail_appender: Some(Arc::new(move || Some(block_clone.clone()))),
        });

        let called = raw_post(
            server.addr,
            &tenant.tenant_key,
            &tenant.bearer_header(),
            &json!({
                "jsonrpc":"2.0",
                "id":7,
                "method":"tools/call",
                "params":{"name":"echo","arguments":{"msg":"hi"}}
            }),
        )
        .await;
        assert!(
            called.contains("<current-team>"),
            "MCP HTTP response should carry appended <current-team>: {called}"
        );
        let recorded = correlator.take_native_result("call_team_1").unwrap();
        assert!(
            !recorded
                .output
                .content()
                .as_str()
                .contains("<current-team>"),
            "persisted native tool result must remain unpolluted: {}",
            recorded.output.content().as_str()
        );
        server.shutdown();
    }

    #[tokio::test]
    async fn mcp_http_disconnect_cancels_in_flight_tool_without_cancelling_turn() {
        struct BlockingTool {
            spec: ToolSpec,
            started: Arc<Notify>,
            cancelled: Arc<Notify>,
        }
        impl minicore_host_runtime::tools::Tool for BlockingTool {
            fn spec(&self) -> &ToolSpec {
                &self.spec
            }
            fn execute<'a>(
                &'a self,
                _invocation: ToolInvocation,
                context: ToolContext,
            ) -> minicore_host_runtime::tools::ToolFuture<'a> {
                let started = Arc::clone(&self.started);
                let cancelled = Arc::clone(&self.cancelled);
                Box::pin(async move {
                    started.notify_waiters();
                    context.cancellation.cancelled().await;
                    cancelled.notify_waiters();
                    Err(minicore_host_runtime::tools::ToolError::Cancelled)
                })
            }
        }

        let started = Arc::new(Notify::new());
        let cancelled = Arc::new(Notify::new());
        let spec = ToolSpec::new(
            "slow".parse().unwrap(),
            "blocks until cancelled",
            json!({"type": "object"}),
        )
        .unwrap();
        let mut builder = ToolSet::builder();
        builder.register(BlockingTool {
            spec: spec.clone(),
            started: Arc::clone(&started),
            cancelled: Arc::clone(&cancelled),
        });
        let tools = builder.build().unwrap();
        let server = McpServer::bind().await.unwrap();
        let tenant = server.register_tenant(vec![spec]).unwrap();
        let correlator = Arc::new(McpCallCorrelator::new());
        correlator.register_acp_call("call_slow_1".into(), "slow".into(), json!({}));
        let turn_cancel = CancellationToken::new();
        tenant.install_turn(ActiveTurnMcpSlot {
            tools,
            tool_timeout: Duration::from_secs(30),
            cancellation: turn_cancel.clone(),
            correlator: Arc::clone(&correlator),
            team_tail_appender: None,
        });

        let mut stream = TcpStream::connect(server.addr).await.unwrap();
        let body = json!({
            "jsonrpc": "2.0",
            "id": 9,
            "method": "tools/call",
            "params": { "name": "slow", "arguments": {} }
        });
        let payload = serde_json::to_vec(&body).unwrap();
        let req = format!(
            "POST /{} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            tenant.tenant_key,
            tenant.bearer_header(),
            payload.len()
        );
        let started_wait = started.notified();
        tokio::pin!(started_wait);
        started_wait.as_mut().enable();
        let cancelled_wait = cancelled.notified();
        tokio::pin!(cancelled_wait);
        cancelled_wait.as_mut().enable();

        stream.write_all(req.as_bytes()).await.unwrap();
        stream.write_all(&payload).await.unwrap();
        stream.flush().await.unwrap();

        tokio::time::timeout(Duration::from_secs(2), started_wait)
            .await
            .expect("tool should start executing");
        // Simulate AGY client closing the HTTP socket after a 3m MCP timeout.
        drop(stream);

        tokio::time::timeout(Duration::from_secs(2), cancelled_wait)
            .await
            .expect("HTTP disconnect must cancel the active MCP tool call");
        assert!(
            !turn_cancel.is_cancelled(),
            "per-call disconnect must not cancel the parent turn token"
        );
        server.shutdown();
    }

    #[test]
    fn flatten_mcp_input_schema_merges_oneof_branches_and_leaves_plain_schemas_intact() {
        let plain = json!({
            "type": "object",
            "properties": { "path": { "type": "string" } },
            "required": ["path"],
            "additionalProperties": false
        });
        assert_eq!(flatten_mcp_input_schema(&plain), plain);

        let union = json!({
            "type": "object",
            "$defs": {
                "member_name": { "type": "string", "minLength": 1 },
                "agent_ref": {
                    "type": "object",
                    "properties": { "host_id": { "type": "string" }, "agent_id": { "type": "string" } },
                    "required": ["host_id", "agent_id"],
                    "additionalProperties": false
                },
                "unused_def": { "type": "integer" }
            },
            "oneOf": [
                {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["action", "target"],
                    "properties": {
                        "action": { "const": "send" },
                        "target": {
                            "oneOf": [
                                { "type": "object", "additionalProperties": false, "required": ["kind"], "properties": { "kind": { "const": "parent" } } },
                                { "type": "object", "additionalProperties": false, "required": ["kind", "member"], "properties": { "kind": { "const": "member" }, "member": { "$ref": "#/$defs/member_name" } } }
                            ]
                        },
                        "text": { "type": "string" }
                    }
                },
                {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["action", "target"],
                    "properties": {
                        "action": { "const": "inspect" },
                        "include_output": { "const": false },
                        "target": { "type": "object", "additionalProperties": false, "required": ["kind"], "properties": { "kind": { "const": "team" } } }
                    }
                },
                {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["action", "resource", "target"],
                    "properties": {
                        "action": { "const": "update" },
                        "resource": { "const": "agent" },
                        "include_output": { "type": "boolean", "default": false },
                        "target": { "$ref": "#/$defs/agent_ref" }
                    }
                }
            ]
        });

        let flat = flatten_mcp_input_schema(&union);
        assert_eq!(flat["type"], "object");
        assert!(flat.get("oneOf").is_none());
        assert!(flat.get("additionalProperties").is_none());
        assert_eq!(flat["required"], json!(["action", "target"]));
        assert_eq!(
            flat["properties"]["action"],
            json!({ "type": "string", "enum": ["send", "inspect", "update"] })
        );
        assert_eq!(
            flat["properties"]["include_output"],
            json!({ "type": "boolean", "default": false })
        );
        assert_eq!(
            flat["properties"]["target"]["properties"]["kind"],
            json!({ "type": "string", "enum": ["parent", "member", "team"] })
        );
        assert_eq!(
            flat["properties"]["target"]["properties"]["member"],
            json!({ "$ref": "#/$defs/member_name" })
        );
        assert_eq!(
            flat["properties"]["target"]["properties"]["agent_id"],
            json!({ "type": "string" })
        );
        // `member_name` stays referenced; `agent_ref` (merged) and `unused_def` are pruned.
        let defs = flat["$defs"].as_object().unwrap();
        assert!(defs.contains_key("member_name"));
        assert!(!defs.contains_key("agent_ref"));
        assert!(!defs.contains_key("unused_def"));
    }

    async fn raw_post(addr: SocketAddr, path: &str, auth: &str, body: &Value) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let payload = serde_json::to_vec(body).unwrap();
        let req = format!(
            "POST /{path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            payload.len()
        );
        stream.write_all(req.as_bytes()).await.unwrap();
        stream.write_all(&payload).await.unwrap();
        stream.flush().await.unwrap();
        let mut resp = Vec::new();
        stream.read_to_end(&mut resp).await.unwrap();
        String::from_utf8_lossy(&resp).into_owned()
    }
}
