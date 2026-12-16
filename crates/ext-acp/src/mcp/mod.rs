//! Loopback Streamable HTTP MCP server. Each accepted connection can use
//! only the Turn binding that was already mounted when it arrived.

mod tools;

#[cfg(test)]
mod tests;

pub(crate) use tools::{ActiveTurnMcpSlot, safe_tool_output};

use futures_util::{
    FutureExt,
    future::{BoxFuture, Shared},
};

use minicore_host_protocol::{Fault, FaultKind};
use minicore_host_runtime::tools::ToolSpec;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::Notify,
    task::{JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;

/// Name under which MiniCore registers its loopback MCP server with ACP.
pub const MINICORE_MCP_SERVER_NAME: &str = "minicore";
const MCP_PROTOCOL_VERSION: &str = "2025-03-26";
const MAX_HTTP_BODY_BYTES: usize = 8 * 1024 * 1024;

pub(super) struct TenantState {
    secret: String,
    specs: Mutex<Vec<ToolSpec>>,
    tool_meta: Option<Value>,
    pub(super) active_turn: Mutex<Option<(u64, ActiveTurnMcpSlot)>>,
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

    pub(crate) fn install_turn(
        &self,
        mut slot: ActiveTurnMcpSlot,
    ) -> Result<impl Drop + Send + Sync + use<>, Fault> {
        struct Guard(Arc<TenantState>, u64);
        impl Drop for Guard {
            fn drop(&mut self) {
                let mut active = self
                    .0
                    .active_turn
                    .lock()
                    .expect("active_turn mutex poisoned");
                if let Some((_, slot)) = active.take_if(|(seq, _)| *seq == self.1) {
                    slot.cancellation.cancel();
                }
            }
        }
        let mut active = self
            .state
            .active_turn
            .lock()
            .expect("active_turn mutex poisoned");
        let admitted_after_seq = next_seq(&self.server.admission_seq).ok_or_else(|| {
            Fault::new(
                FaultKind::SessionInternalUnexpected,
                "MCP admission sequence exhausted",
            )
        })?;
        slot.cancellation = slot.cancellation.child_token();
        if let Some((_, old)) = active.replace((admitted_after_seq, slot)) {
            old.cancellation.cancel();
        }
        Ok(Guard(self.state.clone(), admitted_after_seq))
    }

    /// Waits briefly until ACP has fetched `tools/list` on this tenant so the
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
        // Give ACP a brief settle window after `tools/list` / `roots/list_changed`.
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
    admission_seq: Arc<AtomicU64>,
    tenants: Arc<Mutex<HashMap<String, Arc<TenantState>>>>,
    shutdown: CancellationToken,
    alive: Arc<std::sync::atomic::AtomicBool>,
    shutdown_result: Shared<BoxFuture<'static, Result<(), Fault>>>,
}

fn next_seq(seq: &AtomicU64) -> Option<u64> {
    let mut current = seq.load(Ordering::SeqCst);
    loop {
        let next = current.checked_add(1)?;
        match seq.compare_exchange_weak(current, next, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(previous) => return Some(previous),
            Err(observed) => current = observed,
        }
    }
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

        let admission_seq = Arc::new(AtomicU64::new(0));
        let seq = admission_seq.clone();
        let accept_tenants = Arc::clone(&tenants);
        let accept_shutdown = shutdown.clone();
        let alive = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let accept_alive = Arc::clone(&alive);
        let accept_task = tokio::spawn(async move {
            let mut conns = JoinSet::new();
            let mut exit = Ok(());
            loop {
                while conns.try_join_next().is_some() {}
                tokio::select! {
                    _ = accept_shutdown.cancelled() => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _)) => {
                                let Some(conn_seq) = next_seq(&seq) else { break };
                                let tenants = Arc::clone(&accept_tenants);
                                let shutdown = accept_shutdown.clone();
                                conns.spawn(async move {
                                    tokio::select! {
                                        biased;
                                        _ = shutdown.cancelled() => {},
                                        _ = handle_connection(stream, tenants, conn_seq) => {},
                                    }
                                });
                            }
                            Err(err) => {
                                exit = Err(Fault::new(
                                    FaultKind::HostInternalUnexpected,
                                    format!("MCP server accept failed: {err}"),
                                ));
                                break;
                            }
                        }
                    }
                }
            }
            accept_alive.store(false, Ordering::SeqCst);
            conns.shutdown().await;
            exit
        });

        Ok(Self {
            addr,
            admission_seq,
            tenants,
            shutdown,
            alive,
            shutdown_result: join_server(accept_task).boxed().shared(),
        })
    }

    pub fn is_alive(&self) -> bool {
        !self.shutdown.is_cancelled() && self.alive.load(Ordering::SeqCst)
    }

    pub fn register_tenant(
        &self,
        specs: Vec<ToolSpec>,
        tool_meta: Option<Value>,
    ) -> Result<McpTenantHandle, Fault> {
        let tenant_key = random_hex(16)?;
        let secret = random_hex(32)?;
        let state = Arc::new(TenantState {
            secret: secret.clone(),
            specs: Mutex::new(specs),
            tool_meta,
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

    pub async fn shutdown(&self) -> Result<(), Fault> {
        self.shutdown.cancel();
        self.shutdown_result.clone().await
    }
}

async fn join_server(mut task: JoinHandle<Result<(), Fault>>) -> Result<(), Fault> {
    match tokio::time::timeout(Duration::from_secs(3), &mut task).await {
        Ok(Ok(result)) => result,
        Ok(Err(err)) => Err(Fault::new(
            FaultKind::HostInternalUnexpected,
            format!("MCP server shutdown task failed: {err}"),
        )),
        Err(_) => {
            task.abort();
            let _ = task.await;
            Err(Fault::new(
                FaultKind::HostInternalUnexpected,
                "timed out waiting for MCP server shutdown",
            ))
        }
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
    conn_seq: u64,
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

    let slot = tenant
        .active_turn
        .lock()
        .expect("active_turn mutex poisoned")
        .as_ref()
        .filter(|(admitted_after_seq, _)| conn_seq > *admitted_after_seq)
        .map(|(_, slot)| slot.clone());
    let turn_cancel = slot
        .as_ref()
        .map(|s| s.cancellation.clone())
        .unwrap_or_default();
    tokio::select! {
        biased;
        _ = turn_cancel.cancelled() => Ok(()),
        result = handle_authenticated(reader, write_half, headers, tenant, slot) => result,
    }
}

async fn handle_authenticated(
    mut reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    mut write_half: tokio::net::tcp::OwnedWriteHalf,
    headers: HashMap<String, String>,
    tenant: Arc<TenantState>,
    slot: Option<ActiveTurnMcpSlot>,
) -> std::io::Result<()> {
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
            let tools = {
                let specs = tenant.specs.lock().expect("specs mutex poisoned");
                tools::serialize_tool_specs(&specs, tenant.tool_meta.as_ref())
            };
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
            tools::handle_tool_call(&mut reader, &mut write_half, slot, id, &msg).await?;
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

pub(super) async fn write_sse_event(
    write_half: &mut tokio::net::tcp::OwnedWriteHalf,
    value: &Value,
) -> std::io::Result<()> {
    let payload = serde_json::to_string(value).unwrap_or_default();
    let frame = format!("event: message\ndata: {payload}\n\n");
    write_half.write_all(frame.as_bytes()).await
}
