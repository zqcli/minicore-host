//! MCP tool spec synthesis, call correlation, and tool execution adapter.

use super::{TenantState, safe_tool_output, write_sse_event};
use minicore_host_runtime::{
    ToolCallId,
    tools::{
        ToolContext, ToolExecutionOutcome, ToolInvocation, ToolName, ToolOutput, ToolOutputEmitter,
        ToolResultOutcome, ToolSet, ToolSpec,
    },
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufReader},
    net::tcp::{OwnedReadHalf, OwnedWriteHalf},
    sync::Notify,
};
use tokio_util::sync::CancellationToken;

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
    cancelled_before_register: HashSet<String>,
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
    pub output_emitter: Option<ToolOutputEmitter>,
    /// Returns a fresh `<current-team>` block whenever the collaboration team
    /// state changed since the last block sent to this AGY session.
    pub team_tail_appender: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>>,
}

pub(super) fn serialize_tool_specs(specs: &[ToolSpec]) -> Vec<Value> {
    specs
        .iter()
        .map(|spec| {
            json!({
                "name": spec.name().as_str(),
                "description": spec.description().as_str(),
                "inputSchema": spec.input_schema().clone(),
                "_meta": {
                    "antigravity/alwaysLoad": true
                }
            })
        })
        .collect()
}

pub(super) async fn handle_tool_call(
    reader: &mut BufReader<OwnedReadHalf>,
    write_half: &mut OwnedWriteHalf,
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
                    cancel_and_drain(&call_cancel, &mut call_fut).await;
                    return Ok(());
                }
            }
            _ = shutdown.cancelled() => {
                cancel_and_drain(&call_cancel, &mut call_fut).await;
                break mcp_error("MiniCore host shutting down");
            }
            _ = interval.tick() => {
                ticks += 1;
                if write_half.write_all(b": keepalive\n\n").await.is_err() {
                    cancel_and_drain(&call_cancel, &mut call_fut).await;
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
                        cancel_and_drain(&call_cancel, &mut call_fut).await;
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

async fn cancel_and_drain(
    call_cancel: &CancellationToken,
    call_fut: &mut std::pin::Pin<&mut impl std::future::Future<Output = Value>>,
) {
    call_cancel.cancel();
    let _ = tokio::time::timeout(MCP_CANCEL_CLEANUP_GRACE, call_fut).await;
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
    let mut ctx = ToolContext::new(call_cancel, Instant::now() + slot.tool_timeout);
    if let Some(emitter) = &slot.output_emitter {
        let emitter = Arc::clone(emitter);
        let sink_call_id = call_id.clone();
        ctx = ctx.with_output_sink(Arc::new(move |channel, text| {
            emitter(&sink_call_id, channel, text)
        }));
    }
    let invocation = match ToolInvocation::new(call_id, tool_name, arguments) {
        Ok(inv) => inv,
        Err(err) => return mcp_error(&format!("invalid tool invocation: {err}")),
    };

    let exec_result = tokio::time::timeout(slot.tool_timeout, tool.execute(invocation, ctx)).await;
    let (outcome, output, is_error) = match exec_result {
        Ok(Ok(ToolExecutionOutcome::Completed(output))) => {
            (ToolResultOutcome::Success, output, false)
        }
        Ok(Ok(ToolExecutionOutcome::Failed(output))) => (ToolResultOutcome::Failed, output, true),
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
