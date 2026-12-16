//! Streamable HTTP adapter. Only the Session sink may execute tools.
use super::write_sse_event;
use minicore_host_core::ExternalAgentTurnSink;
use minicore_host_runtime::tools::{ToolOutput, ToolResultOutcome, ToolSpec};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufReader},
    net::tcp::{OwnedReadHalf, OwnedWriteHalf},
};
use tokio_util::sync::CancellationToken;
const SSE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
const MCP_CANCEL_CLEANUP_GRACE: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub(crate) struct ActiveTurnMcpSlot {
    pub sink: Arc<dyn ExternalAgentTurnSink>,
    pub cancellation: CancellationToken,
    /// Returns a fresh `<current-team>` block whenever the collaboration team
    /// state changed since the last block sent to this ACP session.
    pub team_tail_appender: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>>,
}

pub(super) fn serialize_tool_specs(specs: &[ToolSpec], meta: Option<&Value>) -> Vec<Value> {
    specs
        .iter()
        .map(|spec| {
            let mut tool = json!({
                "name": spec.name().as_str(),
                "description": spec.description().as_str(),
                "inputSchema": spec.input_schema(),
            });
            if let Some(meta) = meta {
                tool["_meta"] = meta.clone();
            }
            tool
        })
        .collect()
}

pub(super) async fn handle_tool_call(
    reader: &mut BufReader<OwnedReadHalf>,
    write_half: &mut OwnedWriteHalf,
    slot: Option<ActiveTurnMcpSlot>,
    id: Value,
    msg: &Value,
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

    let params = msg.get("params").unwrap_or(&Value::Null);
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let arguments = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let progress_token = params.pointer("/_meta/progressToken").cloned();

    if !arguments.is_object() {
        return write_sse_event(write_half,&json!({"jsonrpc":"2.0","id":id,"error":{"code":-32602,"message":"arguments must be an object"}})).await;
    }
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
                // Peer closed the HTTP connection (e.g. ACP client-side MCP timeout).
                // Cancel the per-call token immediately and give the tool a bounded
                // cleanup window so child processes and output leases release cleanly.
                if matches!(read_res, Ok(0) | Err(_)) {
                    cancel_and_drain(&call_cancel, &mut call_fut).await;
                    return Ok(());
                }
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
                if write_half.flush().await.is_err() {
                    cancel_and_drain(&call_cancel, &mut call_fut).await;
                    return Ok(());
                }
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
    let result = match slot
        .sink
        .execute_host_tool(&name, arguments, call_cancel)
        .await
    {
        Ok(result) => result,
        Err(fault) => return mcp_error(fault.message()),
    };
    let is_error = result.outcome != ToolResultOutcome::Success;
    let mut text = result.output.content().as_str().to_owned();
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
