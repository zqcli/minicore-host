use super::*;
use crate::ExternalAgentTurnSink;
use minicore_host_runtime::{HistoryItem, LoopId, ToolResultHistory, tools::ToolResultOutcome};
use std::{future::Future, pin::Pin};
use tokio::sync::{mpsc, oneshot};

#[derive(Default)]
struct Echo {
    history: Mutex<Vec<ToolResultHistory>>,
    calls: AtomicU64,
    approvals: Option<mpsc::UnboundedSender<(u64, oneshot::Sender<()>)>>,
    cancelled: Notify,
}
impl ExternalAgentTurnSink for Echo {
    fn begin_model_step(&self, _: u64) -> u32 {
        unreachable!()
    }
    fn emit_model_delta(&self, _: u64, _: &str, _: &str) {
        unreachable!()
    }
    fn start_tool_call(&self, _: u64, _: &str, _: &str, _: Value) {
        unreachable!()
    }
    fn emit_tool_output(&self, _: &str, _: &str, _: &str) {
        unreachable!()
    }
    fn commit_history_items<'a>(
        &'a self,
        _: Vec<HistoryItem>,
    ) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send + 'a>> {
        unreachable!()
    }
    fn request_approval<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: String,
        _: crate::ApprovalRisk,
    ) -> Pin<Box<dyn Future<Output = Result<bool, Fault>> + Send + 'a>> {
        unreachable!()
    }
    fn record_external_session<'a>(
        &'a self,
        _: minicore_host_protocol::ExternalSessionRef,
    ) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send + 'a>> {
        unreachable!()
    }
    fn try_complete_turn(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>, Fault>> + Send + '_>> {
        unreachable!()
    }
    fn execute_host_tool<'a>(
        &'a self,
        name: &'a str,
        args: Value,
        cancel: CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<ToolResultHistory, Fault>> + Send + 'a>> {
        Box::pin(async move {
            let seq = self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(approvals) = &self.approvals {
                let (tx, rx) = oneshot::channel();
                approvals.send((seq, tx)).unwrap();
                tokio::select! {
                    _ = cancel.cancelled() => {
                        self.cancelled.notify_one();
                        return Err(Fault::new(FaultKind::TurnModelRequestFailed,"cancelled"));
                    },
                    result = rx => result.unwrap(),
                }
            }
            let record = ToolResultHistory {
                loop_id: LoopId::new().unwrap(),
                request_index: 0,
                call_id: format!("hc_{seq}").parse().unwrap(),
                tool_name: name.parse().unwrap(),
                outcome: ToolResultOutcome::Success,
                output: ToolOutput::new(format!("echo:hc_{seq}:{args}")).unwrap(),
            };
            self.history.lock().unwrap().push(record.clone());
            Ok(record)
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
    let sink = Arc::new(Echo::default());

    let server = McpServer::bind().await.unwrap();
    let tenant = server.register_tenant(vec![spec]).unwrap();
    let _guard = tenant
        .install_turn(ActiveTurnMcpSlot {
            sink: sink.clone(),
            cancellation: CancellationToken::new(),
            team_tail_appender: None,
        })
        .unwrap();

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

    for args in [Value::Null, json!([]), json!(42), json!("bad")] {
        let response = raw_post(
            server.addr,
            &tenant.tenant_key,
            &tenant.bearer_header(),
            &json!({"id":3,"method":"tools/call","params":{"name":"echo","arguments":args}}),
        )
        .await;
        assert!(response.contains("-32602"));
    }
    assert_eq!(sink.calls.load(Ordering::SeqCst), 0);
    // 3. tools/call runs via SSE without an ACP permission request.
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
    assert!(called.contains("echo:hc_0:"));
    let recorded = sink.history.lock().unwrap().pop().unwrap();
    assert_eq!(recorded.outcome, ToolResultOutcome::Success);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn mcp_tool_call_appends_current_team_tail_without_polluting_native_result() {
    let spec = ToolSpec::new(
        "echo".parse().unwrap(),
        "Echo test tool",
        json!({ "type": "object", "properties": { "msg": { "type": "string" } } }),
    )
    .unwrap();
    let sink = Arc::new(Echo::default());

    let server = McpServer::bind().await.unwrap();
    let tenant = server.register_tenant(vec![spec]).unwrap();
    let team_block = "<current-team>\ncapacity: 1/12 (running=1, idle=0, closed=0)\n- w1 | state=running\n</current-team>";
    let block_clone = team_block.to_owned();
    let _guard = tenant
        .install_turn(ActiveTurnMcpSlot {
            sink: sink.clone(),
            cancellation: CancellationToken::new(),
            team_tail_appender: Some(Arc::new(move || Some(block_clone.clone()))),
        })
        .unwrap();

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
    let recorded = sink.history.lock().unwrap().pop().unwrap();
    assert!(
        !recorded
            .output
            .content()
            .as_str()
            .contains("<current-team>"),
        "persisted native tool result must remain unpolluted: {}",
        recorded.output.content().as_str()
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn mcp_http_disconnect_cancels_in_flight_tool_without_cancelling_turn() {
    let (tx, mut approvals) = mpsc::unbounded_channel();
    let sink = Arc::new(Echo {
        approvals: Some(tx),
        ..Default::default()
    });
    let server = McpServer::bind().await.unwrap();
    let tenant = server.register_tenant(vec![]).unwrap();
    let turn_cancel = CancellationToken::new();
    let _guard = tenant
        .install_turn(ActiveTurnMcpSlot {
            sink: sink.clone(),
            cancellation: turn_cancel.clone(),
            team_tail_appender: None,
        })
        .unwrap();
    let body = json!({"id":9,"method":"tools/call","params":{"name":"echo","arguments":{}}});
    let mut stream = TcpStream::connect(server.addr).await.unwrap();
    let req = format!(
        "POST /{} HTTP/1.1\r\nAuthorization: {}\r\nContent-Length: {}\r\n\r\n{}",
        tenant.tenant_key,
        tenant.bearer_header(),
        body.to_string().len(),
        body
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let (first, first_reply) = tokio::time::timeout(Duration::from_secs(2), approvals.recv())
        .await
        .unwrap()
        .unwrap();
    let auth = tenant.bearer_header();
    let second = raw_post(server.addr, &tenant.tenant_key, &auth, &body);
    let (response, ()) = tokio::join!(second, async {
        let (next, reply) = tokio::time::timeout(Duration::from_secs(2), approvals.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!((first, next), (0, 1));
        drop(stream);
        tokio::time::timeout(Duration::from_secs(2), sink.cancelled.notified())
            .await
            .unwrap();
        assert!(first_reply.send(()).is_err());
        reply.send(()).unwrap();
    });
    assert!(response.contains("echo:hc_1:"));
    assert_eq!(sink.history.lock().unwrap().len(), 1);
    assert!(!turn_cancel.is_cancelled());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn connection_accepted_during_first_turn_cannot_enter_replacement_turn() {
    let server = McpServer::bind().await.unwrap();
    let tenant = server.register_tenant(vec![]).unwrap();
    let sink = Arc::new(Echo::default());
    let mount = || {
        tenant
            .install_turn(ActiveTurnMcpSlot {
                sink: sink.clone(),
                cancellation: CancellationToken::new(),
                team_tail_appender: None,
            })
            .unwrap()
    };
    let first = mount();
    let before = server.admission_seq.load(Ordering::SeqCst);
    let mut stream = TcpStream::connect(server.addr).await.unwrap();
    stream.write_all(b"POST /").await.unwrap();
    // Observe accept, independent of how much of the request the task has read.
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.admission_seq.load(Ordering::SeqCst) == before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(first);
    let _second = mount();
    let body = json!({"id":1,"method":"tools/call","params":{"name":"echo"}});
    stream
        .write_all(
            format!(
                "{} HTTP/1.1\r\nAuthorization: {}\r\nContent-Length: {}\r\n\r\n{}",
                tenant.tenant_key,
                tenant.bearer_header(),
                body.to_string().len(),
                body
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    assert!(response.contains("No active MiniCore Turn"));
    assert_eq!(sink.calls.load(Ordering::SeqCst), 0);
    assert!(
        raw_post(
            server.addr,
            &tenant.tenant_key,
            &tenant.bearer_header(),
            &body
        )
        .await
        .contains("echo:hc_0:{}")
    );
    server.shutdown().await.unwrap();
}

#[test]
fn builtin_tool_schemas_are_flat_objects() {
    let mut specs = crate::local_tools::local_tool_specs().to_vec();
    specs.push(crate::tools::agent_tool_spec());
    for spec in specs {
        let schema = spec.input_schema();
        assert_eq!(
            schema.get("type").and_then(Value::as_str),
            Some("object"),
            "tool `{}` schema must be an object",
            spec.name()
        );
        for forbidden in ["oneOf", "anyOf", "allOf", "$defs"] {
            assert!(
                schema.get(forbidden).is_none(),
                "tool `{}` schema must not have top-level `{forbidden}`",
                spec.name()
            );
        }
    }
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
