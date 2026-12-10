use super::*;
use minicore_host_runtime::tools::{
    Tool, ToolContext, ToolExecutionOutcome, ToolFuture, ToolInvocation, ToolOutput,
    ToolResultOutcome, ToolSet, ToolSpec,
};

struct EchoTool(ToolSpec);
impl Tool for EchoTool {
    fn spec(&self) -> &ToolSpec {
        &self.0
    }
    fn execute<'a>(&'a self, invocation: ToolInvocation, _context: ToolContext) -> ToolFuture<'a> {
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
        output_emitter: None,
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
        output_emitter: None,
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
        output_emitter: None,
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
