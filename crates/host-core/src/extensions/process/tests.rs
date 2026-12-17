use super::*;
use crate::{extensions::*, hooks::*};
use minicore_host_protocol::{
    AgentId, AgentSource, ExtensionHealthState, ExtensionId, Fault, HostId, SessionId, ToolCallId,
    TurnId,
};
use minicore_host_runtime::tools::{
    Tool, ToolContext, ToolError, ToolExecutionOutcome, ToolInvocation, ToolOutput,
};
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, time::timeout};
use tokio_util::sync::CancellationToken;

const FIXTURE: &str = r#"
import sys, json, os
mode = sys.argv[1]
def read():
    msg = json.loads(sys.stdin.readline())
    assert msg['jsonrpc'] == '2.0'
    return msg
def send(**msg):
    print(json.dumps(dict(jsonrpc='2.0', **msg)))
def reply(req, **result):
    send(id=req['id'], result=result)
def output(req, chunk='started'):
    send(method='tool.output', params=dict(invocation_id=req['id'],stream='stderr',chunk=chunk))
init = read()
assert init['method'] == 'ext.initialize' and init['params']['ext_protocol_version'] == 2
assert 'HOME' not in os.environ and os.environ['FIXTURE_PUBLIC'] == 'ok'
name = mode if mode in ['bash','bad.name'] else 'echo_test'
tools = [dict(name=name,description='echo',input_schema={})]
if mode == 'duplicate': tools *= 2
if mode == 'legacy':
    reply(init, ext_protocol_version=1, commands=[dict(name='show',description='legacy',requires_session=True)])
    assert read()['method'] == 'ext.shutdown'
    sys.exit(0)
reply(init, ext_protocol_version=2, tools=tools,
      hooks=[dict(hook_id='policy',point='toolcall.before'),dict(hook_id='prefix',point='prompt.before')])
while True:
    req = read()
    method = req['method']
    if method == 'ext.shutdown':
        assert 'id' not in req and sys.stdin.read() == ''
        if mode == 'ignore_shutdown':
            import threading
            if len(sys.argv) > 2:
                open(sys.argv[2],'w').close()
            threading.Event().wait()
        if len(sys.argv) > 2:
            open(sys.argv[2],'w').write('closed')
        break
    if method == 'hook.before_toolcall':
        if mode == 'malformed':
            reply(req,decision='allow',reason='do-not-leak')
        elif mode == 'stall':
            continue
        else:
            reply(req,decision='allow')
        continue
    if method == 'hook.before_prompt':
        reply(req,fragment='prefix')
        continue
    assert method == 'tools.call'
    if mode == 'oversize':
        sys.stdout.write('x' * (4*1024*1024+1))
        sys.stdout.flush()
        read()
        break
    if mode == 'crash':
        assert read()['method'] == 'tools.call'
        os._exit(3)
    if mode == 'overlap':
        other = read()
        assert other['method'] == 'tools.call' and other['id'] != req['id']
        assert req['params']['call_id'] == other['params']['call_id'] == 'same'
        for item in [other, req]:
            output(item, item['params']['arguments']['status'])
        for item in [req, other]:
            reply(item,status='completed',output='body')
        continue
    output(req)
    if mode in ['cancel','ignore_cancel']:
        cancel = read()
        assert cancel == dict(jsonrpc='2.0',method='$/cancelRequest',params=dict(id=req['id']))
        if mode == 'ignore_cancel':
            read()
            os._exit(4)
        send(id=req['id'],error=dict(code=-32800,message='cancelled'))
        continue
    reply(req,status=req['params']['arguments']['status'],output='body')
"#;

fn config(mode: &str) -> ProcessLaunchConfig {
    ProcessLaunchConfig {
        command: "python3".into(),
        args: vec!["-u".into(), "-c".into(), FIXTURE.into(), mode.into()],
        cwd: None,
        env: [("FIXTURE_PUBLIC".into(), "ok".into())].into(),
        startup_timeout: Duration::from_secs(10),
        call_timeout: Duration::from_secs(20),
        max_concurrency: if mode == "crash" { 2 } else { 1 },
        shutdown_timeout: Duration::from_secs(2),
    }
}

async fn launch(config: ProcessLaunchConfig) -> Result<ProcessExtensionInstance, Fault> {
    ProcessExtensionInstance::launch(
        ExtensionInstanceId(42),
        config,
        &["HOME".into()],
        InitializeParams {
            extension_id: "fixture".into(),
            ext_protocol_version: EXT_PROTOCOL_VERSION,
            settings: json!({}),
            grants: vec![
                "tools".into(),
                "hooks.before_prompt".into(),
                "hooks.before_toolcall".into(),
            ],
        },
    )
    .await
}

struct FixturePackage<'a>(&'a ProcessExtensionInstance);
impl ExtensionPackage for FixturePackage<'_> {
    fn id(&self) -> ExtensionId {
        self.0.extension_id().clone()
    }
    fn register(&self, registrar: &mut PackageRegistrar) -> Result<(), Fault> {
        self.0.register_with(registrar, false)
    }
}

fn hooks(instance: &ProcessExtensionInstance) -> HookRegistry {
    let package = FixturePackage(instance);
    PackageRegistrar::collect(&package, package.id())
        .unwrap()
        .hooks
}

fn tool(instance: &ProcessExtensionInstance) -> Arc<dyn Tool> {
    instance
        .tool_provider()
        .bind(
            &ToolId {
                extension_id: "fixture".into(),
                name: "echo_test".parse().unwrap(),
            },
            ToolBindContext {
                workspace: None,
                cancel: Default::default(),
                diagnostics: Default::default(),
            },
        )
        .unwrap()
}

fn call(id: &str, status: &str) -> ToolInvocation {
    ToolInvocation::new(
        ToolCallId::new(id).unwrap(),
        "echo_test".parse().unwrap(),
        json!({"status":status}),
    )
    .unwrap()
}

fn context() -> ToolContext {
    ToolContext::new(
        CancellationToken::new(),
        Instant::now() + Duration::from_secs(30),
    )
}
fn gate() -> ToolcallHookContext {
    ToolcallHookContext {
        host_id: HostId::new().unwrap(),
        agent_id: AgentId::new().unwrap(),
        session_id: SessionId::new().unwrap(),
        turn_id: TurnId::new().unwrap(),
        tool_call_id: ToolCallId::new("gate").unwrap(),
        source: AgentSource::Native,
        tool_name: "echo_test".into(),
        arguments: json!({}).into(),
        workspace: None,
        cancellation: Default::default(),
    }
}

#[tokio::test]
async fn handshake_stream_business_results_hooks_and_graceful_reap() {
    let tmp = tempfile::tempdir().unwrap();
    let marker = tmp.path().join("closed");
    let mut cfg = config("normal");
    cfg.args.push(marker.to_str().unwrap().into());
    let instance = launch(cfg).await.unwrap();
    let tool = tool(&instance);
    let (tx, mut rx) = mpsc::unbounded_channel();
    for status in ["completed", "failed"] {
        let tx = tx.clone();
        let ctx = context().with_output_sink(Arc::new(move |stream, chunk| {
            tx.send((stream.to_owned(), chunk.to_owned())).is_ok()
        }));
        let result = tool.execute(call(status, status), ctx).await.unwrap();
        assert_eq!(rx.try_recv().unwrap(), ("stderr".into(), "started".into()));
        let output = ToolOutput::new("body").unwrap();
        assert_eq!(
            result,
            if status == "completed" {
                ToolExecutionOutcome::Completed(output)
            } else {
                ToolExecutionOutcome::Failed(output)
            }
        );
    }
    let hooks = hooks(&instance);
    let ctx = gate();
    assert_eq!(
        hooks.run_before_toolcall(&ctx).await,
        ToolcallGateDecision::Allow
    );
    assert_eq!(
        hooks
            .run_before_prompt(&PromptHookContext {
                host_id: ctx.host_id,
                agent_id: ctx.agent_id,
                session_id: ctx.session_id,
                source: ctx.source,
                workspace: None,
                cancellation: ctx.cancellation
            })
            .await
            .unwrap(),
        ["prefix"]
    );
    let (a, b) = tokio::join!(instance.shutdown(), instance.shutdown());
    a.unwrap();
    b.unwrap();
    assert_eq!(instance.health().state, ExtensionHealthState::Stopped);
    assert_eq!(std::fs::read_to_string(marker).unwrap(), "closed");
}

#[tokio::test]
async fn overlapping_calls_with_same_model_id_route_output_by_request() {
    let mut cfg = config("overlap");
    cfg.max_concurrency = 2;
    let instance = launch(cfg).await.unwrap();
    let tool = tool(&instance);
    let run = |label: &'static str| {
        let tool = tool.clone();
        async move {
            let (tx, mut rx) = mpsc::unbounded_channel();
            let ctx = context()
                .with_output_sink(Arc::new(move |_, chunk| tx.send(chunk.to_owned()).is_ok()));
            tool.execute(call("same", label), ctx).await.unwrap();
            assert_eq!(rx.try_recv().unwrap(), label);
            assert!(rx.try_recv().is_err());
        }
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(run("first"), run("second"));
    })
    .await
    .unwrap();
    instance.shutdown().await.unwrap();
}

#[tokio::test]
async fn force_interrupts_graceful_wait_after_child_receives_shutdown() {
    let tmp = tempfile::tempdir().unwrap();
    let marker = tmp.path().join("waiting");
    let mut cfg = config("ignore_shutdown");
    cfg.shutdown_timeout = Duration::from_secs(60);
    cfg.args.push(marker.to_str().unwrap().into());
    let instance = launch(cfg).await.unwrap();
    timeout(Duration::from_secs(5), async {
        let force = async {
            while !marker.try_exists().unwrap() {
                tokio::task::yield_now().await;
            }
            instance.begin_force_shutdown();
        };
        let (result, ()) = tokio::join!(instance.shutdown(), force);
        result.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(instance.health().state, ExtensionHealthState::Stopped);
}

#[tokio::test]
async fn unresponsive_shutdown_is_killed_and_reaped() {
    let mut cfg = config("ignore_shutdown");
    cfg.shutdown_timeout = Duration::from_millis(100);
    let instance = launch(cfg).await.unwrap();
    timeout(Duration::from_secs(5), instance.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(instance.health().state, ExtensionHealthState::Stopped);
}

#[tokio::test]
async fn excludes_inherited_names_and_rejects_reinjection() {
    assert!(std::env::var_os("HOME").is_some());
    launch(config("normal"))
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let mut cfg = config("normal");
    cfg.env.insert("HOME".into(), "fixture-value".into());
    assert!(launch(cfg).await.is_err());
}

#[tokio::test]
async fn rejects_legacy_version_before_decoding_legacy_commands() {
    let Err(error) = launch(config("legacy")).await else {
        panic!("legacy version accepted")
    };
    assert!(
        error
            .message()
            .contains("unsupported extension protocol version 1; expected 2")
    );
}

#[tokio::test]
async fn rejects_reserved_invalid_and_duplicate_tools_at_startup() {
    for mode in ["bash", "bad.name", "duplicate"] {
        assert!(launch(config(mode)).await.is_err());
    }
}

#[tokio::test]
async fn oversized_unterminated_frame_fails_closed_before_eof() {
    let instance = launch(config("oversize")).await.unwrap();
    let error = timeout(
        Duration::from_secs(5),
        tool(&instance).execute(call("a", "completed"), context()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.detail(), Some("extension frame exceeds byte limit"));
    assert_ne!(instance.health().state, ExtensionHealthState::Ready);
    instance.shutdown().await.unwrap();
}

#[tokio::test]
async fn crash_wakes_all_requests_and_denies_subsequent_gates() {
    let instance = launch(config("crash")).await.unwrap();
    let tool = tool(&instance);
    let (a, b) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            tool.execute(call("a", "completed"), context()),
            tool.execute(call("b", "completed"), context())
        )
    })
    .await
    .unwrap();
    assert!(matches!(a, Err(ToolError::Internal(_))));
    assert!(matches!(b, Err(ToolError::Internal(_))));
    assert!(matches!(
        hooks(&instance).run_before_toolcall(&gate()).await,
        ToolcallGateDecision::Deny { .. }
    ));
    instance.shutdown().await.unwrap();
}

#[tokio::test]
async fn malformed_and_timed_out_gates_deny_without_peer_text() {
    for mode in ["malformed", "stall"] {
        let mut cfg = config(mode);
        cfg.call_timeout = Duration::from_secs(1);
        let instance = launch(cfg).await.unwrap();
        let ToolcallGateDecision::Deny { reason } =
            hooks(&instance).run_before_toolcall(&gate()).await
        else {
            panic!("gate did not deny")
        };
        assert!(!reason.is_empty() && !reason.contains("do-not-leak"));
        instance.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn ignored_cancel_holds_only_slot_until_supervisor_kills_peer() {
    let instance = launch(config("ignore_cancel")).await.unwrap();
    let tool = tool(&instance);
    let ctx = context();
    let token = ctx.cancellation.clone();
    let ctx = ctx.with_output_sink(Arc::new(move |_, _| {
        token.cancel();
        true
    }));
    timeout(Duration::from_secs(5), async {
        assert_eq!(
            tool.execute(call("a", "completed"), ctx).await,
            Err(ToolError::Cancelled)
        );
        // The fixture exits on any subsequent frame, changing the failure reason.
        assert!(matches!(
            tool.execute(call("b", "completed"), context()).await,
            Err(ToolError::Internal(_))
        ));
        assert_eq!(
            instance.health().detail.as_deref(),
            Some("extension request did not stop after cancellation")
        );
        instance.shutdown().await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(instance.health().state, ExtensionHealthState::Stopped);
}

#[tokio::test]
async fn cancellation_bypasses_the_only_business_slot() {
    let instance = launch(config("cancel")).await.unwrap();
    let tool = tool(&instance);
    let ctx = context();
    let token = ctx.cancellation.clone();
    let ctx = ctx.with_output_sink(Arc::new(move |_, _| {
        token.cancel();
        true
    }));
    let result = timeout(
        Duration::from_secs(5),
        tool.execute(call("a", "completed"), ctx),
    )
    .await
    .unwrap();
    assert_eq!(result, Err(ToolError::Cancelled));
    // The fixture only processes this gate after verifying the exact cancellation.
    assert_eq!(
        timeout(
            Duration::from_secs(5),
            hooks(&instance).run_before_toolcall(&gate())
        )
        .await
        .unwrap(),
        ToolcallGateDecision::Allow
    );
    instance.shutdown().await.unwrap();
}
