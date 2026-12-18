use super::*;
use crate::{config::ProcessLogMode, extensions::*, hooks::*};
use minicore_host_protocol::{
    AgentId, AgentSource, ExtensionHealthState, ExtensionId, Fault, HostId, SessionId, ToolCallId,
    TurnId,
};
use minicore_host_runtime::tools::{
    Tool, ToolContext, ToolError, ToolExecutionOutcome, ToolInvocation, ToolOutput,
};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, time::timeout};
use tokio_util::sync::CancellationToken;

mod model_stream;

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
assert init['method'] == 'ext.initialize' and init['params']['ext_protocol_version'] == 3
assert init['params']['instance_id'] == 42 and 'config_revision' not in init['params']
assert 'ext.log' in init['params']['host_capabilities']
assert init['params']['logging'] in ['none','own','host']
assert 'HOME' not in os.environ and os.environ['FIXTURE_PUBLIC'] == 'ok'
name = mode if mode in ['bash','bad.name'] else 'echo_test'
tools = [dict(name=name,description='echo',input_schema={})]
if mode == 'duplicate': tools *= 2
if mode in ['legacy1','legacy2']:
    reply(init, ext_protocol_version=int(mode[-1]), commands=[dict(name='show',description='legacy',requires_session=True)])
    assert read()['method'] == 'ext.shutdown'
    sys.exit(0)
reply(init, ext_protocol_version=3, tools=tools,
      hooks=[dict(hook_id='policy',point='toolcall.before'),dict(hook_id='prefix',point='prompt.before')])
while True:
    req = read()
    if mode == 'raw' and 'error' in req: continue
    method = req['method']
    if method == 'burst':
        token = req['params']['callback_token']
        kind = req['params']['kind']
        for i in range({'count':65,'bytes':2,'requests':100}[kind]):
            params = dict(callback_token=token, delta='x'*(2*1024*1024 if kind=='bytes' else 1))
            send(method='turn.delta', params=params, **({'id':i} if kind=='requests' else {}))
        reply(req, ok=True)
        continue
    if method == 'mixed':
        output(req)
        continue
    if mode == 'raw' and method == '$/cancelRequest': continue
    if method == 'logs':
        send(method='ext.log')
        for params in [None, ['info', 3], dict(level='info',event_code={'body':1}), dict(level='info',event_code=2**64)]:
            send(method='ext.log', params=params)
        for i in range(100): send(method='ext.log', params=dict(level='info', event_code=i))
        reply(req, ok=True)
        continue
    if method == 'remote':
        send(id=req['id'], error=dict(code=-32000,message='original\nmessage',data=req['params']))
        continue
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

fn init_params() -> InitializeParams {
    InitializeParams {
        instance_id: 42,
        logging: ProcessLogMode::None,
        host_capabilities: host_capabilities(),
        extension_id: "fixture".into(),
        ext_protocol_version: EXT_PROTOCOL_VERSION,
        settings: json!({}),
        grants: vec![
            "tools".into(),
            "hooks.before_prompt".into(),
            "hooks.before_toolcall".into(),
        ],
    }
}

async fn launch(config: ProcessLaunchConfig) -> Result<ProcessExtensionInstance, Fault> {
    ProcessExtensionInstance::launch(
        ExtensionInstanceId(42),
        config,
        &["HOME".into()],
        init_params(),
    )
    .await
}

async fn transport(logging: ProcessLogMode) -> ProcessTransport {
    let mut cfg = config("raw");
    cfg.max_concurrency = 2;
    let params = InitializeParams {
        logging,
        ..init_params()
    };
    let transport = ProcessTransport::spawn(&cfg, &["HOME".into()], &params).unwrap();
    transport
        .short_request::<_, InitializeResult>("ext.initialize", &params, None)
        .await
        .unwrap();
    transport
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
    for version in [1, 2] {
        let Err(error) = launch(config(&format!("legacy{version}"))).await else {
            panic!("legacy version accepted")
        };
        assert!(error.message().contains(&format!(
            "unsupported extension protocol version {version}; expected 3"
        )));
    }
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

#[test]
fn driver_approval_and_model_provider_require_independent_grants() {
    let mut decl: InitializeResult = serde_json::from_value(json!({
        "ext_protocol_version":3,"driver":{"approval":true},"model_provider":{}
    }))
    .unwrap();
    let grants = crate::config::ExtensionGrants {
        driver: true,
        driver_approval: true,
        model_provider: true,
        ..Default::default()
    }
    .names();
    assert_eq!(grants, ["driver", "driver.approval", "model.provider"]);
    adapters::validate(&decl, &grants).unwrap();
    for i in 0..grants.len() {
        let mut missing = grants.clone();
        missing.remove(i);
        assert!(adapters::validate(&decl, &missing).is_err());
    }
    for domain in [" ".into(), "bad\0domain".into(), "a".repeat(129)] {
        decl.driver.as_mut().unwrap().resume_domain = Some(domain);
        assert!(adapters::validate(&decl, &grants).is_err());
    }
    decl.driver = None;
    adapters::validate(&decl, &["model.provider".into()]).unwrap();
}

#[tokio::test]
async fn remote_faults_are_scoped_without_failing_other_requests() {
    use minicore_host_protocol::{FaultDetails, FaultKind};
    let transport = transport(ProcessLogMode::None).await;
    for name in [
        "TURN_MODEL_UPSTREAM_RATE_LIMITED",
        "HOST_INTERNAL_UNEXPECTED",
        "FUTURE_KIND",
    ] {
        let data = json!({"fault_kind":name,"retry_after_ms":123,"delivery_state":"future",
            "details":{"http_status":429},"unknown":true});
        let failure = transport
            .short_request::<_, Value>("remote", &data, None)
            .await
            .unwrap_err();
        assert!(!failure.to_string().contains("original"));
        let compaction = fault::compaction_fault("fixture", failure.clone());
        assert_eq!(compaction.kind(), Some(FaultKind::SessionCompactionFailed));
        assert!(compaction.details().is_some());
        assert_eq!(compaction.retry_after_ms(), None);
        let turn = fault::driver_turn_fault("fixture", failure);
        assert_eq!(turn.message(), "[ext:fixture] original message");
        assert!(
            matches!(turn.details(), Some(FaultDetails::Upstream(d)) if d.http_status == Some(429))
        );
        if name == "TURN_MODEL_UPSTREAM_RATE_LIMITED" {
            assert_eq!(turn.kind(), Some(FaultKind::TurnModelUpstreamRateLimited));
            assert_eq!(turn.retry_after_ms(), Some(123));
        } else {
            assert_eq!(turn.kind(), Some(FaultKind::TurnModelRequestFailed));
            assert_eq!(turn.retry_after_ms(), None);
        }
    }
    let data = json!({"details":{"http_status":"invalid"},"retry_after_ms":-1});
    let failure = transport
        .short_request::<_, Value>("remote", &data, None)
        .await
        .unwrap_err();
    assert!(
        fault::driver_turn_fault("fixture", failure)
            .details()
            .is_none()
    );
    transport.shutdown().await.unwrap();
}

#[tokio::test]
async fn registered_turn_rejects_callbacks_until_start() {
    let transport = transport(ProcessLogMode::None).await;
    let route = transport.turn_route().unwrap();
    let params = json!({"callback_token":route.token,"kind":"requests"});
    let _: Value = transport
        .short_request("burst", &params, None)
        .await
        .unwrap();
    assert!(route.rx.is_empty());
    assert!(!route.overloaded.is_cancelled());
    transport.shutdown().await.unwrap();
}

#[tokio::test]
async fn overloaded_turn_does_not_block_or_kill_other_calls() {
    let transport = transport(ProcessLogMode::None).await;
    for (kind, admitted) in [("count", 64), ("bytes", 1), ("requests", 4)] {
        let route = transport.turn_route().unwrap();
        let params = json!({"callback_token":route.token,"kind":kind});
        let (tx, written) = tokio::sync::oneshot::channel();
        let result: Value = transport
            .driver_request(
                "burst",
                &params,
                CancellationToken::new(),
                Some((route.token.clone(), tx)),
            )
            .await
            .unwrap();
        written.await.unwrap();
        assert_eq!(result["ok"], true);
        assert!(route.overloaded.is_cancelled());
        assert!(route.rx.is_closed());
        assert_eq!(route.rx.len(), admitted);
        drop(route);
        let result: Value = transport
            .short_request("hook.before_prompt", &json!({}), None)
            .await
            .unwrap();
        assert_eq!(result["fragment"], "prefix");
    }
    transport.shutdown().await.unwrap();
}

#[tokio::test]
async fn shorter_cancellation_interrupts_an_already_armed_long_deadline() {
    use transport::{LONG_CANCEL_GRACE, SHORT_CANCEL_GRACE};
    let transport = transport(ProcessLogMode::None).await;
    let (tx, mut started) = mpsc::unbounded_channel();
    let ctx = context().with_output_sink(Arc::new(move |_, _| tx.send(()).is_ok()));
    let params = json!({});
    let mut long = Box::pin(transport.request::<_, Value>(
        "mixed",
        &params,
        Some(ctx.clone()),
        None,
        LONG_CANCEL_GRACE,
    ));
    let mut short = Box::pin(transport.request::<_, Value>(
        "mixed",
        &params,
        Some(ctx),
        None,
        SHORT_CANCEL_GRACE,
    ));
    timeout(Duration::from_secs(5), async {
        for _ in 0..2 {
            tokio::select! {
                r = &mut long => panic!("unexpected response: {r:?}"),
                r = &mut short => panic!("unexpected response: {r:?}"),
                started = started.recv() => started.unwrap(),
            }
        }
    })
    .await
    .unwrap();
    tokio::time::pause();
    drop(long);
    tokio::time::advance(Duration::from_millis(100)).await;
    let at = tokio::time::Instant::now();
    drop(short);
    // Both slots stay held until the supervisor closes the semaphore.
    let waiter = transport.short_request::<_, Value>("hook.before_prompt", &params, None);
    assert!(
        timeout(Duration::from_millis(750), waiter)
            .await
            .unwrap()
            .is_err()
    );
    assert!(at.elapsed() >= SHORT_CANCEL_GRACE);
    assert_eq!(
        transport.health().detail.as_deref(),
        Some("extension request did not stop after cancellation")
    );
    tokio::time::resume();
    transport.wait_reaped().await.unwrap();
}

#[tokio::test]
async fn invalid_and_excess_log_notifications_never_interrupt_rpc() {
    for mode in [
        ProcessLogMode::None,
        ProcessLogMode::Own,
        ProcessLogMode::Host,
    ] {
        let transport = transport(mode).await;
        let result: Value = transport
            .short_request("logs", &json!({}), None)
            .await
            .unwrap();
        assert_eq!(result["ok"], true);
        transport.shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn host_logging_accepts_only_scalar_codes_and_limits_bursts() {
    use logging::ProcessLogger;
    use minicore_host_runtime::diagnostics::{Options, Output, ShutdownOutcome, prepare};
    use serde_json::value::to_raw_value;
    let mut params = init_params();
    assert!(ProcessLogger::new(&params).is_none());
    params.logging = ProcessLogMode::Own;
    assert!(ProcessLogger::new(&params).is_none());
    params.logging = ProcessLogMode::Host;
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut options = Options::new("ext-log-test");
    options.output = Output::File(file.path().to_owned());
    let (dispatch, guard) = prepare(options).unwrap();
    // Keep tracing-core out of its single-dispatcher fast path so parallel unit
    // tests without a subscriber cannot poison shared callsites with Interest::never().
    let _multi = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let mut logger = ProcessLogger::new(&params).unwrap();
    let valid = to_raw_value(&json!({"level":"warn","event_code":-2,"detail_code":4})).unwrap();
    tracing::dispatcher::with_default(&dispatch, || {
        let mut invalid = ProcessLogger::new(&params).unwrap();
        for value in [
            json!(["info", 1]),
            json!({"level":{"info":null},"event_code":1}),
            json!({"level":"info","event_code":"text"}),
            json!({"level":"info","event_code":1,"detail_code":null}),
            json!({"level":"info","event_code":1,"extra":"payload"}),
        ] {
            invalid.emit(&to_raw_value(&value).unwrap());
        }
        for _ in 0..64 {
            logger.emit(&valid);
        }
    });
    tokio::time::advance(Duration::from_millis(16)).await;
    tracing::dispatcher::with_default(&dispatch, || {
        logger.emit(&valid);
        logger.emit(&valid);
    });
    assert_eq!(
        guard.shutdown(Duration::from_secs(2)),
        ShutdownOutcome::Flushed
    );
    let records = std::fs::read_to_string(file.path()).unwrap();
    assert_eq!(records.lines().count(), 33);
    for line in records.lines() {
        let event: Value = serde_json::from_str(line).unwrap();
        assert_eq!(event["event"], "extension.log");
        assert_eq!(event["component"], "extension.process");
        assert_eq!(event["level"], "WARN");
        assert_eq!(
            event["attributes"],
            json!({"extension_id":"fixture","instance_id":42,"event_code":-2,"detail_code":4})
        );
    }
}
