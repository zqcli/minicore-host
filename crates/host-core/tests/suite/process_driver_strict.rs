//! Protocol v4 through directory publication, real stdio, and the persistent Session owner.
use crate::support::resources::{selection, send, settled};
use minicore_host_core::{
    runtime_resources::HostResourceBuilder,
    storage::{HistoryEntry, HistoryRecord, testing::read_history_bytes},
    *,
};
use minicore_host_protocol::*;
use minicore_host_runtime::{
    HistoryItem,
    model::{ModelFinishReason, Usage},
    tools::ToolResultOutcome,
};
use serde_json::{Value, json};
use std::{fs, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

// Loopback gates are independent of stdio: Host can still cancel, reload, and
// service nested tools while the test holds the peer at a specific transition.
const PEER: &str = r#"
import json, os, socket, subprocess, sys
mode, port = sys.argv[1:]
remote_id = 'rem-1' if mode == 'false_continuity' else 'remote-A'
def signal():
    return socket.create_connection(('127.0.0.1', int(port)), timeout=20)
def gate():
    with signal() as s:
        assert s.recv(1) == b'!'
def write(**fields):
    print(json.dumps(dict(jsonrpc='2.0', **fields)), flush=True)
def read():
    while True:
        frame = json.loads(sys.stdin.readline())
        if frame.get('method') not in ('driver.session.close','driver.turn.steer_available'): return frame
def request(key, method, **args):
    write(method=method, id=key, params=dict(callback_token=token, **args))
def call(method, rejected=False, **args):
    key = str(next(ids))
    request(key, method, **args)
    reply = read()
    assert reply['id'] == key
    if rejected:
        assert 'error' in reply and 'result' not in reply
        return
    return reply['result']
def fail(reason):
    write(id=frame['id'], error=dict(code=-32602, message=reason))
def tools():
    # The slow invocation must already be executing when the fast one starts.
    request('slow', 'turn.execute_host_tool', name='strict_echo', arguments={'hold':True})
    slow = read()
    assert slow['method'] == 'tools.call' and slow['params']['arguments']['hold']
    request('fast', 'turn.execute_host_tool', name='strict_echo', arguments={'hold':False})
    fast = read()
    assert fast['method'] == 'tools.call' and not fast['params']['arguments']['hold']
    write(method='$/cancelRequest', params=dict(id='slow', callback_token=token))
    replies = {}
    # A cancelled callback can finish before the nested cancellation is written.
    for _ in range(3):
        reply = read()
        if reply.get('method') == '$/cancelRequest':
            assert reply['params']['id'] == slow['id']
            write(id=slow['id'], result=dict(status='failed', output='cancelled'))
            write(id=fast['id'], result=dict(status='completed', output='fast result'))
        else:
            replies[reply['id']] = reply
    assert replies['fast']['result']['outcome'] == 'success'
    assert replies['fast']['result']['output'] == 'fast result'
    assert 'slow' in replies

ids = iter(range(1000))
witness = None
for line in sys.stdin:
    frame = json.loads(line)
    method, p = frame['method'], frame['params']
    if method == 'ext.shutdown': break
    if method == 'driver.session.close': continue
    if method == 'ext.initialize':
        assert p['ext_protocol_version'] == 4
        caps = p['host_capabilities']
        assert isinstance(caps, list) and all(isinstance(c,str) for c in caps)
        assert {'driver.strict_recovery','driver.idle_timeout','driver.host_tool_cancel'} <= set(caps)
        driver = dict(resume_capability='durable', strict_recovery=True, idle_timeout=True,
                      compaction=True, approval=True, system_prompt_append=True)
        if mode in ('legacy','prepare'):
            driver = dict(resume_capability='durable', resume_domain='legacy', system_prompt_append=True)
            if mode == 'prepare':
                driver.update(separate_session_prepare=True, strict_recovery=False)
        if mode in ('separate_session_prepare','structured_history_replay'):
            driver[mode] = True
            witness = signal()
        result = dict(ext_protocol_version=4, driver=driver,
                      tools=[dict(name='strict_echo',description='echo',input_schema={'type':'object'})])
    elif method == 'driver.config.inspect':
        assert mode not in ('legacy','prepare')
        config = p.get('external_agent')
        if p['mode'] == 'validate':
            assert not p.get('excluded_env_vars')
            malformed = {'missing_key':{}, 'wrong_mode':dict(recovery_scope='scope-A'),
                         'array_null':[None], 'array_object':[{'z':1,'a':2}]}
            if mode in malformed:
                witness = signal()
                write(id=frame['id'], result=malformed[mode])
                continue
            if mode == 'clear':
                write(id=frame['id'], result=dict(normalized_config=None))
                continue
            if config.get('invalid'):
                witness = signal()
                fail('bad profile')
                continue
            assert list(config) == ['z','a']
            if mode == 'force' and witness is None: witness = signal()
            result = dict(normalized_config={'z':1 if mode == 'ordered' else 'normalized','a':config['a']})
        else:
            assert p['mode'] == 'runtime'
            assert list(config.items()) == [('z','normalized'),('a',2)]
            result = dict(recovery_scope='scope-A', profile_name='profile-A', idle_timeout_ms=45000)
            if mode == 'runtime_array':
                witness = signal()
                result = ['scope-A']
    elif method == 'driver.session.prepare':
        assert mode == 'prepare'
        prepare_token = token = p['callback_token']
        assert isinstance(token, str) and token.strip()
        assert p['excluded_env_vars'] == ['FIXTURE_OLD']
        gate()
        assert call('driver.env_exclusions')['excluded_env_vars'] == ['FIXTURE_NEW','FIXTURE_OLD']
        call('turn.delta', rejected=True, channel='text', delta='must not reach the Turn')
        call('turn.execute_host_tool', rejected=True, name='strict_echo', arguments={'hold':False})
        result = dict(outcome='ready')
    elif method == 'driver.session.compact':
        token = p['callback_token']
        assert token and token != turn_token and p['remote_session_id'] == 'remote-A'
        assert p['reasoning'] == 'auto' and p['model_timeout_ms'] == 60000
        assert p['expected_recovery_scope'] == 'scope-A'
        assert call('driver.env_exclusions')['excluded_env_vars'] == ['FIXTURE_OLD']
        gate()
        assert call('driver.env_exclusions')['excluded_env_vars'] == ['FIXTURE_NEW','FIXTURE_OLD']
        result = dict(outcome='failed', reason='checkpoint rejected', usage=dict(input_tokens=17))
    else:
        assert method == 'driver.turn.start'
        if mode == 'prepare':
            assert prepare_token != p['callback_token']
            call('driver.env_exclusions', rejected=True)  # The prepare token expired.
        turn_token = token = p['callback_token']
        if mode in ('legacy','prepare'):
            call('turn.remote_session', remote_session_id='remote-A')
            call('turn.delta', channel='text', delta='legacy')
            call('turn.wave_finish', usage=dict(output_tokens=3))
            assert call('turn.try_complete')['completed']
            write(id=frame['id'], result=dict(continuity_confirmed=True, remote_session_id='remote-A'))
            continue
        # A decoder that accepts ['scope-A'] would apply the default timeout.
        # Let it finish normally so this fixture cannot mask the regression.
        if mode != 'runtime_array':
            assert p['expected_recovery_scope'] == 'scope-A' and p['effective_idle_timeout_ms'] == 45000
        if mode == 'before':
            call('turn.remote_creation', action='begin')
            call('turn.remote_creation', action='abort')
            call('turn.execute_host_tool', rejected=True, name='strict_echo', arguments={'hold':False})
            call('turn.request_approval', rejected=True, call_id='a', tool_name='peer', prompt='confirm', risk='medium')
            call('turn.wave_finish', rejected=True, usage=dict(output_tokens=99))
            witness = signal()
            fail('setup failed')
            continue
        if mode == 'resume':
            assert p['resume_remote_session_id'] == 'remote-A'
        else:
            assert p['resume_remote_session_id'] is None
            call('turn.remote_creation', action='begin')
            if mode == 'cancel':
                witness = signal()
                cancel = read()
                assert cancel['method'] == '$/cancelRequest' and cancel['params']['id'] == frame['id']
                call('turn.dispatched', rejected=True)
                call('turn.remote_creation', action='bind', remote_session_id='remote-A')
                call('turn.dispatched', rejected=True)
                witness.sendall(b'!')
                write(id=frame['id'], result=dict(continuity_confirmed=False))
                continue
            if mode == 'drain': gate()
            call('turn.remote_creation', action='bind', remote_session_id=remote_id)
        call('turn.dispatched')
        if mode == 'after':
            witness = signal()
            sys.exit(1)
        if mode == 'tree':
            child = subprocess.Popen([sys.executable,'-c','import threading; threading.Event().wait(60)'])
            assert os.getpgid(child.pid) == os.getpid()
            with signal() as s:
                s.sendall(os.getpid().to_bytes(4,'big') + child.pid.to_bytes(4,'big'))
        if mode == 'tools': tools()
        if mode == 'steering':
            for name, text in [('turn.claim_steering','first'),('turn.try_complete','second')]:
                gate()
                reply = call(name)
                assert reply['steering'] == text and 'team_snapshot' not in reply
                if name == 'turn.try_complete': assert not reply['completed']
        call('turn.delta', channel='text', delta='answer')
        call('turn.wave_finish', finish_reason='length' if mode == 'length' else 'stop',
             usage=dict(input_tokens=11,output_tokens=7,reasoning_tokens=2))
        if mode == 'length':
            witness = signal()
            fail('limit reached')
            continue
        completed = call('turn.try_complete')
        assert completed['completed']
        if mode == 'steering':
            assert 'team_snapshot' not in completed
            witness = signal()
        result = dict(continuity_confirmed=True, remote_session_id=remote_id)
        if mode in ('uncertain','regression','false_continuity'):
            if mode != 'false_continuity':
                result = dict(continuity_confirmed=False, remote_session_id=None)
            result['delivery'] = 'not_dispatched' if mode == 'regression' else 'uncertain_or_interrupted'
            witness = signal()
    write(id=frame['id'], result=result)
"#;

const LIMIT: Duration = Duration::from_secs(15);
struct Directory {
    root: tempfile::TempDir,
    events: TcpListener,
}
impl Directory {
    async fn new(mode: &str) -> Self {
        let dir = Self {
            root: tempfile::tempdir().unwrap(),
            events: TcpListener::bind("127.0.0.1:0").await.unwrap(),
        };
        let cfg = dir.root.path().join("config");
        fs::create_dir_all(cfg.join("roles")).unwrap();
        fs::create_dir(cfg.join("agents")).unwrap();
        fs::write(
            cfg.join("roles/test.json"),
            serde_json::to_vec(&Role::default()).unwrap(),
        )
        .unwrap();
        fs::write(dir.root.path().join("driver.py"), PEER).unwrap();
        dir.configure(mode, false, "$FIXTURE_OLD");
        dir
    }
    fn configure(&self, mode: &str, invalid: bool, variable: &str) {
        let cfg = self.root.path().join("config");
        let tools = selection(&["strict_echo"]);
        let host = json!({"name":"Test", "logging":LogSettings::default(), "tools":tools,
            "network":{"unused":{"proxy":variable}}, "providers":{"fixture":{"api":"mock"}},
            "models":[{"name":"test/model","provider":"fixture","model":"fixture",
                       "context_window":128000,"reasoning":["auto"],"supports_tools":true}]});
        fs::write(cfg.join("host.json"), host.to_string()).unwrap();
        // Write raw JSON: Value would sort the driver-owned outer keys.
        let profile = if invalid {
            r#"{"invalid":true}"#
        } else {
            r#"{"z":"raw","a":2}"#
        };
        let defaults = json!({"model":"test/model","tools":tools,"execution":{"approval":"auto","model_timeout_ms":60000}});
        let agent = format!(
            r#"{{"key":"worker","name":"Test","role":"test","source":"mock",
            "external_agent":{profile},"session_defaults":{defaults}}}"#
        );
        fs::write(cfg.join("agents/test.json"), agent).unwrap();
        let args = json!([
            "-u",
            self.root.path().join("driver.py"),
            mode,
            self.events.local_addr().unwrap().port().to_string()
        ]);
        let extensions = json!({"extensions":{"mock":{"backend":{"kind":"process",
            "process":{"command":"python3","args":args,"max_concurrency":4},
            "grants":{"driver":true,"driver_approval":true,"tools":true},
            "required":{"driver":true,"tools":["strict_echo"]}}}}});
        fs::write(cfg.join("extensions.json"), extensions.to_string()).unwrap();
    }
    async fn event(&self) -> TcpStream {
        timeout(LIMIT, self.events.accept())
            .await
            .expect("peer did not reach gate")
            .unwrap()
            .0
    }
    async fn assert_candidate_exited(&self) {
        let mut candidate = self.event().await;
        assert_eq!(
            timeout(LIMIT, candidate.read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }
    async fn open(&self) -> Result<Arc<Host>, Fault> {
        let builder = HostResourceBuilder::builtins().unwrap();
        Host::open_directory_configured(
            self.root.path().join("data"),
            self.root.path().join("config"),
            |cfg| builder.prepare(cfg),
        )
        .await
    }
    async fn start(&self) -> Running {
        let host = self.open().await.unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let [agent]: [AgentSummary; 1] = host.agents(&caller).unwrap().try_into().unwrap();
        let [session]: [SessionSummary; 1] = agent.sessions.try_into().unwrap();
        let target = SessionRef {
            agent_id: agent.id,
            session_id: session.id,
        };
        let path = self
            .root
            .path()
            .join("data/sessions")
            .join(target.session_id.as_str());
        Running {
            host,
            caller,
            target,
            path,
            _connection: connection,
        }
    }
}
struct Running {
    host: Arc<Host>,
    caller: CallerContext,
    target: SessionRef,
    path: PathBuf,
    _connection: ConnectionHandle,
}
impl Running {
    fn send(&self) {
        send(&self.host, &self.caller, &self.target, "go");
    }
    async fn expect(&self, outcome: TurnOutcome) {
        let turns = settled(&self.host, &self.caller, &self.target, 1).await;
        assert_eq!(turns[0].outcome, Some(outcome), "{:?}", turns[0].fault);
    }
    fn entries(&self) -> Vec<HistoryEntry> {
        let raw = read_history_bytes(self.path.join("history.jsonl")).unwrap();
        serde_json::Deserializer::from_slice(&raw)
            .into_iter::<HistoryRecord>()
            .map(|row| row.unwrap().entry)
            .collect()
    }
    async fn reload(&self) -> HostReloadResult {
        self.host
            .reload(
                &self.caller,
                HostReloadRequest {
                    operation_id: OperationId::new().unwrap(),
                    expected_revision: self.host.config_get(&self.caller).unwrap().config_revision,
                },
            )
            .await
            .unwrap()
    }
    async fn stop(self) {
        self.host
            .shutdown(
                &self.caller,
                HostShutdownRequest {
                    operation_id: OperationId::new().unwrap(),
                    strategy: HostShutdownStrategy::Force,
                },
            )
            .unwrap();
        timeout(LIMIT, async {
            while self.host.info(&self.caller).unwrap().lifecycle != HostLifecycle::Stopped {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn old_v4_driver_needs_neither_inspection_nor_explicit_dispatch() {
    let dir = Directory::new("legacy").await;
    let run = dir.start().await;
    run.send();
    run.expect(TurnOutcome::Completed).await;
    run.stop().await;
}

#[tokio::test]
async fn strict_handshake_and_inspection_fail_atomically() {
    for mode in [
        "separate_session_prepare",
        "structured_history_replay",
        "invalid",
    ] {
        let dir = Directory::new(mode).await;
        if mode == "invalid" {
            dir.configure(mode, true, "$FIXTURE_OLD");
        }
        assert!(dir.open().await.is_err(), "accepted {mode}");
        dir.assert_candidate_exited().await;
    }
    let dir = Directory::new("normal").await;
    let run = dir.start().await;
    let published = run.host.extensions(&run.caller).unwrap();
    dir.configure("invalid", true, "$FIXTURE_NEW");
    assert!(matches!(
        run.reload().await,
        HostReloadResult::Failed { .. }
    ));
    dir.assert_candidate_exited().await;
    assert_eq!(run.host.extensions(&run.caller).unwrap(), published);
    run.send();
    run.expect(TurnOutcome::Completed).await;
    let usage = run
        .host
        .usage_query(&run.caller, UsageQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(usage.by_key[0].key_profile, "fixture · profile-A");
    run.stop().await;
}

#[tokio::test]
async fn validate_requires_an_explicit_nullable_ordered_configuration() {
    let dir = Directory::new("normal").await;
    let run = dir.start().await;
    let profile = || {
        let agents = run.host.agent_infos(&run.caller).unwrap();
        let [agent]: [AgentInfo; 1] = agents.try_into().unwrap();
        agent
            .config
            .external_agent
            .map(|config| serde_json::to_string(&config).unwrap())
    };
    let published = run.host.extensions(&run.caller).unwrap();
    for mode in ["missing_key", "wrong_mode", "array_null", "array_object"] {
        dir.configure(mode, false, "$FIXTURE_NEW");
        assert!(
            matches!(run.reload().await, HostReloadResult::Failed { .. }),
            "{mode}"
        );
        dir.assert_candidate_exited().await;
        assert_eq!(run.host.extensions(&run.caller).unwrap(), published);
        assert_eq!(profile().as_deref(), Some(r#"{"z":"normalized","a":2}"#));
    }
    for (mode, expected) in [("clear", None), ("ordered", Some(r#"{"z":1,"a":2}"#))] {
        dir.configure(mode, false, "$FIXTURE_NEW");
        assert!(
            matches!(run.reload().await, HostReloadResult::Applied { .. }),
            "{mode}"
        );
        assert_eq!(profile().as_deref(), expected);
    }
    run.stop().await;
}

#[tokio::test]
async fn runtime_inspection_rejects_a_positional_recovery_scope_before_dispatch() {
    let dir = Directory::new("runtime_array").await;
    let run = dir.start().await;
    let target = SessionTarget::from(&run.target);
    let mut states = run.host.session_states(&run.caller, &target).unwrap();
    let id = send(&run.host, &run.caller, &run.target, "go");
    drop(dir.event().await);
    // Resource preparation must fail before the runner consumes the input.
    let state = timeout(LIMIT, async {
        loop {
            let state = states.snapshot().unwrap().data;
            assert!(state.active_turn_id.is_none() && state.last_result.is_none());
            if !state.owned_work.preparing && state.block_reason.is_some() {
                break state;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .expect("runtime inspection did not block resource preparation");
    let fault = state.block_reason.unwrap().fault.unwrap();
    assert_eq!(fault.kind(), Some(FaultKind::HostLifecycleUnavailable));
    assert!(fault.message().contains("invalid extension protocol frame"));
    assert_eq!(state.next_turn.len(), 1);
    assert_eq!(state.next_turn[0].message_id, id);
    let history = crate::support::all_history(&run.host, &run.caller, &run.target)
        .await
        .unwrap();
    assert!(history.is_empty(), "{history:?}");
    run.stop().await;
}

#[tokio::test]
async fn separate_prepare_can_only_query_live_exclusions_until_its_reply() {
    let dir = Directory::new("prepare").await;
    let run = dir.start().await;
    run.send();
    let mut peer = dir.event().await;
    run.host.exclude_tool_environment_variable("FIXTURE_NEW");
    peer.write_all(b"!").await.unwrap();
    run.expect(TurnOutcome::Completed).await;
    run.stop().await;
}

#[tokio::test]
async fn successful_rpc_cannot_downgrade_dispatch_or_confirm_uncertain_delivery() {
    for mode in ["uncertain", "regression", "false_continuity"] {
        let dir = Directory::new(mode).await;
        let run = dir.start().await;
        run.send();
        drop(dir.event().await);
        // try_complete has already claimed the outcome. Rejecting contradictory
        // final evidence must not turn that claim into proof of delivery.
        run.expect(TurnOutcome::Completed).await;
        assert!(
            matches!(
                run.entries().last(),
                Some(HistoryEntry::TurnFinished {
                    remote_delivery: Some(RemoteDeliveryState::UncertainOrInterrupted),
                    ..
                })
            ),
            "{mode}"
        );
        let info = run
            .host
            .session_info(&run.caller, &SessionTarget::from(&run.target))
            .unwrap();
        assert_eq!(
            info.external_continuity,
            ExternalContinuity::None {},
            "{mode}"
        );
        run.stop().await;
    }
}

#[tokio::test]
async fn steering_replies_omit_absent_team_snapshots_even_with_pending_input() {
    let dir = Directory::new("steering").await;
    let run = dir.start().await;
    run.send();
    for text in ["first", "second"] {
        let mut peer = dir.event().await;
        let input = MessageInput {
            message_id: MessageId::new().unwrap(),
            mode: MessageMode::Steer,
            text: text.into(),
            in_reply_to: None,
        };
        run.host
            .send(&run.caller, SendMessage::new(input, run.target.clone()))
            .unwrap();
        peer.write_all(b"!").await.unwrap();
    }
    // The third signal proves that the peer checked the final ACK as well.
    drop(dir.event().await);
    run.expect(TurnOutcome::Completed).await;
    run.stop().await;
}

#[tokio::test]
async fn explicit_dispatch_separates_setup_failure_from_interrupted_delivery() {
    for (mode, expected) in [
        ("before", RemoteDeliveryState::NotDispatched),
        ("after", RemoteDeliveryState::UncertainOrInterrupted),
    ] {
        let dir = Directory::new(mode).await;
        let run = dir.start().await;
        run.send();
        drop(dir.event().await);
        run.expect(TurnOutcome::Failed).await;
        let entries = run.entries();
        assert!(
            matches!(entries.last(),Some(HistoryEntry::TurnFinished{remote_delivery:Some(actual),..}) if *actual==expected),
            "{entries:?}"
        );
        assert!(
            !entries
                .iter()
                .any(|e| matches!(e, HistoryEntry::Runtime { .. }))
        );
        run.stop().await;
    }
}

#[tokio::test]
async fn cancelled_creation_still_binds_and_resumes_after_restart() {
    let dir = Directory::new("cancel").await;
    let run = dir.start().await;
    let target = run.target.clone();
    run.send();
    let mut peer = dir.event().await;
    run.host
        .session_cancel(
            &run.caller,
            SessionCancelRequest {
                binding: BindingExpectation::Current {},
                target: target.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
                keep_inbox: true,
            },
        )
        .unwrap();
    assert_eq!(timeout(LIMIT, peer.read_u8()).await.unwrap().unwrap(), b'!');
    run.expect(TurnOutcome::Cancelled).await;
    let saved: Value =
        serde_json::from_slice(&fs::read(run.path.join("session.json")).unwrap()).unwrap();
    assert!(saved["external_creation"].is_null());
    assert_eq!(
        saved["external_recovery"]["reference"]["session_id"],
        "remote-A"
    );
    assert_eq!(saved["external_recovery"]["scope"], "scope-A");
    run.stop().await;
    dir.configure("resume", false, "$FIXTURE_OLD");
    let run = dir.start().await;
    assert_eq!(run.target, target);
    run.send();
    // A restarted owner has no live TurnInfo for the first, saved Turn.
    timeout(LIMIT, async {
        let mut states = run
            .host
            .session_states(&run.caller, &SessionTarget::from(&target))
            .unwrap();
        loop {
            let history = crate::support::all_history(&run.host, &run.caller, &target)
                .await
                .unwrap();
            let outcomes: Vec<_> = history
                .iter()
                .filter_map(|row| match &row.item {
                    HistoryItemData::TurnFinished { terminal, .. } => Some(terminal.outcome),
                    _ => None,
                })
                .collect();
            if outcomes.len() >= 2 {
                assert_eq!(outcomes, [TurnOutcome::Cancelled, TurnOutcome::Completed]);
                break;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    run.stop().await;
}

#[tokio::test]
async fn normal_reload_drains_a_strict_turn_without_revoking_dispatch() {
    let dir = Directory::new("drain").await;
    let run = dir.start().await;
    run.send();
    let mut peer = dir.event().await;
    dir.configure("normal", false, "$FIXTURE_NEW");
    assert!(matches!(
        run.reload().await,
        HostReloadResult::Applied { .. }
    ));
    peer.write_all(b"!").await.unwrap();
    run.expect(TurnOutcome::Completed).await;
    run.stop().await;
}

// publish_configuration drops the candidate's preparer after directory preflight,
// immediately before reserving the generation and queuing the Host record save.
// Queue a gate ahead of that save on the sole disk worker. On a current-thread
// runtime the test resumes only once publication has yielded at the real save.
struct ReloadBuilder {
    builder: HostResourceBuilder,
    entered: tokio::sync::mpsc::UnboundedSender<std::sync::mpsc::Sender<()>>,
    candidate: bool,
}

impl HostConfigurationPreparer for ReloadBuilder {
    fn prepare(&self, config: HostConfig) -> HostConfigurationFuture<'_> {
        Box::pin(async move {
            let prepared = self.builder.prepare(config).await?;
            Ok(prepared.with_preparer(Arc::new(Self {
                builder: self.builder.clone(),
                entered: self.entered.clone(),
                candidate: true,
            })))
        })
    }
}

impl Drop for ReloadBuilder {
    fn drop(&mut self) {
        if self.candidate {
            let entered = self.entered.clone();
            tokio::task::spawn_blocking(move || {
                let (release, wait) = std::sync::mpsc::channel();
                if entered.send(release).is_ok() {
                    // Disconnect also unblocks the worker if a test assertion fails.
                    let _ = wait.recv();
                }
            });
        }
    }
}

#[test]
fn accepted_reload_persists_new_process_agent_and_session_during_force_shutdown() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(force_during_directory_save());
}

async fn force_during_directory_save() {
    let dir = Directory::new("force").await;
    let data = dir.root.path().join("data");
    let cfg = dir.root.path().join("config");
    let declaration = cfg.join("agents/test.json");
    let pending = dir.root.path().join("pending.json");
    fs::rename(&declaration, &pending).unwrap();
    let (entered, mut gate) = tokio::sync::mpsc::unbounded_channel();
    let builder = HostResourceBuilder::builtins().unwrap();
    let reload = Arc::new(ReloadBuilder {
        builder: builder.clone(),
        entered,
        candidate: false,
    });
    let host = Host::open_directory_configured(&data, &cfg, |config| async move {
        Ok(builder.prepare(config).await?.with_preparer(reload))
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    assert!(host.agents(&caller).unwrap().is_empty());
    fs::rename(pending, declaration).unwrap();
    let request = HostReloadRequest {
        operation_id: OperationId::new().unwrap(),
        expected_revision: host.config_get(&caller).unwrap().config_revision,
    };
    let task = {
        let host = host.clone();
        let caller = caller.clone();
        tokio::spawn(async move { host.reload(&caller, request).await })
    };
    let release = timeout(LIMIT, gate.recv()).await.unwrap().unwrap();
    let shutdown = host
        .shutdown(
            &caller,
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Force,
            },
        )
        .unwrap();
    assert_eq!(shutdown.result.lifecycle, HostLifecycle::Stopping);
    // Only the candidate saw an Agent to validate. Its socket must close while
    // the save is still gated: no post-publication RPC can create the Session.
    dir.assert_candidate_exited().await;
    release.send(()).unwrap();
    let result = timeout(LIMIT, task).await.unwrap().unwrap().unwrap();
    let HostReloadResult::Applied { agents, .. } = &result else {
        panic!("accepted reload did not complete: {result:?}");
    };
    let [AgentConfigurationResult::Created { key, receipt }] = agents.as_slice() else {
        panic!("expected one new configured Agent: {agents:?}");
    };
    assert_eq!(key, "worker");
    assert!(receipt.result.steps.agent.succeeded());
    assert!(receipt.result.steps.session.succeeded());
    let target = SessionRef {
        agent_id: receipt.agent_id.clone().unwrap(),
        session_id: receipt.session_id.clone().unwrap(),
    };
    timeout(LIMIT, async {
        while host.info(&caller).unwrap().lifecycle != HostLifecycle::Stopped {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(connection);
    drop(host);
    let agent_path = data
        .join("agents")
        .join(format!("{}.json", target.agent_id));
    let session_path = data
        .join("sessions")
        .join(target.session_id.as_str())
        .join("session.json");
    let agent: storage::AgentRecord =
        serde_json::from_slice(&fs::read(agent_path).unwrap()).unwrap();
    let session: storage::SessionRecord =
        serde_json::from_slice(&fs::read(session_path).unwrap()).unwrap();
    assert_eq!(agent.id, target.agent_id);
    assert_eq!(agent.data.configuration.source().unwrap().key, "worker");
    assert_eq!(session.agent_id, agent.id);
    assert_eq!(session.id, target.session_id);
    assert_eq!(session.data.effective_config.source.as_str(), "mock");
    let reopened = dir.start().await;
    assert_eq!(reopened.target, target);
    let info = reopened
        .host
        .session_info(&reopened.caller, &SessionTarget::from(&target))
        .unwrap();
    assert_eq!(info.config, session.data.effective_config);
    reopened.stop().await;
}

#[tokio::test]
async fn reverse_cancellation_targets_only_one_concurrent_tool() {
    let dir = Directory::new("tools").await;
    let run = dir.start().await;
    run.send();
    run.expect(TurnOutcome::Completed).await;
    let results: Vec<_> = run
        .entries()
        .into_iter()
        .filter_map(|entry| match entry.runtime_item()? {
            HistoryItem::ToolResult(t) => Some(t.outcome),
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 2);
    assert!(results.contains(&ToolResultOutcome::Cancelled));
    assert!(results.contains(&ToolResultOutcome::Success));
    run.stop().await;
}

#[tokio::test]
async fn acknowledged_length_and_actual_usage_survive_turn_failure() {
    let dir = Directory::new("length").await;
    let run = dir.start().await;
    run.send();
    drop(dir.event().await);
    run.expect(TurnOutcome::Failed).await;
    let waves: Vec<_> = run
        .entries()
        .into_iter()
        .filter_map(|entry| match entry.runtime_item()? {
            HistoryItem::Assistant(a) => Some((a.finish_reason, a.usage)),
            _ => None,
        })
        .collect();
    assert_eq!(waves, [(ModelFinishReason::Length, Usage::new(11, 7, 2))]);
    run.stop().await;
}

#[tokio::test]
async fn compaction_rechecks_live_exclusions_and_keeps_failure_usage() {
    let dir = Directory::new("compact").await;
    let run = dir.start().await;
    run.send();
    run.expect(TurnOutcome::Completed).await;
    let target = SessionTarget::from(&run.target);
    let op = OperationId::new().unwrap();
    run.host
        .session_compact(
            &run.caller,
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: run.target.session_id.clone().into(),
                operation_id: op.clone(),
            },
        )
        .unwrap();
    let mut peer = dir.event().await;
    dir.configure("normal", false, "$FIXTURE_NEW");
    assert!(matches!(
        run.reload().await,
        HostReloadResult::Applied { .. }
    ));
    peer.write_all(b"!").await.unwrap();
    timeout(LIMIT, async {
        let mut states = run.host.session_states(&run.caller, &target).unwrap();
        loop {
            let context = run
                .host
                .session_context(&run.caller, &target)
                .await
                .unwrap()
                .data;
            if let Some(work) = context.compaction
                && matches!(work.source,CompactionSource::Manual{operation_id} if operation_id==op)
                && let CompactionState::Finished { result } = work.state
            {
                let CompactionOutcome::Failed { fault } = result else {
                    panic!("unexpected outcome {result:?}")
                };
                assert_eq!(fault.kind(), Some(FaultKind::SessionCompactionFailed));
                assert!(fault.message().contains("checkpoint rejected"));
                assert_eq!(
                    work.utility_usage[0].usage.unwrap().input_tokens(),
                    Some(17)
                );
                break;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    run.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_reaps_the_extension_group_including_its_live_descendant() {
    use nix::{
        errno::Errno,
        sys::signal::{kill, killpg},
        unistd::Pid,
    };
    let dir = Directory::new("tree").await;
    let run = dir.start().await;
    run.send();
    let mut peer = dir.event().await;
    let leader = Pid::from_raw(timeout(LIMIT, peer.read_i32()).await.unwrap().unwrap());
    let descendant = Pid::from_raw(timeout(LIMIT, peer.read_i32()).await.unwrap().unwrap());
    run.expect(TurnOutcome::Completed).await;
    assert_eq!(kill(descendant, None), Ok(()));
    assert_eq!(killpg(leader, None), Ok(()));
    run.stop().await;
    assert_eq!(killpg(leader, None), Err(Errno::ESRCH));
    assert_eq!(kill(descendant, None), Err(Errno::ESRCH));
}
