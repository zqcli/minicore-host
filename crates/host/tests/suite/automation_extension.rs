//! The child speaks the real process protocol on stdio. A separate loopback
//! socket carries only test barriers, observed identities and assertion failures.
use crate::{
    app_support::config_file,
    common::op_id,
    diagnostic_support::stop,
    reload_common::{options, request},
};
use minicore_host::{Host, HostClient, SessionClient, default_host_builder};
use minicore_host_core::{HostConfig, storage::DataRoot};
use minicore_host_protocol::*;
use serde_json::{Value, json};
use std::{fs, path::Path, process::Command, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};

// Also provide the model: withholding its final frame keeps an actual Turn
// lease alive, so the retired process can probe revocation before being reaped.
const EXTENSION: &str = r#"
import itertools, json, secrets, socket, sys, traceback
sys.stdin.reconfigure(encoding='utf-8', newline='\n')
sys.stdout.reconfigure(encoding='utf-8', newline='\n')
def read():
    frame = json.loads(sys.stdin.readline())
    assert frame['jsonrpc'] == '2.0', frame
    return frame
def send(**fields):
    print(json.dumps(dict(jsonrpc='2.0', **fields)))
def report(**fields):
    gate.sendall((json.dumps(fields)+'\n').encode())
def barrier(phase, **fields):
    report(phase=phase, **fields)
    return json.loads(commands.readline())

init = read()
assert init['method'] == 'ext.initialize' and init['params']['ext_protocol_version'] == 4
assert 'automation' in init['params']['host_capabilities']
caps = dict(ext_protocol_version=4, model_provider={})
if 'automation' not in init['params']['grants']:
    # First boot: the directory Agents do not yet have identities to grant.
    send(id=init['id'], result=caps)
    assert read()['method'] == 'ext.shutdown'
    sys.exit(0)
gate = socket.create_connection(('127.0.0.1', int(sys.argv[1])))
commands = gate.makefile('rb')
send(id=init['id'], result=dict(caps, automation={}))
report(phase='initialized', instance=init['params']['instance_id'])

ids = itertools.count()
revision = dict(mode='revision', binding_revision=0)
source = dict(kind='automation', automation_id='fixture')
subscription = model = None
events = []
def uid():
    return secrets.token_hex(10)
def finish_model():
    global model
    send(id=model['id'], result=dict(finish_reason='stop'))
    model = None
def dispatch(frame):
    global model, subscription
    method, p = frame['method'], frame['params']
    if method == 'model.request.start':
        assert model is None
        model = frame
        send(method='model.event', params=dict(stream_token=p['stream_token'],
             event=dict(type='text_delta', delta='answer')))
    elif method == '$/cancelRequest':
        assert model['id'] == p['id']
        finish_model()
    else:
        # This also rejects pushes before the subscribe response or after resync.
        assert subscription is not None and p['subscription_id'] == subscription, frame
        if method == 'events.resync_required':
            assert p['fault']['type'] == 'HOST_OBSERVATION_RESYNC_REQUIRED', p
            subscription = None
        else:
            assert method == 'events.push' and 'id' not in frame, frame
            event = p['event']
            assert event['kind'] != 'session.membership_changed' and b not in json.dumps(event), event
            assert event['kind'] != 'model.output.delta'
            events.append(event)
def event(kind):
    while True:
        for i, e in enumerate(events):
            if e['kind'] == kind:
                return events.pop(i)
        dispatch(read())
def rpc(method, expected=None, **params):
    key = str(next(ids))
    send(id=key, method=method, params=params)
    frame = read()
    while 'method' in frame:
        dispatch(frame)
        frame = read()
    assert frame['id'] == key, frame
    if expected is None:
        assert 'result' in frame and 'error' not in frame, (method, frame)
        return frame['result']
    err = frame['error']
    assert err['code'] == -32000, (method, err)
    assert (err['data']['code'], err['data']['type']) == expected, (method, err)
def forbidden(method, **params):
    rpc(method, (1004, 'HOST_ACCESS_FORBIDDEN'), **params)
def start(target):
    mid = uid()
    ack = rpc('message.send', target=target, binding=revision, message_id=mid,
              mode='follow_up', text='from automation')
    assert ack['message_id'] == mid and ack['session_id'] == target['session_id']
    assert ack['result']['delivery'] == 'accepted' and 'start_error' not in ack['result'], ack
    while model is None:
        dispatch(read())
    return mid

def exercise(setup):
    global subscription, b
    b = setup['b']
    visible = setup['visible']
    details = rpc('agent.get', target=agent)
    assert details['id'] == agent['agent_id']
    assert [s['id'] for s in details['sessions']] == [visible], details
    listed = rpc('session.list', target=agent)
    assert [s['id'] for s in listed['items']] == [visible], listed
    for method in ('host.info','agent.list','session.update','session.fork',
                   'session.rebind','interaction.answer'):
        forbidden(method)
    for other in (b, setup['unknown_agent']):
        forbidden('agent.get', target=dict(agent, agent_id=other))
    for sid in setup['hidden']:
        forbidden('session.get', target=dict(session_id=sid))
    forbidden('session.create', operation_id=uid(), target=agent, overrides=dict(instructions='x'))
    forbidden('session.create', operation_id=uid(), target=agent,
              initial_message=dict(message_id=uid(), mode='follow_up', text='x'))
    for sid in (setup['human_subscription'], uid()):
        assert rpc('events.unsubscribe', subscription_id=sid) == dict(ended=False)

    def create(mode):
        receipt = rpc('session.create', operation_id=uid(), target=agent, mode=mode)
        assert receipt['result']['steps']['session']['status'] == 'succeeded', receipt
        target = dict(session_id=receipt['session_id'])
        info = rpc('session.get', target=target)
        assert info['origin'] == source and info['mode'] == mode and info['binding_revision'] == 0
        return target
    memory, saved = create('memory'), create('persistent')
    for patch in [dict(mode='steer'), dict(history_scope='full_raw_route'),
                  dict(binding=dict(mode='current'))]:
        params = dict(target=saved, binding=revision, message_id=uid(), mode='follow_up', text='x')
        forbidden('message.send', **dict(params, **patch))
    scope = dict(kind='agent', **agent)
    for category in ('output', 'interaction'):
        forbidden('events.subscribe', scope=scope, categories=[category])
    sub = rpc('events.subscribe', scope=scope, categories=['state','message','completion'])
    subscription = sub['subscription_id']
    assert {s['session_id'] for s in sub['initial_states']} == {
        visible, memory['session_id'], saved['session_id']}

    mid = start(saved)
    accepted = event('message.accepted')
    assert accepted['message_id'] == mid and accepted['data']['source'] == source
    finish_model()
    turn = event('turn.finished')
    result = rpc('turn.result', target=saved, turn_id=turn['turn_id'])
    assert result['turn_id'] == turn['turn_id'] and result['info']['outcome'] == 'completed', result
    history = rpc('session.history.read', target=saved, request=dict(direction='forward', limit=10))
    item = history['data']['items'][0]
    assert item['kind'] == 'user' and item['message_id'] == mid and item['source'] == source, item
    assert rpc('session.get', target=saved).get('first_user_preview') is None

    start(saved)
    tid = rpc('session.state', target=saved)['data']['active_turn_id']
    cancel = dict(target=saved, binding=revision, turn_id=tid)
    forbidden('turn.cancel', operation_id=uid(), keep_inbox=False, **cancel)
    receipt = rpc('turn.cancel', operation_id=uid(), keep_inbox=True, **cancel)
    assert receipt['turn_id'] == tid and receipt['result']['cancel_claimed'], receipt
    ended = event('turn.finished')
    assert ended['turn_id'] == tid and ended['data']['outcome'] == 'cancelled', ended
    while model is not None:
        dispatch(read())
    barrier('observed', memory=memory['session_id'], persistent=saved['session_id'])
    closed = rpc('session.close', target=memory, operation_id=uid(), binding=revision)
    assert closed['result']['lifecycle'] == 'closed', closed
    assert event('session.closed')['session_id'] == memory['session_id']
    assert subscription is not None
    barrier('rebind')
    while subscription is not None:
        dispatch(read())
    forbidden('session.get', target=dict(session_id=visible))
    barrier('resynced')
    forbidden('agent.get', target=dict(agent, agent_id=b))
    return saved

def run():
    global agent
    frame = read()
    if frame['method'] == 'ext.host_ready':
        assert 'id' not in frame
        ready = frame['params']
        agent = dict(host_id=ready['host_id'], agent_id=ready['automation']['agents'][0])
        setup = barrier('ready', params=ready)
        saved = exercise(setup) if 'visible' in setup else setup
        details = rpc('agent.get', target=agent)
        assert details['id'] == agent['agent_id']
        # Both generations must see the same durable set: a rejected create
        # from the old connection must not leave a new Session behind.
        durable = [s['id'] for s in details['sessions'] if s['mode'] == 'persistent']
        assert durable == [saved['session_id']], details
        assert rpc('session.get', target=saved)['origin'] == source
        start(saved)
        barrier('leased')
        # Publication / graceful shutdown closed the gate before this new write.
        rpc('session.create', (1301, 'HOST_LIFECYCLE_UNAVAILABLE'),
            operation_id=uid(), target=agent, mode='persistent')
        finish_model()
        frame = read()
    assert frame['method'] == 'ext.shutdown' and 'id' not in frame, frame
    assert sys.stdin.read() == ''
    report(phase='stopped')
try:
    run()
except Exception:
    report(error=traceback.format_exc())
    raise
"#;

struct Child(BufReader<TcpStream>);

impl Child {
    async fn initialized(listener: &TcpListener) -> Self {
        let mut child = Self(BufReader::new(listener.accept().await.unwrap().0));
        child.expect("initialized").await;
        child
    }

    async fn expect(&mut self, phase: &str) -> Value {
        let mut line = String::new();
        assert_ne!(
            self.0.read_line(&mut line).await.unwrap(),
            0,
            "EOF before {phase}"
        );
        let msg: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(msg["phase"], phase, "{line}");
        msg
    }

    async fn proceed(&mut self, data: Value) {
        let line = format!("{data}\n");
        self.0.get_mut().write_all(line.as_bytes()).await.unwrap();
    }

    async fn ready(&mut self, client: &HostClient, a: &AgentRef) {
        let ready = self.expect("ready").await;
        assert_eq!(
            ready["params"],
            json!({
                "host_id": a.host_id, "host_incarnation": client.initial_info().host_incarnation,
                "automation": {"id":"fixture", "agents":[a.agent_id], "permissions": permissions()}
            })
        );
    }

    async fn stopped(mut self) {
        self.expect("stopped").await;
        assert_eq!(self.0.read_line(&mut String::new()).await.unwrap(), 0);
    }
}

fn permissions() -> Value {
    json!({"allow_steer":false,"allow_message_events":true,"allow_output_events":false})
}

fn write(path: impl AsRef<Path>, value: &Value) {
    fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}

async fn open(root: &Path) -> Arc<Host> {
    let builder = default_host_builder().unwrap();
    Host::open_directory_configured(root.join("data"), root.join("config"), |config| {
        builder.prepare(config)
    })
    .await
    .unwrap()
}

async fn rebind(session: &SessionClient, to: &AgentRef) {
    let preview = session
        .rebind_preview(to.agent_id.clone(), Default::default(), options())
        .await
        .unwrap();
    let receipt = session.rebind(op_id(), preview, options()).await.unwrap();
    assert_eq!(receipt.result.agent_id, to.agent_id);
}

#[tokio::test]
async fn process_automation_obeys_session_visibility_and_generation_lifetimes() {
    timeout(Duration::from_secs(45), scenario())
        .await
        .expect("automation fixture stalled");
}

async fn scenario() {
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("config");
    fs::create_dir_all(config.join("agents")).unwrap();
    fs::create_dir_all(config.join("roles")).unwrap();
    write(
        config.join("roles/test.json"),
        &json!({"name":"Test","description":"fixture"}),
    );
    let agent_file = |key: &str, name: &str| {
        write(
            config.join(format!("agents/{key}.json")),
            &json!({
                "key":key,"name":name,"role":"test","session_defaults":{"model":"fixture/model"}
            }),
        );
    };
    agent_file("a", "A");
    agent_file("b", "B");
    let mut file = config_file::declaration(&HostConfig::default());
    file["providers"] = json!({"fixture":{"api":{"kind":"extension","extension_id":"fixture"}}});
    file["models"] = json!([{"name":"fixture/model","provider":"fixture","model":"test",
        "reasoning":["auto"],"context_window":128000,"supports_tools":true}]);
    file["model_retries"] = json!(0);
    write(config.join("host.json"), &file);
    let python = ["python3", "python"]
        .into_iter()
        .find(|bin| {
            Command::new(bin)
                .args(["-c", "import sys; sys.exit(sys.version_info < (3,7))"])
                .output()
                .is_ok_and(|o| o.status.success())
        })
        .expect("Python 3 required for process extensions");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port().to_string();
    let extensions = |agents: &[&AgentId]| {
        let mut grants = json!({"model_provider":true});
        if !agents.is_empty() {
            grants["automation"] = permissions();
            grants["automation"]["agents"] = json!(agents);
        }
        write(
            config.join("extensions.json"),
            &json!({"extensions":{"fixture":{"backend":{
                "kind":"process", "grants":grants,
                "process":{"command":python,"args":["-I","-u","-c",EXTENSION,port]}
            }}}}),
        );
    };
    extensions(&[]);
    let ((a, visible), (b, incoming)) = {
        let boot = open(root.path()).await;
        let client = HostClient::in_process(boot.clone()).unwrap();
        let agents = client
            .list_agents(Default::default(), options())
            .await
            .unwrap()
            .items;
        let find = |name: &str| {
            let entry = agents.iter().find(|s| s.name == name).unwrap();
            assert_eq!(entry.mode, StorageMode::Persistent);
            (
                AgentRef {
                    host_id: entry.host_id.clone(),
                    agent_id: entry.id.clone(),
                },
                entry.sessions[0].id.clone(),
            )
        };
        stop(&boot).await;
        (find("A"), find("B"))
    };
    // Reopen a valid durable record at the boundary between Agent creation
    // and attaching its delegation. No public client can forge this origin.
    let orphan = SessionId::new().unwrap();
    {
        let store = DataRoot::acquire(root.path().join("data"))
            .unwrap()
            .host(a.host_id.clone());
        let mut record = store
            .session(visible.clone(), StorageMode::Persistent)
            .load()
            .unwrap();
        record.id = orphan.clone();
        record.data.origin = SessionOrigin::Agent {};
        store
            .session(orphan.clone(), StorageMode::Persistent)
            .create(&record)
            .unwrap();
    }
    extensions(&[&a.agent_id]);
    let host = open(root.path()).await;
    let human = HostClient::in_process(host.clone()).unwrap();
    assert!(human.initial_info().can_operate);
    let mut old = Child::initialized(&listener).await;
    old.ready(&human, &a).await;
    let info = human.session(&orphan).info(options()).await.unwrap();
    assert!(info.origin.is_agent() && info.delegated_by.is_none());
    rebind(&human.session(&incoming), &a).await;
    let ordinary = human.session(&visible);
    let fork = ordinary
        .fork_session(
            SessionForkRequest {
                binding: BindingExpectation::Current {},
                operation_id: op_id(),
                anchor: None,
                placement: SessionForkPlacement::Child,
            },
            options(),
        )
        .await
        .unwrap();
    let sub = human
        .subscribe(
            SubscribeRequest {
                scope: SubscriptionScope::Agent {
                    host_id: a.host_id.clone(),
                    agent_id: a.agent_id.clone(),
                },
                categories: [EventCategory::State].into(),
            },
            options(),
        )
        .await
        .unwrap();
    old.proceed(json!({
        "visible":visible,"b":b.agent_id,"unknown_agent":AgentId::new().unwrap(),
        "hidden":[incoming, fork.data.session.session_id, orphan, SessionId::new().unwrap()],
        "human_subscription":sub.result().subscription_id
    }))
    .await;
    let sessions = old.expect("observed").await;
    let list = human
        .list_sessions(a.clone(), Default::default(), options())
        .await
        .unwrap();
    let origin = SessionOrigin::Automation {
        automation_id: "fixture".parse().unwrap(),
    };
    for (key, mode) in [
        ("memory", StorageMode::Memory),
        ("persistent", StorageMode::Persistent),
    ] {
        let id: SessionId = serde_json::from_value(sessions[key].clone()).unwrap();
        let info = human.session(&id).info(options()).await.unwrap();
        assert_eq!(info.origin, origin);
        assert_eq!(info.mode, mode);
        assert!(info.first_user_preview.is_none());
        assert!(
            list.items
                .iter()
                .any(|s| s.id == id && s.origin == origin && s.first_user_preview.is_none())
        );
    }
    assert!(
        human
            .unsubscribe(
                UnsubscribeRequest {
                    subscription_id: sub.result().subscription_id.clone()
                },
                options()
            )
            .await
            .unwrap()
            .ended
    );
    old.proceed(json!({})).await;
    old.expect("rebind").await;
    rebind(&ordinary, &b).await;
    old.proceed(json!({})).await;
    old.expect("resynced").await;

    let revision = human.config(options()).await.unwrap().config_revision;
    agent_file("b", "changed B");
    extensions(&[&a.agent_id, &b.agent_id]);
    let failed = human.reload(request(revision), options()).await.unwrap();
    assert!(
        matches!(failed, HostReloadResult::Failed {config_revision, ref error}
        if config_revision == revision && error.kind() == Some(FaultKind::HostConfigConflict)),
        "{failed:?}"
    );
    // The rejected child must go directly from initialize to shutdown.
    Child::initialized(&listener).await.stopped().await;
    assert_eq!(
        human.agent(b.clone(), options()).await.unwrap().info.name,
        "B"
    );
    old.proceed(json!({})).await;
    old.expect("leased").await;

    agent_file("b", "B");
    extensions(&[&a.agent_id]);
    file["model_retries"] = json!(1);
    write(config.join("host.json"), &file);
    let applied = human.reload(request(revision), options()).await.unwrap();
    assert!(
        matches!(applied, HostReloadResult::Applied {config_revision, ..} if config_revision == revision+1),
        "{applied:?}"
    );
    old.proceed(json!({})).await;
    old.stopped().await;
    let mut new = Child::initialized(&listener).await;
    new.ready(&human, &a).await;
    new.proceed(json!({"session_id":sessions["persistent"]}))
        .await;
    new.expect("leased").await;
    let receipt = human
        .shutdown(
            HostShutdownRequest {
                operation_id: op_id(),
                strategy: HostShutdownStrategy::Graceful,
            },
            options(),
        )
        .await
        .unwrap();
    assert_eq!(receipt.result.lifecycle, HostLifecycle::Draining);
    new.proceed(json!({})).await;
    new.stopped().await;
    let control = host.process_control();
    let mut state = control.snapshot().unwrap();
    while state.lifecycle != HostLifecycle::Stopped {
        assert!(state.shutdown_fault.is_none(), "{state:?}");
        state = control.changed(&state).await.unwrap();
    }
    assert!(state.shutdown_fault.is_none());
}
