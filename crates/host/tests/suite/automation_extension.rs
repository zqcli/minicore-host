//! The child speaks the real process protocol on stdio. A separate loopback
//! socket carries only test barriers, observed identities and assertion failures.
use crate::{
    app_support::{self, config_file},
    app_tool_support::{Provider, answer, bindings, tool},
    common::{input, op_id},
    diagnostic_support::stop,
    observation_common::{next, request as observe, scope},
    reload_common::{options, request},
};
use minicore_host::{Host, HostClient, SessionClient, default_host_builder};
use minicore_host_core::{
    HostConfig, ObservationEvent, StateEvent, runtime_resources::HostCredentials, storage::DataRoot,
};
use minicore_host_protocol::*;
use minicore_host_provider::SecretApiKey;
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
caps = dict(ext_protocol_version=4)
if 'model.provider' in init['params']['grants']:
    caps['model_provider'] = {}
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
projection_subs = set()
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
        if projection_subs:
            assert p['subscription_id'] in projection_subs and method == 'events.push', frame
            check_state(p['event'])
            if (p['subscription_id'] == subscription and
                p['event'].get('session_id', visible) == visible):
                events.append(p['event'])
            return
        assert subscription is not None and p['subscription_id'] == subscription, frame
        if method == 'events.resync_required':
            assert p['fault']['type'] == 'HOST_OBSERVATION_RESYNC_REQUIRED', p
            subscription = None
        else:
            assert method == 'events.push' and 'id' not in frame, frame
            event = p['event']
            assert event['kind'] not in ('session.membership_changed', 'host.state') and b not in json.dumps(event), event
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
    expected = {visible, setup['orphan']}
    assert {s['id'] for s in details['sessions']} == expected, details
    listed = rpc('session.list', target=agent)
    assert {s['id'] for s in listed['items']} == expected, listed
    for row in [*details['sessions'], *listed['items'], rpc('session.get', target=dict(session_id=setup['orphan']))]:
        assert 'created_by_session_id' not in row, row
        if row['id'] == setup['orphan']:
            assert row['origin'] == dict(kind='agent'), row
    for method in ('host.info','agent.list','session.update','session.fork',
                   'session.rebind','interaction.answer'):
        forbidden(method)
    for other in (b, setup['unknown_agent']):
        forbidden('agent.get', target=dict(agent, agent_id=other))
    for sid in setup['hidden']:
        forbidden('session.get', target=dict(session_id=sid))
        forbidden('session.delegations', target=dict(session_id=sid))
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
    forbidden('session.delegate', target=saved, binding=revision, operation_id=uid(), text='task')
    root = setup.get('root_delegate', False)
    params = dict(target=saved, binding=revision, operation_id=uid(), message_id=uid(), text='task')
    if not root:
        forbidden('session.delegate', **params)
    rejected = rpc('turn.delegate', invocation_id=12345, action='delegate', target=saved, binding=revision, text='task')
    assert rejected['status'] == 'rejected' and rejected['fault']['code'] == 1004, rejected
    empty = rpc('session.delegations', target=saved)
    assert not empty.get('incoming') and not empty.get('outgoing'), empty
    for patch in [dict(mode='steer'), dict(history_scope='full_raw_route'),
                  dict(binding=dict(mode='current'))]:
        params = dict(target=saved, binding=revision, message_id=uid(), mode='follow_up', text='x')
        forbidden('message.send', **dict(params, **patch))
    scope = dict(kind='host', host_id=agent['host_id'])
    for category in ('output', 'interaction'):
        forbidden('events.subscribe', scope=scope, categories=[category])
    sub = rpc('events.subscribe', scope=scope, categories=['state','message','completion'])
    subscription = sub['subscription_id']
    # Idle Sessions remain discoverable by explicit reads (checked above and
    # below), not in a broad current-work baseline.
    assert sub['initial_states'] == [], sub
    for sid in (visible, setup['orphan'], memory['session_id'], saved['session_id']):
        assert rpc('session.state', target=dict(session_id=sid))['data']['status'] == 'idle'

    if root:
        root_target = create('memory')
        root_params = dict(target=root_target, binding=revision, operation_id=uid(), message_id=uid(), text='native root')
        grant = rpc('session.delegate', **dict(root_params, allow_delegation=True, model='fixture/root', reasoning='high'))
        snap = grant['result']['snapshot']
        assert grant['operation_id'] == root_params['operation_id']
        assert grant['result']['accepted']['delivery'] == 'accepted'
        assert snap['task_message_id'] == root_params['message_id'] and snap['automation_id'] == 'fixture'
        assert 'caller' not in snap and 'origin' not in snap and snap['delivery']['status'] == 'not_applicable'
        rpc('session.delegate', (3204, 'SESSION_INPUT_INVALID'), **root_params)
        # Different message ID with the same authorized operation must not enqueue a second root.
        rpc('session.delegate', (3204, 'SESSION_INPUT_INVALID'), **dict(root_params, message_id=uid()))
        while model is None:
            dispatch(read())
        assert model['params']['model'] == 'root' and model['params']['request']['reasoning'] == 'high', model
        bound = event('message.bound')
        assert bound['message_id'] == root_params['message_id'] and bound['data']['source'] == source
        actual = rpc('session.delegations', task_message_id=root_params['message_id'])['lookup']['delegation']
        assert actual['execution']['status'] == 'running' and actual['execution']['turn_id'] == bound['turn_id']
        finish_model()
        completed = event('turn.finished')
        final = event('delegation.state')
        while final['task_message_id'] != root_params['message_id'] or final['execution']['status'] != 'completed':
            final = event('delegation.state')
        exact = rpc('session.delegations', operation_id=root_params['operation_id'])['lookup']['delegation']
        assert exact['task_message_id'] == root_params['message_id'] and exact['execution']['status'] == 'completed'
        assert exact['automation_id'] == 'fixture' and exact['delivery']['status'] == 'not_applicable'
        # Consume previous acceptance, leaving only the next normal input for the baseline.
        assert event('message.accepted')['message_id'] == root_params['message_id']
        history = rpc('turn.result', target=root_target, turn_id=completed['turn_id'])
        inputs = [row for row in history['records'] if row['kind'] == 'user']
        assert inputs[0]['message_id'] == root_params['message_id'] and inputs[0]['source'] == source
        assert rpc('session.get', target=root_target)['config']['model'] == 'fixture/model'
        assert rpc('session.get', target=root_target)['config']['reasoning'] == 'auto'
        rpc('session.close', target=root_target, operation_id=uid(), binding=revision)
        assert event('session.closed')['session_id'] == root_target['session_id']
        # Drain this independent root's delegation events before existing Operator checks.
        events[:] = [e for e in events if e.get('task_message_id') != root_params['message_id']]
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
    task = barrier('observed', memory=memory['session_id'], persistent=saved['session_id'])
    queued = event('delegation.state')
    while queued['task_message_id'] != task['task_message_id']:
        queued = event('delegation.state')
    assert queued['task_message_id'] == task['task_message_id'] and 'caller' not in queued, queued
    ordinary = dict(session_id=visible)
    listed = rpc('session.delegations', target=ordinary)
    assert len(listed['incoming']) == 1 and not listed.get('outgoing'), listed
    for key in ('task_message_id', 'operation_id'):
        for extra in ({}, dict(target=ordinary)):
            lookup = rpc('session.delegations', **{key:task[key]}, **extra)['lookup']
            assert lookup == dict(status='found', delegation=listed['incoming'][0]), lookup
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

def no_associations(row):
    assert row.get('delegation') is None and row.get('delegations', []) == [], row

def check_state(state):
    if both and state['kind'] == 'delegation.state':
        assert {state['caller']['session_id'], state['target']['session_id']} == {visible, hidden[1]}, state
        return
    assert state['kind'] in ('session.state', 'turn.state', 'toolcall.state'), state
    if both:
        assert state['session_id'] in (visible, hidden[1]), state
        return
    assert state['session_id'] == visible, state
    assert all(identifier not in json.dumps(state) for identifier in hidden), state
    no_associations(state['data'])

def projection(setup):
    global subscription, visible, hidden, both
    visible, hidden = setup['visible'], setup['hidden']
    both = setup['both']
    target = dict(session_id=visible)
    if not both:
        forbidden('session.state', target=dict(session_id=hidden[1]))
    def subscribe(push_kinds=None):
        scope = dict(kind='host', host_id=agent['host_id']) if both else dict(kind='agent', **agent)
        selectors = dict(push_kinds=push_kinds) if push_kinds is not None else {}
        sub = rpc('events.subscribe', scope=scope, categories=['state'], **selectors)
        projection_subs.add(sub['subscription_id'])
        for state in sub['initial_states']:
            check_state(state)
        return sub
    def baseline():
        # Only the original subscription needs to span both delegations. Stop
        # duplicate fan-out before releasing the next model gate. Any pushes
        # already in transit still go through check_state in dispatch().
        sub = subscribe(['session.state'])
        ended = rpc('events.unsubscribe', subscription_id=sub['subscription_id'])
        assert ended == dict(ended=True), ended
        return sub['initial_states']
    def advance(phase, kind, ready):
        # Drain the bounded stdio event queue while the operator drives the
        # models. Only block on the control socket once the live milestone arrives.
        report(phase=phase)
        while True:
            update = event(kind)
            if ready(update):
                return update, json.loads(commands.readline())
    def state():
        snapshot = rpc('session.state', target=target)
        check_state(dict(snapshot, kind='session.state'))
        return snapshot['data']
    def check_task(mid, direction, initial):
        listed = rpc('session.delegations', target=target)
        assert [d['task_message_id'] for d in listed.get(direction, [])] == ([mid] if both else []), listed
        for extra in ({}, dict(target=target)):
            lookup = rpc('session.delegations', task_message_id=mid, **extra)['lookup']
            if both:
                assert lookup == dict(status='found', delegation=listed[direction][0]), lookup
            else:
                assert lookup == dict(status='not_retained'), lookup
        if both:
            assert any(s['kind'] == 'delegation.state' and s['task_message_id'] == mid for s in initial), initial
            while event('delegation.state')['task_message_id'] != mid:
                pass
    sub = subscribe()
    subscription = sub['subscription_id']
    assert sub['initial_states'] == [], sub
    assert state()['status'] == 'idle'
    active, task = advance('listening', 'session.state', lambda s: s['data']['active_turn_id'] is not None)
    incoming = task['turn_id']
    assert active['data']['active_turn_id'] == incoming, active
    current = state()
    assert current['active_turn_id'] == incoming
    initial = baseline()
    check_task(task['task_message_id'], 'incoming', initial)
    assert any(s['kind'] == 'session.state' and s['data']['active_turn_id'] == incoming for s in initial)
    if both:
        assert current['delegation']['task_message_id'] == task['task_message_id']
        assert active['data']['delegation'] == current['delegation']
        assert any(s['kind'] == 'session.state' and s['data'].get('delegation') == current['delegation'] for s in initial)

    live, origin = advance('incoming_checked', 'toolcall.state', lambda s: s['data']['state'] == 'finished')
    outgoing = origin.pop('task_message_id')
    def finished(s):
        return (s['kind'] == 'toolcall.state' and s['turn_id'] == origin['turn_id'] and
                s['tool_call_id'] == origin['tool_call_id'] and s['data']['state'] == 'finished')
    assert finished(live), live
    assert state()['active_turn_id'] == origin['turn_id']
    initial = baseline()
    check_task(outgoing, 'outgoing', initial)
    # A is running while B has a real queued delegation. A broad
    # Automation observer must include both only when both Agents are granted.
    sessions = {row['session_id']: row['data'] for row in initial
                if row['kind'] == 'session.state'}
    assert set(sessions) == ({visible, hidden[1]} if both else {visible}), sessions
    assert sessions[visible]['active_turn_id'] == origin['turn_id']
    if both:
        assert sessions[hidden[1]]['status'] == 'paused'
        assert sessions[hidden[1]]['agent_next_turn'] or sessions[hidden[1]]['next_turn']
    # A completed tool is not current work. Verify its authorized association
    # on the live event and later positioned history instead.
    assert not any(finished(s) for s in initial)
    if both:
        assert live['data']['delegations'][0]['task_message_id'] == outgoing, live
    forbidden('toolcall.get', target=target, tool=origin)

    _, expected = advance('outgoing_checked', 'session.state',
                          lambda s: s['data']['active_turn_id'] not in (None, incoming, origin['turn_id']))
    # Drain the original live stream through the final handoff before checking
    # history. Only Host-authored associations depend on both endpoints.
    while event('session.state')['data']['controller_revision'] < expected['revision']:
        pass
    page = rpc('session.history.read', target=target, request=dict(direction='forward', limit=100))
    rows = page['data']['items']
    assert {r['position'] for r in rows}.issuperset(expected['positions'])
    result = rpc('turn.result', target=target, turn_id=origin['turn_id'])
    assert any(r['position'] in expected['positions'] for r in result['records'])
    for records in (rows, result['records']):
        for row in records:
            if not both:
                no_associations(row)
            elif row['position'] in expected['positions']:
                assert any(d['task_message_id'] == outgoing for d in row['delegations']), row
    report(phase='projection_checked')
    while True:
        frame = read()
        if frame['method'] == 'ext.shutdown':
            assert 'id' not in frame and sys.stdin.read() == ''
            report(phase='stopped')
            return
        dispatch(frame)

def run():
    global agent
    frame = read()
    if frame['method'] == 'ext.host_ready':
        assert 'id' not in frame
        ready = frame['params']
        agent = dict(host_id=ready['host_id'], agent_id=ready['automation']['agents'][0])
        setup = barrier('ready', params=ready)
        if 'projection' in setup:
            return projection(setup)
        saved = exercise(setup) if 'visible' in setup else dict(session_id=setup['session_id'])
        details = rpc('agent.get', target=agent)
        assert details['id'] == agent['agent_id']
        # Both generations must see the same durable set: a rejected create
        # from the old connection must not leave a new Session behind.
        durable = [s['id'] for s in details['sessions'] if s['mode'] == 'persistent']
        assert set(durable) == {saved['session_id'], setup['orphan']}, details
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

    async fn ready(&mut self, client: &HostClient, a: &AgentRef, root_delegate: bool) {
        let ready = self.expect("ready").await;
        let mut expected = permissions();
        expected["allow_root_delegate"] = json!(root_delegate);
        assert_eq!(
            ready["params"],
            json!({
                "host_id": a.host_id, "host_incarnation": client.initial_info().host_incarnation,
                "automation": {"id":"fixture", "agents":[a.agent_id], "permissions": expected}
            })
        );
    }

    async fn stopped(mut self) {
        self.expect("stopped").await;
        assert_eq!(self.0.read_line(&mut String::new()).await.unwrap(), 0);
    }
}

fn permissions() -> Value {
    json!({"allow_steer":false,"allow_delegate":false,"allow_root_delegate":false,"allow_message_events":true,"allow_output_events":false})
}

fn write(path: impl AsRef<Path>, value: &Value) {
    fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}

fn python() -> &'static str {
    ["python3", "python"]
        .into_iter()
        .find(|bin| {
            Command::new(bin)
                .args(["-c", "import sys; sys.exit(sys.version_info < (3,7))"])
                .output()
                .is_ok_and(|o| o.status.success())
        })
        .expect("Python 3 required for process extensions")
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
    timeout(Duration::from_secs(45), scenario(false))
        .await
        .expect("automation fixture stalled");
}

#[tokio::test]
async fn granted_automation_uses_native_root_delegation_over_process_rpc() {
    timeout(Duration::from_secs(45), scenario(true))
        .await
        .expect("root delegation fixture stalled");
}

async fn scenario(root_delegate: bool) {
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
    file["models"] = json!([
        {"name":"fixture/model","provider":"fixture","model":"test",
         "reasoning":["auto"],"context_window":128000,"supports_tools":true},
        {"name":"fixture/root","provider":"fixture","model":"root",
         "reasoning":["high"],"context_window":128000,"supports_tools":true}
    ]);
    file["model_retries"] = json!(0);
    write(config.join("host.json"), &file);
    let python = python();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port().to_string();
    let extensions = |agents: &[&AgentId]| {
        let mut grants = json!({"model_provider":true});
        if !agents.is_empty() {
            grants["automation"] = permissions();
            grants["automation"]["allow_root_delegate"] = json!(root_delegate);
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
    // Reopen a Session created by an Agent without an initial task.
    // No public client can forge this origin.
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
        record.data.created_by_session_id = Some(incoming.clone());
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
    old.ready(&human, &a, root_delegate).await;
    let info = human.session(&orphan).info(options()).await.unwrap();
    assert!(info.origin.is_agent());
    assert_eq!(info.created_by_session_id.as_ref(), Some(&incoming));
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
                push_kinds: None,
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
        "visible":visible,"b":b.agent_id,"root_delegate":root_delegate,"unknown_agent":AgentId::new().unwrap(),
        "orphan":orphan,"hidden":[incoming, fork.data.session.session_id, SessionId::new().unwrap()],
        "human_subscription":sub.result().subscription_id
    }))
    .await;
    let sessions = old.expect("observed").await;
    // A human delegation on an otherwise visible Session produces actual state
    // events. The extension drains this stream through the subsequent close.
    ordinary
        .pause(BindingExpectation::Current {}, op_id(), options())
        .await
        .unwrap();
    let task = ordinary
        .delegate(
            BindingExpectation::Current {},
            op_id(),
            "operator task",
            None,
            None,
            options(),
        )
        .await
        .unwrap();
    assert_eq!(
        task.result.snapshot.execution,
        DelegationExecutionStatus::Queued {}
    );
    ordinary
        .remove_input(
            BindingExpectation::Current {},
            op_id(),
            task.result.task_message_id.clone(),
            None,
            options(),
        )
        .await
        .unwrap();
    let observed = human
        .wait_delegation(
            task.result.task_message_id.clone(),
            Some(ordinary.target()),
            options(),
        )
        .await
        .unwrap();
    assert!(
        matches!(observed, DelegationLookupStatus::Found { delegation } if delegation.execution == DelegationExecutionStatus::NotExecuted {})
    );
    ordinary
        .resume(BindingExpectation::Current {}, op_id(), options())
        .await
        .unwrap();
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
    old.proceed(json!({
        "task_message_id": task.result.task_message_id,
        "operation_id": task.operation_id,
    }))
    .await;
    old.expect("rebind").await;
    // Resume can still be loading cold history or checkpointing activity. Subscribe
    // before checking both owners' facts so the last completion cannot be missed.
    let preview = timeout(Duration::from_secs(10), async {
        let mut events = human
            .subscribe(
                observe(scope(&ordinary.target()), &[EventCategory::State]),
                options(),
            )
            .await
            .unwrap();
        loop {
            let state = ordinary.state(options()).await.unwrap();
            assert!(
                state.data.block_reason.is_none(),
                "{:?}",
                state.data.block_reason
            );
            if state.data.residency == Residency::Loaded {
                let preview = ordinary
                    .rebind_preview(b.agent_id.clone(), Default::default(), options())
                    .await
                    .unwrap();
                if preview.blocking_kinds.is_empty() {
                    assert!(preview.blocking_reasons.is_empty());
                    break preview;
                }
            }
            while !matches!(
                next(&mut events).await,
                ObservationEvent::State(StateEvent::Session { .. })
            ) {}
        }
    })
    .await
    .expect("ordinary Session did not finish loading and saving metadata");
    let receipt = ordinary.rebind(op_id(), preview, options()).await.unwrap();
    assert_eq!(receipt.result.agent_id, b.agent_id);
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
    new.ready(&human, &a, root_delegate).await;
    new.proceed(json!({"session_id":sessions["persistent"], "orphan":orphan}))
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

// Keep the HTTP provider separate from the unprivileged automation process. Only
// the operator controls the model gates; the child sees real reverse-RPC frames.
async fn open_projection_host(root: &Path) -> Arc<Host> {
    Host::open_directory_configured(
        root.join("data"),
        root.join("config"),
        |config| async move {
            default_host_builder()?
                .prepare_with_credentials(
                    config,
                    HostCredentials {
                        provider_keys: [(
                            "fixture".into(),
                            SecretApiKey::new(app_support::MODEL_KEY).unwrap(),
                        )]
                        .into(),
                        remote_access_key: None,
                    },
                )
                .await
        },
    )
    .await
    .unwrap()
}

async fn ordinary_session(operator: &HostClient, name: &str) -> SessionRef {
    let mut create: AgentCreate = serde_json::from_value(app_support::agent_request()).unwrap();
    create.name = name.into();
    create.config.session_defaults.tools = bindings(&["agent"]);
    create.config.session_defaults.execution.approval = ApprovalMode::Auto;
    let receipt = operator.create_agent(create, options()).await.unwrap();
    SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    }
}

async fn dispatch_to_paused_session(
    provider: &mut Provider,
    caller: &SessionClient,
    target: &SessionClient,
    call: &str,
) -> (DelegationSnapshot, crate::app_tool_support::ModelRequest) {
    let binding = BindingExpectation::Current {};
    target.pause(binding, op_id(), options()).await.unwrap();
    caller
        .send(binding, input("delegate one task"), options())
        .await
        .unwrap();
    provider.request().await.answer(tool(
        call,
        "agent",
        json!({
            "action":"delegate", "target":target.session_id(), "text":"held task"
        }),
    ));
    let follow_up = provider.request().await;
    let snapshot: DelegationSnapshot =
        serde_json::from_value(follow_up.tool_result(call)["snapshot"].clone()).unwrap();
    assert_eq!(snapshot.execution, DelegationExecutionStatus::Queued {});
    assert_eq!(&snapshot.target.session_id, target.session_id());
    assert_eq!(
        &snapshot.caller.as_ref().unwrap().session_id,
        caller.session_id()
    );
    (snapshot, follow_up)
}

#[tokio::test]
async fn automation_cannot_observe_cross_agent_delegation_associations() {
    timeout(Duration::from_secs(45), projection_scenario(false))
        .await
        .expect("automation projection fixture stalled");
}

#[tokio::test]
async fn automation_observes_delegations_when_both_agents_are_granted() {
    timeout(Duration::from_secs(45), projection_scenario(true))
        .await
        .expect("automation projection fixture stalled");
}

async fn projection_scenario(both: bool) {
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("config");
    let mut provider = Provider::start().await;
    let mut settings = app_support::config(Some(provider.endpoint.clone()), false);
    settings.tools = bindings(&["agent"]);
    config_file::write_host(&config, &settings);
    let (a, b) = {
        let boot = open_projection_host(root.path()).await;
        let operator = HostClient::in_process(boot.clone()).unwrap();
        let pair = (
            ordinary_session(&operator, "A").await,
            ordinary_session(&operator, "B").await,
        );
        stop(&boot).await;
        pair
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port().to_string();
    let mut grant = permissions();
    grant["agents"] = if both {
        json!([a.agent_id, b.agent_id])
    } else {
        json!([a.agent_id])
    };
    write(
        config.join("extensions.json"),
        &json!({"extensions":{"fixture":{"backend":{
            "kind":"process", "grants":{"automation":grant},
            "process":{"command":python(),"args":["-I","-u","-c",EXTENSION,port]}
        }}}}),
    );
    let host = open_projection_host(root.path()).await;
    let operator = HostClient::in_process(host.clone()).unwrap();
    let visible = operator.session(&a);
    let hidden = operator.session(&b);
    for session in [&visible, &hidden] {
        let info = session.info(options()).await.unwrap();
        assert!(info.origin.is_user() && info.created_by_session_id.is_none());
        assert_eq!(info.mode, StorageMode::Persistent);
    }
    let mut child = Child::initialized(&listener).await;
    let ready = child.expect("ready").await;
    assert_eq!(
        ready["params"],
        json!({
            "host_id":operator.initial_info().host_id,
            "host_incarnation":operator.initial_info().host_incarnation,
            "automation":{"id":"fixture", "agents":grant["agents"], "permissions":permissions()}
        })
    );
    child
        .proceed(
            json!({"projection":true,"both":both,"visible":a.session_id,"hidden":[b.agent_id,b.session_id]}),
        )
        .await;
    child.expect("listening").await;
    let binding = BindingExpectation::Current {};
    let states = || {
        operator.subscribe(
            observe(scope(&visible.target()), &[EventCategory::State]),
            options(),
        )
    };
    let mut live = states().await.unwrap();

    // B -> A: the operator sees the caller while A's model is held open.
    let (incoming, follow_up) =
        dispatch_to_paused_session(&mut provider, &hidden, &visible, "from-b").await;
    follow_up.answer(answer("started"));
    hidden.wait_idle(options()).await.unwrap();
    visible.resume(binding, op_id(), options()).await.unwrap();
    let active = provider.request().await;
    let state = visible.state(options()).await.unwrap().data;
    let association = state.delegation.unwrap();
    assert_eq!(association.parent, b);
    assert_eq!(association.child, a);
    assert_eq!(association.task_message_id, incoming.task_message_id);
    let has_incoming = |event: &StateEvent| matches!(event, StateEvent::Session {data, ..} if data.delegation.as_ref() == Some(&association));
    while !matches!(next(&mut live).await, ObservationEvent::State(ref event) if has_incoming(event))
    {
    }
    assert!(
        states()
            .await
            .unwrap()
            .result()
            .initial_states
            .iter()
            .any(has_incoming)
    );
    child
        .proceed(json!({
            "turn_id":state.active_turn_id.unwrap(),
            "task_message_id":incoming.task_message_id,
        }))
        .await;
    child.expect("incoming_checked").await;
    active.answer(answer("A finished"));
    provider.request().await.answer(answer("B received result"));
    hidden.wait_idle(options()).await.unwrap();
    visible.wait_idle(options()).await.unwrap();

    // A -> B: hold A at the next model step so the same completed ToolCall is
    // visible through operator lookup, live updates and a fresh State baseline.
    let (outgoing, follow_up) =
        dispatch_to_paused_session(&mut provider, &visible, &hidden, "from-a").await;
    let origin = outgoing.origin.unwrap();
    let tool = visible.toolcall(origin.clone(), options()).await.unwrap();
    let associations = &tool.data.state.delegations;
    assert_eq!(associations.len(), 1);
    assert_eq!(associations[0].parent, a);
    assert_eq!(associations[0].child, b);
    assert_eq!(associations[0].task_message_id, outgoing.task_message_id);
    let has_outgoing = |event: &StateEvent| {
        matches!(event, StateEvent::Toolcall {source, data}
        if source.tool_call_id == origin.tool_call_id && source.turn.turn_id == origin.turn_id
            && data.state == minicore_host_core::ToolCallState::Finished && &data.delegations == associations)
    };
    while !matches!(next(&mut live).await, ObservationEvent::State(ref event) if has_outgoing(event))
    {
    }
    assert!(
        states()
            .await
            .unwrap()
            .result()
            .initial_states
            .iter()
            .any(has_outgoing)
    );
    child
        .proceed(json!({
            "turn_id":origin.turn_id,
            "tool_call_id":origin.tool_call_id,
            "task_message_id":outgoing.task_message_id,
        }))
        .await;
    child.expect("outgoing_checked").await;
    follow_up.answer(answer("started"));
    visible.wait_idle(options()).await.unwrap();
    hidden.resume(binding, op_id(), options()).await.unwrap();
    provider.request().await.answer(answer("B finished"));
    provider.request().await.answer(answer("A received result"));
    let idle = visible.wait_idle(options()).await.unwrap();
    let page = visible
        .history(
            HistoryReadRequest {
                anchor_turn_id: None,
                cursor: None,
                limit: 100,
                direction: HistoryDirection::Forward,
            },
            options(),
        )
        .await
        .unwrap();
    let positions: Vec<_> = page
        .data
        .items
        .iter()
        .filter(|row| {
            row.delegations.iter().any(|d| {
                d.task_message_id == outgoing.task_message_id && d.child == b && d.parent == a
            })
        })
        .map(|row| row.position)
        .collect();
    assert!(
        positions.len() >= 2,
        "tool result and handoff must both retain the association"
    );
    let turn = visible
        .turn_result(origin.turn_id, options())
        .await
        .unwrap();
    assert!(turn.history().iter().any(|row| {
        row.delegations
            .iter()
            .any(|d| d.task_message_id == outgoing.task_message_id && d.child == b)
    }));
    child
        .proceed(json!({"positions":positions, "revision":idle.data.controller_revision}))
        .await;
    child.expect("projection_checked").await;
    stop(&host).await;
    child.stopped().await;
}
