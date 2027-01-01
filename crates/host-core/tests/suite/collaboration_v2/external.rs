//! V4 process boundary: the same remote Session alternates operator and delegated Turns.
use super::*;
use crate::support::resources::{config, request, selection, send, settled};
use minicore_host_core::runtime_resources::HostResourceBuilder;
use serde_json::Value;

const DRIVER: &str = r#"
import json, sys

def write(**frame):
    print(json.dumps(dict(jsonrpc='2.0', **frame)), flush=True)

def call(method, **fields):
    write(id=method, method=method, params=dict(callback_token=p['callback_token'], **fields))
    reply=json.loads(sys.stdin.readline())
    assert reply['id']==method and 'result' in reply, reply
    return reply['result']

for line in sys.stdin:
    frame=json.loads(line)
    method=frame['method']
    if method=='ext.shutdown': break
    if method=='driver.session.close': continue
    p=frame['params']
    if method=='ext.initialize':
        assert p['ext_protocol_version']==4
        result=dict(ext_protocol_version=4,driver=dict(resume_capability='durable',strict_recovery=True,resume_domain='fixture',system_prompt_append=True))
    elif method=='driver.config.inspect':
        if p['mode']=='validate':
            result=dict(normalized_config=p.get('external_agent'))
        else:
            assert p['mode']=='runtime'
            result=dict(recovery_scope='fixture')
    else:
        assert method=='driver.turn.start', method
        sid=p['session_id']
        remote='remote-'+sid
        assert p['expected_recovery_scope']=='fixture'
        if p['resume_remote_session_id'] is None:
            call('turn.remote_creation',action='begin')
            call('turn.remote_creation',action='bind',remote_session_id=remote)
        else:
            assert p['resume_remote_session_id']==remote
        call('turn.dispatched')
        text=p['input_messages'][0]['content']
        if text.startswith('dispatch '):
            _,target,label=text.split()
            result=call('turn.execute_host_tool',name='agent',arguments=dict(action='delegate',target=target,text=label))
            assert result['outcome']=='success', result
            assert result['team_snapshot'].startswith('<delegations>\n') and target in result['team_snapshot']
        with open(sys.argv[1],'a') as out:
            print(json.dumps(dict(sid=sid,text=text,prefix=p['system_prompt_append'],resume=p.get('resume_remote_session_id'))),file=out)
        call('turn.delta',channel='text',delta='completed')
        call('turn.wave_finish',usage=dict(output_tokens=3))
        assert call('turn.try_complete')['completed']
        result=dict(delivery='delivered',continuity_confirmed=True,remote_session_id=remote)
    write(id=frame['id'],result=result)
"#;

#[tokio::test]
async fn external_four_turns_keep_live_sender_and_do_not_pin_any_parent() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("turns.jsonl");
    let mut cfg = config("");
    let driver: ExternalAgentId = "fixture".parse().unwrap();
    let provider = cfg.providers.get_mut("fixture").unwrap();
    provider.api = ProviderApi::External(driver.clone());
    provider.api_key_env.clear();
    cfg.tools = selection(&["agent"]);
    cfg.extensions = serde_json::from_value(json!({"fixture":{"backend":{
        "kind":"process", "grants":{"driver":true}, "required":{"driver":true},
        "process":{"command":"python3","args":["-u","-c",DRIVER,log]}
    }}}))
    .unwrap();
    let builder = HostResourceBuilder::builtins().unwrap();
    let host = Host::memory_configured(builder.prepare(cfg).await.unwrap()).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let make = || {
        let mut req = request(selection(&["agent"]), None);
        req.config.source = AgentSource::External(driver.clone());
        host.create_agent_async(&caller, req)
    };
    let session = |r: AgentCreateReceipt| SessionRef {
        agent_id: r.agent_id.unwrap(),
        session_id: r.session_id.unwrap(),
    };
    let a = session(make().await.unwrap());
    let b = session(make().await.unwrap());
    let c = session(make().await.unwrap());
    for (model, reasoning) in [
        (Some("fixture/new".parse().unwrap()), None),
        (None, Some(ReasoningPreference::High)),
    ] {
        let req = SessionDelegateRequest {
            model,
            reasoning,
            allow_delegation: None,
            ..operator_request(&b)
        };
        assert_eq!(
            host.session_delegate(&caller, req).unwrap_err().kind(),
            Some(FaultKind::SessionConfigInvalid)
        );
    }
    send(&host, &caller, &b, "human one");
    settled(&host, &caller, &b, 1).await;
    for (idx, (parent, label)) in [(&a, "from-A"), (&c, "from-C")].into_iter().enumerate() {
        // Holding the target until the caller finishes keeps the process callback
        // and the following independent dispatch strictly ordered.
        host.session_pause(&caller, control(&b)).unwrap();
        send(
            &host,
            &caller,
            parent,
            &format!("dispatch {} {label}", b.session_id),
        );
        assert_eq!(
            settled(&host, &caller, parent, 1).await[0].outcome,
            Some(TurnOutcome::Completed)
        );
        host.session_resume(&caller, control(&b)).unwrap();
        settled(&host, &caller, &b, idx + 2).await;
        settled(&host, &caller, parent, 2).await;
    }
    send(&host, &caller, &b, "human two");
    let turns = settled(&host, &caller, &b, 4).await;
    assert!(
        turns
            .iter()
            .all(|turn| turn.outcome == Some(TurnOutcome::Completed))
    );
    let rows = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str::<Value>(s).unwrap())
        .filter(|row| row["sid"] == b.session_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["text"], "human one");
    assert_eq!(rows[3]["text"], "human two");
    assert!(rows[0]["resume"].is_null());
    for row in &rows[1..] {
        assert_eq!(row["prefix"], rows[0]["prefix"]);
        assert_eq!(row["resume"], format!("remote-{}", b.session_id));
    }
    assert!(
        !rows[0]["prefix"]
            .as_str()
            .unwrap()
            .contains("\"delegation\"")
    );
    for (row, parent, label) in [(&rows[1], &a, "from-A"), (&rows[2], &c, "from-C")] {
        let (context, body) = input_context::decode(row["text"].as_str().unwrap());
        assert_eq!(body, label);
        assert_eq!(context.sender.as_ref(), Some(parent));
        assert_eq!(context.delegation.unwrap().depth, 1);
        assert!(
            matches!(context.source, MessageSource::Agent {source, message_kind:Some(AgentMessageKind::Task), relation:Some(AgentMessageRelation::Parent),..} if &source == parent)
        );
    }
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: operation(),
            strategy: HostShutdownStrategy::Graceful,
        },
    )
    .unwrap();
    let process = host.process_control();
    timeout(LIMIT, async {
        let mut snapshot = process.snapshot().unwrap();
        while snapshot.lifecycle != HostLifecycle::Stopped {
            snapshot = process.changed(&snapshot).await.unwrap();
        }
        assert!(snapshot.shutdown_fault.is_none());
    })
    .await
    .unwrap();
}
