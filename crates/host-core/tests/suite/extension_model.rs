use super::*;
use minicore_host_runtime::{
    error::DiagnosticSummary,
    model::{
        Model, ModelCallContext, ModelError, ModelErrorKind, ModelEvent, ModelFinishReason,
        ModelMessage, ModelRequest, ModelStartFuture, ModelStream, Usage,
    },
};

struct Factory(Arc<AtomicUsize>);
struct Scripted(ModelDescriptor, Arc<AtomicUsize>);

impl ModelProvider for Factory {
    fn extension_id(&self) -> &str {
        "fixture"
    }
    fn bind(
        &self,
        provider_model: &str,
        descriptor: ModelDescriptor,
        source: ModelUsageSource,
    ) -> Result<Arc<dyn Model>, Fault> {
        assert_eq!(provider_model, "provider-A");
        assert_eq!(source.provider, "fixture");
        Ok(Arc::new(Scripted(descriptor, self.0.clone())))
    }
}

impl Model for Scripted {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.0
    }
    fn start<'a>(&'a self, request: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        let attempt = self.1.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let mut events = vec![];
            let mut reason = ModelFinishReason::Stop;
            match attempt {
                0 => {
                    return Err(ModelError::not_started(
                        ModelErrorKind::RateLimited,
                        None,
                        DiagnosticSummary::static_text("try again", true),
                    ));
                }
                1 => {
                    assert_eq!(request.tools()[0].name().as_str(), NAME);
                    let id = minicore_host_runtime::ToolCallId::new("echo").unwrap();
                    events.push(ModelEvent::ToolCallStart {
                        tool_call_id: id.clone(),
                        tool_name: NAME.parse().unwrap(),
                    });
                    events.push(ModelEvent::tool_call_arguments_delta(id.clone(), "{}"));
                    events.push(ModelEvent::ToolCallEnd { tool_call_id: id });
                    reason = ModelFinishReason::ToolCalls;
                }
                2 | 3 => {
                    assert!(
                        request
                            .messages()
                            .iter()
                            .any(|m| matches!(m, ModelMessage::Tool { .. }))
                    );
                    events.push(ModelEvent::text_delta("recorded answer ".repeat(150)));
                }
                4 => {
                    assert!(request.tools().is_empty());
                    events.push(ModelEvent::text_delta("Concise summary."));
                }
                _ => panic!("unexpected request"),
            }
            events.push(ModelEvent::Usage {
                usage: Usage::new(7, 3, 0),
            });
            events.push(ModelEvent::Finish { reason });
            Ok(Box::pin(futures_util::stream::iter(events.into_iter().map(Ok))) as ModelStream)
        })
    }
}

fn settings() -> HostConfig {
    let mut cfg = config("");
    let provider = cfg.providers.get_mut("fixture").unwrap();
    provider.api = ProviderApi::Extension("fixture".parse().unwrap());
    provider.api_key_env.clear();
    cfg.model_retries = 2;
    cfg.tools = selection(&[NAME]);
    cfg.models[0].context_window = 4096;
    cfg
}

#[tokio::test]
async fn builtin_model_requires_grant_and_runs_native_retry_tool_loop_and_compaction() {
    let calls = Arc::new(AtomicUsize::default());
    let factory = Arc::new(Factory(calls.clone()));
    let echo = Echo::new("fixture", NAME, ToolcallGateDecision::Allow);
    let builder = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(package("fixture", |r| {
            r.register_tool_provider(echo.clone())?;
            r.register_model_provider(factory.clone())
        }))
        .unwrap();
    let mut cfg = settings();
    assert!(builder.prepare(cfg.clone()).await.is_err());
    cfg.extensions = serde_json::from_value(json!({"fixture":{"backend":{}}})).unwrap();
    assert!(builder.prepare(cfg.clone()).await.is_err());
    cfg.extensions = serde_json::from_value(
        json!({"fixture":{"backend":{"grants":{"tools":true,"model_provider":true}}}}),
    )
    .unwrap();
    let host = Host::memory_configured(builder.prepare(cfg).await.unwrap()).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let package = host.extensions(&caller).unwrap().packages.remove(0);
    assert!(package.model_provider && package.external_agent.is_none());
    let mut agent = request(selection(&[NAME]), None);
    agent.config.session_defaults.execution.compaction = CompactionSettings {
        enabled: false,
        trigger_percent: 50,
        target_percent: 20,
    };
    let created = host.create_agent_async(&caller, agent).await.unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    for n in 1..=2 {
        send(&host, &caller, &target, &"recorded task ".repeat(100));
        let turns = settled(&host, &caller, &target, n).await;
        assert!(
            turns
                .iter()
                .all(|t| t.outcome == Some(TurnOutcome::Completed)),
            "{turns:?}"
        );
    }
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    host.session_compact(
        &caller,
        CompactRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    let mut states = host
        .session_states(&caller, &SessionTarget::from(&target))
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(work) = host
                .session_context(&caller, &SessionTarget::from(&target))
                .await
                .unwrap()
                .data
                .compaction
                && let CompactionState::Finished { result } = work.state
            {
                break result;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(
        matches!(result, CompactionOutcome::Compacted { .. }),
        "{result:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    let usage = host
        .usage_query(&caller, UsageQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(usage.by_key.len(), 1);
    assert_eq!(usage.by_key[0].provider, "fixture");
    assert_eq!(usage.by_key[0].requests, 3);
    assert_eq!(usage.by_key[0].total, 40);
    assert_eq!(usage.compaction_usage.unwrap().total, Some(10));
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn process_model_handshake_binds_native_turn() {
    let mut cfg = settings();
    cfg.tools.clear();
    let script = r#"
import json, sys
for line in sys.stdin:
    req = json.loads(line)
    if req['method'] == 'ext.shutdown': break
    p = req['params']
    if req['method'] == 'ext.initialize':
        assert 'model.provider' in p['grants']
        result = dict(ext_protocol_version=4, model_provider={})
    else:
        assert req['method'] == 'model.request.start'
        assert p['provider'] == 'fixture' and p['model'] == 'provider-A' and p['request']['messages']
        params = dict(stream_token=p['stream_token'], event=dict(type='text_delta',delta='done'))
        print(json.dumps(dict(jsonrpc='2.0',method='model.event',params=params)))
        result = dict(finish_reason='stop')
    print(json.dumps(dict(jsonrpc='2.0',id=req['id'],result=result)))
"#;
    cfg.extensions = serde_json::from_value(json!({"fixture":{"backend":{
        "kind":"process", "grants":{"model_provider":true},
        "process":{"command":"python3","args":["-u","-c",script]}
    }}}))
    .unwrap();
    let builder = HostResourceBuilder::builtins().unwrap();
    let host = Host::memory_configured(builder.prepare(cfg).await.unwrap()).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, vec![], None).await;
    send(&host, &caller, &target, "go");
    assert_eq!(
        settled(&host, &caller, &target, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );
    stop_fixture(&host, &caller).await;
}
