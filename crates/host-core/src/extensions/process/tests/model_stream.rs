use super::*;
use crate::extensions::process::model::ProcessModelProvider;
use futures_util::StreamExt;
use minicore_host_runtime::{LoopId, model::*};

const SCRIPT: &str = r#"
import json, sys
calls = 0
def send(**kwargs):
    print(json.dumps(dict(jsonrpc='2.0', **kwargs)))
def event(kind, **kwargs):
    send(method='model.event', params=dict(stream_token=token, event=dict(type=kind, **kwargs)))
for line in sys.stdin:
    req = json.loads(line)
    if req['method'] == 'ext.shutdown': break
    if req['method'] == 'barrier':
        send(id=req['id'], result=calls)
        continue
    assert req['method'] == 'model.request.start'
    calls += 1
    p = req['params']
    token = p['stream_token']
    mode = p['model']
    if mode == 'portable':
        messages = json.dumps(p['request']['messages'])
        assert 'opaque' not in messages and 'provider_replay' not in messages
        assert 'not portable' in messages and '<historical-web-search>' in messages
    if mode == 'drop':
        event('text_delta',delta='ready')
        cancel = json.loads(sys.stdin.readline())
        assert cancel['method'] == '$/cancelRequest' and cancel['params']['id'] == req['id']
        event('text_delta',delta='stale')
    elif mode in ('missing','false','wrong-type'):
        data = dict(error_kind='rate_limited', delivery_state='not_started')
        if mode != 'missing': data['retryable'] = False if mode == 'false' else 'true'
        send(id=req['id'], error=dict(code=-32000,message='upstream busy',data=data))
        continue
    elif mode in ['started','long','internal','timeout','cancelled','panicked']:
        if mode == 'started': event('text_delta',delta='partial')
        data = dict(error_kind='rate_limited' if mode in ('started','long') else mode,
                    delivery_state='not_started',retryable=True,retry_after_ms=31000 if mode=='long' else 1)
        message = 'first\nsecond\0' + 'x'*2031 + '界界tail'
        send(id=req['id'],error=dict(code=-32000,message=message,data=data))
        continue
    elif mode == 'duplicate':
        for _ in range(2): event('usage',usage={'input_tokens':7})
    elif mode in ['count','bytes']:
        for i in range(129 if mode=='count' else 2):
            event('text_delta',delta='x'*(1 if mode=='count' else 2*1024*1024))
    else:
        for invalid in (None, 'bad', '0'+token):
            send(method='model.event',params=dict(stream_token=invalid,event=dict(type='text_delta',delta='wrong')))
        event('reasoning_delta',delta='think')
        event('text_delta',delta='answer')
        event('usage',usage={'input_tokens':7})
    result = dict(finish_reason='stop')
    if mode == 'extra': result['usage'] = {}
    send(id=req['id'],result=result)
    event('text_delta',delta='late')
"#;

fn provider() -> ProcessModelProvider {
    let mut cfg = config("raw");
    cfg.max_concurrency = 2;
    cfg.args = vec!["-u".into(), "-c".into(), SCRIPT.into()];
    ProcessModelProvider {
        extension: "fixture".parse().unwrap(),
        transport: Arc::new(ProcessTransport::spawn(&cfg, &[], &init_params()).unwrap()),
    }
}

fn bind(provider: &ProcessModelProvider, mode: &str) -> Arc<dyn Model> {
    provider
        .bind(
            mode,
            ModelDescriptor::new(
                "test/model".parse().unwrap(),
                8192,
                [ReasoningPreference::Auto].into(),
                true,
            )
            .unwrap(),
            ModelUsageSource {
                provider: "fixture".into(),
                credential: ModelCredentialSource::External,
            },
        )
        .unwrap()
}

fn request() -> ModelRequest {
    ModelRequest::new(
        vec![ModelMessage::user("go").unwrap()],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap()
}

fn context() -> ModelCallContext {
    ModelCallContext::new(
        LoopId::new().unwrap(),
        0,
        CancellationToken::new(),
        Instant::now() + Duration::from_secs(10),
    )
}

async fn barrier(provider: &ProcessModelProvider) -> u64 {
    provider
        .transport
        .short_request("barrier", &json!({}), None)
        .await
        .unwrap()
}

#[tokio::test]
async fn foreign_replay_is_projected_before_model_dispatch() {
    let provider = provider();
    let replay = ProviderReplay::new("other", json!({"opaque":1})).unwrap();
    let search = WebSearchCall::new("search_1", WebSearchPhase::Completed, None).unwrap();
    let reasoning = ReasoningContent::new(None, None, Some("opaque".into()), None).unwrap();
    let req = request()
        .with_messages(vec![
            ModelMessage::assistant_with_provider_replay(vec![], Some(replay)).unwrap(),
            ModelMessage::assistant_with_provider_replay(
                vec![
                    AssistantPart::Reasoning(reasoning),
                    AssistantPart::WebSearch(search),
                ],
                None,
            )
            .unwrap(),
        ])
        .unwrap();
    let stream = bind(&provider, "portable")
        .start(req, context())
        .await
        .unwrap();
    assert!(matches!(
        stream.collect::<Vec<_>>().await.last(),
        Some(Ok(ModelEvent::Finish { .. }))
    ));
    provider.transport.shutdown().await.unwrap();
}

#[tokio::test]
async fn local_rejections_do_not_write_or_stop_the_process_and_terminal_drains_last() {
    let provider = provider();
    let model = bind(&provider, "ok");
    for bad in [
        request().with_web_search(Some(WebSearchMode::Live)),
        request()
            .with_messages(vec![
                ModelMessage::user("x".repeat(MAX_FRAME_BYTES)).unwrap(),
            ])
            .unwrap(),
    ] {
        let error = model.start(bad, context()).await.err().unwrap();
        assert_eq!(error.delivery(), DeliveryState::NotStarted);
        assert_eq!(error.retry_hint(), &RetryHint::Never);
    }
    assert_eq!(barrier(&provider).await, 0);
    let stream = model.start(request(), context()).await.unwrap();
    // The fixture writes every event, the response and a stale event before
    // answering the barrier. No consumer has polled the stream yet.
    assert_eq!(barrier(&provider).await, 1);
    assert_eq!(
        stream.collect::<Vec<_>>().await,
        vec![
            Ok(ModelEvent::reasoning_delta("think")),
            Ok(ModelEvent::text_delta("answer")),
            Ok(ModelEvent::Usage {
                usage: Usage::from_optional(Some(7), None, None)
            }),
            Ok(ModelEvent::Finish {
                reason: ModelFinishReason::Stop
            }),
        ]
    );
    provider.transport.shutdown().await.unwrap();
}

#[tokio::test]
async fn paused_delivery_and_retry_delay_are_authoritative_for_the_runtime() {
    let provider = provider();
    let mut paused = bind(&provider, "started")
        .start(request(), context())
        .await
        .unwrap();
    assert_eq!(barrier(&provider).await, 1);
    assert_eq!(
        paused.next().await.unwrap().unwrap(),
        ModelEvent::text_delta("partial")
    );
    let error = paused.next().await.unwrap().unwrap_err();
    assert_eq!(error.delivery(), DeliveryState::Started);
    assert_eq!(error.retry_hint(), &RetryHint::Never);
    assert!(paused.next().await.is_none());
    for mode in [
        "started",
        "long",
        "internal",
        "timeout",
        "cancelled",
        "panicked",
    ] {
        let model = bind(&provider, mode);
        let driver = ModelDriver::new(
            model.as_ref(),
            ModelDriverConfig::new(Duration::from_secs(60), 3, Duration::from_millis(1)),
        )
        .unwrap();
        let report = driver
            .call(
                request(),
                ModelCallParams {
                    loop_id: LoopId::new().unwrap(),
                    request_index: 0,
                    cancellation: CancellationToken::new(),
                    deadline: None,
                    session_id: None,
                    prior_tool_call_ids: None,
                },
                &mut |_| {},
            )
            .await;
        assert_eq!(report.attempts, 1);
        let error = report.outcome.unwrap_err().into_error();
        assert_eq!(
            error.diagnostic().message().as_str(),
            format!("[ext:fixture] first second {}界", "x".repeat(2031))
        );
        match mode {
            "started" => assert_eq!(error.delivery(), DeliveryState::Started),
            "long" => assert_eq!(
                error.retry_hint(),
                &RetryHint::Retryable {
                    retry_after: Some(Duration::from_secs(31))
                }
            ),
            _ => {
                assert_eq!(error.kind(), ModelErrorKind::UpstreamUnclassified);
                assert_eq!(error.retry_hint(), &RetryHint::Never);
            }
        }
    }
    for mode in ["missing", "false", "wrong-type"] {
        let mut stream = bind(&provider, mode)
            .start(request(), context())
            .await
            .unwrap();
        let error = stream.next().await.unwrap().unwrap_err();
        assert_eq!(error.kind(), ModelErrorKind::RateLimited);
        assert_eq!(error.retry_hint(), &RetryHint::Never);
        assert_eq!(
            error.diagnostic().message().as_str(),
            "[ext:fixture] upstream busy"
        );
    }
    assert_eq!(barrier(&provider).await, 10);
    provider.transport.shutdown().await.unwrap();
}

#[tokio::test]
async fn overflow_duplicate_usage_and_invalid_terminal_are_stream_local() {
    let provider = provider();
    for (calls, mode, accepted) in [
        (1, "count", 128),
        (2, "bytes", 1),
        (3, "duplicate", 1),
        (4, "extra", 3),
    ] {
        let stream = bind(&provider, mode)
            .start(request(), context())
            .await
            .unwrap();
        assert_eq!(barrier(&provider).await, calls);
        let mut items = stream.collect::<Vec<_>>().await;
        let error = items.pop().unwrap().unwrap_err();
        assert_eq!(error.kind(), ModelErrorKind::Unavailable);
        assert_eq!(error.delivery(), DeliveryState::Started);
        assert_eq!(items.len(), accepted);
        assert!(items.iter().all(Result::is_ok));
    }
    provider.transport.shutdown().await.unwrap();
}

#[tokio::test]
async fn drop_cancels_and_ignores_late_events() {
    let provider = provider();
    let mut stream = bind(&provider, "drop")
        .start(request(), context())
        .await
        .unwrap();
    assert_eq!(
        stream.next().await.unwrap().unwrap(),
        ModelEvent::text_delta("ready")
    );
    drop(stream);
    assert_eq!(barrier(&provider).await, 1);
    provider.transport.shutdown().await.unwrap();
}
