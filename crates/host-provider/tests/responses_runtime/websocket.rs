use super::*;
use futures_util::SinkExt;
use tokio::net::TcpListener;
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
    },
};

fn ws_provider(endpoint: &str, search: Option<bool>) -> OpenAiResponsesModel {
    let mut config = provider_config(endpoint, "fixture-responses-model", search);
    config.use_websocket = true;
    OpenAiResponsesModel::new(config, SecretApiKey::new("fixture-not-a-real-key").unwrap()).unwrap()
}

#[tokio::test]
async fn responses_websocket_uses_the_same_runtime_event_and_replay_path() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        Some(true),
    );
    let server = tokio::spawn(async move {
        for second in [false, true] {
            let (tcp, _) = listener.accept().await.unwrap();
            // The WebSocket handshake API fixes the callback error type.
            #[allow(clippy::result_large_err)]
            let mut ws = accept_hdr_async(tcp, |req: &Request, response: Response| {
                assert_eq!(req.uri().path(), "/v1/responses");
                assert_eq!(
                    req.headers()["authorization"],
                    "Bearer fixture-not-a-real-key"
                );
                Ok(response)
            })
            .await
            .unwrap();
            let frame = ws.next().await.unwrap().unwrap();
            let input: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            assert_eq!(input["type"], "response.create");
            assert_eq!(input["model"], "fixture-responses-model");
            assert_eq!(input["store"], false);
            assert_eq!(
                input["tools"],
                json!([{"type":"web_search","external_web_access":true}])
            );
            assert_eq!(input["include"][1], "web_search_call.action.sources");
            assert!(input.get("stream").is_none());
            assert!(input.get("previous_response_id").is_none());
            assert_eq!(input["input"][0]["role"], "system");
            assert_eq!(input["input"][1]["role"], "user");
            if second {
                assert_eq!(input["input"][2]["id"], "msg_ws");
                assert_eq!(input["input"][2]["content"][0]["text"], "from WS");
                assert_eq!(input["input"][3]["role"], "user");
            }
            ws.send(Message::Ping(vec![1].into())).await.unwrap();
            assert!(matches!(ws.next().await, Some(Ok(Message::Pong(_)))));
            let mut script = Script::new();
            script.message("msg_ws", Some("final_answer"), &["from ", "WS"]);
            script.finish(None);
            for (sequence, mut event) in script.events.into_iter().enumerate() {
                event["sequence_number"] = json!(sequence);
                ws.send(Message::Text(event.to_string().into()))
                    .await
                    .unwrap();
            }
        }
    });
    let first = call(&model, request(false)).await;
    assert!(
        matches!(answer(&first).parts(), [AssistantPart::Text(text)] if text.as_ref() == "from WS")
    );
    let mut messages = request(false).messages().to_vec();
    messages.push(replay_message(answer(&first)));
    messages.push(ModelMessage::user("continue").unwrap());
    let second = call(
        &model,
        ModelRequest::new(
            messages,
            vec![],
            ModelLimits::default(),
            ReasoningPreference::Auto,
        )
        .unwrap(),
    )
    .await;
    assert!(
        matches!(answer(&second).parts(), [AssistantPart::Text(text)] if text.as_ref() == "from WS")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn responses_websocket_close_without_completion_keeps_partial_text() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        None,
    );
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));
        let mut script = Script::new();
        script.message("msg_ws", None, &["partial"]);
        for (sequence, mut event) in script.events.into_iter().enumerate() {
            event["sequence_number"] = json!(sequence);
            ws.send(Message::Text(event.to_string().into()))
                .await
                .unwrap();
        }
        ws.close(None).await.unwrap();
    });
    let report = call(&model, request(false)).await;
    assert_eq!(report.attempts, 1);
    let failure = report.outcome.unwrap_err();
    assert_eq!(failure.error().kind(), ModelErrorKind::IncompleteResponse);
    assert_eq!(failure.error().delivery(), DeliveryState::Started);
    assert!(
        matches!(&failure.partial.unwrap().content[0], AssistantPart::Text(text) if text.as_ref() == "partial")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn rejected_upgrade_returns_the_error_without_an_sse_post() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        None,
    );
    let finished = CancellationToken::new();
    let stop = finished.clone();
    let server = tokio::spawn(async move {
        let (mut handshake, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(handshake.read_u8().await.unwrap());
        }
        assert!(head.starts_with(b"GET /v1/responses HTTP/1.1\r\n"));
        handshake
            .write_all(
                b"HTTP/1.1 426 Upgrade Required\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        handshake.shutdown().await.unwrap();
        unexpected_sse_post(listener, stop).await
    });
    let report = call(&model, request(false)).await;
    finished.cancel();
    assert!(
        !server.await.unwrap(),
        "WSS must not fall back to an SSE POST"
    );
    assert_eq!(report.attempts, 1);
    let failure = report.outcome.unwrap_err();
    assert_eq!(failure.error().kind(), ModelErrorKind::InvalidRequest);
    assert_eq!(failure.error().upstream().unwrap().http_status, Some(426));
    assert_eq!(failure.error().retry_hint(), &RetryHint::Never);
}

#[tokio::test]
async fn websocket_route_and_auth_rejections_never_fall_back() {
    for (code, kind) in [
        ("model_not_found", ModelErrorKind::InvalidRequest),
        ("unsupported_transport", ModelErrorKind::InvalidRequest),
        ("invalid_api_key", ModelErrorKind::AuthRejected),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model = ws_provider(
            &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
            None,
        );
        let finished = CancellationToken::new();
        let stop = finished.clone();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));
            ws.send(Message::Text(
                json!({"type":"error","code":code,"message":"fixture"})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
            unexpected_sse_post(listener, stop).await
        });
        let report = call(&model, request(false)).await;
        finished.cancel();
        assert!(
            !server.await.unwrap(),
            "{code} must not trigger an SSE POST"
        );
        assert_eq!(report.attempts, 1);
        let failure = report.outcome.unwrap_err();
        assert_eq!(failure.error().kind(), kind);
        assert_eq!(
            failure.error().upstream().unwrap().provider_code.as_deref(),
            Some(code)
        );
        assert_eq!(failure.error().retry_hint(), &RetryHint::Never);
    }
}

// Keep listening until the model call resolves, so an erroneous fallback is
// observed and completed rather than hidden by closing the fixture's listener.
async fn unexpected_sse_post(listener: TcpListener, finished: CancellationToken) -> bool {
    tokio::select! {
        biased;
        connection = listener.accept() => {
            let (mut socket, _) = connection.unwrap();
            let request = support::read_request(&mut socket).await;
            assert!(request.head.starts_with("POST /v1/responses HTTP/1.1"));
            support::write_sse(&mut socket, &final_text("unexpected fallback")).await;
            true
        }
        _ = finished.cancelled() => false,
    }
}

#[tokio::test]
async fn temporary_upgrade_rejection_retries_only_the_websocket() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        None,
    );
    let server = tokio::spawn(async move {
        let (mut handshake, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(handshake.read_u8().await.unwrap());
        }
        assert!(head.starts_with(b"GET /v1/responses HTTP/1.1\r\n"));
        handshake
            .write_all(
                b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        handshake.shutdown().await.unwrap();
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));
        let mut script = Script::new();
        script.message("msg_retry", None, &["from WS retry"]);
        script.finish(None);
        for (sequence, mut event) in script.events.into_iter().enumerate() {
            event["sequence_number"] = json!(sequence);
            ws.send(Message::Text(event.to_string().into()))
                .await
                .unwrap();
        }
    });
    let report = call_retrying(&model, request(false)).await;
    assert_eq!(report.attempts, 2);
    assert!(
        matches!(answer(&report).parts(), [AssistantPart::Text(text)] if text.as_ref() == "from WS retry")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn default_sse_sends_a_post_without_probing_the_ws_endpoint() {
    let fixture = Fixture::start(vec![Reply::sse(final_text("direct SSE"))]).await;
    let ws_url = fixture.endpoint.replacen("http://", "ws://", 1);
    let config = provider_config(&ws_url, "fixture-responses-model", None);
    let model =
        OpenAiResponsesModel::new(config, SecretApiKey::new("fixture-key").unwrap()).unwrap();
    let report = call(&model, request(false)).await;
    assert!(
        matches!(answer(&report).parts(), [AssistantPart::Text(text)] if text.as_ref() == "direct SSE")
    );
    let requests = fixture.finish().await;
    assert_eq!(requests.len(), 1);
    assert!(requests[0].head.starts_with("POST /v1/responses HTTP/1.1"));
    assert_eq!(requests[0].body["stream"], true);
}
