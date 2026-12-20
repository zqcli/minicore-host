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

#[tokio::test]
async fn websocket_ignores_unsequenced_codex_telemetry_and_keepalive_frames() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        None,
    );
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));
        for sideband in [
            json!({"type":"codex.rate_limits","plan_type":"team","rate_limits":{"allowed":true}}),
            json!({"type":"codex.response.metadata","headers":{"x-models-etag":"W/\"abc\""}}),
            json!({"type":"response.metadata","response_id":"resp_prior","metadata":{"openai_chatgpt_moderation_metadata":{}}}),
            json!({"type":"response.metadata","headers":{"x-route":"gateway"}}),
            json!({"type":"keepalive"}),
        ] {
            ws.send(Message::Text(sideband.to_string().into()))
                .await
                .unwrap();
        }
        let mut script = Script::new();
        script.message("msg_ws_oob", None, &["hello after sideband"]);
        script.finish(None);
        let len = script.events.len();
        for (sequence, mut event) in script.events.into_iter().enumerate() {
            if sequence == len - 1 {
                ws.send(Message::Text(
                    json!({"type":"responsesapi.websocket_timing","timing_metrics":{"pre_inference_ms":12.3}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            }
            event["sequence_number"] = json!(sequence);
            ws.send(Message::Text(event.to_string().into()))
                .await
                .unwrap();
        }
    });
    let report = call(&model, request(false)).await;
    assert_eq!(report.attempts, 1);
    assert!(
        matches!(answer(&report).parts(), [AssistantPart::Text(text)] if text.as_ref() == "hello after sideband")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn websocket_sideband_before_retriable_error_preserves_not_started_retry() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        None,
    );
    let server = tokio::spawn(async move {
        // Attempt 1: sideband telemetry/keepalive followed by retriable error before response.created.
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));
        ws.send(Message::Text(
            json!({"type":"codex.rate_limits","plan_type":"team"})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            json!({"type":"response.metadata","response_id":"resp_prior","metadata":{}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            json!({"type":"keepalive"}).to_string().into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            json!({"type":"response.future_notice","payload":{"nested":true}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(json!({}).to_string().into()))
            .await
            .unwrap();
        ws.send(Message::Text(
            json!({"type":"error","code":"server_is_overloaded","message":"temporary overload"})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        // Attempt 2: clean completion.
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));
        let mut script = Script::new();
        script.message("msg_ws_ok", None, &["recovered after sideband"]);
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
        matches!(answer(&report).parts(), [AssistantPart::Text(text)] if text.as_ref() == "recovered after sideband")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn websocket_flat_error_without_sequence_number_maps_to_upstream_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        None,
    );
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));
        ws.send(Message::Text(
            json!({
                "type": "rate_limit_error",
                "code": "rate_limit_exceeded",
                "message": "too many requests on channel"
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    });
    let report = call(&model, request(false)).await;
    let failure = report.outcome.unwrap_err();
    assert_eq!(failure.error().kind(), ModelErrorKind::RateLimited);
    assert!(
        failure
            .error()
            .diagnostic()
            .message()
            .as_str()
            .contains("too many requests on channel")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn websocket_accepts_missing_or_non_monotonic_sequences_and_response_done() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        None,
    );
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));
        ws.send(Message::Text(
            json!({"type":"heartbeat"}).to_string().into(),
        ))
        .await
        .unwrap();
        let mut script = Script::new();
        script.message("msg_ws_pi", None, &["aligned ", "with pi"]);
        script.finish(None);
        // Use Codex's `response.done` terminal alias and non-monotonic/missing
        // sequence_number values across frames.
        script.events.last_mut().unwrap()["type"] = json!("response.done");
        let sequences = [None, Some(0), Some(0), Some(5), Some(2), None, Some(1)];
        for (index, mut event) in script.events.into_iter().enumerate() {
            if let Some(seq) = sequences.get(index).copied().flatten() {
                event["sequence_number"] = json!(seq);
            }
            ws.send(Message::Text(event.to_string().into()))
                .await
                .unwrap();
        }
    });
    let report = call(&model, request(false)).await;
    assert_eq!(report.attempts, 1);
    assert!(
        matches!(answer(&report).parts(), [AssistantPart::Text(text)] if text.as_ref() == "aligned with pi")
    );
    server.await.unwrap();
}

async fn call_session(
    model: &dyn Model,
    request: ModelRequest,
    session_id: &str,
) -> ModelCallReport {
    ModelDriver::new(
        model,
        ModelDriverConfig::new(Duration::from_secs(5), 1, Duration::from_millis(1)),
    )
    .unwrap()
    .call(
        request,
        ModelCallParams {
            loop_id: LoopId::new().unwrap(),
            request_index: 0,
            cancellation: CancellationToken::new(),
            deadline: None,
            session_id: Some(Arc::from(session_id)),
            prior_tool_call_ids: None,
        },
        &mut |_| {},
    )
    .await
}

async fn send_script(
    ws: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    id: &str,
    text: &str,
) {
    let mut script = Script::new();
    script.message(id, None, &[text]);
    script.finish(None);
    for (sequence, mut event) in script.events.into_iter().enumerate() {
        event["sequence_number"] = json!(sequence);
        ws.send(Message::Text(event.to_string().into()))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn websocket_reuses_session_socket_and_sends_prompt_cache_key_and_headers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let long_session = format!("sess_{}", "a".repeat(80));
    let expected_key = long_session[..64].to_owned();
    let expected_hdr = expected_key.clone();
    let model = ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        None,
    );
    let server = tokio::spawn(async move {
        // Exactly ONE TCP/WebSocket accept serves BOTH back-to-back requests.
        let (tcp, _) = listener.accept().await.unwrap();
        #[allow(clippy::result_large_err)]
        let mut ws = accept_hdr_async(tcp, move |req: &Request, response: Response| {
            assert_eq!(req.headers()["session-id"], expected_hdr.as_str());
            assert_eq!(req.headers()["x-client-request-id"], expected_hdr.as_str());
            Ok(response)
        })
        .await
        .unwrap();
        for (index, reply_text) in ["turn 1", "turn 2"].into_iter().enumerate() {
            let frame = ws.next().await.unwrap().unwrap();
            let body: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            assert_eq!(body["type"], "response.create");
            assert_eq!(body["prompt_cache_key"], expected_key);
            assert_eq!(body["store"], false);
            assert!(body.get("previous_response_id").is_none());
            send_script(&mut ws, &format!("msg_{index}"), reply_text).await;
        }
    });
    let first = call_session(&model, request(false), &long_session).await;
    assert!(
        matches!(answer(&first).parts(), [AssistantPart::Text(text)] if text.as_ref() == "turn 1")
    );
    let second = call_session(&model, request(false), &long_session).await;
    assert!(
        matches!(answer(&second).parts(), [AssistantPart::Text(text)] if text.as_ref() == "turn 2")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn websocket_custom_headers_override_default_session_headers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = provider_config(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        "fixture-responses-model",
        None,
    );
    config.use_websocket = true;
    config
        .headers
        .insert("session-id", "custom-session-override", false)
        .unwrap();
    config
        .headers
        .insert("x-client-request-id", "custom-req-override", false)
        .unwrap();
    let model =
        OpenAiResponsesModel::new(config, SecretApiKey::new("fixture-not-a-real-key").unwrap())
            .unwrap();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        #[allow(clippy::result_large_err)]
        let mut ws = accept_hdr_async(tcp, |req: &Request, response: Response| {
            let session_headers: Vec<_> = req.headers().get_all("session-id").iter().collect();
            assert_eq!(session_headers, vec!["custom-session-override"]);
            let client_headers: Vec<_> = req
                .headers()
                .get_all("x-client-request-id")
                .iter()
                .collect();
            assert_eq!(client_headers, vec!["custom-req-override"]);
            Ok(response)
        })
        .await
        .unwrap();
        assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));
        send_script(&mut ws, "msg_custom", "ok").await;
    });
    let report = call_session(&model, request(false), "sess-default").await;
    assert!(
        matches!(answer(&report).parts(), [AssistantPart::Text(text)] if text.as_ref() == "ok")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn websocket_isolates_sessions_and_uses_ephemeral_socket_when_busy() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = Arc::new(ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        None,
    ));
    let first_received = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let first_received_srv = Arc::clone(&first_received);
    let release_first_srv = Arc::clone(&release_first);
    let server = tokio::spawn(async move {
        // Socket 1: Session A primary (held busy while concurrent requests run).
        let (tcp1, _) = listener.accept().await.unwrap();
        let mut ws1 = tokio_tungstenite::accept_async(tcp1).await.unwrap();
        let frame1 = ws1.next().await.unwrap().unwrap();
        let body1: Value = serde_json::from_str(frame1.to_text().unwrap()).unwrap();
        assert_eq!(body1["prompt_cache_key"], "sess-A");
        first_received_srv.notify_one();

        // Socket 2: concurrent Session A request uses an ephemeral socket.
        let (tcp2, _) = listener.accept().await.unwrap();
        let mut ws2 = tokio_tungstenite::accept_async(tcp2).await.unwrap();
        let frame2 = ws2.next().await.unwrap().unwrap();
        let body2: Value = serde_json::from_str(frame2.to_text().unwrap()).unwrap();
        assert_eq!(body2["prompt_cache_key"], "sess-A");
        send_script(&mut ws2, "msg_ephemeral", "ephemeral").await;

        // Socket 3: distinct Session B gets its own socket.
        let (tcp3, _) = listener.accept().await.unwrap();
        let mut ws3 = tokio_tungstenite::accept_async(tcp3).await.unwrap();
        let frame3 = ws3.next().await.unwrap().unwrap();
        let body3: Value = serde_json::from_str(frame3.to_text().unwrap()).unwrap();
        assert_eq!(body3["prompt_cache_key"], "sess-B");
        send_script(&mut ws3, "msg_b", "from B").await;

        // Now complete Socket 1 and assert Session A reuses Socket 1 next.
        release_first_srv.notified().await;
        send_script(&mut ws1, "msg_a1", "from A1").await;
        let frame4 = ws1.next().await.unwrap().unwrap();
        let body4: Value = serde_json::from_str(frame4.to_text().unwrap()).unwrap();
        assert_eq!(body4["prompt_cache_key"], "sess-A");
        send_script(&mut ws1, "msg_a2", "from A2").await;
    });

    let model_a1 = Arc::clone(&model);
    let a1_task =
        tokio::spawn(
            async move { call_session(model_a1.as_ref(), request(false), "sess-A").await },
        );
    first_received.notified().await;

    let a_concurrent = call_session(model.as_ref(), request(false), "sess-A").await;
    assert!(
        matches!(answer(&a_concurrent).parts(), [AssistantPart::Text(t)] if t.as_ref() == "ephemeral")
    );

    let b = call_session(model.as_ref(), request(false), "sess-B").await;
    assert!(matches!(answer(&b).parts(), [AssistantPart::Text(t)] if t.as_ref() == "from B"));

    release_first.notify_one();
    let a1 = a1_task.await.unwrap();
    assert!(matches!(answer(&a1).parts(), [AssistantPart::Text(t)] if t.as_ref() == "from A1"));

    let a2 = call_session(model.as_ref(), request(false), "sess-A").await;
    assert!(matches!(answer(&a2).parts(), [AssistantPart::Text(t)] if t.as_ref() == "from A2"));
    server.await.unwrap();
}

#[tokio::test]
async fn websocket_evicts_failed_socket_and_recovers_on_idle_server_close() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        None,
    );
    let idle_closed = Arc::new(Notify::new());
    let idle_closed_srv = Arc::clone(&idle_closed);
    let server = tokio::spawn(async move {
        // Socket 1 fails mid-stream -> must NOT be returned to pool.
        let (tcp1, _) = listener.accept().await.unwrap();
        let mut ws1 = tokio_tungstenite::accept_async(tcp1).await.unwrap();
        assert!(matches!(ws1.next().await, Some(Ok(Message::Text(_)))));
        let mut partial = Script::new();
        partial.message("msg_partial", None, &["cut"]);
        for (seq, mut ev) in partial.events.into_iter().enumerate() {
            ev["sequence_number"] = json!(seq);
            ws1.send(Message::Text(ev.to_string().into()))
                .await
                .unwrap();
        }
        ws1.close(None).await.unwrap();

        // Socket 2 completes cleanly (returned to pool), then server closes it while idle.
        let (tcp2, _) = listener.accept().await.unwrap();
        let mut ws2 = tokio_tungstenite::accept_async(tcp2).await.unwrap();
        assert!(matches!(ws2.next().await, Some(Ok(Message::Text(_)))));
        send_script(&mut ws2, "msg_ok", "healthy").await;
        ws2.close(None).await.unwrap();
        drop(ws2);
        idle_closed_srv.notify_one();

        // Socket 3 must be dialed automatically on attempt 1 after pre-send probe detects EOF/Close.
        let (tcp3, _) = listener.accept().await.unwrap();
        let mut ws3 = tokio_tungstenite::accept_async(tcp3).await.unwrap();
        assert!(matches!(ws3.next().await, Some(Ok(Message::Text(_)))));
        send_script(&mut ws3, "msg_recovered", "fresh after idle close").await;
    });

    let failed = call_session(&model, request(false), "sess-recover").await;
    assert_eq!(
        failed.outcome.unwrap_err().error().kind(),
        ModelErrorKind::IncompleteResponse
    );

    let healthy = call_session(&model, request(false), "sess-recover").await;
    assert!(
        matches!(answer(&healthy).parts(), [AssistantPart::Text(t)] if t.as_ref() == "healthy")
    );

    idle_closed.notified().await;
    // Allow loopback Close/FIN to arrive in the kernel receive buffer.
    tokio::time::sleep(Duration::from_millis(20)).await;

    let recovered = call_session(&model, request(false), "sess-recover").await;
    assert_eq!(recovered.attempts, 1);
    assert!(
        matches!(answer(&recovered).parts(), [AssistantPart::Text(t)] if t.as_ref() == "fresh after idle close")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn websocket_with_outbound_uses_isolated_session_pool() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model_a = ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        None,
    );
    let model_b = model_a
        .with_outbound(minicore_host_provider::OutboundTransport::direct().unwrap())
        .unwrap();
    let server = tokio::spawn(async move {
        // Two distinct TCP accepts prove model_b never reuses model_a's socket.
        for label in ["from A", "from B"] {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));
            send_script(&mut ws, "msg_iso", label).await;
        }
    });
    let r1 = call_session(&model_a, request(false), "shared-sess").await;
    assert!(matches!(answer(&r1).parts(), [AssistantPart::Text(t)] if t.as_ref() == "from A"));
    let r2 = call_session(&model_b, request(false), "shared-sess").await;
    assert!(matches!(answer(&r2).parts(), [AssistantPart::Text(t)] if t.as_ref() == "from B"));
    server.await.unwrap();
}

#[tokio::test]
async fn responses_websocket_accepts_utf8_binary_and_rejects_invalid_utf8_binary() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = ws_provider(
        &format!("ws://{}/v1/responses", listener.local_addr().unwrap()),
        None,
    );
    let server = tokio::spawn(async move {
        // Turn 1: valid UTF-8 binary frames with Codex-style empty `output: []`.
        let (tcp1, _) = listener.accept().await.unwrap();
        let mut ws1 = tokio_tungstenite::accept_async(tcp1).await.unwrap();
        assert!(matches!(ws1.next().await, Some(Ok(Message::Text(_)))));
        let mut script = Script::new();
        script.message("msg_bin", Some("final_answer"), &["binary ok"]);
        script.finish(None);
        script.events.last_mut().unwrap()["response"]["output"] = json!([]);
        for event in script.events {
            ws1.send(Message::Binary(event.to_string().into_bytes().into()))
                .await
                .unwrap();
        }
        // Turn 2: reuses the pooled socket, returns `max_output_tokens` -> `Length` (still reusable).
        assert!(matches!(ws1.next().await, Some(Ok(Message::Text(_)))));
        let len_events = vec![
            json!({"type":"response.created","response":{"id":"resp_len_ws","status":"in_progress","output":[]}}),
            json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_len_ws","role":"assistant","status":"incomplete","content":[{"type":"output_text","text":"cut ws"}]}}),
            json!({"type":"response.incomplete","response":{"id":"resp_len_ws","status":"incomplete","output":[],"incomplete_details":{"reason":"max_output_tokens"}}}),
        ];
        for event in len_events {
            ws1.send(Message::Text(event.to_string().into()))
                .await
                .unwrap();
        }
        // Turn 3: reuses the pooled socket again, then receives invalid UTF-8 binary bytes.
        assert!(matches!(ws1.next().await, Some(Ok(Message::Text(_)))));
        ws1.send(Message::Binary(vec![0xff, 0xfe].into()))
            .await
            .unwrap();
    });

    let ok = call_session(&model, request(false), "sess-binary").await;
    assert!(matches!(answer(&ok).parts(), [AssistantPart::Text(t)] if t.as_ref() == "binary ok"));

    let length = call_session(&model, request(false), "sess-binary").await;
    assert_eq!(answer(&length).finish_reason(), ModelFinishReason::Length);

    let bad = call_session(&model, request(false), "sess-binary").await;
    assert_eq!(
        bad.outcome.unwrap_err().error().kind(),
        ModelErrorKind::InvalidProviderResponse
    );
    server.await.unwrap();
}
