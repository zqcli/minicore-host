//! Synthetic metadata events through the production adapter and Runtime.

use super::*;

fn metadata() -> Value {
    json!({"type":"response.metadata","response_id":"resp_fixture","metadata":{"openai_chatgpt_moderation_metadata":{"prompt":{},"generation":{},"tool_call":{},"tool_response":{}}}})
}

fn script() -> Script {
    let mut script = Script::new();
    script.reasoning(true);
    let index = script.add_call("fc_safe", "call_safe");
    script.arguments(index, "{\"value\":\"fixture\"}");
    script.end_call(index);
    script.finish(None);
    script
}

async fn successful(script: Script) {
    let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
    let report = call(provider(&fixture.endpoint).as_ref(), request(true)).await;
    let response = report.outcome.unwrap();
    assert_eq!(
        response
            .parts()
            .iter()
            .filter(|part| part.as_tool_call().is_some())
            .count(),
        1
    );
    assert_eq!(fixture.finish().await.len(), 1);
}

async fn rejected(raw: String, expected: ModelErrorKind) {
    let fixture = Fixture::start(vec![Reply::sse(raw)]).await;
    let report = call(provider(&fixture.endpoint).as_ref(), request(true)).await;
    let failure = report.outcome.unwrap_err();
    assert_eq!(failure.error().kind(), expected);
    if let Some(partial) = failure.partial {
        assert!(
            partial
                .content
                .iter()
                .all(|part| part.as_tool_call().is_none())
        );
    }
    assert_eq!(fixture.finish().await.len(), 1);
}

#[tokio::test]
async fn metadata_at_multiple_positions_does_not_finish_or_duplicate_calls() {
    for insertion in [1, 8, 12] {
        let mut script = script();
        script.events.insert(insertion, metadata());
        let before_terminal = script.events.len() - 1;
        script.events.insert(before_terminal, metadata());
        successful(script).await;
    }
}

#[tokio::test]
async fn metadata_is_ignored_open_world_regardless_of_position_or_response_id() {
    for case in ["missing_id", "wrong_id", "before_created", "bad_id_type"] {
        let mut script = script();
        let mut event = metadata();
        match case {
            "missing_id" => {
                event.as_object_mut().unwrap().remove("response_id");
            }
            "wrong_id" => event["response_id"] = json!("other"),
            "bad_id_type" => event["response_id"] = json!(12),
            _ => (),
        }
        script.events.insert(
            if case == "before_created" {
                0
            } else {
                script.events.len() - 1
            },
            event,
        );
        successful(script).await;
    }
}

#[tokio::test]
async fn metadata_ignores_missing_duplicate_and_regressed_sequence_numbers() {
    for problem in ["missing", "all_missing", "duplicate", "regressed", "zero"] {
        let mut script = script();
        script.events.insert(script.events.len() - 1, metadata());
        let frames: Vec<_> = script
            .events
            .into_iter()
            .enumerate()
            .map(|(index, mut event)| {
                match problem {
                    "all_missing" => {
                        event.as_object_mut().unwrap().remove("sequence_number");
                    }
                    "zero" => {
                        event["sequence_number"] = json!(0);
                    }
                    _ => {
                        event["sequence_number"] = json!(index);
                        if event["type"] == "response.metadata" {
                            match problem {
                                "missing" => {
                                    event.as_object_mut().unwrap().remove("sequence_number");
                                }
                                "duplicate" => event["sequence_number"] = json!(index - 1),
                                _ => event["sequence_number"] = json!(0),
                            }
                        }
                    }
                }
                format!("data: {event}\n\n")
            })
            .collect();
        let fixture = Fixture::start(vec![Reply::sse(frames.join(""))]).await;
        let report = call(provider(&fixture.endpoint).as_ref(), request(true)).await;
        let response = report.outcome.expect(problem);
        assert_eq!(
            response
                .parts()
                .iter()
                .filter(|part| part.as_tool_call().is_some())
                .count(),
            1
        );
        assert_eq!(fixture.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn metadata_never_completes_eof_or_done_sentinel() {
    for suffix in ["", "data: [DONE]\n\n"] {
        let mut script = script();
        script.events.pop();
        script.events.push(metadata());
        rejected(script.body() + suffix, ModelErrorKind::IncompleteResponse).await;
    }
}

#[tokio::test]
async fn metadata_preserves_failed_and_incomplete_terminals() {
    for (case, expected_err) in [
        ("failed", Some(ModelErrorKind::InvalidRequest)),
        ("content_filter", Some(ModelErrorKind::IncompleteResponse)),
        ("max_output_tokens_length", None),
        (
            "max_output_tokens_completed_tool",
            Some(ModelErrorKind::IncompleteResponse),
        ),
        (
            "max_output_tokens_unfinished_tool",
            Some(ModelErrorKind::IncompleteResponse),
        ),
    ] {
        let mut script = if case == "max_output_tokens_length" {
            let mut text_only = Script::new();
            text_only.reasoning(true);
            text_only.message("msg_len", Some("final_answer"), &["truncated"]);
            text_only
        } else {
            let mut with_tool = script();
            if case == "max_output_tokens_unfinished_tool" {
                // Remove the tool's output_item.done so the call remains unfinished.
                with_tool.events.pop(); // response.completed
                with_tool.events.pop(); // output_item.done for call
            } else {
                with_tool.events.pop();
            }
            with_tool
        };
        script.events.push(metadata());
        match case {
            "failed" => {
                script.events.push(json!({"type":"response.failed","response":{"id":"resp_fixture","status":"failed","output":script.output,"error":{"code":"invalid_request_error","message":"fixture failure"}}}));
            }
            "content_filter" => {
                script.events.push(json!({"type":"response.incomplete","response":{"id":"resp_fixture","status":"incomplete","output":script.output,"incomplete_details":{"reason":"content_filter"}}}));
            }
            _ => {
                script.events.push(json!({"type":"response.incomplete","response":{"id":"resp_fixture","status":"incomplete","output":script.output,"incomplete_details":{"reason":"max_output_tokens"}}}));
            }
        }
        if let Some(expected) = expected_err {
            rejected(script.body(), expected).await;
        } else {
            let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
            let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
            let response = report.outcome.unwrap();
            assert_eq!(response.finish_reason(), ModelFinishReason::Length);
            assert_eq!(fixture.finish().await.len(), 1);
        }
    }
}

#[tokio::test]
async fn unknown_non_error_events_are_ignored_and_terminal_conflicts_still_fail() {
    for unknown in [
        json!({"type":"response.unknown_fixture","response_id":"resp_fixture","delta":{"nested":true}}),
        json!({"type":"response.queued","response":{"id":"resp_fixture","status":"queued"}}),
        json!({"type":"codex.response.metadata","payload":{}}),
        json!({"type":"responsesapi.websocket_timing","ms":12}),
        json!({"type":"keepalive","message":"ok"}),
        json!({"type":"heartbeat"}),
        json!({"ping":true}),
    ] {
        let mut script = script();
        script.events.insert(script.events.len() - 1, unknown);
        successful(script).await;
    }

    let mut wrong_call = script();
    wrong_call
        .events
        .insert(wrong_call.events.len() - 1, metadata());
    wrong_call.events.last_mut().unwrap()["response"]["output"][1]["call_id"] = json!("call_wrong");
    rejected(wrong_call.body(), ModelErrorKind::InvalidProviderResponse).await;

    // Codex WSS/SSE sends `output: []` in `response.completed` after streamed items.
    let mut empty_output = script();
    empty_output
        .events
        .insert(empty_output.events.len() - 1, metadata());
    empty_output.events.last_mut().unwrap()["response"]["output"] = json!([]);
    successful(empty_output).await;
}

#[tokio::test]
async fn metadata_does_not_mask_top_level_error_or_mark_started_before_created() {
    let mut with_error = script();
    let mut event = metadata();
    event["error"] = json!({"code":"invalid_request_error","message":"fixture"});
    with_error.events.insert(with_error.events.len() - 1, event);
    rejected(with_error.body(), ModelErrorKind::InvalidRequest).await;

    let raw = format!("data: {}\n\n", metadata());
    let fixture = Fixture::start(vec![Reply::sse(raw)]).await;
    let report = call(provider(&fixture.endpoint).as_ref(), request(true)).await;
    let failure = report.outcome.unwrap_err();
    assert_eq!(failure.error().kind(), ModelErrorKind::IncompleteResponse);
    assert_eq!(failure.error().delivery(), DeliveryState::Unknown);
    assert!(failure.partial.is_none());
    assert_eq!(fixture.finish().await.len(), 1);

    let overloaded = format!(
        "data: {}\n\ndata: {}\n\n",
        metadata(),
        json!({"type":"error","code":"server_is_overloaded","message":"temporary overload"})
    );
    let fixture = Fixture::start(vec![Reply::sse(overloaded)]).await;
    let report = call(provider(&fixture.endpoint).as_ref(), request(true)).await;
    let failure = report.outcome.unwrap_err();
    assert_eq!(failure.error().delivery(), DeliveryState::NotStarted);
    assert!(failure.partial.is_none());
    assert_eq!(fixture.finish().await.len(), 1);
}

#[tokio::test]
async fn responses_sse_handles_named_error_empty_keepalive_and_eof_without_blank_line() {
    let named_error = Reply::Full {
        status: 200,
        content_type: "text/event-stream",
        headers: String::new(),
        body: concat!(
            "data:\n\n",
            "event: error\n",
            "data: {\"code\":\"invalid_api_key\",\"message\":\"named sse error\"}\n\n",
        )
        .to_owned(),
        fragment: 0,
    };
    let fixture = Fixture::start(vec![named_error]).await;
    let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
    let err = report.outcome.unwrap_err();
    assert_eq!(err.error().kind(), ModelErrorKind::AuthRejected);
    assert!(
        err.error()
            .diagnostic()
            .message()
            .as_str()
            .contains("named sse error")
    );
    assert_eq!(fixture.finish().await.len(), 1);

    // Strip the final blank line and send text/plain Content-Type with an
    // empty `data:` keepalive ahead of `response.created`.
    let script = script();
    let raw = format!("data:\n\n{}", script.body().trim_end_matches(['\r', '\n']));
    let reply = Reply::Full {
        status: 200,
        content_type: "text/plain",
        headers: String::new(),
        body: raw,
        fragment: 0,
    };
    let fixture = Fixture::start(vec![reply]).await;
    let report = call(provider(&fixture.endpoint).as_ref(), request(true)).await;
    let response = report.outcome.unwrap();
    assert_eq!(
        response
            .parts()
            .iter()
            .filter(|part| part.as_tool_call().is_some())
            .count(),
        1
    );
    assert_eq!(fixture.finish().await.len(), 1);
}
