use super::*;

#[tokio::test]
async fn hosted_search_keeps_native_sources_without_dispatching_a_local_tool() {
    let mut script = Script::new();
    let search = json!({
        "type":"web_search_call","id":"ws_fixture","status":"completed",
        "action":{"type":"search","query":"fixture agenda",
                  "sources":[{"type":"url","url":"https://example.com/agenda"}]}
    });
    let citation = json!({
        "type":"url_citation","url":"https://example.com/agenda","title":"Agenda",
        "start_index":0,"end_index":6
    });
    script.events.extend([
        json!({"type":"response.output_item.added","output_index":0,
               "item":{"type":"web_search_call","id":"ws_fixture","status":"in_progress"}}),
        json!({"type":"response.web_search_call.in_progress","output_index":0,"item_id":"ws_fixture"}),
        json!({"type":"response.web_search_call.searching","output_index":0,"item_id":"ws_fixture"}),
        json!({"type":"response.web_search_call.completed","output_index":0,"item_id":"ws_fixture"}),
        json!({"type":"response.output_item.done","output_index":0,"item":search}),
    ]);
    script.output.push(search.clone());
    script.message("msg_search", Some("final_answer"), &["Agenda"]);
    let text_done = script
        .events
        .iter()
        .position(|event| event["type"] == "response.output_text.done")
        .unwrap();
    script.events.insert(
        text_done,
        json!({"type":"response.output_text.annotation.added","output_index":1,"item_id":"msg_search",
               "content_index":0,"annotation_index":0,"annotation":citation}),
    );
    for event in &mut script.events {
        match event["type"].as_str() {
            Some("response.content_part.done") => {
                event["part"]["annotations"] = json!([citation]);
            }
            Some("response.output_item.done") if event["output_index"] == 1 => {
                event["item"]["content"][0]["annotations"] = json!([citation]);
            }
            _ => {}
        }
    }
    script.output[1]["content"][0]["annotations"] = json!([citation]);
    script.finish(None);
    for live in [true, false] {
        let fixture = Fixture::start(vec![
            Reply::sse(script.body()),
            Reply::sse(final_text("next answer")),
        ])
        .await;
        let model = provider_with_search(&fixture.endpoint, "fixture-responses-model", Some(live));
        let mut search_events = Vec::new();
        let report = ModelDriver::new(
            model.as_ref(),
            ModelDriverConfig::new(Duration::from_secs(5), 1, Duration::from_millis(1)),
        )
        .unwrap()
        .call(
            request(true),
            ModelCallParams {
                loop_id: LoopId::new().unwrap(),
                request_index: 0,
                cancellation: CancellationToken::new(),
                deadline: None,
                session_id: None,
                prior_tool_call_ids: None,
            },
            &mut |event| {
                if let ModelCallEvent::WebSearchUpdate(call) = event {
                    search_events.push(call);
                }
            },
        )
        .await;
        let response = answer(&report);
        assert_eq!(response.finish_reason(), ModelFinishReason::Stop);
        assert_eq!(
            search_events
                .iter()
                .map(|call| (call.phase(), call.action().is_some()))
                .collect::<Vec<_>>(),
            vec![
                (
                    minicore_host_runtime::model::WebSearchPhase::InProgress,
                    false
                ),
                (
                    minicore_host_runtime::model::WebSearchPhase::Searching,
                    false
                ),
                (
                    minicore_host_runtime::model::WebSearchPhase::Completed,
                    false
                ),
                (
                    minicore_host_runtime::model::WebSearchPhase::Completed,
                    true
                ),
            ]
        );
        assert_eq!(response.parts().len(), 2);
        let ws = response.parts()[0].as_web_search().unwrap();
        assert_eq!(ws.id(), "ws_fixture");
        assert_eq!(
            ws.phase(),
            minicore_host_runtime::model::WebSearchPhase::Completed
        );
        assert_eq!(
            ws.action(),
            Some(&minicore_host_runtime::model::WebSearchAction::Search {
                query: Some("fixture agenda".into()),
                queries: Vec::new(),
                sources: vec![minicore_host_runtime::model::WebSearchSource::Url {
                    url: "https://example.com/agenda".into(),
                }],
            })
        );
        assert!(
            matches!(&response.parts()[1], AssistantPart::Text(text) if text.as_ref() == "Agenda")
        );
        let replay = response.provider_replay().unwrap().payload();
        assert_eq!(replay["items"][0]["item"], search);
        assert_eq!(
            replay["items"][1]["item"]["content"][0]["annotations"],
            json!([citation])
        );

        let mut messages = request(false).messages().to_vec();
        messages.push(replay_message(response));
        messages.push(ModelMessage::user("continue").unwrap());
        let next = ModelRequest::new(
            messages,
            vec![],
            ModelLimits::default(),
            ReasoningPreference::Auto,
        )
        .unwrap();
        assert!(call(model.as_ref(), next).await.outcome.is_ok());

        let requests = fixture.finish().await;
        assert_eq!(requests.len(), 2);
        assert!(requests[0].head.starts_with("POST /v1/responses HTTP/1.1"));
        assert_eq!(requests[0].body["tools"][0]["type"], "function");
        assert_eq!(
            requests[0].body["tools"][1],
            json!({"type":"web_search","external_web_access":live})
        );
        assert_eq!(
            requests[0].body["include"],
            json!([
                "reasoning.encrypted_content",
                "web_search_call.action.sources"
            ])
        );
        assert_eq!(requests[1].body["input"][2], search);
        assert_eq!(requests[1].body["input"][3]["id"], "msg_search");
    }
}

#[tokio::test]
async fn explicit_off_overrides_the_model_search_default() {
    use minicore_host_runtime::model::WebSearchMode;
    let fixture = Fixture::start(vec![Reply::sse(final_text("search disabled"))]).await;
    let model = provider_with_search(&fixture.endpoint, "fixture-responses-model", Some(true));
    let request = request(false).with_web_search(Some(WebSearchMode::Off));
    assert!(call(model.as_ref(), request).await.outcome.is_ok());
    let requests = fixture.finish().await;
    assert!(requests[0].body.get("tools").is_none());
    assert_eq!(
        requests[0].body["include"],
        json!(["reasoning.encrypted_content"])
    );
}

#[tokio::test]
async fn hosted_search_enriches_sources_on_completion_and_preserves_variants() {
    use minicore_host_runtime::model::{WebSearchAction, WebSearchPhase, WebSearchSource};

    let mut script = Script::new();
    let done_search = json!({
        "type":"web_search_call","id":"ws_1","status":"completed",
        "action":{"type":"search","queries":["rust 2024","ratatui"]}
    });
    let final_search = json!({
        "type":"web_search_call","id":"ws_1","status":"completed",
        "action":{"type":"search","queries":["rust 2024","ratatui"],
                  "sources":[{"type":"url","url":"https://doc.rust-lang.org"}]}
    });
    let open_page = json!({
        "type":"web_search_call","id":"ws_2","status":"completed",
        "action":{"type":"open_page","url":"https://doc.rust-lang.org"}
    });
    let find_in_page = json!({
        "type":"web_search_call","id":"ws_3","status":"incomplete",
        "action":{"type":"find_in_page","url":"https://doc.rust-lang.org","pattern":"edition"}
    });
    let failed_search = json!({
        "type":"web_search_call","id":"ws_4","status":"failed"
    });
    script.events.extend([
        json!({"type":"response.output_item.added","output_index":0,
               "item":{"type":"web_search_call","id":"ws_1","status":"in_progress"}}),
        json!({"type":"response.web_search_call.searching","output_index":0,"item_id":"ws_1"}),
        json!({"type":"response.output_item.done","output_index":0,"item":done_search}),
        json!({"type":"response.output_item.added","output_index":1,
               "item":{"type":"web_search_call","id":"ws_2","status":"searching"}}),
        json!({"type":"response.output_item.done","output_index":1,"item":open_page}),
        json!({"type":"response.output_item.added","output_index":2,
               "item":{"type":"web_search_call","id":"ws_3","status":"in_progress"}}),
        json!({"type":"response.output_item.done","output_index":2,"item":find_in_page}),
        json!({"type":"response.output_item.added","output_index":3,
               "item":{"type":"web_search_call","id":"ws_4","status":"in_progress"}}),
        json!({"type":"response.output_item.done","output_index":3,"item":failed_search}),
    ]);
    script
        .output
        .extend([final_search, open_page, find_in_page, failed_search]);
    script.message("msg_after", Some("final_answer"), &["Synthesized."]);
    script.finish(None);

    let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
    let model = provider_with_search(&fixture.endpoint, "fixture-responses-model", Some(true));
    let mut updates = Vec::new();
    let report = ModelDriver::new(
        model.as_ref(),
        ModelDriverConfig::new(Duration::from_secs(5), 1, Duration::from_millis(1)),
    )
    .unwrap()
    .call(
        request(false),
        ModelCallParams {
            loop_id: LoopId::new().unwrap(),
            request_index: 0,
            cancellation: CancellationToken::new(),
            deadline: None,
            session_id: None,
            prior_tool_call_ids: None,
        },
        &mut |event| {
            if let ModelCallEvent::WebSearchUpdate(call) = event {
                updates.push(call);
            }
        },
    )
    .await;
    let response = answer(&report);
    assert_eq!(response.finish_reason(), ModelFinishReason::Stop);
    // Final enrichment for ws_1 arrives before Finish with sources attached.
    let ws1_updates: Vec<_> = updates.iter().filter(|c| c.id() == "ws_1").collect();
    assert_eq!(ws1_updates.len(), 4);
    assert_eq!(
        ws1_updates.last().unwrap().action(),
        Some(&WebSearchAction::Search {
            query: None,
            queries: vec!["rust 2024".into(), "ratatui".into()],
            sources: vec![WebSearchSource::Url {
                url: "https://doc.rust-lang.org".into(),
            }],
        })
    );
    let parts = response.parts();
    assert_eq!(parts.len(), 5);
    assert_eq!(
        parts[0].as_web_search().unwrap().action(),
        ws1_updates.last().unwrap().action()
    );
    assert_eq!(
        parts[1].as_web_search().unwrap().action(),
        Some(&WebSearchAction::OpenPage {
            url: Some("https://doc.rust-lang.org".into()),
        })
    );
    assert_eq!(
        parts[2].as_web_search().unwrap().phase(),
        WebSearchPhase::Incomplete
    );
    assert_eq!(
        parts[2].as_web_search().unwrap().action(),
        Some(&WebSearchAction::FindInPage {
            pattern: "edition".into(),
            url: Some("https://doc.rust-lang.org".into()),
        })
    );
    assert_eq!(
        parts[3].as_web_search().unwrap().phase(),
        WebSearchPhase::Failed
    );
    assert!(matches!(&parts[4], AssistantPart::Text(text) if text.as_ref() == "Synthesized."));
    let _ = fixture.finish().await;
}

#[tokio::test]
async fn responses_accepts_extended_and_indexless_output_text_annotations() {
    let mut script = Script::new();
    let file_citation = json!({
        "type": "file_citation",
        "file_id": "file_abc123",
        "filename": "report.pdf",
        "index": 4
    });
    let untitled_url = json!({
        "type": "url_citation",
        "url": "https://example.com/spec",
        "start_index": 0,
        "end_index": 4
    });
    script.message("msg_ann", Some("final_answer"), &["Spec"]);
    let text_done = script
        .events
        .iter()
        .position(|event| event["type"] == "response.output_text.done")
        .unwrap();
    script.events.insert(
        text_done,
        json!({
            "type": "response.output_text.annotation.added",
            "output_index": 0,
            "item_id": "msg_ann",
            "content_index": 0,
            "annotation_index": 0,
            "annotation": file_citation
        }),
    );
    script.events.insert(
        text_done + 1,
        json!({
            "type": "response.output_text.annotation.added",
            "output_index": 0,
            "item_id": "msg_ann",
            "content_index": 0,
            "annotation": untitled_url
        }),
    );
    let expected = json!([file_citation, untitled_url]);
    for event in &mut script.events {
        match event["type"].as_str() {
            Some("response.content_part.done") => {
                event["part"]["annotations"] = expected.clone();
            }
            Some("response.output_item.done") if event["output_index"] == 0 => {
                event["item"]["content"][0]["annotations"] = expected.clone();
            }
            _ => {}
        }
    }
    script.output[0]["content"][0]["annotations"] = expected.clone();
    script.finish(None);

    let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
    let model = provider(&fixture.endpoint);
    let report = call(model.as_ref(), request(false)).await;
    let response = answer(&report);
    assert_eq!(response.finish_reason(), ModelFinishReason::Stop);
    let replay = response.provider_replay().unwrap().payload();
    assert_eq!(
        replay["items"][0]["item"]["content"][0]["annotations"],
        expected
    );
    let _ = fixture.finish().await;
}

#[tokio::test]
async fn hosted_search_tolerates_duplicate_progress_unknown_action_and_unknown_source() {
    use minicore_host_runtime::model::{WebSearchAction, WebSearchPhase, WebSearchSource};

    let mut script = Script::new();
    let unknown_action = json!({
        "type": "web_search_call",
        "id": "ws_unknown_action",
        "status": "completed",
        "action": {"type": "future_search", "extra": true}
    });
    let mixed_sources = json!({
        "type": "web_search_call",
        "id": "ws_mixed_sources",
        "status": "completed",
        "action": {
            "type": "search",
            "query": "rust",
            "sources": [
                {"type": "url", "url": "https://example.org/valid"},
                {"type": "future_source", "id": "ignored"}
            ]
        }
    });
    script.events.extend([
        json!({"type":"response.output_item.added","output_index":0,
               "item":{"type":"web_search_call","id":"ws_unknown_action","status":"in_progress"}}),
        json!({"type":"response.web_search_call.searching","output_index":0,"item_id":"ws_unknown_action"}),
        json!({"type":"response.web_search_call.searching","output_index":0,"item_id":"ws_unknown_action"}),
        json!({"type":"response.web_search_call.in_progress","output_index":0,"item_id":"ws_unknown_action"}),
        json!({"type":"response.output_item.done","output_index":0,"item":unknown_action}),
        // Omit output_item.added for the second search item.
        json!({"type":"response.output_item.done","output_index":3,"item":mixed_sources}),
    ]);
    script.output.extend([unknown_action, mixed_sources]);
    script.finish(None);

    let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
    let model = provider_with_search(&fixture.endpoint, "fixture-responses-model", Some(true));
    let report = call(model.as_ref(), request(false)).await;
    let response = answer(&report);
    assert_eq!(response.finish_reason(), ModelFinishReason::Stop);
    let parts = response.parts();
    assert_eq!(parts.len(), 2);
    let first = parts[0].as_web_search().unwrap();
    assert_eq!(first.phase(), WebSearchPhase::Completed);
    assert_eq!(first.action(), None);
    let second = parts[1].as_web_search().unwrap();
    assert_eq!(second.phase(), WebSearchPhase::Completed);
    assert_eq!(
        second.action(),
        Some(&WebSearchAction::Search {
            query: Some("rust".into()),
            queries: vec![],
            sources: vec![WebSearchSource::Url {
                url: "https://example.org/valid".into(),
            }],
        })
    );
    let _ = fixture.finish().await;
}
