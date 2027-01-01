//! Real Host/Runtime/provider composition with loopback SSE and WebSocket handshakes.
//! These tests do not contact a live provider or execute a TUI.
use crate::support::resources as support;

use minicore_host_core::runtime_resources::HostResourceBuilder;
use minicore_host_core::*;
use minicore_host_protocol::*;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use support::*;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

fn response(id: &str, text: &str) -> String {
    let item_id = format!("msg_{id}");
    let response_id = format!("resp_{id}");
    let part = json!({"type":"output_text", "text":text});
    let item = json!({
        "type":"message", "id":item_id, "role":"assistant",
        "status":"completed", "phase":"final_answer", "content":[part]
    });
    let output_tokens = ((text.len() as u64) / 4).max(18);
    let input_tokens = ((text.len() as u64) / 2).max(41);
    let frames = [
        json!({"type":"response.created", "response":{"id":response_id,"status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.added", "output_index":0, "item":{"type":"message","id":item_id,"role":"assistant","status":"in_progress","phase":"final_answer","content":[]}}),
        json!({"type":"response.content_part.added", "output_index":0,"item_id":item_id,"content_index":0,"part":{"type":"output_text","text":""}}),
        json!({"type":"response.output_text.delta", "output_index":0,"item_id":item_id,"content_index":0,"delta":text}),
        json!({"type":"response.output_text.done", "output_index":0,"item_id":item_id,"content_index":0,"text":text}),
        json!({"type":"response.content_part.done", "output_index":0,"item_id":item_id,"content_index":0,"part":part}),
        json!({"type":"response.output_item.done", "output_index":0,"item":item}),
        json!({"type":"response.completed", "response":{"id":response_id,"status":"completed","output":[item],"usage":{"input_tokens":input_tokens,"output_tokens":output_tokens,"total_tokens":input_tokens + output_tokens}}}),
    ];
    frames
        .into_iter()
        .enumerate()
        .map(|(sequence, mut frame)| {
            frame["sequence_number"] = json!(sequence);
            format!("data: {frame}\n\n")
        })
        .collect()
}

fn tool_calls_response(id: &str, calls: &[(&str, &str, Value)], summary: Option<&str>) -> String {
    let response_id = format!("resp_{id}");
    let mut frames = vec![json!({
        "type":"response.created",
        "response":{"id":response_id,"status":"in_progress","output":[]}
    })];
    let mut outputs = Vec::new();
    if let Some(summary) = summary {
        let reasoning = json!({
            "type":"reasoning", "id":"rs_fixture", "status":"completed",
            "summary":[{"type":"summary_text","text":summary}],
            "encrypted_content":"fixture-ciphertext"
        });
        frames.push(json!({"type":"response.output_item.added", "output_index":0, "item":{"type":"reasoning","id":"rs_fixture","summary":[]}}));
        frames
            .push(json!({"type":"response.output_item.done", "output_index":0, "item":reasoning}));
        outputs.push(reasoning);
    }
    for (call_id, name, args) in calls {
        let index = outputs.len();
        let item_id = format!("fc_{id}_{index}");
        let args_str = args.to_string();
        let in_progress = json!({
            "type":"function_call",
            "id":item_id,
            "call_id":call_id,
            "name":name,
            "arguments":"",
            "status":"in_progress"
        });
        let completed = json!({
            "type":"function_call",
            "id":item_id,
            "call_id":call_id,
            "name":name,
            "arguments":args_str,
            "status":"completed"
        });
        frames.push(
            json!({"type":"response.output_item.added", "output_index":index, "item":in_progress}),
        );
        frames.push(json!({"type":"response.function_call_arguments.delta", "output_index":index, "item_id":item_id, "delta":args_str}));
        frames.push(json!({"type":"response.function_call_arguments.done", "output_index":index, "item_id":item_id, "arguments":args_str}));
        frames.push(
            json!({"type":"response.output_item.done", "output_index":index, "item":completed}),
        );
        outputs.push(completed);
    }
    frames.push(json!({
        "type":"response.completed",
        "response":{
            "id":response_id,
            "status":"completed",
            "output":outputs,
            "usage":{"input_tokens":120,"output_tokens":60,"total_tokens":180}
        }
    }));
    frames
        .into_iter()
        .enumerate()
        .map(|(sequence, mut frame)| {
            frame["sequence_number"] = json!(sequence);
            format!("data: {frame}\n\n")
        })
        .collect()
}

fn responses_config(endpoint: &str) -> HostConfig {
    let mut config = config(endpoint);
    config.providers.get_mut("fixture").unwrap().api = ProviderApi::Responses;
    config.tools.clear();
    config
}

fn assert_responses_request(request: &Value) {
    assert_eq!(request["stream"], true);
    assert_eq!(request["store"], false);
    assert!(request["input"].is_array());
    assert!(request.get("messages").is_none());
    assert!(request.get("previous_response_id").is_none());
    assert!(
        request["include"]
            .as_array()
            .unwrap()
            .contains(&json!("reasoning.encrypted_content"))
    );
}

#[tokio::test]
async fn model_sse_overrides_provider_wss_and_completes_turn() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = responses_config(&format!("http://{}/v1", listener.local_addr().unwrap()));
    config.providers.get_mut("fixture").unwrap().stream = Some(ResponsesStream::Wss);
    config.models[0].stream = Some(ResponsesStream::Sse);
    let builder = HostResourceBuilder::builtins().unwrap();
    let host = Host::memory_configured(prepare(&builder, config).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, vec![], None).await;
    send(&host, &caller, &target, "use SSE");
    tokio::time::timeout(Duration::from_secs(10), async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let captured = http_server::http::read_request(&mut socket).await;
        assert!(captured.head.starts_with("POST /v1/responses "));
        assert_responses_request(&captured.body);
        http_server::http::write_sse(&mut socket, &response("sse", "done")).await;
    })
    .await
    .unwrap();
    assert_eq!(
        settled(&host, &caller, &target, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );
}

#[tokio::test]
async fn model_wss_overrides_default_sse_and_requests_websocket_upgrade() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = responses_config(&format!("http://{}/v1", listener.local_addr().unwrap()));
    config.models[0].stream = Some(ResponsesStream::Wss);
    config.model_retries = 0;
    let builder = HostResourceBuilder::builtins().unwrap();
    let host = Host::memory_configured(prepare(&builder, config).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, vec![], None).await;
    send(&host, &caller, &target, "use WebSocket");
    tokio::time::timeout(Duration::from_secs(10), async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut lines = BufReader::new(&mut socket).lines();
        let request = lines.next_line().await.unwrap().unwrap();
        assert!(request.starts_with("GET /v1/responses "));
        let mut upgrade = false;
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            if line.is_empty() {
                break;
            }
            upgrade |= line.eq_ignore_ascii_case("upgrade: websocket");
        }
        assert!(upgrade);
        // End the probe at the handshake without implementing a WebSocket server.
        socket
            .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
    })
    .await
    .unwrap();
    assert_eq!(
        settled(&host, &caller, &target, 1).await[0].outcome,
        Some(TurnOutcome::Failed)
    );
}

#[tokio::test]
async fn responses_selection_reaches_ordinary_and_manual_compaction_requests() {
    manual_compaction_with_tools(&[]).await;
}

#[tokio::test]
async fn manual_compaction_with_default_tool_order_completes_and_continues() {
    manual_compaction_with_tools(&["read", "write", "edit", "bash"]).await;
}

async fn manual_compact(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> CompactionActivity {
    host.session_compact(
        caller,
        CompactRequest {
            target: target.session_id.clone().into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    let mut states = host
        .session_states(caller, &SessionTarget::from(target))
        .unwrap();
    let activity = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state = states.snapshot().unwrap().data;
            let ongoing = state
                .owned_work
                .compaction
                .as_ref()
                .is_some_and(|work| !work.state.finished());
            if !ongoing
                && let Some(activity) = host
                    .session_context(caller, &SessionTarget::from(target))
                    .await
                    .unwrap()
                    .data
                    .compaction
                && activity.state.finished()
            {
                break activity;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(
        matches!(
            activity.state,
            CompactionState::Finished {
                result: CompactionOutcome::Compacted { .. }
            }
        ),
        "{activity:?}"
    );
    activity
}

async fn manual_compaction_with_tools(names: &[&str]) {
    let mut expected = names.to_vec();
    expected.push("find_history");
    expected.sort_unstable();
    let assert_tools = |request: &Value| {
        assert_eq!(
            request["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| tool["name"].as_str().unwrap())
                .collect::<Vec<_>>(),
            expected
        );
    };
    let directory = tempfile::tempdir().unwrap();
    let mut server = Server::start(vec![
        (
            response("first", &"first historical answer ".repeat(150)),
            None,
        ),
        (
            response("second", &"recent historical answer ".repeat(170)),
            None,
        ),
        (response("summary", "A concise fixture summary."), None),
        (response("third", "Answer after compaction"), None),
    ])
    .await;
    // The fixture deliberately uses a /chat/completions path: only `api`
    // selects the protocol, not a URL suffix.
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut config = responses_config(&server.endpoint);
    config.models[0].context_window = 4096;
    config.tools = selection(names);
    let host = Host::memory_configured(prepare(&builder, config).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut creation = request(selection(names), workspace(directory.path()));
    creation.config.session_defaults.execution.compaction = CompactionSettings {
        enabled: false,
        trigger_percent: 50,
        target_percent: 20,
    };
    let receipt = host.create_agent_async(&caller, creation).await.unwrap();
    let target = SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    };
    for index in 0..2 {
        send(
            &host,
            &caller,
            &target,
            &format!("task {index} {}", "recorded task ".repeat(100)),
        );
        let ordinary = server.request().await;
        assert_responses_request(&ordinary);
        assert_tools(&ordinary);
        let turns = settled(&host, &caller, &target, index + 1).await;
        assert!(
            turns
                .iter()
                .all(|turn| turn.outcome == Some(TurnOutcome::Completed)),
            "{turns:?}"
        );
    }
    let original = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    let activity = manual_compact(&host, &caller, &target).await;
    let utility = server.request().await;
    assert_responses_request(&utility);
    assert!(utility.get("tools").is_none());
    assert!(
        utility
            .to_string()
            .contains("Summarize historical conversation data")
    );
    assert_eq!(activity.utility_usage.len(), 1);
    assert!(activity.utility_usage[0].completed);
    let current = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    assert_eq!(
        current
            .iter()
            .filter(|row| matches!(row.item, HistoryItemData::TurnFinished { .. }))
            .count(),
        2
    );
    assert_eq!(current.len(), original.len() + 1);
    assert_eq!(
        serde_json::to_value(&current[..original.len()]).unwrap(),
        serde_json::to_value(&original).unwrap()
    );
    assert!(matches!(
        current.last().unwrap().item,
        HistoryItemData::Compaction { .. }
    ));
    send(&host, &caller, &target, "continue after summary");
    let next = server.request().await;
    assert_responses_request(&next);
    assert!(next.to_string().contains("A concise fixture summary."));
    assert_tools(&next);
    let turns = settled(&host, &caller, &target, 3).await;
    assert!(
        turns
            .iter()
            .all(|turn| turn.outcome == Some(TurnOutcome::Completed))
    );
}

#[tokio::test]
async fn reload_selects_responses_for_new_bindings_and_keeps_an_accepted_chat_turn() {
    let gate = Arc::new(Semaphore::new(0));
    let mut chat = Server::start(vec![(answer("original Chat binding"), Some(gate.clone()))]).await;
    let mut responses =
        Server::start(vec![(response("reload", "new Responses binding"), None)]).await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut original = config(&chat.endpoint);
    original.tools.clear();
    let host = Host::memory_configured(prepare(&builder, original).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let existing = create(&host, &caller, vec![], None).await;
    send(&host, &caller, &existing, "keep original binding");
    let original_request = chat.request().await;
    assert!(original_request["messages"].is_array());
    assert!(original_request.get("input").is_none());
    let candidate = prepare(&builder, responses_config(&responses.endpoint)).await;
    assert_eq!(
        host.reload_configuration(&caller, 0, candidate)
            .await
            .unwrap(),
        HostReloadResult::Applied {
            config_revision: 1,
            agents: Vec::new()
        }
    );
    let next = create(&host, &caller, vec![], None).await;
    send(&host, &caller, &next, "use configured Responses protocol");
    assert_responses_request(&responses.request().await);
    assert_eq!(
        settled(&host, &caller, &next, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );
    gate.add_permits(1);
    assert_eq!(
        settled(&host, &caller, &existing, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );
}

fn with_chat_model(mut host_config: HostConfig, endpoint: &str) -> HostConfig {
    host_config.providers.insert(
        "chat-fixture".into(),
        ProviderSettings {
            baseurl: baseurl(endpoint),
            api: ProviderApi::ChatCompletions,
            api_key_env: "TASK042_CHAT_KEY".into(),
            stream: None,
            request_timeout_ms: None,
            network: None,
            headers: Vec::new(),
        },
    );
    let mut chat_model = host_config.models[0].clone();
    chat_model.model = "chat-model".parse().unwrap();
    chat_model.provider = "chat-fixture".into();
    chat_model.web_search = None;
    host_config.models.push(chat_model);
    host_config
}

#[tokio::test]
async fn switching_responses_to_chat_preserves_tools_and_text_but_not_display_reasoning() {
    responses_history(ReplayCase::Ordinary).await;
}

#[tokio::test]
async fn responses_to_chat_manual_compaction_omits_private_reasoning() {
    responses_history(ReplayCase::Manual).await;
}

#[tokio::test]
async fn responses_to_chat_automatic_compaction_omits_private_reasoning() {
    responses_history(ReplayCase::Automatic).await;
}

#[tokio::test]
async fn same_origin_manual_compaction_keeps_display_reasoning_without_ciphertext() {
    responses_history(ReplayCase::SameOrigin).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplayCase {
    Ordinary,
    Manual,
    Automatic,
    SameOrigin,
}

async fn responses_history(case: ReplayCase) {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("file"), "portable tool result").unwrap();
    let summary = "Responses-only display summary";
    // Provide enough reported usage for a same-model usage anchor to keep
    // the latest answer in the tail and put the tool exchange in the summary.
    let answer_text = if case == ReplayCase::SameOrigin {
        "portable answer ".repeat(150)
    } else {
        "portable answer".into()
    };
    let mut responses = Server::start(vec![
        (
            tool_calls_response(
                "inspect",
                &[("call_read", "read", json!({"path":"file"}))],
                Some(summary),
            ),
            None,
        ),
        (response("read", &answer_text), None),
        (response("compact", "condensed answer"), None),
    ])
    .await;
    let mut chat = Server::start(vec![(answer("continued"), None), (answer("done"), None)]).await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut config = with_chat_model(responses_config(&responses.endpoint), &chat.endpoint);
    config.models[1].context_window = 8192;
    if case == ReplayCase::SameOrigin {
        config.models[0].context_window = 8192;
    }
    config.tools = selection(&["read"]);
    let host = Host::memory_configured(prepare(&builder, config).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut creation = request(selection(&["read"]), workspace(directory.path()));
    creation.config.session_defaults.execution.compaction = CompactionSettings {
        enabled: case == ReplayCase::Automatic,
        trigger_percent: 10,
        target_percent: 1,
    };
    let receipt = host.create_agent_async(&caller, creation).await.unwrap();
    let target = SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    };
    send(&host, &caller, &target, &"inspect file ".repeat(400));
    assert_responses_request(&responses.request().await);
    let continuation = responses.request().await;
    assert_responses_request(&continuation);
    assert!(continuation["input"].to_string().contains(summary));
    assert_eq!(
        settled(&host, &caller, &target, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );
    let history = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    assert!(history.iter().any(|row| {
        let HistoryItemData::Assistant { response } = &row.item else {
            return false;
        };
        response.content.iter().any(|part| matches!(part,
            minicore_host_runtime::model::AssistantPart::Reasoning(value) if value.text() == Some(summary)))
    }));

    if case == ReplayCase::SameOrigin {
        manual_compact(&host, &caller, &target).await;
        let wire = responses.request().await.to_string();
        assert!(wire.contains("historical_exchanges"));
        assert!(wire.contains(summary));
        assert!(!wire.contains("fixture-ciphertext"));
        return;
    }
    host.session_update(
        &caller,
        SessionUpdateRequest {
            target: (&target).into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            expected_config_revision: 0,
            changes: SessionUpdateChanges {
                config: SessionConfigPatch {
                    model: Some("chat-model".parse().unwrap()),
                    ..Default::default()
                },
                ..Default::default()
            },
        },
    )
    .await
    .unwrap();
    if case == ReplayCase::Manual {
        manual_compact(&host, &caller, &target).await;
    } else {
        send(&host, &caller, &target, "continue on chat");
    }
    let body = chat.request().await;
    let wire = body.to_string();
    for forbidden in ["reasoning_content", summary, "fixture-ciphertext"] {
        assert!(
            !wire.contains(forbidden),
            "unexpected {forbidden} in Chat request"
        );
    }
    if case != ReplayCase::Ordinary {
        assert!(wire.contains("historical_exchanges"));
        assert!(wire.contains("call_read") && wire.contains("portable tool result"));
        if case == ReplayCase::Automatic {
            let rebuilt = chat.request().await.to_string();
            assert!(rebuilt.contains("continued"));
            assert!(!rebuilt.contains(summary) && !rebuilt.contains("fixture-ciphertext"));
            assert!(
                settled(&host, &caller, &target, 2)
                    .await
                    .iter()
                    .all(|turn| turn.outcome == Some(TurnOutcome::Completed))
            );
        }
        return;
    }
    let messages = body["messages"].as_array().unwrap();
    assert!(
        messages
            .iter()
            .any(|m| m["role"] == "assistant" && m["content"] == "portable answer")
    );
    let call = messages
        .iter()
        .find(|m| m["tool_calls"][0]["id"] == "call_read")
        .unwrap();
    assert_eq!(call["tool_calls"][0]["function"]["name"], "read");
    assert!(messages.iter().any(|m| {
        m["role"] == "tool"
            && m["tool_call_id"] == "call_read"
            && m["content"]
                .as_str()
                .unwrap()
                .contains("portable tool result")
    }));
    assert!(
        settled(&host, &caller, &target, 2)
            .await
            .iter()
            .all(|turn| turn.outcome == Some(TurnOutcome::Completed))
    );
}

#[tokio::test]
async fn subagent_inherits_web_search_on_responses_overrides_and_omits_on_chat() {
    let mut responses_server = Server::start(vec![
        (
            tool_calls_response(
                "spawn",
                &[
                    (
                        "call-inherit",
                        "agent",
                        json!({
                            "action": "create",
                            "alias": "search-inherited",
                            "text": "search web with inherited mode"
                        }),
                    ),
                    (
                        "call-chat",
                        "agent",
                        json!({
                            "action": "create",
                            "alias": "chat-child",
                            "model": "chat-model",
                            "text": "work on chat completions model"
                        }),
                    ),
                ],
                None,
            ),
            None,
        ),
        (response("r2", "ok"), None),
        (response("r3", "ok"), None),
        (response("r4", "ok"), None),
        (response("r5", "ok"), None),
    ])
    .await;
    let mut chat_server = Server::start(vec![(answer("chat child completed"), None)]).await;

    let builder = HostResourceBuilder::builtins().unwrap();
    let mut host_config = with_chat_model(
        responses_config(&responses_server.endpoint),
        &chat_server.endpoint,
    );
    host_config.tools = selection(&["agent"]);

    let host = Host::memory_configured(prepare(&builder, host_config).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();

    let mut creation = request(selection(&["agent"]), None);
    creation.config.session_defaults.web_search = Some(WebSearchMode::Live);
    let created = host.create_agent_async(&caller, creation).await.unwrap();
    let parent = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };

    send(&host, &caller, &parent, "dispatch two subagents");
    // 1. Parent request itself includes web_search.
    let parent_req = responses_server.request().await;
    assert_responses_request(&parent_req);
    assert!(
        parent_req["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["type"] == "web_search"),
        "parent Responses request must include hosted web_search"
    );

    // 2. Chat child arrives cleanly on chat_server without failing Responses-only web_search validation!
    let chat_child_req = chat_server.request().await;
    assert!(chat_child_req["messages"].is_array());
    assert!(
        chat_child_req
            .to_string()
            .contains("work on chat completions model")
    );

    // 3. Collect the next 2 Responses requests (inherited Responses child + parent step 2).
    let mut inherited_req = None;
    for _ in 0..2 {
        let req = responses_server.request().await;
        if req.to_string().contains("search web with inherited mode") {
            inherited_req = Some(req);
        }
    }
    let inherited_req = inherited_req.expect("inherited web_search child request");

    assert!(
        inherited_req["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["type"] == "web_search"),
        "subagent must inherit caller web_search=live on Responses model: {inherited_req}"
    );
}

/// Ordinary operator delegation and an extension's native reverse delegation
/// reach this same resource-preparation path.
#[tokio::test]
async fn delegated_model_override_respects_web_search_off_and_rejects_active_search() {
    let mut responses =
        Server::start(vec![(response("default", "ordinary follow-up"), None)]).await;
    let mut chat = Server::start(vec![(answer("override complete"), None)]).await;
    let config = with_chat_model(responses_config(&responses.endpoint), &chat.endpoint);
    let builder = HostResourceBuilder::builtins().unwrap();
    let host = Host::memory_configured(prepare(&builder, config).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    for mode in [
        WebSearchMode::Off,
        WebSearchMode::Live,
        WebSearchMode::Cached,
    ] {
        let mut create = request(vec![], None);
        create.config.session_defaults.web_search = Some(mode);
        let receipt = host.create_agent_async(&caller, create).await.unwrap();
        let target = SessionRef {
            agent_id: receipt.agent_id.unwrap(),
            session_id: receipt.session_id.unwrap(),
        };
        let delegation = host
            .session_delegate(
                &caller,
                SessionDelegateRequest {
                    target: (&target).into(),
                    binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                    message_id: None,
                    text: "delegated to chat override".into(),
                    model: Some("chat-model".parse().unwrap()),
                    reasoning: Some(ReasoningPreference::Auto),
                    allow_delegation: None,
                },
            )
            .unwrap();
        let task_message_id = delegation.result.task_message_id;
        if mode == WebSearchMode::Off {
            let body = chat.request().await;
            assert!(body["messages"].is_array());
            assert!(body.to_string().contains("delegated to chat override"));
            assert!(body.get("web_search").is_none());
        }
        let terminal = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let found = host
                    .session_delegations(
                        &caller,
                        SessionDelegationsRequest {
                            target: None,
                            task_message_id: Some(task_message_id.clone()),
                            operation_id: None,
                        },
                    )
                    .unwrap();
                let Some(DelegationLookupStatus::Found { delegation }) = found.lookup else {
                    panic!("accepted task disappeared");
                };
                if delegation.execution.is_terminal() {
                    break delegation;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let info = host.session_info(&caller, &(&target).into()).unwrap();
        assert_eq!(info.config.web_search, Some(mode));
        assert_eq!(info.config.model.as_str(), "custom/provider/chat");
        if mode == WebSearchMode::Off {
            assert!(matches!(
                terminal.execution,
                DelegationExecutionStatus::Completed { .. }
            ));
            send(&host, &caller, &target, "ordinary default after override");
            let body = responses.request().await;
            assert_responses_request(&body);
            assert!(body.to_string().contains("ordinary default after override"));
            assert!(
                !body["tools"]
                    .as_array()
                    .is_some_and(|tools| tools.iter().any(|tool| tool["type"] == "web_search"))
            );
            assert_eq!(
                settled(&host, &caller, &target, 2).await[1].outcome,
                Some(TurnOutcome::Completed)
            );
        } else {
            assert!(matches!(
                terminal.execution,
                DelegationExecutionStatus::NotExecuted {}
            ));
            assert_eq!(
                terminal.fault.as_ref().and_then(Fault::kind),
                Some(FaultKind::SessionConfigInvalid)
            );
        }
    }
}
