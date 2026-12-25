//! Scripted loopback TCP fixtures exercising the production Responses adapter
//! and real Runtime driver. These tests do not call a live model service.

#[path = "responses_runtime/hosted_search.rs"]
mod hosted_search;
#[path = "responses_runtime/metadata.rs"]
mod metadata;
#[path = "responses_runtime/reasoning_boundaries.rs"]
mod reasoning_boundaries;
#[path = "responses_runtime/websocket.rs"]
mod websocket;
use crate::support;

use std::{
    collections::BTreeSet,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::StreamExt;
use minicore_host_provider::{OpenAiResponsesConfig, OpenAiResponsesModel, SecretApiKey};
use minicore_host_runtime::{
    LoopId,
    model::{
        AssistantPart, DeliveryState, Model, ModelCallContext, ModelCallEvent, ModelCallParams,
        ModelCallReport, ModelDescriptor, ModelDriver, ModelDriverConfig, ModelErrorKind,
        ModelEvent, ModelFinishReason, ModelLimits, ModelMessage, ModelRequest, ModelResponse,
        ProviderReplay, ReasoningPreference, RetryHint,
    },
    tools::{ToolOutput, ToolResultOutcome, ToolSpec},
};
use serde_json::{Value, json};
use support::{Fixture, Reply};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

fn provider(endpoint: &str) -> Arc<OpenAiResponsesModel> {
    provider_for_model(endpoint, "fixture-responses-model")
}

fn provider_for_model(endpoint: &str, model: &str) -> Arc<OpenAiResponsesModel> {
    provider_with_search(endpoint, model, None)
}

fn provider_with_search(
    endpoint: &str,
    model: &str,
    web_search: Option<bool>,
) -> Arc<OpenAiResponsesModel> {
    let config = provider_config(endpoint, model, web_search);
    Arc::new(
        OpenAiResponsesModel::new(config, SecretApiKey::new("fixture-not-a-real-key").unwrap())
            .unwrap(),
    )
}

fn provider_config(endpoint: &str, model: &str, web_search: Option<bool>) -> OpenAiResponsesConfig {
    let descriptor = ModelDescriptor::new(
        "fixture/responses".parse().unwrap(),
        128_000,
        BTreeSet::from([
            ReasoningPreference::Auto,
            ReasoningPreference::High,
            ReasoningPreference::Max,
        ]),
        true,
    )
    .unwrap();
    let mut config = OpenAiResponsesConfig::new(
        endpoint.replace("/chat/completions", "/responses"),
        model,
        descriptor,
    );
    config.web_search = web_search;
    config
}

fn specs() -> Vec<ToolSpec> {
    vec![
        ToolSpec::new(
            "echo".parse().unwrap(),
            "Echo declared input",
            json!({"type":"object","properties":{"value":{"type":"string"}}}),
        )
        .unwrap(),
    ]
}

fn request(tools: bool) -> ModelRequest {
    ModelRequest::new(
        vec![
            ModelMessage::system("Role instructions").unwrap(),
            ModelMessage::user("fixture input").unwrap(),
        ],
        if tools { specs() } else { vec![] },
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap()
}

async fn call(model: &dyn Model, request: ModelRequest) -> ModelCallReport {
    call_with_attempts(
        model,
        request,
        CancellationToken::new(),
        Duration::from_secs(5),
        1,
    )
    .await
}

async fn call_retrying(model: &dyn Model, request: ModelRequest) -> ModelCallReport {
    call_with_attempts(
        model,
        request,
        CancellationToken::new(),
        Duration::from_secs(5),
        3,
    )
    .await
}

async fn call_with(
    model: &dyn Model,
    request: ModelRequest,
    cancellation: CancellationToken,
    timeout: Duration,
) -> ModelCallReport {
    call_with_attempts(model, request, cancellation, timeout, 1).await
}

async fn call_with_attempts(
    model: &dyn Model,
    request: ModelRequest,
    cancellation: CancellationToken,
    timeout: Duration,
    attempts: u8,
) -> ModelCallReport {
    ModelDriver::new(
        model,
        ModelDriverConfig::new(timeout, attempts, Duration::from_millis(1)),
    )
    .unwrap()
    .call(
        request,
        ModelCallParams {
            loop_id: LoopId::new().unwrap(),
            request_index: 0,
            cancellation,
            deadline: None,
            session_id: None,
            prior_tool_call_ids: None,
        },
        &mut |_| {},
    )
    .await
}

fn answer(report: &ModelCallReport) -> &ModelResponse {
    report.outcome.as_ref().unwrap()
}

fn body(events: &[Value]) -> String {
    events
        .iter()
        .enumerate()
        .map(|(sequence, value)| {
            let mut value = value.clone();
            value["sequence_number"] = json!(sequence);
            if let Some(kind) = value["type"].as_str() {
                format!("event: {kind}\r\ndata: {value}\r\n\r\n")
            } else {
                format!("data: {value}\r\n\r\n")
            }
        })
        .collect()
}

#[derive(Default)]
struct Script {
    events: Vec<Value>,
    output: Vec<Value>,
}

impl Script {
    fn new() -> Self {
        Self {
            events: vec![
                json!({"type":"response.created","response":{"id":"resp_fixture","status":"in_progress","output":[]}}),
            ],
            output: vec![],
        }
    }
    fn message(&mut self, id: &str, phase: Option<&str>, deltas: &[&str]) {
        let index = self.output.len();
        let text = deltas.concat();
        let mut added = json!({"type":"message","id":id,"role":"assistant","status":"in_progress","content":[]});
        if let Some(phase) = phase {
            added["phase"] = json!(phase);
        }
        self.events
            .push(json!({"type":"response.output_item.added","output_index":index,"item":added}));
        self.events.push(json!({"type":"response.content_part.added","output_index":index,"item_id":id,"content_index":0,"part":{"type":"output_text","text":""}}));
        for delta in deltas {
            self.events.push(json!({"type":"response.output_text.delta","output_index":index,"item_id":id,"content_index":0,"delta":delta}));
        }
        self.events.push(json!({"type":"response.output_text.done","output_index":index,"item_id":id,"content_index":0,"text":text}));
        let part = json!({"type":"output_text","text":text});
        self.events.push(json!({"type":"response.content_part.done","output_index":index,"item_id":id,"content_index":0,"part":part}));
        let mut item = json!({"type":"message","id":id,"role":"assistant","status":"completed","content":[part]});
        if let Some(phase) = phase {
            item["phase"] = json!(phase);
        }
        self.events
            .push(json!({"type":"response.output_item.done","output_index":index,"item":item}));
        self.output.push(item);
    }
    fn reasoning(&mut self, streamed: bool) {
        let index = self.output.len();
        self.events.push(json!({"type":"response.output_item.added","output_index":index,"item":{"type":"reasoning","id":"rs_original","summary":[],"encrypted_content":"provisional-cipher"}}));
        if streamed {
            self.events.push(json!({"type":"response.reasoning_summary_part.added","output_index":index,"item_id":"rs_original","summary_index":0,"part":{"type":"summary_text","text":""}}));
            for delta in ["Consider ", "🐈"] {
                self.events.push(json!({"type":"response.reasoning_summary_text.delta","output_index":index,"item_id":"rs_original","summary_index":0,"delta":delta}));
            }
            self.events.push(json!({"type":"response.reasoning_summary_text.done","output_index":index,"item_id":"rs_original","summary_index":0,"text":"Consider 🐈"}));
            self.events.push(json!({"type":"response.reasoning_summary_part.done","output_index":index,"item_id":"rs_original","summary_index":0,"part":{"type":"summary_text","text":"Consider 🐈"}}));
        }
        let item = json!({"type":"reasoning","id":"rs_original","summary":[{"type":"summary_text","text":"Consider 🐈"}],"encrypted_content":"final-cipher","status":"completed"});
        self.events
            .push(json!({"type":"response.output_item.done","output_index":index,"item":item}));
        self.output.push(item);
    }
    fn add_call(&mut self, id: &str, call_id: &str) -> usize {
        let index = self.output.len();
        let item = json!({"type":"function_call","id":id,"call_id":call_id,"name":"echo","arguments":"","status":"in_progress"});
        self.events
            .push(json!({"type":"response.output_item.added","output_index":index,"item":item}));
        self.output.push(item);
        index
    }
    fn arguments(&mut self, index: usize, delta: &str) {
        self.events.push(json!({"type":"response.function_call_arguments.delta","output_index":index,"item_id":self.output[index]["id"],"delta":delta}));
        let arguments = self.output[index]["arguments"].as_str().unwrap().to_owned() + delta;
        self.output[index]["arguments"] = json!(arguments);
    }
    fn end_call(&mut self, index: usize) {
        self.events.push(json!({"type":"response.function_call_arguments.done","output_index":index,"item_id":self.output[index]["id"],"arguments":self.output[index]["arguments"]}));
        self.output[index]["status"] = json!("completed");
        self.events.push(json!({"type":"response.output_item.done","output_index":index,"item":self.output[index]}));
    }
    fn finish(&mut self, usage: Option<Value>) {
        let mut response = json!({"id":"resp_fixture","status":"completed","output":self.output});
        if let Some(usage) = usage {
            response["usage"] = usage;
        }
        self.events
            .push(json!({"type":"response.completed","response":response}));
    }
    fn body(&self) -> String {
        body(&self.events)
    }
}

fn final_text(text: &str) -> String {
    let mut script = Script::new();
    script.message("msg_final", Some("final_answer"), &[text]);
    script.finish(None);
    script.body()
}

fn replay_message(response: &ModelResponse) -> ModelMessage {
    ModelMessage::assistant_with_provider_replay(
        response.parts().to_vec(),
        response.provider_replay().cloned(),
    )
    .unwrap()
}

#[tokio::test]
async fn streams_text_reasoning_usage_and_stateless_request() {
    let mut script = Script::new();
    script.reasoning(true);
    script.message("msg_original", Some("final_answer"), &["Hello ", "世界"]);
    let usage = json!({"input_tokens":15,"output_tokens":9,"total_tokens":24,"input_tokens_details":{"cached_tokens":2,"cache_write_tokens":1},"output_tokens_details":{"reasoning_tokens":3}});
    script.finish(Some(usage.clone()));
    let fixture = Fixture::start(vec![
        Reply::sse(script.body()),
        Reply::sse(final_text("again")),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let initial = ModelRequest::new(
        request(false).messages().to_vec(),
        vec![],
        ModelLimits::new(None, Some(256)).unwrap(),
        ReasoningPreference::Max,
    )
    .unwrap();
    let report = call(model.as_ref(), initial).await;
    let response = answer(&report);
    assert_eq!(response.finish_reason(), ModelFinishReason::Stop);
    assert!(
        matches!(&response.parts()[0], AssistantPart::Reasoning(value) if value.text() == Some("Consider 🐈"))
    );
    assert!(
        matches!(&response.parts()[1], AssistantPart::Text(value) if value.as_ref() == "Hello 世界")
    );
    let counts = response.usage().unwrap();
    assert_eq!(
        (
            counts.input_tokens(),
            counts.output_tokens(),
            counts.reasoning_tokens(),
            counts.cache_read_tokens(),
            counts.cache_write_tokens(),
            counts.provider_total_tokens()
        ),
        (Some(12), Some(6), Some(3), Some(2), Some(1), Some(24))
    );
    assert_eq!(counts.provider_input_tokens(), Some(15));
    assert_eq!(counts.provider_output_tokens(), Some(9));
    let replay = response.provider_replay().unwrap();
    assert_eq!(replay.payload()["usage"], usage);
    assert_eq!(replay.payload()["items"][1]["item"], script.output[1]);
    assert!(!replay.payload().to_string().contains("provisional-cipher"));
    let next = ModelRequest::new(
        vec![
            ModelMessage::user("fixture input").unwrap(),
            replay_message(response),
            ModelMessage::user("continue").unwrap(),
        ],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(model.as_ref(), next).await.outcome.is_ok());
    let requests = fixture.finish().await;
    assert_eq!(requests.len(), 2);
    assert!(requests[0].head.starts_with("POST /v1/responses HTTP/1.1"));
    let first = &requests[0].body;
    assert_eq!(first["stream"], true);
    assert_eq!(first["store"], false);
    assert_eq!(first["truncation"], "disabled");
    assert_eq!(first["include"], json!(["reasoning.encrypted_content"]));
    assert_eq!(first["reasoning"], json!({"effort":"max","summary":"auto"}));
    assert_eq!(first["max_output_tokens"], 256);
    assert!(first.get("previous_response_id").is_none());
    assert_eq!(first["input"][0]["role"], "system");
    assert!(!first.to_string().contains("fixture-not-a-real-key"));
    let input = &requests[1].body["input"];
    assert_eq!(input[1], script.output[0]);
    assert_eq!(input[2]["id"], "msg_original");
    assert_eq!(input[2]["phase"], "final_answer");
    assert_eq!(input[2]["content"][0]["text"], "Hello 世界");
    assert!(requests[1].body.get("max_output_tokens").is_none());
}

#[tokio::test]
async fn responses_parallel_calls_keep_original_ids_and_runtime_arguments() {
    let mut script = Script::new();
    script.reasoning(false);
    script.message("msg_comment", Some("commentary"), &["Checking"]);
    let a = script.add_call("fc_item_a", "call_original_a");
    let b = script.add_call("fc_item_b", "call_original_b");
    script.arguments(a, "{\"value\":");
    script.arguments(b, "{\"value\":\"second\"}");
    script.arguments(a, "\"🐈\"}");
    script.end_call(b);
    script.end_call(a);
    script.finish(None);
    let fixture = Fixture::start(vec![
        Reply::sse(script.body()),
        Reply::sse(final_text("done")),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let report = call(model.as_ref(), request(true)).await;
    let response = answer(&report);
    assert_eq!(response.finish_reason(), ModelFinishReason::ToolCalls);
    let calls: Vec<_> = response
        .parts()
        .iter()
        .filter_map(AssistantPart::as_tool_call)
        .collect();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].tool_call_id().as_str(), "call_original_a");
    assert_eq!(calls[0].arguments(), &json!({"value":"🐈"}));
    assert_eq!(calls[1].call_index(), 1);
    let mut messages = vec![
        ModelMessage::user("fixture input").unwrap(),
        replay_message(response),
    ];
    for call in calls {
        messages.push(
            ModelMessage::tool_with_outcome(
                call.tool_call_id().clone(),
                ToolOutput::new("scripted tool result").unwrap(),
                ToolResultOutcome::Success,
            )
            .unwrap(),
        );
    }
    assert!(
        call(
            model.as_ref(),
            ModelRequest::new(
                messages,
                specs(),
                ModelLimits::default(),
                ReasoningPreference::Auto
            )
            .unwrap()
        )
        .await
        .outcome
        .is_ok()
    );
    let requests = fixture.finish().await;
    assert_eq!(requests[0].body["tools"][0]["type"], "function");
    assert_eq!(requests[0].body["tools"][0]["strict"], false);
    assert!(requests[0].body["tools"][0].get("function").is_none());
    let input = requests[1].body["input"].as_array().unwrap();
    assert_eq!(input[2]["phase"], "commentary");
    assert_eq!(input[3]["id"], "fc_item_a");
    assert_eq!(input[3]["call_id"], "call_original_a");
    assert_eq!(
        serde_json::from_str::<Value>(input[3]["arguments"].as_str().unwrap()).unwrap(),
        json!({"value":"🐈"})
    );
    assert_eq!(input[5]["type"], "function_call_output");
    assert_eq!(input[5]["call_id"], "call_original_a");
}

#[tokio::test]
async fn responses_replay_preserves_native_text_and_phase_apart_from_normalized_display() {
    let mut script = Script::new();
    script.message("msg_one", Some("commentary"), &["a\r"]);
    script.message("msg_two", Some("final_answer"), &["\nb\t\u{7}🐈"]);
    script.finish(None);
    let fixture = Fixture::start(vec![
        Reply::sse(script.body()),
        Reply::sse(final_text("done")),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let report = call(model.as_ref(), request(false)).await;
    let response = answer(&report);
    assert!(
        matches!(&response.parts()[0],AssistantPart::Text(text) if text.as_ref() == "a\nb\t 🐈")
    );
    let next = ModelRequest::new(
        vec![
            replay_message(response),
            ModelMessage::user("next").unwrap(),
        ],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(model.as_ref(), next).await.outcome.is_ok());
    let requests = fixture.finish().await;
    let input = &requests[1].body["input"];
    assert_eq!(input[0], script.output[0]);
    assert_eq!(input[1], script.output[1]);
    assert_eq!(input[0]["phase"], "commentary");
    assert_eq!(input[1]["phase"], "final_answer");
}

#[tokio::test]
async fn responses_replay_retains_raw_deltas_and_annotations_when_snapshots_omit_content() {
    for empty_content in [false, true] {
        let mut script = Script::new();
        script.message(
            "msg_streamed",
            Some("final_answer"),
            &["raw\r", "\n\t\u{7}🐈"],
        );
        let citation = json!({"type":"file_citation","file_id":"fixture_file","filename":"source.txt","index":0});
        let mut expected = script.output[0].clone();
        expected["content"][0]["annotations"] = json!([citation]);
        let text_done = script
            .events
            .iter()
            .position(|event| event["type"] == "response.output_text.done")
            .unwrap();
        script.events.insert(
            text_done,
            json!({
                "type":"response.output_text.annotation.added", "output_index":0,
                "item_id":"msg_streamed", "content_index":0, "annotation":citation,
            }),
        );
        for event in &mut script.events {
            if event["type"] == "response.output_item.done" {
                event["item"].as_object_mut().unwrap().remove("role");
                if empty_content {
                    event["item"]["content"] = json!([]);
                } else {
                    event["item"].as_object_mut().unwrap().remove("content");
                }
            }
        }
        script.output[0].as_object_mut().unwrap().remove("role");
        if empty_content {
            script.output[0]["content"] = json!([]);
        } else {
            script.output[0].as_object_mut().unwrap().remove("content");
        }
        script.finish(None);
        let fixture = Fixture::start(vec![
            Reply::sse(script.body()),
            Reply::sse(final_text("next")),
        ])
        .await;
        let model = provider(&fixture.endpoint);
        let report = call(model.as_ref(), request(false)).await;
        let response = answer(&report);
        assert!(
            matches!(&response.parts()[0], AssistantPart::Text(text) if text.as_ref() == "raw\n\t 🐈")
        );
        assert_eq!(
            response.provider_replay().unwrap().payload()["items"][0]["item"],
            expected
        );
        let next = ModelRequest::new(
            vec![
                replay_message(response),
                ModelMessage::user("continue").unwrap(),
            ],
            vec![],
            ModelLimits::default(),
            ReasoningPreference::Auto,
        )
        .unwrap();
        assert!(call(model.as_ref(), next).await.outcome.is_ok());
        let requests = fixture.finish().await;
        assert_eq!(requests[1].body["input"][0], expected);
    }
}

#[tokio::test]
async fn responses_replay_keeps_native_item_order_when_text_deltas_interleave() {
    let mut script = Script::new();
    script.message("msg_first", Some("commentary"), &["a", "A"]);
    script.message("msg_second", Some("final_answer"), &["b", "B"]);
    let groups: Vec<Vec<_>> = (0..2)
        .map(|index| {
            script
                .events
                .iter()
                .filter(|event| event["output_index"] == index)
                .cloned()
                .collect()
        })
        .collect();
    script.events.truncate(1);
    for (item, event) in [
        (0, 0),
        (0, 1),
        (1, 0),
        (1, 1),
        (0, 2),
        (1, 2),
        (0, 3),
        (1, 3),
        (1, 4),
        (1, 5),
        (1, 6),
        (0, 4),
        (0, 5),
        (0, 6),
    ] {
        script.events.push(groups[item][event].clone());
    }
    script.finish(None);
    let fixture = Fixture::start(vec![
        Reply::sse(script.body()),
        Reply::sse(final_text("next")),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let report = call(model.as_ref(), request(false)).await;
    let response = answer(&report);
    assert!(matches!(&response.parts()[0], AssistantPart::Text(text) if text.as_ref() == "abAB"));
    let next = ModelRequest::new(
        vec![
            replay_message(response),
            ModelMessage::user("continue").unwrap(),
        ],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(model.as_ref(), next).await.outcome.is_ok());
    let requests = fixture.finish().await;
    assert_eq!(requests[1].body["input"][0], script.output[0]);
    assert_eq!(requests[1].body["input"][1], script.output[1]);
}

#[tokio::test]
async fn responses_runtime_rejects_arguments_once_after_native_terminal_metadata() {
    let mut script = Script::new();
    let a = script.add_call("fc_a", "call_a");
    let b = script.add_call("fc_b", "call_b");
    script.arguments(a, "{\"value\":\"valid\"}");
    let invalid = "{\"value\":\"raw\u{1}control\"}";
    script.arguments(b, invalid);
    script.end_call(a);
    script.end_call(b);
    script.finish(None);
    let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
    let report = call(provider(&fixture.endpoint).as_ref(), request(true)).await;
    let failure = report.outcome.unwrap_err();
    assert_eq!(
        failure.error().kind(),
        ModelErrorKind::InvalidProviderResponse
    );
    let partial = failure.partial.unwrap();
    assert!(
        matches!(&partial.content[0],AssistantPart::ToolCall(call) if call.tool_call_id().as_str() == "call_a")
    );
    assert_eq!(partial.incomplete_tool_calls[0].arguments_text, invalid);
    assert_eq!(
        partial.provider_replay.unwrap().format(),
        "minicore-host.openai-responses.v2"
    );
    assert_eq!(fixture.finish().await.len(), 1);
}

#[tokio::test]
async fn responses_incomplete_failed_and_eof_keep_partial_without_tool_end() {
    for terminal in [
        "response.incomplete",
        "response.failed",
        "eof",
        "done_sentinel",
    ] {
        let mut script = Script::new();
        script.reasoning(true);
        script.message("msg_partial", Some("commentary"), &["actual partial"]);
        let index = script.add_call("fc_partial", "call_partial");
        script.arguments(index, "{\"value\":");
        if terminal != "eof" && terminal != "done_sentinel" {
            let mut response = json!({"id":"resp_fixture","status":if terminal == "response.failed" {"failed"} else {"incomplete"},"output":[],"usage":{"input_tokens":3,"output_tokens":1,"total_tokens":4}});
            if terminal == "response.failed" {
                response["error"] = json!({"code":"server_error","message":"private failure text"});
            } else {
                response["incomplete_details"] = json!({"reason":"max_output_tokens"});
            }
            script
                .events
                .push(json!({"type":terminal,"response":response}));
        }
        let mut text = script.body();
        if terminal == "done_sentinel" {
            text.push_str("data: [DONE]\n\n");
        }
        let fixture = Fixture::start(vec![Reply::sse(text)]).await;
        let report = call(provider(&fixture.endpoint).as_ref(), request(true)).await;
        assert_eq!(report.attempts, 1);
        let failure = report.outcome.unwrap_err();
        assert_eq!(failure.error().delivery(), DeliveryState::Started);
        let partial = failure.partial.unwrap();
        assert!(partial.content.iter().any(
            |part| matches!(part,AssistantPart::Text(text) if text.as_ref() == "actual partial")
        ));
        assert!(
            !partial
                .content
                .iter()
                .any(|part| matches!(part, AssistantPart::ToolCall(_)))
        );
        assert_eq!(
            partial.incomplete_tool_calls[0].arguments_text,
            "{\"value\":"
        );
        let replay = partial.provider_replay.unwrap();
        assert_eq!(replay.format(), "minicore-host.openai-responses.partial.v2");
        assert!(replay.payload().to_string().contains("final-cipher"));
        assert!(
            !replay
                .payload()
                .to_string()
                .contains("private failure text")
        );
        assert_eq!(fixture.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn responses_done_snapshots_never_append_or_overwrite_streamed_output() {
    for target in [
        "response.output_text.done",
        "response.content_part.done",
        "response.output_item.done",
        "response.completed",
    ] {
        let mut script = Script::new();
        script.message("msg_snapshot", None, &["received"]);
        script.finish(None);
        let event = script
            .events
            .iter_mut()
            .find(|event| event["type"] == target)
            .unwrap();
        match target {
            "response.output_text.done" => event["text"] = json!("received fabricated suffix"),
            "response.content_part.done" => event["part"]["text"] = json!("changed"),
            "response.output_item.done" => event["item"]["content"][0]["text"] = json!("changed"),
            _ => event["response"]["output"][0]["content"][0]["text"] = json!("changed"),
        }
        let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
        let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
        let response = answer(&report);
        assert!(
            matches!(response.parts(), [AssistantPart::Text(text)] if text.as_ref() == "received"),
            "{target}: {:?}",
            response.parts()
        );
        assert_eq!(fixture.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn responses_mismatched_argument_snapshot_uses_complete_arguments_in_call_and_replay() {
    let mut script = Script::new();
    let index = script.add_call("fc_snapshot", "call_snapshot");
    script.arguments(index, "{\"value\":\"original\"}");
    script.end_call(index);
    for event in &mut script.events {
        match event["type"].as_str() {
            Some("response.function_call_arguments.done") => {
                event["arguments"] = json!("{\"value\":\"changed\"}")
            }
            Some("response.output_item.done") => {
                event["item"]["arguments"] = json!("{\"value\":\"changed\"}")
            }
            _ => {}
        }
    }
    script.output[index]["arguments"] = json!("{\"value\":\"terminal\"}");
    script.finish(None);
    let fixture = Fixture::start(vec![
        Reply::sse(script.body()),
        Reply::sse(final_text("next")),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let report = call(model.as_ref(), request(true)).await;
    let response = answer(&report);
    assert_eq!(
        response.parts()[0].as_tool_call().unwrap().arguments(),
        &json!({"value":"terminal"})
    );
    let next = ModelRequest::new(
        vec![
            replay_message(response),
            ModelMessage::tool_with_outcome(
                "call_snapshot".parse().unwrap(),
                ToolOutput::new("actual result").unwrap(),
                ToolResultOutcome::Success,
            )
            .unwrap(),
        ],
        specs(),
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(model.as_ref(), next).await.outcome.is_ok());
    let requests = fixture.finish().await;
    assert_eq!(
        requests[1].body["input"][0]["arguments"],
        "{\"value\":\"terminal\"}"
    );
}

#[tokio::test]
async fn same_content_index_cannot_switch_from_text_to_refusal() {
    for target in [
        "response.output_text.delta",
        "response.output_item.done",
        "response.completed",
    ] {
        let mut script = Script::new();
        script.message("msg_kind", None, &["one", "two"]);
        script.finish(None);
        let event = script
            .events
            .iter_mut()
            .rev()
            .find(|e| e["type"] == target)
            .unwrap();
        let refusal = json!({"type":"refusal","refusal":"blocked"});
        match target {
            "response.output_text.delta" => event["type"] = json!("response.refusal.delta"),
            "response.output_item.done" => event["item"]["content"][0] = refusal,
            _ => event["response"]["output"][0]["content"][0] = refusal,
        }
        let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
        let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
        assert_eq!(
            report.outcome.unwrap_err().error().kind(),
            ModelErrorKind::InvalidProviderResponse,
            "{target}"
        );
        assert_eq!(fixture.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn responses_tolerates_loose_fields_and_rejects_bad_done_status() {
    let mut script = Script::new();
    script.message("msg_identity", None, &["received"]);
    script.finish(None);
    let good = script.body();
    let tolerated = [
        good.replace(
            "\"delta\":\"received\"",
            "\"delta\":\"received\",\"delta\":\"other\"",
        ),
        good.replacen("\"item_id\":\"msg_identity\"", "\"item_id\":\"wrong\"", 1),
        good.replacen("\"content_index\":0", "\"content_index\":1", 1),
        good.replacen("\"output_index\":0", "\"output_index\":2", 1),
        good.replacen("\"type\":\"output_text\"", "\"type\":\"output_image\"", 1),
    ];
    for text in tolerated {
        assert_ne!(text, good);
        let fixture = Fixture::start(vec![Reply::sse(text)]).await;
        let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
        assert!(report.outcome.is_ok(), "{:?}", report.outcome);
        assert_eq!(fixture.finish().await.len(), 1);
    }

    let bad_status = good.replacen("\"status\":\"completed\"", "\"status\":\"in_progress\"", 1);
    let fixture = Fixture::start(vec![Reply::sse(bad_status)]).await;
    let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
    assert_eq!(
        report.outcome.unwrap_err().error().kind(),
        ModelErrorKind::InvalidProviderResponse
    );
    assert_eq!(fixture.finish().await.len(), 1);
}

#[tokio::test]
async fn responses_initial_errors_share_classification_and_retry_lower_bound() {
    let rejection = Reply::Full { status:200,content_type:"text/event-stream",headers:"Retry-After-ms: 40\r\n".into(),body:"data: {\"type\":\"error\",\"code\":\"rate_limit_exceeded\",\"message\":\"private\"}\n\n".into(),fragment:0 };
    let fixture = Fixture::start(vec![rejection, Reply::sse(final_text("recovered"))]).await;
    let report = call_retrying(provider(&fixture.endpoint).as_ref(), request(false)).await;
    assert!(report.outcome.is_ok());
    assert_eq!(report.attempts, 2);
    assert!(report.retry_wait_elapsed >= Duration::from_millis(35));
    assert_eq!(fixture.finish().await.len(), 2);
    for (payload, kind, delivery) in [
        (
            json!({"error":{"type":"rate_limit_error","code":"insufficient_quota"},"response":false}),
            ModelErrorKind::QuotaExceeded,
            DeliveryState::NotStarted,
        ),
        (
            json!({"type":"error","code":"unrecognized"}),
            ModelErrorKind::UpstreamUnclassified,
            DeliveryState::Unknown,
        ),
        (
            json!({"type":"error","code":"invalid_api_key"}),
            ModelErrorKind::AuthRejected,
            DeliveryState::NotStarted,
        ),
    ] {
        let fixture = Fixture::start(vec![Reply::sse(format!("data: {payload}\n\n"))]).await;
        let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
        assert_eq!(report.attempts, 1);
        let failure = report.outcome.unwrap_err();
        assert_eq!(failure.error().kind(), kind);
        assert_eq!(failure.error().delivery(), delivery);
        assert_eq!(*failure.error().retry_hint(), RetryHint::Never);
        assert_eq!(fixture.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn responses_failure_aliases_retry_only_before_confirmed_delivery() {
    let output = json!([{
        "type":"message","id":"msg_buffered","role":"assistant","status":"completed",
        "content":[{"type":"output_text","text":"already generated"}]
    }]);
    for (frame, sse_event) in [
        ("response.failed", ""),
        ("response.done", ""),
        ("error", ""),
        ("error", "event: error\n"),
    ] {
        for (previous, output, usage, code, expected) in [
            (false, json!([]), None, "rate_limit_exceeded", None),
            (
                false,
                output.clone(),
                None,
                "rate_limit_exceeded",
                Some(DeliveryState::Started),
            ),
            (
                false,
                json!([]),
                Some(json!({"input_tokens":3,"output_tokens":0,"total_tokens":3})),
                "rate_limit_exceeded",
                Some(DeliveryState::Started),
            ),
            (
                true,
                json!([]),
                None,
                "rate_limit_exceeded",
                Some(DeliveryState::Started),
            ),
            (
                false,
                json!([]),
                None,
                "unrecognized",
                Some(DeliveryState::Unknown),
            ),
        ] {
            let error = json!({"code":code,"message":"fixture rejection"});
            let mut terminal = json!({
                "type":frame, "response":{"id":"resp_fixture","status":"failed","output":output,"usage":usage}
            });
            if frame == "error" {
                terminal["error"] = error;
            } else {
                terminal["response"]["error"] = error;
            }
            let mut text = if previous {
                Script::new().body()
            } else {
                String::new()
            };
            // Unlabelled frames use the shared decoder; SSE can also name errors.
            text.push_str(&format!("{sse_event}data: {terminal}\n\n"));
            let fixture =
                Fixture::start(vec![Reply::sse(text), Reply::sse(final_text("retried"))]).await;
            let report = call_retrying(provider(&fixture.endpoint).as_ref(), request(false)).await;
            if let Some(delivery) = expected {
                assert_eq!(report.attempts, 1, "{terminal}");
                let failure = report.outcome.unwrap_err();
                assert_eq!(failure.error().delivery(), delivery, "{terminal}");
                assert_eq!(failure.error().retry_hint(), &RetryHint::Never);
                assert_eq!(
                    failure.error().upstream().unwrap().provider_code.as_deref(),
                    Some(code)
                );
                assert_eq!(fixture.finish().await.len(), 1);
            } else {
                assert!(report.outcome.is_ok(), "{frame}");
                assert_eq!(report.attempts, 2, "{frame}");
                assert_eq!(fixture.finish().await.len(), 2);
            }
        }
    }
}

#[tokio::test]
async fn responses_error_and_failed_envelopes_preserve_safe_original_reasons() {
    let message = "Model rejected 参数\nCredential fixture-not-a-real-key is invalid.";
    for payload in [
        json!({"type":"error","code":"invalid_api_key","message":message,"request_id":"event-fixture-not-a-real-key"}),
        json!({"type":"error","response":false,"code":"invalid_api_key","message":message,"request_id":"event-fixture-not-a-real-key"}),
        json!({"type":"response.failed","response":{"id":"resp_failed","status":"failed","output":[],"error":{"type":"authentication_error","code":"invalid_api_key","message":message,"request_id":"event-fixture-not-a-real-key"}}}),
        json!({"type":"response.failed","response":{"id":"resp_failed","status":"failed","output":[{"type":"unsupported-output"}],"error":{"type":"authentication_error","code":"invalid_api_key","message":message,"request_id":"event-fixture-not-a-real-key"}}}),
    ] {
        let fixture = Fixture::start(vec![Reply::sse(format!("data: {payload}\n\n"))]).await;
        let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
        assert_eq!(report.attempts, 1);
        let failure = report.outcome.unwrap_err();
        let error = failure.error();
        assert_eq!(error.kind(), ModelErrorKind::AuthRejected);
        assert!(
            error
                .diagnostic()
                .message()
                .as_str()
                .contains("Model rejected 参数\nCredential [REDACTED] is invalid.")
        );
        let source = error.upstream().unwrap();
        assert_eq!(source.http_status, Some(200));
        assert_eq!(source.provider_code.as_deref(), Some("invalid_api_key"));
        assert_eq!(source.request_id.as_deref(), Some("event-[REDACTED]"));
        assert!(
            !serde_json::to_string(error)
                .unwrap()
                .contains("fixture-not-a-real-key")
        );
        let started = payload["response"]["output"]
            .as_array()
            .is_some_and(|output| !output.is_empty());
        assert_eq!(
            error.delivery(),
            if started {
                DeliveryState::Started
            } else {
                DeliveryState::NotStarted
            }
        );
        assert_eq!(*error.retry_hint(), RetryHint::Never);
        assert_eq!(fixture.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn responses_incomplete_reason_is_readable_with_request_id_and_partial() {
    let mut script = Script::new();
    script.message("msg_incomplete", Some("commentary"), &["actual partial"]);
    script
        .events
        .push(json!({"type":"response.incomplete","response":{
            "id":"resp_fixture", "status":"incomplete", "output":script.output,
            "incomplete_details":{"reason":"max_output_tokens fixture-not-a-real-key"}
        }}));
    let fixture = Fixture::start(vec![Reply::Full {
        status: 200,
        content_type: "text/event-stream",
        headers: "X-Request-Id: req-incomplete\r\n".into(),
        body: script.body(),
        fragment: 7,
    }])
    .await;
    let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
    assert_eq!(report.attempts, 1);
    let failure = report.outcome.unwrap_err();
    assert_eq!(failure.error().kind(), ModelErrorKind::IncompleteResponse);
    assert_eq!(failure.error().delivery(), DeliveryState::Started);
    assert_eq!(
        failure.error().diagnostic().message().as_str(),
        "provider HTTP 200: response incomplete: max_output_tokens [REDACTED]"
    );
    assert_eq!(
        failure.error().upstream().unwrap().request_id.as_deref(),
        Some("req-incomplete")
    );
    let partial = failure.partial.unwrap();
    assert!(partial.content.iter().any(
        |part| matches!(part, AssistantPart::Text(text) if text.as_ref() == "actual partial")
    ));
    assert!(
        !serde_json::to_string(&partial)
            .unwrap()
            .contains("fixture-not-a-real-key")
    );
    assert_eq!(fixture.finish().await.len(), 1);
}

#[tokio::test]
async fn responses_acknowledged_delivery_is_not_retried_without_visible_text() {
    let mut created = Script::new();
    created
        .events
        .push(json!({"type":"error","code":"rate_limit_exceeded"}));
    let failed = json!({"type":"response.failed","response":{
        "id":"resp_failed","status":"failed","error":{"code":"rate_limit_exceeded"},
        "output":[{"type":"unsupported-output"}]
    }});
    for (rejection, response_id) in [
        (created.body(), Some("resp_fixture")),
        (format!("data: {failed}\n\n"), Some("resp_failed")),
    ] {
        let fixture = Fixture::start(vec![
            Reply::sse(rejection),
            Reply::sse(final_text("must not retry")),
        ])
        .await;
        let report = call_retrying(provider(&fixture.endpoint).as_ref(), request(false)).await;
        assert_eq!(report.attempts, 1);
        let failure = report.outcome.unwrap_err();
        assert_eq!(failure.error().kind(), ModelErrorKind::RateLimited);
        assert_eq!(failure.error().delivery(), DeliveryState::Started);
        assert_eq!(failure.error().retry_hint(), &RetryHint::Never);
        let partial = failure.partial.unwrap();
        assert!(partial.content.is_empty());
        assert_eq!(
            partial.provider_replay.unwrap().payload()["response_id"].as_str(),
            response_id,
        );
        assert_eq!(fixture.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn responses_cancel_while_waiting_for_http_headers_is_unknown_delivery() {
    let received = Arc::new(Notify::new());
    let fixture = Fixture::start(vec![Reply::HeadersHold {
        received: received.clone(),
    }])
    .await;
    let model = provider(&fixture.endpoint);
    let cancellation = CancellationToken::new();
    let token = cancellation.clone();
    let task = tokio::spawn(async move {
        call_with(
            model.as_ref(),
            request(false),
            token,
            Duration::from_secs(5),
        )
        .await
    });
    received.notified().await;
    cancellation.cancel();
    let report = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.attempts, 1);
    let failure = report.outcome.unwrap_err();
    assert_eq!(failure.error().kind(), ModelErrorKind::Cancelled);
    assert_eq!(failure.error().delivery(), DeliveryState::Unknown);
    assert!(failure.partial.is_none());
    assert_eq!(fixture.finish().await.len(), 1);
}

#[tokio::test]
async fn responses_cancellation_and_deadline_drop_real_stream_and_keep_partial() {
    for cancel in [true, false] {
        let mut script = Script::new();
        script.message("msg_wait", None, &["received before wait"]);
        let written = Arc::new(Notify::new());
        let disconnected = Arc::new(Notify::new());
        let fixture = Fixture::start(vec![Reply::Hold {
            prefix: script.body(),
            written: written.clone(),
            disconnected: disconnected.clone(),
        }])
        .await;
        let model = provider(&fixture.endpoint);
        let cancellation = CancellationToken::new();
        let token = cancellation.clone();
        let observed = Arc::new(Notify::new());
        let observed_by_driver = observed.clone();
        let task = tokio::spawn(async move {
            let timeout = if cancel {
                Duration::from_secs(5)
            } else {
                Duration::from_secs(1)
            };
            ModelDriver::new(
                model.as_ref(),
                ModelDriverConfig::new(timeout, 3, Duration::from_millis(1)),
            )
            .unwrap()
            .call(
                request(false),
                ModelCallParams {
                    loop_id: LoopId::new().unwrap(),
                    request_index: 0,
                    cancellation: token,
                    deadline: None,
                    session_id: None,
                    prior_tool_call_ids: None,
                },
                &mut |event| {
                    if matches!(event, ModelCallEvent::TextDelta(_)) {
                        observed_by_driver.notify_one();
                    }
                },
            )
            .await
        });
        written.notified().await;
        tokio::time::timeout(Duration::from_secs(2), observed.notified())
            .await
            .unwrap();
        if cancel {
            cancellation.cancel();
        }
        let report = tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.attempts, 1);
        let failure = report.outcome.unwrap_err();
        assert_eq!(
            failure.error().kind(),
            if cancel {
                ModelErrorKind::Cancelled
            } else {
                ModelErrorKind::Timeout
            }
        );
        assert!(
            matches!(&failure.partial.unwrap().content[0],AssistantPart::Text(text) if text.as_ref() == "received before wait")
        );
        tokio::time::timeout(Duration::from_secs(2), disconnected.notified())
            .await
            .unwrap();
        assert_eq!(fixture.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn responses_cancelled_start_sends_nothing_and_corrupted_replay_degrades() {
    let fixture = Fixture::start(vec![
        Reply::sse(final_text("degraded-1")),
        Reply::sse(final_text("degraded-2")),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let error = model
        .start(
            request(false),
            ModelCallContext::new(
                LoopId::new().unwrap(),
                0,
                cancellation,
                Instant::now() + Duration::from_secs(2),
            ),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), ModelErrorKind::Cancelled);
    assert_eq!(fixture.request_count(), 0);
    for payload in [json!({"finish_reason":"stop"}), json!({"items":42})] {
        let replay = ProviderReplay::new("minicore-host.openai-responses.v2", payload).unwrap();
        let message = ModelMessage::assistant_with_provider_replay(
            vec![AssistantPart::Text("saved".into())],
            Some(replay),
        )
        .unwrap();
        let request = ModelRequest::new(
            vec![message, ModelMessage::user("continue").unwrap()],
            vec![],
            ModelLimits::default(),
            ReasoningPreference::Auto,
        )
        .unwrap();
        assert!(call(model.as_ref(), request).await.outcome.is_ok());
    }
    let requests = fixture.finish().await;
    assert_eq!(requests.len(), 2);
    for req in requests {
        assert_eq!(req.body["input"][0]["content"][0]["text"], "saved");
        assert!(req.body["input"][0].get("id").is_none());
    }
}

#[tokio::test]
async fn responses_native_metadata_is_delivered_before_any_tool_end() {
    let mut script = Script::new();
    let index = script.add_call("fc_order", "call_order");
    script.arguments(index, "{}");
    script.end_call(index);
    script.finish(None);
    let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
    let model = provider(&fixture.endpoint);
    let mut stream = model
        .start(
            request(true),
            ModelCallContext::new(
                LoopId::new().unwrap(),
                0,
                CancellationToken::new(),
                Instant::now() + Duration::from_secs(5),
            ),
        )
        .await
        .unwrap();
    let mut replay = false;
    let mut ended = false;
    let mut finished = false;
    while let Some(event) = stream.next().await {
        match event.unwrap() {
            ModelEvent::ProviderReplay { .. } => replay = true,
            ModelEvent::ToolCallEnd { .. } => {
                assert!(replay);
                ended = true;
            }
            ModelEvent::Finish { .. } => {
                assert!(ended);
                finished = true;
            }
            _ => {}
        }
    }
    assert!(finished);
    fixture.finish().await;
}

#[tokio::test]
async fn responses_mismatched_total_tokens_preserves_raw_counts_and_completes() {
    let mut script = Script::new();
    script.message("msg_usage", None, &["actual"]);
    script.finish(Some(
        json!({"input_tokens":1,"output_tokens":1,"total_tokens":200}),
    ));
    let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
    let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
    let response = answer(&report);
    assert!(matches!(
        response.parts(),
        [AssistantPart::Text(text)] if text.as_ref() == "actual"
    ));
    let usage = response.usage().unwrap();
    assert_eq!(usage.provider_input_tokens(), Some(1));
    assert_eq!(usage.provider_output_tokens(), Some(1));
    assert_eq!(usage.provider_total_tokens(), Some(200));
    assert_eq!(
        response.provider_replay().unwrap().payload()["usage"]["total_tokens"],
        200
    );
    fixture.finish().await;
}

#[tokio::test]
async fn responses_invalid_tool_header_remains_non_executable_partial_metadata() {
    let mut script = Script::new();
    script.events.push(json!({"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc_bad","call_id":"call_bad","name":"invalid.name","arguments":"{\"raw\":","status":"in_progress"}}));
    let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
    let report = call(provider(&fixture.endpoint).as_ref(), request(true)).await;
    let partial = report.outcome.unwrap_err().partial.unwrap();
    assert!(partial.content.is_empty());
    assert!(partial.incomplete_tool_calls.is_empty());
    assert_eq!(
        partial.provider_replay.unwrap().payload()["incomplete_tool_header"]["arguments"],
        "{\"raw\":"
    );
    fixture.finish().await;
}

#[tokio::test]
async fn responses_encrypted_only_reasoning_round_trips_without_fake_text() {
    let mut script = Script::new();
    script.events.push(json!({"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning","id":"rs_only","summary":[],"encrypted_content":"unfinished"}}));
    let item = json!({"type":"reasoning","id":"rs_only","summary":[],"encrypted_content":"actual-complete-cipher"});
    script
        .events
        .push(json!({"type":"response.output_item.done","output_index":0,"item":item}));
    script.output.push(item.clone());
    script.finish(None);
    let fixture = Fixture::start(vec![
        Reply::sse(script.body()),
        Reply::sse(final_text("next")),
        Reply::sse(final_text("switched")),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let report = call(model.as_ref(), request(false)).await;
    let response = answer(&report);
    assert!(response.parts().is_empty());
    let request = ModelRequest::new(
        vec![
            replay_message(response),
            ModelMessage::user("next").unwrap(),
        ],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(model.as_ref(), request.clone()).await.outcome.is_ok());
    let target = provider_for_model(&fixture.endpoint, "different-model");
    assert!(call(target.as_ref(), request).await.outcome.is_ok());
    let requests = fixture.finish().await;
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[1].body["input"][0], item);
    assert_eq!(
        requests[2].body["input"],
        json!([
            {"type":"message","role":"user","content":[{"type":"input_text","text":"next"}]}
        ])
    );
}

#[tokio::test]
async fn responses_empty_completion_and_wrong_terminal_status_never_succeed() {
    for reply in [
        json!({"id":"resp_fixture","status":"completed","output":[]}),
        json!({"id":"resp_fixture","status":"incomplete","output":[]}),
    ] {
        let mut script = Script::new();
        script
            .events
            .push(json!({"type":"response.completed","response":reply}));
        let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
        let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
        assert_eq!(
            report.outcome.unwrap_err().error().kind(),
            ModelErrorKind::InvalidProviderResponse
        );
        assert_eq!(fixture.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn responses_cross_model_replay_keeps_text_without_native_identity() {
    let mut script = Script::new();
    script.message("msg_old", Some("final_answer"), &["saved 🐈"]);
    script.events.last_mut().unwrap()["item"]["encrypted_content"] = json!("model-bound-message");
    script.output[0]["encrypted_content"] = json!("model-bound-message");
    script.finish(None);
    let fixture = Fixture::start(vec![
        Reply::sse(script.body()),
        Reply::sse(final_text("next")),
    ])
    .await;
    let source = provider(&fixture.endpoint);
    let target = provider_for_model(&fixture.endpoint, "different-model");
    let report = call(source.as_ref(), request(false)).await;
    let message = replay_message(answer(&report));
    let saved = serde_json::to_value(&message).unwrap();
    let next = ModelRequest::new(
        vec![message.clone(), ModelMessage::user("continue").unwrap()],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(target.as_ref(), next).await.outcome.is_ok());
    assert_eq!(serde_json::to_value(&message).unwrap(), saved);
    let requests = fixture.finish().await;
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].body["model"], "fixture-responses-model");
    assert_eq!(requests[1].body["model"], "different-model");
    assert_eq!(
        requests[1].body["input"],
        json!([
            {"type":"message","role":"assistant","status":"completed",
             "content":[{"type":"output_text","text":"saved 🐈"}]},
            {"type":"message","role":"user","content":[{"type":"input_text","text":"continue"}]}
        ])
    );
}

#[tokio::test]
async fn responses_cross_model_replay_drops_reasoning_and_keeps_tool_pairs() {
    let mut script = Script::new();
    script.reasoning(true);
    script.message("msg_old", Some("commentary"), &["Checking"]);
    for (id, call_id, arguments) in [
        ("fc_old_a", "call_a", "{\"value\":\"🐈\"}"),
        ("fc_old_b", "call_b", "{\"value\":\"second\"}"),
    ] {
        let index = script.add_call(id, call_id);
        script.arguments(index, arguments);
        script.end_call(index);
    }
    script.finish(None);
    let fixture = Fixture::start(vec![
        Reply::sse(script.body()),
        Reply::sse(final_text("next")),
    ])
    .await;
    let source = provider(&fixture.endpoint);
    let target = provider_for_model(&fixture.endpoint, "different-model");
    let report = call(source.as_ref(), request(true)).await;
    let response = answer(&report);
    let message = replay_message(response);
    let saved = serde_json::to_value(&message).unwrap();
    let mut messages = vec![message.clone()];
    for (id, output) in [
        ("call_a", "first actual result"),
        ("call_b", "second actual result"),
    ] {
        messages.push(
            ModelMessage::tool_with_outcome(
                id.parse().unwrap(),
                ToolOutput::new(output).unwrap(),
                ToolResultOutcome::Success,
            )
            .unwrap(),
        );
    }
    let next = ModelRequest::new(
        messages,
        specs(),
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(target.as_ref(), next).await.outcome.is_ok());
    assert_eq!(serde_json::to_value(&message).unwrap(), saved);
    let requests = fixture.finish().await;
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].body["input"],
        json!([
            {"type":"message","role":"assistant","status":"completed",
             "content":[{"type":"output_text","text":"Checking"}]},
            {"type":"function_call","status":"completed","call_id":"call_a","name":"echo","arguments":"{\"value\":\"🐈\"}"},
            {"type":"function_call","status":"completed","call_id":"call_b","name":"echo","arguments":"{\"value\":\"second\"}"},
            {"type":"function_call_output","call_id":"call_a","output":"first actual result"},
            {"type":"function_call_output","call_id":"call_b","output":"second actual result"}
        ])
    );
}

#[tokio::test]
async fn responses_replay_tolerates_unknown_fields_and_safely_degrades_mismatches() {
    let mut script = Script::new();
    script.reasoning(true);
    script.message("msg_saved", Some("final_answer"), &["saved"]);
    let index = script.add_call("fc_saved", "call_saved");
    script.arguments(index, "{}");
    script.end_call(index);
    script.finish(None);
    let mut replies = vec![Reply::sse(script.body())];
    for _ in 0..12 {
        replies.push(Reply::sse(final_text("ok")));
    }
    let fixture = Fixture::start(replies).await;
    let source = provider(&fixture.endpoint);
    let report = call(source.as_ref(), request(true)).await;
    let response = answer(&report);
    for target in ["fixture-responses-model", "different-model"] {
        let model = provider_for_model(&fixture.endpoint, target);
        for problem in [
            "status",
            "message_status",
            "call_id",
            "call_name",
            "missing_call",
            "unknown_field",
        ] {
            let mut payload = response.provider_replay().unwrap().payload().clone();
            let parts = response.parts().to_vec();
            match problem {
                "status" => payload["status"] = json!("incomplete"),
                "message_status" => payload["items"][1]["item"]["status"] = json!("incomplete"),
                "call_id" => payload["items"][2]["call_id"] = json!("different_call"),
                "call_name" => payload["items"][2]["name"] = json!("different_name"),
                "missing_call" => {
                    payload["items"].as_array_mut().unwrap().pop();
                }
                "unknown_field" => payload["unknown"] = json!(true),
                _ => unreachable!(),
            }
            let replay =
                ProviderReplay::new(response.provider_replay().unwrap().format(), payload).unwrap();
            let message =
                ModelMessage::assistant_with_provider_replay(parts, Some(replay)).unwrap();
            let request = ModelRequest::new(
                vec![
                    message,
                    ModelMessage::tool_with_outcome(
                        "call_saved".parse().unwrap(),
                        ToolOutput::new("recorded result").unwrap(),
                        ToolResultOutcome::Success,
                    )
                    .unwrap(),
                    ModelMessage::user("next").unwrap(),
                ],
                vec![],
                ModelLimits::default(),
                ReasoningPreference::Auto,
            )
            .unwrap();
            assert!(
                call(model.as_ref(), request).await.outcome.is_ok(),
                "{target}: {problem}"
            );
        }
    }
    let requests = fixture.finish().await;
    assert_eq!(requests.len(), 13);
    // Same-model unknown top-level field keeps native reasoning replay (index 1..6; idx 6 is unknown_field).
    assert_eq!(requests[6].body["input"][0]["type"], "reasoning");
    // Mismatched same-model status (idx 1) degrades to portable projection without reasoning or fc id.
    assert_eq!(requests[1].body["input"][0]["type"], "message");
    assert!(requests[1].body["input"][0].get("id").is_none());
    assert_eq!(requests[1].body["input"][1]["type"], "function_call");
    assert!(requests[1].body["input"][1].get("id").is_none());
}

#[tokio::test]
async fn stream_arguments_done_fills_unstreamed_and_preserves_streamed_fragments() {
    for (initial, delta) in [
        ("", ""),
        ("", "{\"value\":\"🐈\"}"),
        ("{", "\"value\":\"🐈\"}"),
        ("{\"value\":\"🐈\"}", ""),
    ] {
        let full = "{\"value\":\"🐈\"}";
        let mut script = Script::new();
        let index = script.add_call("fc_suffix", "call_suffix");
        script.events.last_mut().unwrap()["item"]["arguments"] = json!(initial);
        script.output[index]["arguments"] = json!(initial);
        if !delta.is_empty() {
            script.arguments(index, delta);
        }
        script.output[index]["arguments"] = json!(full);
        script.end_call(index);
        script.finish(None);
        let fixture =
            Fixture::start(vec![Reply::sse(script.body()), Reply::sse(script.body())]).await;
        let model = provider(&fixture.endpoint);
        let mut stream = model
            .start(
                request(true),
                ModelCallContext::new(
                    LoopId::new().unwrap(),
                    0,
                    CancellationToken::new(),
                    Instant::now() + Duration::from_secs(5),
                ),
            )
            .await
            .unwrap();
        let mut fragments = Vec::new();
        let mut ends = 0;
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                ModelEvent::ToolCallArgumentsDelta { delta, .. } => fragments.push(delta),
                ModelEvent::ToolCallEnd { .. } => ends += 1,
                _ => {}
            }
        }
        let expected: Vec<String> = [initial, delta]
            .into_iter()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        assert_eq!(fragments, expected);
        assert_eq!(ends, 1);
        let report = call(model.as_ref(), request(true)).await;
        assert_eq!(
            answer(&report).parts()[0]
                .as_tool_call()
                .unwrap()
                .arguments(),
            &json!({"value":"🐈"})
        );
        assert_eq!(fixture.finish().await.len(), 2);
    }
}

#[tokio::test]
async fn stream_fix_arguments_guards_and_json_validation() {
    for problem in ["duplicate", "eof", "json"] {
        let mut script = Script::new();
        let index = script.add_call("fc_guard", "call_guard");
        // Use valid JSON `{}` for duplicate `output_item.done` so the test isolates
        // the duplicate-done guard instead of failing on truncated JSON.
        let prefix = if problem == "eof" { "{" } else { "{}" };
        script.arguments(index, prefix);
        let full = if problem == "json" { "{invalid" } else { "{}" };
        script.output[index]["arguments"] = json!(full);
        script.end_call(index);
        let item_done = script.events.len() - 1;
        if problem == "duplicate" {
            script
                .events
                .insert(item_done + 1, script.events[item_done].clone());
        }
        if problem != "eof" {
            script.finish(None);
        }
        let text = script.body();
        let fixture = Fixture::start(vec![Reply::sse(text)]).await;
        let report = call(provider(&fixture.endpoint).as_ref(), request(true)).await;
        assert_eq!(report.attempts, 1, "{problem}");
        let failure = report.outcome.unwrap_err();
        assert_eq!(
            failure.error().kind(),
            if problem == "eof" {
                ModelErrorKind::IncompleteResponse
            } else {
                ModelErrorKind::InvalidProviderResponse
            },
            "{problem}"
        );
        let partial = failure.partial.unwrap();
        assert!(
            !partial.content.iter().any(|p| p.as_tool_call().is_some()),
            "{problem}"
        );
        assert_eq!(
            partial.incomplete_tool_calls[0].arguments_text, full,
            "{problem}"
        );
        assert_eq!(fixture.finish().await.len(), 1);
    }

    // Late deltas after output_item.done and mismatched item_id/unmatched output_index are ignored.
    for problem in ["identity", "index", "late_delta", "duplicate_args_done"] {
        let mut script = Script::new();
        let index = script.add_call("fc_guard", "call_guard");
        script.arguments(index, "{}");
        script.end_call(index);
        let done = script.events.len() - 2;
        match problem {
            "identity" => script.events[done]["item_id"] = json!("wrong"),
            "index" => script.events[done]["output_index"] = json!(1),
            "late_delta" => script.events.insert(
                done + 2,
                json!({"type":"response.function_call_arguments.delta","output_index":0,"item_id":"fc_guard","delta":" trailing"}),
            ),
            "duplicate_args_done" => {
                script.events.insert(done + 1, script.events[done].clone());
            }
            _ => unreachable!(),
        }
        script.finish(None);
        let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
        let report = call(provider(&fixture.endpoint).as_ref(), request(true)).await;
        assert_eq!(
            answer(&report).parts()[0]
                .as_tool_call()
                .unwrap()
                .arguments(),
            &json!({}),
            "{problem}"
        );
        assert_eq!(fixture.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn stream_fix_terminal_reasoning_enrichment_replays() {
    for summary in [false, true] {
        let mut script = Script::new();
        script.reasoning(summary);
        let done = script.events.last_mut().unwrap();
        done["item"]
            .as_object_mut()
            .unwrap()
            .remove("encrypted_content");
        if !summary {
            done["item"]["summary"] = json!([]);
            script.output[0]["summary"] = json!([]);
        }
        script.finish(None);
        let fixture = Fixture::start(vec![
            Reply::sse(script.body()),
            Reply::sse(final_text("next")),
        ])
        .await;
        let model = provider(&fixture.endpoint);
        let report = call(model.as_ref(), request(false)).await;
        let response = answer(&report);
        if !summary {
            assert!(response.parts().is_empty());
        }
        assert_eq!(
            response.provider_replay().unwrap().payload()["items"][0]["item"]["encrypted_content"],
            "final-cipher"
        );
        let next = ModelRequest::new(
            vec![
                replay_message(response),
                ModelMessage::user("next").unwrap(),
            ],
            vec![],
            ModelLimits::default(),
            ReasoningPreference::Auto,
        )
        .unwrap();
        assert!(call(model.as_ref(), next).await.outcome.is_ok());
        let requests = fixture.finish().await;
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].body["input"][0], script.output[0]);
    }
}

#[tokio::test]
async fn stream_fix_terminal_reasoning_enrichment_rejects_changes() {
    // Empty encrypted_content is normalized to absence rather than failing the stream.
    let mut empty_script = Script::new();
    empty_script.reasoning(true);
    empty_script.events.last_mut().unwrap()["item"]
        .as_object_mut()
        .unwrap()
        .remove("encrypted_content");
    empty_script.output[0]["encrypted_content"] = json!("");
    empty_script.finish(None);
    let empty_fixture = Fixture::start(vec![Reply::sse(empty_script.body())]).await;
    let empty_report = call(provider(&empty_fixture.endpoint).as_ref(), request(false)).await;
    let empty_resp = answer(&empty_report);
    assert_eq!(
        empty_resp.provider_replay().unwrap().payload()["items"][0]["item"]["encrypted_content"],
        Value::Null
    );
    assert_eq!(empty_fixture.finish().await.len(), 1);

    for problem in ["identity", "status"] {
        let mut script = Script::new();
        script.reasoning(true);
        script.events.last_mut().unwrap()["item"]
            .as_object_mut()
            .unwrap()
            .remove("encrypted_content");
        match problem {
            "identity" => script.output[0]["id"] = json!("other"),
            _ => script.output[0]["status"] = json!("in_progress"),
        }
        script.finish(None);
        let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
        let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
        let failure = report.outcome.unwrap_err();
        assert_eq!(
            failure.error().kind(),
            ModelErrorKind::InvalidProviderResponse,
            "{problem}"
        );
        let replay = failure.partial.unwrap().provider_replay.unwrap();
        assert_eq!(
            replay.payload()["items"][0]["item"]["encrypted_content"],
            Value::Null
        );
        assert_eq!(fixture.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn stream_fix_incomplete_items_keep_terminal_facts() {
    for tool in [false, true] {
        for closed_parts in [false, true] {
            let mut script = Script::new();
            if tool {
                let index = script.add_call("fc_cut", "call_cut");
                script.arguments(index, "{\"value\":");
                script.end_call(index);
                if !closed_parts {
                    script
                        .events
                        .retain(|e| e["type"] != "response.function_call_arguments.done");
                }
            } else {
                script.message("msg_cut", Some("commentary"), &["actual partial"]);
                if !closed_parts {
                    script.events.retain(|e| {
                        e["type"] != "response.output_text.done"
                            && e["type"] != "response.content_part.done"
                    });
                }
            }
            script.events.last_mut().unwrap()["item"]["status"] = json!("incomplete");
            script.output[0]["status"] = json!("incomplete");
            let usage = json!({"input_tokens":3,"output_tokens":1,"total_tokens":4});
            let reason = if tool {
                "max_output_tokens"
            } else {
                "content_filter"
            };
            script.events.push(json!({"type":"response.incomplete","response":{"id":"resp_fixture","status":"incomplete","output":script.output,"usage":usage,"incomplete_details":{"reason":reason}}}));
            let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
            let report = call(provider(&fixture.endpoint).as_ref(), request(tool)).await;
            assert_eq!(report.attempts, 1);
            let failure = report.outcome.unwrap_err();
            assert_eq!(failure.error().kind(), ModelErrorKind::IncompleteResponse);
            let partial = failure.partial.unwrap();
            assert_eq!(partial.usage.unwrap().provider_total_tokens(), Some(4));
            assert!(!partial.content.iter().any(|p| p.as_tool_call().is_some()));
            if tool {
                assert_eq!(
                    partial.incomplete_tool_calls[0].arguments_text,
                    "{\"value\":"
                );
            } else {
                assert!(
                    matches!(&partial.content[0], AssistantPart::Text(text) if text.as_ref() == "actual partial")
                );
            }
            let replay = partial.provider_replay.unwrap();
            assert_eq!(replay.format(), "minicore-host.openai-responses.partial.v2");
            assert_eq!(replay.payload()["status"], "incomplete");
            assert_eq!(replay.payload()["usage"], usage);
            assert_eq!(replay.payload()["incomplete_details"]["reason"], reason);
            assert_eq!(fixture.finish().await.len(), 1);
        }
    }

    // Text truncated by `max_output_tokens` with no unfinished tool calls finishes with `Length`.
    let mut truncated = Script::new();
    truncated.message("msg_len", Some("commentary"), &["actual partial"]);
    truncated.events.last_mut().unwrap()["item"]["status"] = json!("incomplete");
    truncated.output[0]["status"] = json!("incomplete");
    let usage = json!({"input_tokens":3,"output_tokens":1,"total_tokens":4});
    truncated.events.push(json!({"type":"response.incomplete","response":{"id":"resp_fixture","status":"incomplete","output":truncated.output,"usage":usage,"incomplete_details":{"reason":"max_output_tokens"}}}));
    let fixture = Fixture::start(vec![Reply::sse(truncated.body())]).await;
    let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
    let response = answer(&report);
    assert_eq!(response.finish_reason(), ModelFinishReason::Length);
    assert_eq!(response.usage().unwrap().provider_total_tokens(), Some(4));
    let replay = response.provider_replay().unwrap();
    assert_eq!(replay.payload()["status"], "incomplete");
    assert_eq!(
        replay.payload()["incomplete_details"]["reason"],
        "max_output_tokens"
    );
    assert_eq!(fixture.finish().await.len(), 1);
}

#[tokio::test]
async fn stream_fix_incomplete_items_cannot_become_completed() {
    for tool in [false, true] {
        for rewrite_status in [false, true] {
            let mut script = Script::new();
            if tool {
                let index = script.add_call("fc_cut", "call_cut");
                script.arguments(index, "{}");
                script.end_call(index);
            } else {
                script.message("msg_cut", None, &["partial"]);
            }
            script.events.last_mut().unwrap()["item"]["status"] = json!("incomplete");
            if !rewrite_status {
                script.output[0]["status"] = json!("incomplete");
            }
            script.finish(None);
            let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
            let report = call(provider(&fixture.endpoint).as_ref(), request(tool)).await;
            let failure = report.outcome.unwrap_err();
            assert_eq!(
                failure.error().kind(),
                ModelErrorKind::InvalidProviderResponse
            );
            let partial = failure.partial.unwrap();
            assert!(!partial.content.iter().any(|p| p.as_tool_call().is_some()));
            if tool {
                assert_eq!(partial.incomplete_tool_calls[0].arguments_text, "{}");
            }
            assert_eq!(fixture.finish().await.len(), 1);
        }
    }
}

fn incomplete_reasoning_script(summary: &str) -> Script {
    let mut script = Script::new();
    script.reasoning(summary != "empty");
    if summary == "empty" {
        script.events.last_mut().unwrap()["item"]["summary"] = json!([]);
        script.output[0]["summary"] = json!([]);
    } else if summary == "open" {
        script.events.retain(|event| {
            event["type"] != "response.reasoning_summary_text.done"
                && event["type"] != "response.reasoning_summary_part.done"
        });
    }
    script.events.last_mut().unwrap()["item"]["status"] = json!("incomplete");
    script.output[0]["status"] = json!("incomplete");
    script
}

#[tokio::test]
async fn responses_incomplete_reasoning_preserves_terminal_and_native_partial() {
    for summary in ["empty", "closed", "open"] {
        let mut script = incomplete_reasoning_script(summary);
        let native = script.output[0].clone();
        // Even a protocol-closed sibling tool must not end or become executable.
        let index = script.add_call("fc_wait", "call_wait");
        script.arguments(index, "{}");
        script.end_call(index);
        let usage = json!({"input_tokens":3,"output_tokens":2,"total_tokens":5,"output_tokens_details":{"reasoning_tokens":1}});
        script.events.push(json!({"type":"response.incomplete","response":{"id":"resp_fixture","status":"incomplete","output":script.output,"usage":usage,"incomplete_details":{"reason":"content_filter"}}}));
        let fixture =
            Fixture::start(vec![Reply::sse(script.body()), Reply::sse(script.body())]).await;
        let model = provider(&fixture.endpoint);
        let report = call(model.as_ref(), request(true)).await;
        assert_eq!(report.attempts, 1);
        let failure = report.outcome.unwrap_err();
        assert_eq!(
            failure.error().kind(),
            ModelErrorKind::IncompleteResponse,
            "{summary}"
        );
        let partial = failure.partial.unwrap();
        assert_eq!(
            partial.usage.as_ref().unwrap().provider_total_tokens(),
            Some(5)
        );
        assert_eq!(partial.usage.as_ref().unwrap().reasoning_tokens(), Some(1));
        assert_eq!(partial.incomplete_tool_calls[0].arguments_text, "{}");
        if summary == "empty" {
            assert!(partial.content.is_empty());
        } else {
            assert_eq!(partial.content.len(), 1);
            assert!(
                matches!(&partial.content[0], AssistantPart::Reasoning(value) if value.text() == Some("Consider 🐈"))
            );
        }
        let replay = partial.provider_replay.unwrap();
        assert_eq!(replay.format(), "minicore-host.openai-responses.partial.v2");
        assert_eq!(replay.payload()["items"][0]["item"], native);
        assert_eq!(replay.payload()["status"], "incomplete");
        assert_eq!(replay.payload()["usage"], usage);
        assert_eq!(
            replay.payload()["incomplete_details"]["reason"],
            "content_filter"
        );

        let mut stream = model
            .start(
                request(true),
                ModelCallContext::new(
                    LoopId::new().unwrap(),
                    0,
                    CancellationToken::new(),
                    Instant::now() + Duration::from_secs(5),
                ),
            )
            .await
            .unwrap();
        let mut saw_error = false;
        let mut saw_replay = false;
        let mut saw_usage = false;
        let mut saw_tool = false;
        while let Some(event) = stream.next().await {
            match event {
                Ok(ModelEvent::ToolCallEnd { .. } | ModelEvent::Finish { .. }) => {
                    panic!("incomplete reasoning must not authorize completion")
                }
                Ok(ModelEvent::ToolCallStart { .. }) => saw_tool = true,
                Ok(ModelEvent::ProviderReplay { replay }) => {
                    assert_eq!(replay.payload()["items"][0]["item"], native);
                    saw_replay = true;
                }
                Ok(ModelEvent::Usage { usage }) => {
                    assert_eq!(usage.provider_total_tokens(), Some(5));
                    saw_usage = true;
                }
                Err(error) => {
                    assert_eq!(error.kind(), ModelErrorKind::IncompleteResponse);
                    saw_error = true;
                }
                _ => {}
            }
        }
        assert!(saw_tool && saw_replay && saw_usage && saw_error);
        assert_eq!(fixture.finish().await.len(), 2);
    }
}

#[tokio::test]
async fn responses_incomplete_reasoning_cannot_become_completed() {
    for summary in ["empty", "closed", "open"] {
        for status in ["incomplete", "completed"] {
            let mut script = incomplete_reasoning_script(summary);
            let native = script.output[0].clone();
            script.output[0]["status"] = json!(status);
            script.finish(None);
            let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
            let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
            assert_eq!(report.attempts, 1);
            let failure = report.outcome.unwrap_err();
            assert_eq!(
                failure.error().kind(),
                ModelErrorKind::InvalidProviderResponse
            );
            let replay = failure.partial.unwrap().provider_replay.unwrap();
            // Rejection must retain the known incomplete native item, not the
            // terminal snapshot that tried to disguise it as completed.
            assert_eq!(replay.payload()["items"][0]["item"], native);
            assert_eq!(fixture.finish().await.len(), 1);
        }
    }
}

#[tokio::test]
async fn responses_incomplete_reasoning_keeps_identity_content_and_status_guards() {
    for problem in ["identity", "kind", "status", "duplicate"] {
        let mut script = incomplete_reasoning_script("open");
        let done = script.events.last_mut().unwrap();
        match problem {
            "identity" => done["item"]["id"] = json!("wrong"),
            "kind" => done["item"]["summary"][0]["type"] = json!("output_text"),
            "status" => done["item"]["status"] = json!("in_progress"),
            _ => script.events.push(script.events.last().unwrap().clone()),
        }
        script.events.push(json!({"type":"response.incomplete","response":{"id":"resp_fixture","status":"incomplete","output":script.output}}));
        let fixture = Fixture::start(vec![Reply::sse(script.body())]).await;
        let report = call(provider(&fixture.endpoint).as_ref(), request(false)).await;
        assert_eq!(report.attempts, 1);
        let failure = report.outcome.unwrap_err();
        assert_eq!(
            failure.error().kind(),
            ModelErrorKind::InvalidProviderResponse,
            "{problem}"
        );
        let partial = failure.partial.unwrap();
        assert!(
            matches!(&partial.content[0], AssistantPart::Reasoning(value) if value.text() == Some("Consider 🐈"))
        );
        assert_eq!(fixture.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn responses_incomplete_reasoning_degrades_safely_in_complete_replay() {
    let mut script = Script::new();
    script.reasoning(true);
    script.finish(None);
    let fixture = Fixture::start(vec![
        Reply::sse(script.body()),
        Reply::sse(final_text("degraded")),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let report = call(model.as_ref(), request(false)).await;
    let response = answer(&report);
    let original = response.provider_replay().unwrap();
    let mut payload = original.payload().clone();
    payload["items"][0]["item"]["status"] = json!("incomplete");
    let replay = ProviderReplay::new(original.format(), payload).unwrap();
    let message =
        ModelMessage::assistant_with_provider_replay(response.parts().to_vec(), Some(replay))
            .unwrap();
    let next = ModelRequest::new(
        vec![message, ModelMessage::user("next").unwrap()],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(model.as_ref(), next).await.outcome.is_ok());
    let requests = fixture.finish().await;
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].body["input"][0]["content"][0]["text"],
        minicore_host_provider::OMITTED_REASONING
    );
}

#[tokio::test]
async fn responses_sse_sends_prompt_cache_key_and_session_headers_with_custom_override() {
    let mut script = Script::new();
    script.message("msg_sse_cache", None, &["cached"]);
    script.finish(None);
    let sse_body = script.body();
    let fixture = Fixture::start(vec![
        Reply::sse(sse_body.clone()),
        Reply::sse(sse_body.clone()),
        Reply::sse(sse_body),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let long_session = format!("sess_{}", "z".repeat(80));
    let expected_key = &long_session[..64];

    // 1. With session_id: clamped prompt_cache_key + session-id + x-client-request-id.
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
            session_id: Some(Arc::from(long_session.as_str())),
            prior_tool_call_ids: None,
        },
        &mut |_| {},
    )
    .await;
    assert!(report.outcome.is_ok());

    // 2. Without session_id (e.g. compaction): omit prompt_cache_key and session headers.
    let no_session = call(model.as_ref(), request(false)).await;
    assert!(no_session.outcome.is_ok());

    // 3. Explicit custom headers override defaults without duplicates.
    let mut override_config = provider_config(&fixture.endpoint, "fixture-responses-model", None);
    override_config
        .headers
        .insert("session-id", "explicit-override", false)
        .unwrap();
    let override_model = OpenAiResponsesModel::new(
        override_config,
        SecretApiKey::new("fixture-not-a-real-key").unwrap(),
    )
    .unwrap();
    let overridden = ModelDriver::new(
        &override_model,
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
            session_id: Some(Arc::from("sess-from-context")),
            prior_tool_call_ids: None,
        },
        &mut |_| {},
    )
    .await;
    assert!(overridden.outcome.is_ok());

    let requests = fixture.finish().await;
    assert_eq!(requests.len(), 3);

    let r0_head = requests[0].head.to_ascii_lowercase();
    assert!(r0_head.contains(&format!("session-id: {expected_key}\r\n")));
    assert!(r0_head.contains(&format!("x-client-request-id: {expected_key}\r\n")));
    assert_eq!(requests[0].body["prompt_cache_key"], expected_key);

    let r1_head = requests[1].head.to_ascii_lowercase();
    assert!(!r1_head.contains("session-id:"));
    assert!(!r1_head.contains("x-client-request-id:"));
    assert!(requests[1].body.get("prompt_cache_key").is_none());

    let r2_head = requests[2].head.to_ascii_lowercase();
    assert_eq!(r2_head.matches("session-id:").count(), 1);
    assert!(r2_head.contains("session-id: explicit-override\r\n"));
    assert!(r2_head.contains("x-client-request-id: sess-from-context\r\n"));
    assert_eq!(requests[2].body["prompt_cache_key"], "sess-from-context");
}

#[tokio::test]
async fn responses_tolerates_unknown_output_items_and_lifecycle_extensions() {
    let mcp_added = json!({"type":"mcp_call","id":"mcp_1","server_label":"docs","name":"search","arguments":""});
    let mcp_done = json!({"type":"mcp_call","id":"mcp_1","server_label":"docs","name":"search","arguments":"{\"q\":\"rust\"}","output":"ok","status":"completed"});
    let img_added = json!({"type":"image_generation_call","id":"img_1","status":"in_progress"});
    let img_done = json!({"type":"image_generation_call","id":"img_1","status":"completed","result":"base64=="});
    let msg_done = json!({"type":"message","id":"msg_after_unknown","role":"assistant","status":"completed","content":[{"type":"output_text","text":"answer"}]});

    let mixed_events = vec![
        json!({"type":"response.created","response":{"id":"resp_open","status":"queued","output":[],"extra_field":true}}),
        json!({"type":"response.in_progress","response":{"id":"resp_open","status":"in_progress","output":[mcp_added]}}),
        json!({"type":"response.output_item.added","output_index":0,"item":mcp_added}),
        json!({"type":"response.mcp_call_arguments.delta","output_index":0,"item_id":"mcp_1","delta":"{\"q\":"}),
        json!({"type":"response.mcp_call_arguments.done","output_index":0,"item_id":"mcp_1","arguments":"{\"q\":\"rust\"}"}),
        json!({"type":"response.mcp_call.completed","output_index":0,"item_id":"mcp_1"}),
        json!({"type":"response.output_item.done","output_index":0,"item":mcp_done}),
        json!({"type":"response.output_item.added","output_index":1,"item":img_added}),
        json!({"type":"response.image_generation_call.partial_image","output_index":1,"item_id":"img_1","partial_image_index":0,"partial_image_b64":"AA=="}),
        json!({"type":"response.output_item.done","output_index":1,"item":img_done}),
        json!({"type":"response.output_item.added","output_index":2,"item":{"type":"message","id":"msg_after_unknown","role":"assistant","status":"in_progress","content":[]}}),
        json!({"type":"response.content_part.added","output_index":2,"item_id":"msg_after_unknown","content_index":0,"part":{"type":"output_text","text":""}}),
        json!({"type":"response.output_text.delta","output_index":2,"item_id":"msg_after_unknown","content_index":0,"delta":"answer"}),
        json!({"type":"response.output_text.done","output_index":2,"item_id":"msg_after_unknown","content_index":0,"text":"answer"}),
        json!({"type":"response.content_part.done","output_index":2,"item_id":"msg_after_unknown","content_index":0,"part":{"type":"output_text","text":"answer"}}),
        json!({"type":"response.output_item.done","output_index":2,"item":msg_done}),
        json!({"type":"response.completed","response":{"id":"resp_open","status":"completed","output":[mcp_done.clone(), img_done.clone(), msg_done]}}),
    ];

    let only_ignored_events = vec![
        json!({"type":"response.created","response":{"id":"resp_only_ignored","status":"in_progress","output":[]}}),
        json!({"type":"response.completed","response":{"id":"resp_only_ignored","status":"completed","output":[mcp_done]}}),
    ];

    let fixture = Fixture::start(vec![
        Reply::sse(body(&mixed_events)),
        Reply::sse(final_text("replayed")),
        Reply::sse(body(&only_ignored_events)),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let report = call(model.as_ref(), request(false)).await;
    let response = answer(&report);
    assert!(matches!(
        response.parts(),
        [AssistantPart::Text(text)] if text.as_ref() == "answer"
    ));

    let next = ModelRequest::new(
        vec![
            replay_message(response),
            ModelMessage::user("next").unwrap(),
        ],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(model.as_ref(), next).await.outcome.is_ok());

    let only_ignored = call(model.as_ref(), request(false)).await;
    assert!(only_ignored.outcome.is_ok());
    assert!(answer(&only_ignored).parts().is_empty());

    let requests = fixture.finish().await;
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[1].body["input"].as_array().unwrap().len(), 2);
    assert_eq!(requests[1].body["input"][0]["id"], "msg_after_unknown");
}

#[tokio::test]
async fn responses_bare_503_and_529_are_retryable_not_started() {
    for (status, raw_body) in [(503, "<html>503 Service Unavailable</html>"), (529, "")] {
        let fixture = Fixture::start(vec![
            Reply::error(status, raw_body),
            Reply::sse(final_text("recovered")),
        ])
        .await;
        let model = provider(&fixture.endpoint);
        let report = call_retrying(model.as_ref(), request(false)).await;
        assert!(report.outcome.is_ok(), "HTTP {status}");
        assert_eq!(report.attempts, 2);
        assert_eq!(fixture.finish().await.len(), 2);

        let single = Fixture::start(vec![Reply::error(status, raw_body)]).await;
        let err = match provider(&single.endpoint)
            .start(
                request(false),
                ModelCallContext::new(
                    LoopId::new().unwrap(),
                    0,
                    CancellationToken::new(),
                    Instant::now() + Duration::from_secs(3),
                ),
            )
            .await
        {
            Ok(_) => panic!("expected HTTP {status} rejection"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ModelErrorKind::ProviderUnavailable);
        assert_eq!(err.delivery(), DeliveryState::NotStarted);
        assert!(matches!(err.retry_hint(), RetryHint::Retryable { .. }));
        assert_eq!(single.finish().await.len(), 1);
    }
}

#[tokio::test]
async fn responses_tolerates_omitted_added_omitted_part_events_and_sparse_indices() {
    let events = vec![
        json!({"type":"response.created","response":{"id":"resp_sparse","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_custom_phase","role":"assistant","phase":"planning_draft","content":[]}}),
        json!({"type":"response.output_text.delta","output_index":0,"delta":"draft"}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_custom_phase","role":"assistant","phase":"planning_draft","status":"completed","content":[{"type":"output_text","text":"draft"}]}}),
        // Skip output_index 1, 2 and omit output_item.added for index 3 and 7.
        json!({"type":"response.output_item.done","output_index":3,"item":{"type":"message","id":"msg_done_only","role":"assistant","status":"completed","content":[{"type":"output_text","text":" done"}]}}),
        json!({"type":"response.output_item.done","output_index":7,"item":{"type":"function_call","id":"fc_done_only","call_id":"call_done_only","name":"echo","arguments":"{\"value\":\"ok\"}","status":"completed"}}),
        json!({"type":"response.completed","response":{"id":"resp_sparse","status":"completed","output":[]}}),
    ];
    let fixture = Fixture::start(vec![
        Reply::sse(body(&events)),
        Reply::sse(final_text("after")),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let report = call(model.as_ref(), request(true)).await;
    let response = answer(&report);
    assert_eq!(response.finish_reason(), ModelFinishReason::ToolCalls);
    assert!(
        matches!(&response.parts()[0], AssistantPart::Text(text) if text.as_ref() == "draft done")
    );
    assert_eq!(
        response.parts()[1].as_tool_call().unwrap().arguments(),
        &json!({"value":"ok"})
    );
    let next = ModelRequest::new(
        vec![
            replay_message(response),
            ModelMessage::tool_with_outcome(
                "call_done_only".parse().unwrap(),
                ToolOutput::new("ok").unwrap(),
                ToolResultOutcome::Success,
            )
            .unwrap(),
        ],
        specs(),
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(model.as_ref(), next).await.outcome.is_ok());
    let requests = fixture.finish().await;
    assert_eq!(requests[1].body["input"][0]["phase"], "planning_draft");
    assert_eq!(requests[1].body["input"][1]["id"], "msg_done_only");
    assert_eq!(requests[1].body["input"][2]["id"], "fc_done_only");
}

#[tokio::test]
async fn responses_refusal_done_only_finishes_refused_and_rejects_mixed_tool() {
    let refusal_only = vec![
        json!({"type":"response.created","response":{"id":"resp_refuse","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_ref","role":"assistant","status":"completed","content":[{"type":"refusal","refusal":"cannot help"}]}}),
        json!({"type":"response.completed","response":{"id":"resp_refuse","status":"completed","output":[]}}),
    ];
    let mixed = vec![
        json!({"type":"response.created","response":{"id":"resp_mix","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_ref","role":"assistant","content":[]}}),
        json!({"type":"response.refusal.delta","output_index":0,"delta":"cannot help"}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_ref","role":"assistant","status":"completed","content":[{"type":"refusal","refusal":"cannot help"}]}}),
        json!({"type":"response.output_item.done","output_index":1,"item":{"type":"function_call","id":"fc_mix","call_id":"call_mix","name":"echo","arguments":"{}","status":"completed"}}),
        json!({"type":"response.completed","response":{"id":"resp_mix","status":"completed","output":[]}}),
    ];
    let fixture = Fixture::start(vec![
        Reply::sse(body(&refusal_only)),
        Reply::sse(body(&mixed)),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let r1 = call(model.as_ref(), request(false)).await;
    assert_eq!(answer(&r1).finish_reason(), ModelFinishReason::Refused);
    let r2 = call(model.as_ref(), request(true)).await;
    assert_eq!(
        r2.outcome.unwrap_err().error().kind(),
        ModelErrorKind::InvalidProviderResponse
    );
    assert_eq!(fixture.finish().await.len(), 2);
}

#[tokio::test]
async fn responses_incomplete_max_output_tokens_guards_empty_and_accepts_response_done() {
    let done_length = vec![
        json!({"type":"response.created","response":{"id":"resp_len","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_len","role":"assistant","status":"incomplete","content":[{"type":"output_text","text":"cut"}]}}),
        json!({"type":"response.done","response":{"id":"resp_len","status":"incomplete","output":[],"incomplete_details":{"reason":"max_output_tokens"}}}),
    ];
    let empty_length = vec![
        json!({"type":"response.created","response":{"id":"resp_empty_len","status":"in_progress","output":[]}}),
        json!({"type":"response.incomplete","response":{"id":"resp_empty_len","status":"incomplete","output":[],"incomplete_details":{"reason":"max_output_tokens"}}}),
    ];
    let fixture = Fixture::start(vec![
        Reply::sse(body(&done_length)),
        Reply::sse(body(&empty_length)),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let r1 = call(model.as_ref(), request(false)).await;
    assert_eq!(answer(&r1).finish_reason(), ModelFinishReason::Length);
    let r2 = call(model.as_ref(), request(false)).await;
    assert_eq!(
        r2.outcome.unwrap_err().error().kind(),
        ModelErrorKind::IncompleteResponse
    );
    assert_eq!(fixture.finish().await.len(), 2);
}

#[tokio::test]
async fn responses_azure_backfills_encrypted_content_and_keeps_unknown_reasoning_fields() {
    let events = vec![
        json!({"type":"response.created","response":{"id":"resp_az","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning","id":"rs_az","summary":[]}}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"rs_az","status":"completed","summary":[{"type":"summary_text","text":"plan"}],"future_meta":{"tier":2}}}),
        json!({"type":"response.completed","response":{"id":"resp_az","status":"completed","output":[{"type":"reasoning","id":"rs_az","status":"completed","summary":[{"type":"summary_text","text":"plan"}],"encrypted_content":"azure-cipher"}]}}),
    ];
    let fixture = Fixture::start(vec![
        Reply::sse(body(&events)),
        Reply::sse(final_text("next")),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let report = call(model.as_ref(), request(false)).await;
    let response = answer(&report);
    let item = &response.provider_replay().unwrap().payload()["items"][0]["item"];
    assert_eq!(item["encrypted_content"], "azure-cipher");
    assert_eq!(item["future_meta"], json!({"tier":2}));
    let next = ModelRequest::new(
        vec![
            replay_message(response),
            ModelMessage::user("continue").unwrap(),
        ],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(model.as_ref(), next).await.outcome.is_ok());
    let requests = fixture.finish().await;
    assert_eq!(
        requests[1].body["input"][0]["encrypted_content"],
        "azure-cipher"
    );
    assert_eq!(
        requests[1].body["input"][0]["future_meta"],
        json!({"tier":2})
    );
}

#[tokio::test]
async fn responses_rejects_unfinished_tool_and_clamps_max_tokens_with_response_done() {
    let unfinished = vec![
        json!({"type":"response.created","response":{"id":"resp_unf","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc_unf","call_id":"call_unf","name":"echo","arguments":"","status":"in_progress"}}),
        json!({"type":"response.function_call_arguments.delta","output_index":0,"delta":"{\"value\":\"x\"}"}),
        json!({"type":"response.completed","response":{"id":"resp_unf","status":"completed","output":[]}}),
    ];
    let done_empty = vec![
        json!({"type":"response.created","response":{"id":"resp_done","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_d","role":"assistant","status":"completed","content":[{"type":"output_text","text":"via done"}]}}),
        json!({"type":"response.done","response":{"id":"resp_done","status":"completed","output":[]}}),
    ];
    let fixture = Fixture::start(vec![
        Reply::sse(body(&unfinished)),
        Reply::sse(body(&done_empty)),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let r1 = call(model.as_ref(), request(true)).await;
    let failure = r1.outcome.unwrap_err();
    assert_eq!(
        failure.error().kind(),
        ModelErrorKind::InvalidProviderResponse
    );
    assert!(
        failure
            .partial
            .unwrap()
            .content
            .iter()
            .all(|p| p.as_tool_call().is_none())
    );

    let capped = ModelRequest::new(
        request(false).messages().to_vec(),
        vec![],
        ModelLimits::new(None, Some(5)).unwrap(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    let r2 = call(model.as_ref(), capped).await;
    assert!(
        matches!(answer(&r2).parts(), [AssistantPart::Text(text)] if text.as_ref() == "via done")
    );
    let requests = fixture.finish().await;
    assert_eq!(requests[1].body["max_output_tokens"], 16);
}

#[tokio::test]
async fn responses_rejects_invalid_json_and_accepts_snapshot_only_completed() {
    let snapshot_only = vec![
        json!({"type":"response.created","response":{"id":"resp_snap","status":"in_progress","output":[]}}),
        json!({"type":"response.completed","response":{"id":"resp_snap","status":"completed","output":[
            {"type":"message","id":"msg_snap","role":"assistant","status":"completed","content":[{"type":"output_text","text":"snapshot"}]},
            {"type":"function_call","id":"fc_snap","call_id":"call_snap","name":"echo","arguments":"{\"value\":\"s\"}","status":"completed"}
        ]}}),
    ];
    let fixture = Fixture::start(vec![
        Reply::sse("data: {not-json\n\n".to_owned()),
        Reply::sse(body(&snapshot_only)),
    ])
    .await;
    let model = provider(&fixture.endpoint);
    let r1 = call(model.as_ref(), request(false)).await;
    let err1 = r1.outcome.unwrap_err();
    assert_eq!(err1.error().kind(), ModelErrorKind::InvalidProviderResponse);
    assert!(
        err1.error()
            .diagnostic()
            .message()
            .as_str()
            .contains("unparseable Responses event JSON")
    );
    let r2 = call(model.as_ref(), request(true)).await;
    let resp = answer(&r2);
    assert_eq!(resp.finish_reason(), ModelFinishReason::ToolCalls);
    assert!(matches!(&resp.parts()[0], AssistantPart::Text(t) if t.as_ref() == "snapshot"));
    assert_eq!(
        resp.parts()[1].as_tool_call().unwrap().arguments(),
        &json!({"value":"s"})
    );
    assert_eq!(fixture.finish().await.len(), 2);
}

#[tokio::test]
async fn responses_length_next_turn_replay_keeps_text_and_encrypted_reasoning_turn() {
    let text_len = vec![
        json!({"type":"response.created","response":{"id":"resp_tl","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_tl","role":"assistant","status":"incomplete","content":[{"type":"output_text","text":"truncated"}]}}),
        json!({"type":"response.incomplete","response":{"id":"resp_tl","status":"incomplete","output":[],"incomplete_details":{"reason":"max_output_tokens"}}}),
    ];
    let enc_len = vec![
        json!({"type":"response.created","response":{"id":"resp_el","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"rs_el","status":"incomplete","summary":[],"encrypted_content":"enc-cut"}}),
        json!({"type":"response.incomplete","response":{"id":"resp_el","status":"incomplete","output":[],"incomplete_details":{"reason":"max_output_tokens"}}}),
    ];
    let fixture = Fixture::start(vec![
        Reply::sse(body(&text_len)),
        Reply::sse(final_text("after text")),
        Reply::sse(body(&enc_len)),
        Reply::sse(final_text("after enc")),
    ])
    .await;
    let model = provider(&fixture.endpoint);

    let r_text = call(model.as_ref(), request(false)).await;
    let text_resp = answer(&r_text);
    assert_eq!(text_resp.finish_reason(), ModelFinishReason::Length);
    let next_text = ModelRequest::new(
        vec![
            ModelMessage::user("q1").unwrap(),
            replay_message(text_resp),
            ModelMessage::user("continue").unwrap(),
        ],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(model.as_ref(), next_text).await.outcome.is_ok());

    let r_enc = call(model.as_ref(), request(false)).await;
    let enc_resp = answer(&r_enc);
    assert_eq!(enc_resp.finish_reason(), ModelFinishReason::Length);
    assert!(enc_resp.parts().is_empty());
    let next_enc = ModelRequest::new(
        vec![
            ModelMessage::user("q2").unwrap(),
            replay_message(enc_resp),
            ModelMessage::user("continue").unwrap(),
        ],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    assert!(call(model.as_ref(), next_enc).await.outcome.is_ok());

    let requests = fixture.finish().await;
    assert_eq!(requests.len(), 4);
    assert_eq!(
        requests[1].body["input"][1]["content"][0]["text"],
        "truncated"
    );
    assert!(requests[1].body["input"][1].get("id").is_none());
    assert_eq!(
        requests[3].body["input"][1]["content"][0]["text"],
        minicore_host_provider::OMITTED_REASONING
    );
}

#[tokio::test]
async fn responses_annotation_before_done_sparse_content_index_and_multipart_done() {
    let citation = json!({"type":"url_citation","url":"https://example.com/a","title":"A","start_index":0,"end_index":4});
    let ann_before_text = vec![
        json!({"type":"response.created","response":{"id":"resp_ann","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_ann","role":"assistant","status":"in_progress","content":[]}}),
        json!({"type":"response.output_text.annotation.added","output_index":0,"content_index":0,"annotation_index":0,"annotation":citation}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_ann","role":"assistant","status":"completed","content":[{"type":"output_text","text":"Spec","annotations":[]}]}}),
        json!({"type":"response.completed","response":{"id":"resp_ann","status":"completed","output":[]}}),
    ];
    let sparse_idx = vec![
        json!({"type":"response.created","response":{"id":"resp_sp","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_sp","role":"assistant","status":"in_progress","content":[]}}),
        json!({"type":"response.output_text.delta","output_index":0,"content_index":10_000_000,"delta":"huge ok"}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_sp","role":"assistant","status":"completed","content":[]}}),
        json!({"type":"response.completed","response":{"id":"resp_sp","status":"completed","output":[]}}),
    ];
    let multipart = vec![
        json!({"type":"response.created","response":{"id":"resp_mp","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_mp","role":"assistant","status":"in_progress","content":[]}}),
        json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"hello"}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_mp","role":"assistant","status":"completed","content":[
            {"type":"output_text","text":"hello"},
            {"type":"output_text","text":" world"}
        ]}}),
        json!({"type":"response.completed","response":{"id":"resp_mp","status":"completed","output":[]}}),
    ];
    let fixture = Fixture::start(vec![
        Reply::sse(body(&ann_before_text)),
        Reply::sse(body(&sparse_idx)),
        Reply::sse(body(&multipart)),
    ])
    .await;
    let model = provider(&fixture.endpoint);

    let r1 = call(model.as_ref(), request(false)).await;
    let resp1 = answer(&r1);
    assert!(matches!(resp1.parts(), [AssistantPart::Text(t)] if t.as_ref() == "Spec"));
    let c1 = &resp1.provider_replay().unwrap().payload()["items"][0]["item"]["content"][0];
    assert_eq!(c1["text"], "Spec");
    assert_eq!(c1["annotations"], json!([citation]));

    let r2 = call(model.as_ref(), request(false)).await;
    let resp2 = answer(&r2);
    assert!(matches!(resp2.parts(), [AssistantPart::Text(t)] if t.as_ref() == "huge ok"));
    let c2 = resp2.provider_replay().unwrap().payload()["items"][0]["item"]["content"]
        .as_array()
        .unwrap();
    assert_eq!(c2.len(), 1);
    assert_eq!(c2[0]["text"], "huge ok");

    let r3 = call(model.as_ref(), request(false)).await;
    let resp3 = answer(&r3);
    assert!(matches!(resp3.parts(), [AssistantPart::Text(t)] if t.as_ref() == "hello world"));
    let c3 = resp3.provider_replay().unwrap().payload()["items"][0]["item"]["content"]
        .as_array()
        .unwrap();
    assert_eq!(c3.len(), 2);
    assert_eq!(c3[0]["text"], "hello");
    assert_eq!(c3[1]["text"], " world");
    assert_eq!(fixture.finish().await.len(), 3);
}

#[tokio::test]
async fn responses_incomplete_max_tokens_rejects_unstreamed_tool_and_failed_keeps_upstream_error() {
    let unstreamed_tool_len = vec![
        json!({"type":"response.created","response":{"id":"resp_ut","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_ut","role":"assistant","status":"incomplete","content":[{"type":"output_text","text":"partial"}]}}),
        json!({"type":"response.incomplete","response":{"id":"resp_ut","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[
            {"type":"message","id":"msg_ut","role":"assistant","status":"incomplete","content":[{"type":"output_text","text":"partial"}]},
            {"type":"function_call","id":"fc_unstreamed","call_id":"call_ut","name":"echo","arguments":"{}","status":"completed"}
        ]}}),
    ];
    let failed_no_id = vec![
        json!({"type":"response.failed","response":{"status":"failed","output":[],"error":{"code":"invalid_api_key","message":"bad key"}}}),
    ];
    let fixture = Fixture::start(vec![
        Reply::sse(body(&unstreamed_tool_len)),
        Reply::sse(body(&failed_no_id)),
    ])
    .await;
    let model = provider(&fixture.endpoint);

    let r1 = call(model.as_ref(), request(true)).await;
    let err1 = r1.outcome.unwrap_err();
    assert_eq!(err1.error().kind(), ModelErrorKind::IncompleteResponse);
    assert!(
        err1.partial
            .unwrap()
            .content
            .iter()
            .all(|p| p.as_tool_call().is_none())
    );

    let r2 = call(model.as_ref(), request(false)).await;
    let err2 = r2.outcome.unwrap_err();
    assert_eq!(err2.error().kind(), ModelErrorKind::AuthRejected);
    assert!(
        err2.error()
            .diagnostic()
            .message()
            .as_str()
            .contains("bad key")
    );
    assert_eq!(fixture.finish().await.len(), 2);
}

#[tokio::test]
async fn responses_omitted_done_normalizes_status_drops_dead_slot_and_backfills_reasoning() {
    let events = vec![
        json!({"type":"response.created","response":{"id":"resp_nd","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning","id":"rs_nd","summary":[]}}),
        json!({"type":"response.output_item.added","output_index":1,"item":{"type":"message","id":"msg_dead","role":"assistant","status":"in_progress","content":[]}}),
        json!({"type":"response.output_item.added","output_index":2,"item":{"type":"message","id":"msg_live","role":"assistant","status":"in_progress","content":[]}}),
        json!({"type":"response.output_text.delta","output_index":2,"delta":"live"}),
        json!({"type":"response.completed","response":{"id":"resp_nd","status":"completed","output":[
            {"type":"reasoning","id":"rs_nd","status":"completed","summary":[{"type":"summary_text","text":"think"}],"encrypted_content":"enc-nd"}
        ]}}),
    ];
    let ignored_mutated = vec![
        json!({"type":"response.created","response":{"id":"resp_ig","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"mcp_call","id":"mcp_1"}}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","id":"mcp_1","call_id":"call_1","name":"echo","arguments":"{}"}}),
        json!({"type":"response.completed","response":{"id":"resp_ig","status":"completed","output":[]}}),
    ];
    let fixture = Fixture::start(vec![
        Reply::sse(body(&events)),
        Reply::sse(body(&ignored_mutated)),
    ])
    .await;
    let model = provider(&fixture.endpoint);

    let r1 = call(model.as_ref(), request(false)).await;
    let resp1 = answer(&r1);
    assert!(
        matches!(resp1.parts(), [AssistantPart::Text(t), AssistantPart::Reasoning(r)] if t.as_ref() == "live" && r.text() == Some("think"))
    );
    let items = resp1.provider_replay().unwrap().payload()["items"]
        .as_array()
        .unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["item"]["encrypted_content"], "enc-nd");
    assert_eq!(items[1]["item"]["id"], "msg_live");
    assert_eq!(items[1]["item"]["status"], "completed");

    let r2 = call(model.as_ref(), request(true)).await;
    assert_eq!(
        r2.outcome.unwrap_err().error().kind(),
        ModelErrorKind::InvalidProviderResponse
    );
    assert_eq!(fixture.finish().await.len(), 2);
}
