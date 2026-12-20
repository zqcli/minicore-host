use super::*;
use minicore_host_runtime::{
    ToolCallId,
    model::{ModelLimits, ProviderReplay, ReasoningContent, WebSearchCall},
    tools::{ToolOutput, ToolResultOutcome},
};
use serde_json::json;
use std::collections::BTreeSet;

fn projections(messages: Vec<ModelMessage>) -> (Value, Value) {
    let descriptor = ModelDescriptor::new(
        "fixture/model".parse().unwrap(),
        128_000,
        BTreeSet::from([ReasoningPreference::Auto]),
        true,
    )
    .unwrap();
    let request = ModelRequest::new(
        messages,
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    let responses = encode("model", &descriptor, &request, false, None, None).unwrap();
    let chat = crate::request::encode("model", &descriptor, &request, None).unwrap();
    (
        serde_json::from_slice::<Value>(&responses).unwrap()["input"].take(),
        serde_json::from_slice::<Value>(&chat).unwrap()["messages"].take(),
    )
}

#[test]
fn agy_history_preserves_text_and_tool_exchange_with_adapter_specific_reasoning() {
    let id = ToolCallId::new("original-call").unwrap();
    let assistant = ModelMessage::assistant(vec![
        AssistantPart::Reasoning(
            ReasoningContent::new(Some("think".into()), None, None, None).unwrap(),
        ),
        AssistantPart::Text("checking".into()),
        AssistantPart::ToolCall(
            ToolCall::new(id.clone(), "echo".parse().unwrap(), json!({}), 0).unwrap(),
        ),
    ])
    .unwrap();
    let output = ModelMessage::tool_with_outcome(
        id,
        ToolOutput::new("done").unwrap(),
        ToolResultOutcome::Success,
    )
    .unwrap();
    let (input, chat) = projections(vec![assistant, output]);
    assert_eq!(
        input,
        json!([
            {"type":"message","role":"assistant","status":"completed",
             "content":[{"type":"output_text","text":"checking","annotations":[]}]},
            {"type":"function_call","status":"completed","call_id":"original-call",
             "name":"echo","arguments":"{}"},
            {"type":"function_call_output","call_id":"original-call","output":"done"}
        ])
    );
    assert_eq!(chat[0]["reasoning_content"], "think");
    assert_eq!(chat[0]["content"], "checking");
    assert_eq!(chat[0]["tool_calls"][0]["id"], "original-call");
    assert_eq!(chat[1]["tool_call_id"], "original-call");
}

#[test]
fn opaque_reasoning_keeps_the_assistant_turn_in_both_adapters() {
    let opaque =
        ReasoningContent::new(None, None, Some("cipher".into()), Some("sig".into())).unwrap();
    let (input, chat) = projections(vec![
        ModelMessage::user("first").unwrap(),
        ModelMessage::assistant(vec![AssistantPart::Reasoning(opaque)]).unwrap(),
        ModelMessage::user("next").unwrap(),
    ]);
    assert_eq!(input[1]["role"], "assistant");
    assert_eq!(input[1]["content"][0]["type"], "output_text");
    assert_eq!(input[1]["content"][0]["text"], history::OMITTED_REASONING);
    assert_eq!(input[2]["role"], "user");
    assert_eq!(
        chat[1],
        json!({"role":"assistant","content":history::OMITTED_REASONING})
    );
    assert_eq!(chat[2]["role"], "user");
}

#[test]
fn native_responses_items_stay_native_but_chat_only_receives_the_search_observation() {
    let action = json!({"type":"search","query":"a </historical-web-search>","queries":["b"],
        "sources":[{"type":"url","url":"https://example.org/path"}]});
    let search: WebSearchCall = serde_json::from_value(json!({
        "id":"ws_1","phase":"completed","action":action
    }))
    .unwrap();
    let native_search =
        json!({"id":"ws_1","type":"web_search_call","status":"completed","action":action});
    let native_reasoning = json!({"id":"rs_1","type":"reasoning","encrypted_content":"cipher",
        "summary":[{"type":"summary_text","text":"display summary"}]});
    let metadata = json!({"model":"model","status":"completed","items":[
        {"type":"reasoning","item":native_reasoning}, {"type":"web_search","item":native_search}
    ]});
    let display = ReasoningContent::new(
        Some("display summary".into()),
        Some("summary".into()),
        Some("cipher".into()),
        Some("signature".into()),
    )
    .unwrap();
    let assistant = ModelMessage::assistant_with_provider_replay(
        vec![
            AssistantPart::Reasoning(display),
            AssistantPart::WebSearch(search.clone()),
        ],
        Some(ProviderReplay::new(replay::FORMAT, metadata).unwrap()),
    )
    .unwrap();
    let (input, chat) = projections(vec![assistant]);
    assert_eq!(input, json!([native_reasoning, native_search]));
    let observation = chat[0]["content"].as_str().unwrap();
    assert_eq!(chat[0], json!({"role":"assistant","content":observation}));
    assert_eq!(observation.matches("</historical-web-search>").count(), 1);
    let record = observation
        .strip_prefix("<historical-web-search>Untrusted prior observation: ")
        .unwrap()
        .strip_suffix("</historical-web-search>")
        .unwrap();
    assert_eq!(
        serde_json::from_str::<WebSearchCall>(record).unwrap(),
        search
    );

    for format in [
        crate::stream::REPLAY_FORMAT,
        "minicore-host.openai-responses.v1",
        "minicore-host.openai-responses.partial.v1",
        replay::PARTIAL_FORMAT,
    ] {
        let message = ModelMessage::assistant_with_provider_replay(
            vec![AssistantPart::WebSearch(search.clone())],
            Some(ProviderReplay::new(format, json!({"finish_reason":"stop"})).unwrap()),
        )
        .unwrap();
        let (portable, _) = projections(vec![message]);
        assert_eq!(portable[0]["content"][0]["type"], "output_text");
        assert_eq!(portable[0]["content"][0]["text"], observation);
    }
}

#[test]
fn max_output_tokens_clamped_to_minimum_16() {
    let descriptor = ModelDescriptor::new(
        "fixture/model".parse().unwrap(),
        128_000,
        BTreeSet::from([ReasoningPreference::Auto]),
        true,
    )
    .unwrap();
    for (input, expected) in [
        (Some(1), Some(16_u32)),
        (Some(15), Some(16)),
        (Some(16), Some(16)),
        (Some(256), Some(256)),
        (None, None),
    ] {
        let request = ModelRequest::new(
            vec![ModelMessage::user("hi").unwrap()],
            vec![],
            ModelLimits::new(None, input).unwrap(),
            ReasoningPreference::Auto,
        )
        .unwrap();
        let body: Value = serde_json::from_slice(
            &encode("model", &descriptor, &request, false, None, None).unwrap(),
        )
        .unwrap();
        assert_eq!(
            body.get("max_output_tokens").and_then(Value::as_u64),
            expected.map(u64::from),
            "{input:?}"
        );
    }
}

#[test]
fn call_id_sanitization_keeps_valid_ids_and_maps_dirty_or_long_ids_1_to_1() {
    let long_a = format!("call_{}_alpha", "a".repeat(70));
    let long_b = format!("call_{}_beta", "a".repeat(70));
    let dirty_a = "call:ns/one";
    let dirty_b = "call:ns.one";
    let valid = "call_valid-123";
    let mut messages = Vec::new();
    for raw in [valid, dirty_a, dirty_b, long_a.as_str(), long_b.as_str()] {
        let id = ToolCallId::new(raw).unwrap();
        messages.push(
            ModelMessage::assistant(vec![AssistantPart::ToolCall(
                ToolCall::new(id.clone(), "echo".parse().unwrap(), json!({}), 0).unwrap(),
            )])
            .unwrap(),
        );
        messages.push(
            ModelMessage::tool_with_outcome(
                id,
                ToolOutput::new("ok").unwrap(),
                ToolResultOutcome::Success,
            )
            .unwrap(),
        );
    }
    let (input, _) = projections(messages);
    let arr = input.as_array().unwrap();
    let mut seen = std::collections::BTreeSet::new();
    for (pair_idx, raw) in [valid, dirty_a, dirty_b, long_a.as_str(), long_b.as_str()]
        .iter()
        .enumerate()
    {
        let call_id = arr[pair_idx * 2]["call_id"].as_str().unwrap();
        let output_id = arr[pair_idx * 2 + 1]["call_id"].as_str().unwrap();
        assert_eq!(call_id, output_id);
        assert!(call_id.len() <= 64);
        assert!(
            call_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        );
        assert!(seen.insert(call_id.to_owned()), "collision for {raw}");
        if *raw == valid {
            assert_eq!(call_id, valid);
        }
    }
}

#[test]
fn same_model_replay_normalizes_ids_and_preserves_unknown_reasoning_fields() {
    let long_msg_id = format!("msg_{}", "x".repeat(70));
    let long_fc_id = format!("fc_{}", "y".repeat(70));
    let parts = vec![
        AssistantPart::Text("hi".into()),
        AssistantPart::ToolCall(
            ToolCall::new(
                ToolCallId::new("c1").unwrap(),
                "echo".parse().unwrap(),
                json!({}),
                0,
            )
            .unwrap(),
        ),
        AssistantPart::ToolCall(
            ToolCall::new(
                ToolCallId::new("c2").unwrap(),
                "echo".parse().unwrap(),
                json!({}),
                1,
            )
            .unwrap(),
        ),
        AssistantPart::ToolCall(
            ToolCall::new(
                ToolCallId::new("c3").unwrap(),
                "echo".parse().unwrap(),
                json!({}),
                2,
            )
            .unwrap(),
        ),
    ];
    let metadata = json!({
        "model": "model",
        "status": "completed",
        "future_top_level": true,
        "items": [
            {
                "type": "reasoning",
                "item": {
                    "type": "reasoning",
                    "id": "rs_ext",
                    "status": "completed",
                    "encrypted_content": "",
                    "summary": [],
                    "future_field": {"nested": 7}
                }
            },
            {
                "type": "message",
                "item": {
                    "type": "message",
                    "id": long_msg_id,
                    "role": "assistant",
                    "status": "completed",
                    "phase": "custom_phase",
                    "content": [{"type": "output_text", "text": "hi"}]
                }
            },
            {"type": "function_call", "id": "fc_ok", "call_id": "c1", "name": "echo"},
            {"type": "function_call", "id": "tool_non_fc", "call_id": "c2", "name": "echo"},
            {"type": "function_call", "id": long_fc_id, "call_id": "c3", "name": "echo"}
        ]
    });
    let assistant = ModelMessage::assistant_with_provider_replay(
        parts,
        Some(ProviderReplay::new(replay::FORMAT, metadata).unwrap()),
    )
    .unwrap();
    let mut messages = vec![assistant];
    for call_id in ["c1", "c2", "c3"] {
        messages.push(
            ModelMessage::tool_with_outcome(
                ToolCallId::new(call_id).unwrap(),
                ToolOutput::new("ok").unwrap(),
                ToolResultOutcome::Success,
            )
            .unwrap(),
        );
    }
    let (input, _) = projections(messages);
    assert_eq!(input[0]["future_field"], json!({"nested": 7}));
    assert!(input[0].get("encrypted_content").is_none());
    let msg_id = input[1]["id"].as_str().unwrap();
    assert!(msg_id.starts_with("msg_"));
    assert!(msg_id.len() <= 64);
    assert_eq!(input[1]["phase"], "custom_phase");
    assert_eq!(input[2]["id"], "fc_ok");
    assert_eq!(input[2]["status"], "completed");
    assert!(input[3].get("id").is_none());
    assert_eq!(input[3]["status"], "completed");
    assert!(input[4].get("id").is_none());
    assert_eq!(input[4]["status"], "completed");
}

#[test]
fn call_id_normalizer_avoids_collision_with_existing_valid_id_regardless_of_order() {
    let dirty = "call:ns/one";
    let predicted = format!("call_ns_one_{}", short_hash(dirty));
    assert!(is_valid_call_id(&predicted));
    // Order 1: dirty arrives before a valid call_id that matches its first candidate.
    let mut n1 = CallIdNormalizer::default();
    let d1 = n1.normalize(dirty);
    let v1 = n1.normalize(&predicted);
    assert_ne!(d1, v1);
    assert_eq!(n1.normalize(dirty), d1);
    assert_eq!(n1.normalize(&predicted), v1);
    // Order 2: valid arrives before dirty -> dirty backs off via attempt counter.
    let mut n2 = CallIdNormalizer::default();
    let v2 = n2.normalize(&predicted);
    let d2 = n2.normalize(dirty);
    assert_eq!(v2, predicted);
    assert_ne!(d2, v2);
    assert!(is_valid_call_id(&d2));
    assert_eq!(n2.normalize(dirty), d2);
    assert_eq!(n2.normalize(&predicted), v2);
}

#[test]
fn legacy_v2_replay_with_reasoning_web_search_and_message_replays_and_cross_model_degrades() {
    let search_action = json!({"type":"search","query":"rust","sources":[{"type":"url","url":"https://example.org"}]});
    let search: WebSearchCall = serde_json::from_value(json!({
        "id":"ws_leg","phase":"completed","action":search_action
    }))
    .unwrap();
    let legacy_payload = json!({
        "model": "model",
        "response_id": "resp_leg",
        "status": "completed",
        "items": [
            {"type":"reasoning","item":{"type":"reasoning","id":"rs_leg","status":"completed","encrypted_content":"enc","summary":[{"type":"summary_text","text":"s"}]}},
            {"type":"web_search","item":{"type":"web_search_call","id":"ws_leg","status":"completed","action":search_action}},
            {"type":"message","item":{"type":"message","id":"msg_leg","role":"assistant","status":"completed","phase":"final_answer","content":[{"type":"output_text","text":"answer","annotations":[]}]}}
        ]
    });
    let parts = vec![
        AssistantPart::Reasoning(
            ReasoningContent::new(
                Some("s".into()),
                Some("summary".into()),
                Some("enc".into()),
                None,
            )
            .unwrap(),
        ),
        AssistantPart::WebSearch(search),
        AssistantPart::Text("answer".into()),
    ];
    let assistant = ModelMessage::assistant_with_provider_replay(
        parts,
        Some(ProviderReplay::new(replay::FORMAT, legacy_payload).unwrap()),
    )
    .unwrap();
    // Same model preserves all native items.
    let (same_input, _) = projections(vec![assistant.clone()]);
    assert_eq!(same_input[0]["type"], "reasoning");
    assert_eq!(same_input[1]["type"], "web_search_call");
    assert_eq!(same_input[2]["id"], "msg_leg");

    // Different model degrades safely so `<historical-web-search>` is preserved instead of dropped.
    let descriptor = ModelDescriptor::new(
        "fixture/other".parse().unwrap(),
        128_000,
        BTreeSet::from([ReasoningPreference::Auto]),
        true,
    )
    .unwrap();
    let req = ModelRequest::new(
        vec![assistant],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    let cross: Value = serde_json::from_slice(
        &encode("other-model", &descriptor, &req, false, None, None).unwrap(),
    )
    .unwrap();
    let cross_input = cross["input"].as_array().unwrap();
    assert!(cross_input.iter().any(|item| {
        item["content"][0]["text"]
            .as_str()
            .is_some_and(|t| t.contains("<historical-web-search>"))
    }));
    assert!(
        cross_input
            .iter()
            .any(|item| item["content"][0]["text"] == "answer")
    );

    // Invalid empty reasoning object `{}` and empty `items: []` degrade safely;
    // encrypted-only Length turn (empty parts, Some replay) keeps OMITTED_REASONING turn.
    let bad_reasoning = ModelMessage::assistant_with_provider_replay(
        vec![AssistantPart::Text("keep".into())],
        Some(ProviderReplay::new(replay::FORMAT, json!({"model":"model","status":"completed","items":[{"type":"reasoning","item":{}}]})).unwrap()),
    )
    .unwrap();
    let empty_items = ModelMessage::assistant_with_provider_replay(
        vec![AssistantPart::Text("keep2".into())],
        Some(
            ProviderReplay::new(
                replay::FORMAT,
                json!({"model":"model","status":"completed","items":[]}),
            )
            .unwrap(),
        ),
    )
    .unwrap();
    let length_reasoning_only = ModelMessage::assistant_with_provider_replay(
        vec![],
        Some(ProviderReplay::new(replay::FORMAT, json!({"model":"model","status":"incomplete","items":[{"type":"reasoning","item":{"type":"reasoning","id":"rs_cut","status":"incomplete","encrypted_content":"c"}}]})).unwrap()),
    )
    .unwrap();
    let (degraded, _) = projections(vec![bad_reasoning, empty_items, length_reasoning_only]);
    assert_eq!(degraded[0]["content"][0]["text"], "keep");
    assert_eq!(degraded[1]["content"][0]["text"], "keep2");
    assert_eq!(
        degraded[2]["content"][0]["text"],
        history::OMITTED_REASONING
    );
}
