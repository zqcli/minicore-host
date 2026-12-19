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
