use super::*;
use minicore_host_runtime::{
    ToolCallId,
    model::{ModelLimits, ProviderReplay, ReasoningContent, ToolCall},
    tools::{ToolOutput, ToolResultOutcome, ToolSpec},
};
use serde_json::json;
use std::collections::BTreeSet;

fn descriptor() -> ModelDescriptor {
    ModelDescriptor::new(
        "fixture/chat".parse().unwrap(),
        128_000,
        BTreeSet::from([ReasoningPreference::Auto, ReasoningPreference::High]),
        true,
    )
    .unwrap()
}

#[test]
fn chat_request_preserves_multipart_history_and_exact_optional_fields() {
    let id = ToolCallId::new("original-call").unwrap();
    let exact_numbers: Value = serde_json::from_str(
        r#"{"integer":18446744073709551616001,"decimal":0.12345678901234567890123456789}"#,
    )
    .unwrap();
    let arguments =
        json!({"quote": "\"\\\n世界", "nested": {"enabled": true}, "numbers": exact_numbers});
    let schema = json!({"type": "object", "properties": {"quote": {"type": "string"}}, "examples": [exact_numbers]});
    let request = ModelRequest::new(
        vec![
            ModelMessage::system("system\n世界").unwrap(),
            ModelMessage::user("first input").unwrap(),
            ModelMessage::assistant(vec![
                AssistantPart::Text("a\"".into()),
                AssistantPart::Reasoning(
                    ReasoningContent::new(Some("r\\one".into()), None, None, None).unwrap(),
                ),
                AssistantPart::Text("界".into()),
                AssistantPart::Reasoning(
                    ReasoningContent::new(Some("r\ntwo".into()), None, None, None).unwrap(),
                ),
                AssistantPart::ToolCall(
                    ToolCall::new(id.clone(), "echo".parse().unwrap(), arguments.clone(), 0)
                        .unwrap(),
                ),
            ])
            .unwrap(),
            ModelMessage::tool_with_outcome(
                id,
                ToolOutput::new("line\n二").unwrap(),
                ToolResultOutcome::Success,
            )
            .unwrap(),
            ModelMessage::assistant_with_provider_replay(
                vec![],
                Some(
                    ProviderReplay::new(
                        REPLAY_FORMAT,
                        json!({"finish_reason": "stop", "usage": {}}),
                    )
                    .unwrap(),
                ),
            )
            .unwrap(),
            ModelMessage::user("continue").unwrap(),
        ],
        vec![ToolSpec::new("echo".parse().unwrap(), "Echo \"quoted\"", schema.clone()).unwrap()],
        ModelLimits::new(Some(65_536), Some(123)).unwrap(),
        ReasoningPreference::High,
    )
    .unwrap();
    let actual: Value =
        serde_json::from_slice(&encode("fixture-model", &descriptor(), &request, None).unwrap())
            .unwrap();
    assert_eq!(
        actual,
        json!({
            "model": "fixture-model",
            "messages": [
                {"role": "system", "content": "system\n世界"},
                {"role": "user", "content": "first input"},
                {"role": "assistant", "content": "a\"界", "reasoning_content": "r\\oner\ntwo",
                 "tool_calls": [{"id": "original-call", "type": "function",
                    "function": {"name": "echo", "arguments": arguments.to_string()}}]},
                {"role": "tool", "tool_call_id": "original-call", "content": "line\n二"},
                {"role": "assistant", "content": null},
                {"role": "user", "content": "continue"}
            ],
            "tools": [{"type": "function", "function": {
                "name": "echo", "description": "Echo \"quoted\"", "parameters": schema
            }}],
            "stream": true,
            "stream_options": {"include_usage": true},
            "n": 1,
            "max_completion_tokens": 123,
            "reasoning_effort": "high"
        })
    );
}

#[test]
fn corrupted_chat_replay_remains_invalid() {
    for payload in [
        json!({"finish_reason": "stop", "unknown": null}),
        json!({"usage": {}}),
        json!({"finish_reason": 1}),
        json!({"finish_reason": "stop", "usage": []}),
    ] {
        let request = ModelRequest::new(
            vec![
                ModelMessage::user("input").unwrap(),
                ModelMessage::assistant_with_provider_replay(
                    vec![AssistantPart::Text("prior".into())],
                    Some(ProviderReplay::new(REPLAY_FORMAT, payload).unwrap()),
                )
                .unwrap(),
            ],
            vec![],
            ModelLimits::default(),
            ReasoningPreference::Auto,
        )
        .unwrap();
        assert_eq!(
            encode("fixture-model", &descriptor(), &request, None)
                .unwrap_err()
                .kind(),
            ModelErrorKind::InvalidRequest
        );
    }
}

#[test]
fn foreign_reasoning_only_contributes_plain_text() {
    let reasoning = ReasoningContent::new(
        Some("plain".into()),
        Some("summary".into()),
        Some("encrypted".into()),
        Some("signature".into()),
    )
    .unwrap();
    let request = ModelRequest::new(
        vec![
            ModelMessage::user("input").unwrap(),
            ModelMessage::assistant_with_provider_replay(
                vec![AssistantPart::Reasoning(reasoning)],
                Some(ProviderReplay::new("foreign.provider", json!({"opaque": true})).unwrap()),
            )
            .unwrap(),
        ],
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    let actual: Value =
        serde_json::from_slice(&encode("fixture-model", &descriptor(), &request, None).unwrap())
            .unwrap();
    assert_eq!(
        actual["messages"][1],
        json!({"role":"assistant","content":null,"reasoning_content":"plain"})
    );
}
