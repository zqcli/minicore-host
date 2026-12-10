use super::*;
use minicore_host_runtime::model::{
    AssistantPart, ModelFinishReason, ModelTiming, ReasoningPreference, Usage,
};

#[test]
fn model_response_data_projects_model_and_timing_and_deserializes_legacy_json() {
    let history = AssistantHistory {
        loop_id: minicore_host_runtime::LoopId::new().unwrap(),
        request_index: 0,
        model: "fixture/sonnet".parse().unwrap(),
        reasoning: ReasoningPreference::Auto,
        content: vec![AssistantPart::Text("hi".into())],
        provider_replay: None,
        finish_reason: ModelFinishReason::Stop,
        usage: Usage::new(100, 50, 0),
        timing: Some(ModelTiming {
            first_token_ms: Some(420),
            duration_ms: Some(1_250),
        }),
    };
    let data = ModelResponseData::from(&history);
    assert_eq!(
        data.model.as_ref().map(|m| m.as_str()),
        Some("fixture/sonnet")
    );
    assert_eq!(data.timing, history.timing);
    assert_eq!(data.usage_scope, UsageScope::SingleRequest);
    assert_eq!(data.prompt_tokens, None);
    assert_eq!(data.generated_tokens, Some(50));

    let legacy: ModelResponseData = serde_json::from_value(serde_json::json!({
        "content": [],
        "finish_reason": "stop",
        "usage": {"input_tokens": 10, "output_tokens": 5}
    }))
    .unwrap();
    assert_eq!(legacy.model, None);
    assert_eq!(legacy.timing, None);
    assert_eq!(legacy.usage_scope, UsageScope::SingleRequest);
    assert_eq!(legacy.prompt_tokens, None);
    assert_eq!(legacy.generated_tokens, None);
}
