use super::*;
use minicore_host_runtime::{
    AssistantHistory,
    model::{AssistantPart, ModelFinishReason, ReasoningPreference as RuntimeReasoning, Usage},
};

fn assistant(model: &str, usage: Usage) -> HistoryItem {
    HistoryItem::Assistant(AssistantHistory {
        loop_id: LoopId::new().unwrap(),
        request_index: 0,
        model: model.parse().unwrap(),
        reasoning: RuntimeReasoning::Auto,
        content: vec![AssistantPart::Text("ok".into())],
        provider_replay: None,
        finish_reason: ModelFinishReason::Stop,
        usage,
        timing: None,
    })
}

fn history(items: Vec<HistoryItem>) -> RequestHistory {
    RequestHistory {
        raw: Arc::new(items),
        summary: None,
        input_provenance: transcript::provenance::InputProvenance::default(),
        revision: 0,
        covered: 0,
        usage_from: 0,
        preserve_from: 0,
        active_turn_start: None,
        delegated_by: None,
        previous_coverage: 0,
    }
}

#[test]
fn usage_anchor_prefers_provider_input_tokens_without_cache_breakdown() {
    let older = assistant("test/model", Usage::new(1_000, 50, 0));
    let latest = assistant(
        "test/model",
        Usage::default().with_provider_token_parts(Some(8_500), Some(120)),
    );
    let req = history(vec![older, latest]);
    let anchor = req.usage_anchor("test/model").expect("latest anchor");
    assert_eq!(anchor.effective_item_index, 1);
    assert_eq!(anchor.input_tokens, 8_500);
    assert_eq!(anchor.output_tokens, None);
}

#[test]
fn usage_anchor_falls_back_to_disjoint_parts_and_skips_zero_provider_input() {
    let disjoint = assistant(
        "test/model",
        Usage::from_optional(Some(500), Some(40), Some(0))
            .with_cache_read_tokens(Some(300))
            .with_cache_write_tokens(Some(50)),
    );
    let zero_provider = assistant(
        "test/model",
        Usage::default().with_provider_token_parts(Some(0), Some(10)),
    );
    let req = history(vec![disjoint, zero_provider]);
    let anchor = req.usage_anchor("test/model").expect("fallback anchor");
    assert_eq!(anchor.effective_item_index, 0);
    assert_eq!(anchor.input_tokens, 850);
    assert_eq!(anchor.output_tokens, Some(40));
}
