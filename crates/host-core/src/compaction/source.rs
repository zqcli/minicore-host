use crate::compaction::CompactionError;
use minicore_host_runtime::{
    HistoryItem,
    model::{AssistantPart, ModelMessage},
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, ops::Range};

/// Merge overlapping waves transitively. Neither the retained suffix nor a
/// utility chunk may start between a call and its delayed result.
pub(crate) fn exchange_ranges(items: &[HistoryItem]) -> Result<Vec<Range<usize>>, CompactionError> {
    let mut waves = crate::prompt_history::wave_ends(items)
        .map_err(|_| CompactionError::InvalidHistory)?
        .peekable();
    let mut groups = Vec::new();
    let mut start = 0;
    while start < items.len() {
        let mut end = start + 1;
        while let Some((_, last)) = waves.next_if(|&(owner, _)| owner < end) {
            end = end.max(last + 1);
        }
        groups.push(start..end);
        start = end;
    }
    Ok(groups)
}

/// Summarization input is historical data, never executable assistant/tool
/// messages. Preserve full text, arguments, results, identities and outcomes.
/// Opaque provider replay and encrypted/signature artifacts are not prose and
/// are not decoded or exposed as text. Their presence is explicit instead.
pub(crate) fn group_data(
    items: &[HistoryItem],
    messages: &[ModelMessage],
) -> Result<Value, CompactionError> {
    if items.len() != messages.len() {
        return Err(CompactionError::InvalidHistory);
    }
    let results: BTreeSet<_> = items
        .iter()
        .filter_map(|item| match item {
            HistoryItem::ToolResult(result) => Some((
                result.loop_id,
                result.request_index,
                &result.call_id,
                &result.tool_name,
            )),
            _ => None,
        })
        .collect();
    let records: Result<Vec<_>, _> = items
        .iter()
        .zip(messages)
        .map(|(item, message)| Ok(match item {
            HistoryItem::User(user) => {
                let ModelMessage::User(text) = message else {
                    return Err(CompactionError::InvalidHistory);
                };
                // Reuse the actual prepared per-item input. Its source/reply
                // context is untrusted data, never parsed as owner authority.
                // Keep native kind/Loop identity without duplicating the text.
                json!({"type": "user", "data": {
                    "loop_id": user.loop_id, "kind": user.kind,
                    "input": {"text": text},
                }})
            }
            HistoryItem::Assistant(value) => {
                // The prepared message carries the target's replay decision.
                // Keep original tool identities even when native replay rewrote
                // delayed calls as historical observations.
                let ModelMessage::Assistant { provider_replay, .. } = message else {
                    return Err(CompactionError::InvalidHistory);
                };
                let omit_reasoning = provider_replay.is_none() && value.provider_replay.as_ref()
                    .is_some_and(|replay| minicore_host_provider::is_responses_replay_format(replay.format()));
                let portable = value.content.iter()
                    .filter(|part| !omit_reasoning || !matches!(part, AssistantPart::Reasoning(_)));
                let mut parts: Vec<_> = portable.map(|part| match part {
                    AssistantPart::Text(text) => json!({"type": "text", "text": text}),
                    AssistantPart::ToolCall(call) => {
                        let has_result = results.contains(&(
                            value.loop_id,
                            value.request_index,
                            call.tool_call_id(),
                            call.name(),
                        ));
                        json!({"type": "tool_call", "call": call,
                            "result_record": if has_result { "present" } else { "missing; execution and outcome are unknown" }})
                    }
                    AssistantPart::Reasoning(value) => json!({
                        "type": "reasoning", "text": value.text(), "summary": value.summary(),
                        "opaque_artifacts_present": value.encrypted().is_some() || value.signature().is_some(),
                    }),
                    AssistantPart::WebSearch(call) => json!({
                        "type": "web_search",
                        "id": call.id(),
                        "phase": call.phase(),
                        "action": call.action(),
                    }),
                }).collect();
                if omit_reasoning && parts.is_empty() {
                    parts.push(json!({"type":"text", "text": minicore_host_provider::OMITTED_REASONING}));
                }
                json!({"type": "assistant", "loop_id": value.loop_id,
                    "request_index": value.request_index, "model": value.model,
                    "parts": parts, "finish_reason": value.finish_reason,
                    "opaque_provider_metadata_present": value.provider_replay.is_some()})
            }
            // These Runtime variants contain no opaque provider replay. Their
            // native serialization retains the actual outcomes and provenance.
            item => json!(item),
        }))
        .collect();
    Ok(Value::Array(records?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use minicore_host_runtime::{
        AssistantHistory, LoopId,
        model::{ModelFinishReason, ProviderReplay, ReasoningContent, ReasoningPreference, Usage},
    };

    #[test]
    fn foreign_reasoning_only_response_is_a_placeholder_in_utility_data() {
        let reasoning = ReasoningContent::new(
            Some("private text".into()),
            Some("private summary".into()),
            Some("private-ciphertext".into()),
            Some("private-signature".into()),
        )
        .unwrap();
        let item = HistoryItem::Assistant(AssistantHistory {
            loop_id: LoopId::new().unwrap(),
            request_index: 0,
            model: "test/model".parse().unwrap(),
            reasoning: ReasoningPreference::Auto,
            content: vec![AssistantPart::Reasoning(reasoning)],
            provider_replay: Some(
                ProviderReplay::new(
                    "minicore-host.openai-responses.v1",
                    json!({"opaque":"private replay"}),
                )
                .unwrap(),
            ),
            finish_reason: ModelFinishReason::Stop,
            usage: Usage::default(),
            timing: None,
        });
        let placeholder = minicore_host_provider::OMITTED_REASONING;
        let projected =
            ModelMessage::assistant(vec![AssistantPart::Text(placeholder.into())]).unwrap();
        let data = group_data(&[item], &[projected]).unwrap();
        assert_eq!(
            data[0]["parts"],
            json!([{"type":"text", "text":placeholder}])
        );
        assert!(!data.to_string().contains("private"));
    }
}
