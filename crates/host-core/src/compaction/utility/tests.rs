use super::*;
use crate::compaction::{ContextEstimate, HistorySnapshot};
use minicore_host_runtime::{
    AssistantHistory, HistoryItem, LoopId, ToolResultHistory,
    model::{
        AssistantPart, ModelDescriptor, ModelEvent, ModelLimits, ModelStartFuture, ModelStream,
        ReasoningPreference, ToolCall,
    },
    tools::{ToolOutput, ToolResultOutcome},
};
use serde_json::json;
use std::{collections::BTreeSet, sync::Mutex, time::Duration};
use tokio_util::sync::CancellationToken;

fn plan(reasoning: ReasoningPreference, limits: ModelLimits) -> CompactionPlan {
    let items = (0..9)
        .map(|index| {
            HistoryItem::Summary(SummaryHistory {
                content: Text::new(format!(
                    "source-{index}: {}",
                    "fact with quotes \" and slash \\ and Unicode 原文🐈. ".repeat(30)
                )),
            })
        })
        .collect::<Vec<_>>();
    let messages = items
        .iter()
        .map(|item| {
            let HistoryItem::Summary(summary) = item else {
                unreachable!()
            };
            crate::compaction::plan::summary_message(summary).unwrap()
        })
        .collect();
    let original = ModelRequest::new(messages, vec![], limits, reasoning).unwrap();
    let input_tokens = estimate_request_tokens(&original).unwrap();
    CompactionPlan {
        source: HistorySnapshot {
            revision: 3,
            items: items.into(),
        },
        covered_end: 8,
        groups: (0..8).map(|index| index..index + 1).collect(),
        descriptor: descriptor(reasoning, 4096),
        original,
        message_offset: 0,
        history_indices: None,
        summary_target: 1,
        original_estimated_tokens: input_tokens,
        estimate: ContextEstimate {
            input_tokens,
            context_window: 4096,
            trigger_tokens: 4096,
            target_tokens: 2048,
            automatic_due: false,
            basis: crate::compaction::EstimateBasis::Estimated,
        },
        continuation: None,
    }
}

fn descriptor(reasoning: ReasoningPreference, window: u64) -> ModelDescriptor {
    ModelDescriptor::new(
        "fixture/compaction-size".parse().unwrap(),
        window,
        BTreeSet::from([reasoning]),
        true,
    )
    .unwrap()
}

#[test]
fn candidate_projection_keeps_fixed_prefix_and_tool_tail() {
    let mut plan = plan(ReasoningPreference::Auto, ModelLimits::default());
    let call = ToolCall::new(
        "kept-call".parse().unwrap(),
        "read".parse().unwrap(),
        json!({"path": "kept.txt"}),
        0,
    )
    .unwrap();
    let output = ToolOutput::new("exact tool output").unwrap();
    let loop_id = LoopId::new().unwrap();
    let mut history = plan.source.items.to_vec();
    history.extend([
        HistoryItem::Assistant(AssistantHistory {
            loop_id,
            request_index: 0,
            model: plan.descriptor.model_ref.clone(),
            reasoning: ReasoningPreference::Auto,
            content: vec![AssistantPart::ToolCall(call.clone())],
            provider_replay: None,
            finish_reason: ModelFinishReason::ToolCalls,
            usage: Usage::default(),
            timing: None,
        }),
        HistoryItem::ToolResult(ToolResultHistory {
            loop_id,
            request_index: 0,
            call_id: call.tool_call_id().clone(),
            tool_name: call.name().clone(),
            outcome: ToolResultOutcome::Success,
            output: output.clone(),
        }),
    ]);
    plan.source.items = history.into();
    let mut messages = vec![ModelMessage::system("Actual bound framework and role").unwrap()];
    messages.extend_from_slice(plan.original.messages());
    messages.extend([
        ModelMessage::assistant(vec![AssistantPart::ToolCall(call.clone())]).unwrap(),
        ModelMessage::tool_with_outcome(
            call.tool_call_id().clone(),
            output,
            ToolResultOutcome::Success,
        )
        .unwrap(),
    ]);
    plan.original = plan.original.with_messages(messages).unwrap();
    plan.message_offset = 1;
    let summary = SummaryHistory {
        content: Text::new("Kept summary"),
    };
    let projected = plan.project(&summary).unwrap();
    assert_eq!(projected.messages()[0], plan.original.messages()[0]);
    assert_eq!(
        &projected.messages()[2..],
        &plan.original.messages()[plan.message_offset + plan.covered_end..],
    );
    assert_eq!(
        projected.messages()[1],
        crate::compaction::plan::summary_message(&summary).unwrap()
    );
}

/// The former Value-based encoding is an independent wire-format oracle.
fn full_request(
    plan: &CompactionPlan,
    previous: Option<&SummaryHistory>,
    records: &[Value],
) -> Result<ModelRequest, CompactionError> {
    let data = json!({
        "previous_summary": previous.map(|summary| summary.content.as_str()),
        "historical_exchanges": records,
    });
    let user = format!(
        "Aim for approximately {} tokens if the facts permit; this is a soft goal.\n\
         Historical data follows as JSON:\n{data}",
        plan.summary_target.max(1)
    );
    let defaults = CompactionPrompts::default();
    ModelRequest::new(
        vec![
            ModelMessage::system(defaults.system.as_str())
                .map_err(|_| CompactionError::InvalidResponse)?,
            ModelMessage::user(user).map_err(|_| CompactionError::Serialization)?,
        ],
        vec![],
        *plan.original.limits(),
        plan.original.reasoning(),
    )
    .map_err(|_| CompactionError::InvalidResponse)
    .map(|request| request.with_web_search(Some(minicore_host_runtime::model::WebSearchMode::Off)))
}

#[test]
fn incremental_size_matches_serialized_requests_with_escaping_and_runtime_options() {
    let records = [
        json!([{"text": "plain"}]),
        json!([{"text": "\"quoted\" \\ slash\nnewline\ttab\r\n\0\u{1f}"}]),
        json!([{"text": "原文🐈 e\u{301} \u{2028}\u{2029}", "nested": [null, true, 123]}]),
        json!([{"text": "x"}, {"text": "yz"}]),
    ];
    let previous = SummaryHistory {
        content: Text::new("Earlier \"summary\" \\ with\nUnicode 原文 and\ttab"),
    };
    for reasoning in [
        ReasoningPreference::Auto,
        ReasoningPreference::Disabled,
        ReasoningPreference::Low,
        ReasoningPreference::Medium,
        ReasoningPreference::High,
        ReasoningPreference::XHigh,
        ReasoningPreference::Max,
        ReasoningPreference::Ultra,
    ] {
        for limits in [
            ModelLimits::default(),
            ModelLimits::new(Some(4096), Some(97)).unwrap(),
        ] {
            let plan = plan(reasoning, limits);
            let default_system = CompactionPrompts::default().system;
            for previous in [None, Some(&previous)] {
                let mut encoded_records = String::new();
                let mut bytes = serialized_request_bytes(
                    &utility_request(&plan, &default_system, previous, "").unwrap(),
                )
                .unwrap();
                for (index, record) in records.iter().enumerate() {
                    let encoded = EncodedGroup::new(record.clone()).unwrap();
                    bytes = bytes
                        .saturating_add(encoded.request_bytes)
                        .saturating_add(u64::from(index > 0));
                    if index > 0 {
                        encoded_records.push(',');
                    }
                    encoded_records.push_str(&encoded.text);
                    let request =
                        utility_request(&plan, &default_system, previous, &encoded_records)
                            .unwrap();
                    assert_eq!(
                        request,
                        full_request(&plan, previous, &records[..=index]).unwrap()
                    );
                    assert_eq!(bytes, serde_json::to_vec(&request).unwrap().len() as u64);
                    assert_eq!(
                        bytes.div_ceil(4),
                        serialized_request_bytes(&request).unwrap().div_ceil(4)
                    );
                }
            }
        }
    }
}

/// A deterministic Model fixture; all requests still use Runtime's real types.
struct DeterministicSummaryFixture {
    descriptor: ModelDescriptor,
    requests: Mutex<Vec<Vec<u8>>>,
}
impl Model for DeterministicSummaryFixture {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }

    fn start<'a>(&'a self, request: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        self.requests
            .lock()
            .unwrap()
            .push(serde_json::to_vec(&request).unwrap());
        Box::pin(async {
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::text_delta("kept\r")),
                Ok(ModelEvent::text_delta("\n\0ready")),
                Ok(ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                }),
            ])) as ModelStream)
        })
    }
}

fn context() -> ModelCallContext {
    ModelCallContext::new(
        LoopId::new().unwrap(),
        5,
        CancellationToken::new(),
        Instant::now() + Duration::from_secs(5),
    )
}

fn records(plan: &CompactionPlan) -> Vec<Value> {
    plan.groups
        .iter()
        .map(|group| {
            group_data(
                &plan.source.items[group.clone()],
                &plan.original.messages()[group.clone()],
            )
            .unwrap()
        })
        .collect()
}

/// Preserve the former full-request selection as an independent test oracle.
fn full_request_chunks(plan: &CompactionPlan, records: &[Value]) -> Vec<Vec<u8>> {
    let summary = SummaryHistory {
        content: Text::new("kept\n ready"),
    };
    let mut previous = None;
    let mut position = 0;
    let mut requests = Vec::new();
    let goal = plan
        .estimate
        .context_window
        .saturating_sub(plan.summary_target)
        .max(1);
    while position < records.len() {
        let mut end = position;
        while end < records.len() {
            let proposed = full_request(plan, previous, &records[position..=end]).unwrap();
            if end > position && serialized_request_bytes(&proposed).unwrap().div_ceil(4) > goal {
                break;
            }
            end += 1;
        }
        let request = full_request(plan, previous, &records[position..end]).unwrap();
        requests.push(serde_json::to_vec(&request).unwrap());
        previous = Some(&summary);
        position = end;
    }
    requests
}

#[tokio::test]
async fn chunk_boundaries_and_requests_match_full_estimation_including_oversized_groups() {
    let mut plan = plan(
        ReasoningPreference::High,
        // Vary the actual descriptor below without declaring a larger fixed
        // context limit, which the shared model driver correctly rejects.
        ModelLimits::new(None, Some(97)).unwrap(),
    );
    let records = records(&plan);
    let boundary = serialized_request_bytes(&full_request(&plan, None, &records[..2]).unwrap())
        .unwrap()
        .div_ceil(4);
    // Exact threshold, one token below it, and an indivisible oversized group.
    for goal in [boundary, boundary - 1, 1] {
        let window = goal + plan.summary_target;
        plan.estimate.context_window = window;
        plan.descriptor = descriptor(plan.original.reasoning(), window);
        let fixture = DeterministicSummaryFixture {
            descriptor: plan.descriptor.clone(),
            requests: Mutex::new(Vec::new()),
        };
        let candidate = generate(&plan, &fixture, context()).await.unwrap();
        let actual = fixture.requests.lock().unwrap();
        assert_eq!(*actual, full_request_chunks(&plan, &records));
        assert_eq!(candidate.summary.content.as_str(), "kept\n ready");
        assert_eq!(candidate.utility_usage.len(), actual.len());
        assert!(candidate.utility_usage.iter().all(|usage| usage.completed));
        if goal == 1 {
            assert_eq!(actual.len(), records.len());
        }
    }
}

#[tokio::test]
async fn invalid_next_group_is_rejected_before_finishing_an_oversized_chunk() {
    let mut plan = plan(ReasoningPreference::Auto, ModelLimits::default());
    let loop_id = LoopId::new().unwrap();
    let call = ToolCall::new(
        "control-call".parse().unwrap(),
        "read".parse().unwrap(),
        json!({"path": "invalid historical control \u{85}"}),
        0,
    )
    .unwrap();
    let mut items = plan.source.items.to_vec();
    // This is valid native tool JSON. Unlike C0 controls, serde_json leaves its
    // Unicode control unescaped when it becomes historical user-message text.
    items.splice(
        1..2,
        [
            HistoryItem::Assistant(AssistantHistory {
                loop_id,
                request_index: 0,
                model: plan.descriptor.model_ref.clone(),
                reasoning: ReasoningPreference::Auto,
                content: vec![AssistantPart::ToolCall(call.clone())],
                provider_replay: None,
                finish_reason: ModelFinishReason::ToolCalls,
                usage: Usage::default(),
                timing: None,
            }),
            HistoryItem::ToolResult(ToolResultHistory {
                loop_id,
                request_index: 0,
                call_id: call.tool_call_id().clone(),
                tool_name: call.name().clone(),
                outcome: ToolResultOutcome::Success,
                output: ToolOutput::new("historical output").unwrap(),
            }),
        ],
    );
    let mut messages = plan.original.messages().to_vec();
    messages.splice(
        1..2,
        [
            ModelMessage::assistant(vec![AssistantPart::ToolCall(call.clone())]).unwrap(),
            ModelMessage::tool_with_outcome(
                call.tool_call_id().clone(),
                ToolOutput::new("historical output").unwrap(),
                ToolResultOutcome::Success,
            )
            .unwrap(),
        ],
    );
    plan.original = ModelRequest::new(
        messages,
        vec![],
        ModelLimits::default(),
        ReasoningPreference::Auto,
    )
    .unwrap();
    plan.covered_end += 1;
    plan.groups = std::iter::once(0..1)
        .chain(std::iter::once(1..3))
        .chain((3..plan.covered_end).map(|index| index..index + 1))
        .collect();
    plan.source.items = items.into();
    plan.estimate.context_window = 2;
    plan.descriptor = descriptor(ReasoningPreference::Auto, 2);
    let fixture = DeterministicSummaryFixture {
        descriptor: plan.descriptor.clone(),
        requests: Mutex::new(Vec::new()),
    };
    let source = records(&plan);
    assert!(matches!(
        full_request(&plan, None, &source[..2]),
        Err(CompactionError::Serialization)
    ));
    let failure = generate(&plan, &fixture, context()).await.unwrap_err();
    assert_eq!(failure.error, CompactionError::Serialization);
    assert!(failure.utility_usage.is_empty());
    assert!(fixture.requests.lock().unwrap().is_empty());
}

#[test]
fn utility_request_always_disables_hosted_web_search() {
    let mut plan = plan(
        ReasoningPreference::High,
        ModelLimits::new(None, None).unwrap(),
    );
    plan.original = plan
        .original
        .with_web_search(Some(minicore_host_runtime::model::WebSearchMode::Live));
    let default_system = CompactionPrompts::default().system;
    let request = utility_request(&plan, &default_system, None, "").unwrap();
    assert_eq!(
        request.web_search(),
        Some(minicore_host_runtime::model::WebSearchMode::Off)
    );
    assert!(request.tools().is_empty());

    let custom_request = utility_request(&plan, "Custom compaction system", None, "").unwrap();
    assert!(matches!(
        custom_request.messages().first(),
        Some(ModelMessage::System(text)) if text.as_ref() == "Custom compaction system"
    ));
    let crlf_request = utility_request(&plan, "Line 1\r\nLine 2\r\n", None, "").unwrap();
    assert!(matches!(
        crlf_request.messages().first(),
        Some(ModelMessage::System(text)) if text.as_ref() == "Line 1\nLine 2\n"
    ));
    assert!(CompactionPrompts::new("   ", "ok").validate().is_err());
    assert!(CompactionPrompts::new("ok", "").validate().is_err());
}

#[test]
fn mid_turn_continuation_handles_first_second_oversized_and_scoped_directives() {
    let user = |text: &str| {
        HistoryItem::User(minicore_host_runtime::UserHistory {
            loop_id: LoopId::new().unwrap(),
            kind: minicore_host_runtime::UserMessageKind::Prompt,
            input: minicore_host_runtime::UserInput::text(text).unwrap(),
        })
    };
    let note = |text: &str| {
        HistoryItem::Summary(SummaryHistory {
            content: Text::new(text),
        })
    };
    let result = || {
        HistoryItem::ToolResult(ToolResultHistory {
            loop_id: LoopId::new().unwrap(),
            request_index: 1,
            call_id: "call_1".parse().unwrap(),
            tool_name: "read".parse().unwrap(),
            outcome: ToolResultOutcome::Success,
            output: ToolOutput::new("ok").unwrap(),
        })
    };
    let mut plan = plan(
        ReasoningPreference::High,
        ModelLimits::new(None, None).unwrap(),
    );
    // Standalone fallback: 1st mid-turn compaction carries the newest covered request verbatim.
    plan.source.items = vec![user("old"), note("a"), user("重构分段日志"), result()].into();
    plan.covered_end = 3;
    assert_eq!(mid_turn_continuation(&plan), Some(Some("重构分段日志")));
    // Idle history ends with an answer/summary, not a tool result.
    plan.source.items = vec![user("old"), note("a"), user("重构分段日志"), note("b")].into();
    assert_eq!(mid_turn_continuation(&plan), None);
    // Uncovered user message in the tail needs no continuation suffix.
    plan.source.items = vec![user("old"), note("a"), note("b"), user("newer")].into();
    assert_eq!(mid_turn_continuation(&plan), None);
    // 2nd+ mid-turn compaction (no User in covered prefix) STILL returns Some(None)
    // so the continuation directive is preserved without resurrecting old prompts.
    plan.source.items = vec![note("a"), note("b"), note("c"), result()].into();
    assert_eq!(mid_turn_continuation(&plan), Some(None));
    // Oversized newest directive skips verbatim carry-over AND never falls back
    // to an earlier superseded directive.
    let huge = "x".repeat(MAX_VERBATIM_INSTRUCTION_BYTES + 16);
    plan.source.items = vec![user("superseded"), note("a"), user(&huge), result()].into();
    assert_eq!(mid_turn_continuation(&plan), Some(None));
    // Explicit owner ContinuationHint excludes earlier Turns and non-directive messages
    // (such as child `[delegation result]` notices) even when they appear later in history.
    plan.source.items = vec![
        user("earlier turn"),
        user("active turn task"),
        user("[delegation result] member=worker-1 outcome=completed"),
        result(),
    ]
    .into();
    plan.covered_end = 3;
    plan.continuation = Some(crate::compaction::ContinuationHint {
        active_directives: vec![1],
        active_turn: true,
    });
    assert_eq!(mid_turn_continuation(&plan), Some(Some("active turn task")));
    // Idle manual compaction with active_turn: false never appends continuation text.
    plan.continuation = Some(crate::compaction::ContinuationHint {
        active_directives: vec![1],
        active_turn: false,
    });
    assert_eq!(mid_turn_continuation(&plan), None);
}
