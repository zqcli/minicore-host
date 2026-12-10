use crate::{
    CompactionCandidate, CompactionError, CompactionPlan, estimate_request_tokens,
    plan::{serialized_request_bytes, serialized_string_content_bytes},
    source::group_data,
};
use minicore_host_runtime::{
    HistoryItem, SummaryHistory, Text,
    model::{
        AssistantPart, Model, ModelCallContext, ModelCallParams, ModelDriver, ModelDriverConfig,
        ModelDriverFailure, ModelErrorKind, ModelFinishReason, ModelMessage, ModelRequest,
        ModelResponse, Usage,
    },
};
use serde_json::Value;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

const RAW_DEFAULT_SYSTEM: &str = include_str!("../prompts/compaction.md");
const RAW_DEFAULT_CONTINUATION: &str = include_str!("../prompts/compaction-continuation.md");

fn normalize_line_endings(text: &str) -> std::borrow::Cow<'_, str> {
    if !text.contains('\r') {
        return std::borrow::Cow::Borrowed(text);
    }
    std::borrow::Cow::Owned(text.replace("\r\n", "\n").replace('\r', "\n"))
}

fn normalize_default_template(raw: &str) -> String {
    normalize_line_endings(raw)
        .trim_end_matches('\n')
        .to_owned()
}

fn wrap_compaction_resume(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with("<compaction-resume>") && trimmed.ends_with("</compaction-resume>") {
        trimmed.to_owned()
    } else {
        format!("<compaction-resume>\n{trimmed}\n</compaction-resume>")
    }
}

/// Prompt templates used when generating a compaction summary and optional
/// mid-turn continuation note.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompactionPrompts {
    pub system: String,
    pub continuation: String,
}

impl CompactionPrompts {
    pub fn new(system: impl Into<String>, continuation: impl Into<String>) -> Self {
        Self {
            system: system.into(),
            continuation: continuation.into(),
        }
    }

    fn validate(&self) -> Result<(), CompactionError> {
        if self.system.trim().is_empty()
            || self.system.contains('\0')
            || self.continuation.trim().is_empty()
            || self.continuation.contains('\0')
        {
            return Err(CompactionError::InvalidConfiguration);
        }
        Ok(())
    }
}

impl Default for CompactionPrompts {
    fn default() -> Self {
        Self {
            system: normalize_default_template(RAW_DEFAULT_SYSTEM),
            continuation: normalize_default_template(RAW_DEFAULT_CONTINUATION),
        }
    }
}

/// Upper byte bound for verbatim carry-over of a newly compacted active
/// instruction. Larger prompt payloads stay summarized rather than being
/// re-pasted verbatim on top of the summary.
const MAX_VERBATIM_INSTRUCTION_BYTES: usize = 4 * 1024;

/// One actual utility call, not a guessed total. `None` preserves absent usage.
/// `completed` means a valid Stop + EOF response, not that every token field is
/// known. Failed/cancelled calls retain any usage already reported on the stream.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UtilityUsage {
    pub request_index: u32,
    pub usage: Option<Usage>,
    pub completed: bool,
}

#[derive(Clone, Debug, thiserror::Error, PartialEq)]
#[error("{error}")]
pub struct GenerationFailure {
    pub error: CompactionError,
    pub utility_usage: Vec<UtilityUsage>,
}

/// Generate no-tools summaries through the shared model driver with one attempt per chunk,
/// using the built-in default compaction prompts.
pub async fn generate(
    plan: &CompactionPlan,
    model: &dyn Model,
    context: ModelCallContext,
) -> Result<CompactionCandidate, GenerationFailure> {
    generate_with_prompts(plan, model, context, &CompactionPrompts::default()).await
}

/// Generate no-tools summaries through the shared model driver with caller-supplied
/// compaction prompts.
pub async fn generate_with_prompts(
    plan: &CompactionPlan,
    model: &dyn Model,
    context: ModelCallContext,
    prompts: &CompactionPrompts,
) -> Result<CompactionCandidate, GenerationFailure> {
    let mut usage = Vec::new();
    let result = generate_inner(plan, model, context, prompts, &mut usage).await;
    match result {
        Ok(mut candidate) => {
            candidate.utility_usage = usage;
            Ok(candidate)
        }
        Err(error) => Err(GenerationFailure {
            error,
            utility_usage: usage,
        }),
    }
}

async fn generate_inner(
    plan: &CompactionPlan,
    model: &dyn Model,
    context: ModelCallContext,
    prompts: &CompactionPrompts,
    usage: &mut Vec<UtilityUsage>,
) -> Result<CompactionCandidate, CompactionError> {
    prompts.validate()?;
    check_active(&context)?;
    let remaining = context.deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(CompactionError::Timeout);
    }
    let driver = ModelDriver::new(
        model,
        ModelDriverConfig::new(remaining, 1, Duration::from_millis(250)),
    )?;
    if driver.descriptor() != &plan.descriptor {
        return Err(CompactionError::ModelChanged);
    }
    let mut position = 0;
    let mut previous: Option<SummaryHistory> = None;
    let mut pending = None;
    while position < plan.groups.len() {
        check_active(&context)?;
        let mut records = String::new();
        // The empty request supplies the actual Runtime envelope, instructions,
        // prior summary, limits and reasoning. Only the array's contents grow.
        let mut request_bytes = serialized_request_bytes(&utility_request(
            plan,
            &prompts.system,
            previous.as_ref(),
            &records,
        )?)?;
        let mut end = position;
        // Leave the desired summary room when possible; this is a chunking
        // signal, not a hard token ceiling or an application capacity quota.
        let chunk_goal = plan
            .estimate
            .context_window
            .saturating_sub(plan.summary_target)
            .max(1);
        loop {
            check_active(&context)?;
            let record = match pending.take() {
                Some(record) => record,
                None => {
                    let group = &plan.groups[end];
                    EncodedGroup::new(group_data(
                        &plan.source.items[group.clone()],
                        &plan.original.messages()
                            [plan.message_offset + group.start..plan.message_offset + group.end],
                    )?)?
                }
            };
            let proposed_bytes = request_bytes
                .saturating_add(record.request_bytes)
                .saturating_add(u64::from(!records.is_empty()));
            // Round once for the complete request. A first oversized exchange
            // remains indivisible and is still sent to the actual provider.
            if end > position && proposed_bytes.div_ceil(4) > chunk_goal {
                pending = Some(record);
                break;
            }
            if !records.is_empty() {
                records.push(',');
            }
            records.push_str(&record.text);
            request_bytes = proposed_bytes;
            end += 1;
            if end == plan.groups.len() {
                break;
            }
        }
        let request = utility_request(plan, &prompts.system, previous.as_ref(), &records)?;
        let call_number =
            u32::try_from(usage.len()).map_err(|_| CompactionError::RequestIndexOverflow)?;
        let request_index = context
            .request_index
            .checked_add(call_number)
            .ok_or(CompactionError::RequestIndexOverflow)?;
        let content = call_model(
            &driver,
            request,
            ModelCallContext::new(
                context.loop_id,
                request_index,
                context.cancellation.clone(),
                context.deadline,
            ),
            usage,
        )
        .await?;
        previous = Some(SummaryHistory { content });
        position = end;
    }
    check_active(&context)?;
    let base_summary = previous.ok_or(CompactionError::InvalidHistory)?;
    let continuation = mid_turn_continuation(plan);
    let mut summary = base_summary.clone();
    let continuation_block = wrap_compaction_resume(&prompts.continuation);
    match continuation {
        Some(Some(instruction)) => {
            summary.content = Text::new(format!(
                "{}\n\n## Latest active instruction (verbatim)\n{instruction}\n\n{continuation_block}",
                base_summary.content.as_str(),
            ));
        }
        Some(None) => {
            summary.content = Text::new(format!(
                "{}\n\n{continuation_block}",
                base_summary.content.as_str(),
            ));
        }
        None => {}
    }
    let mut request = plan.project(&summary)?;
    let mut after_estimated = estimate_request_tokens(&request)?;
    // If re-attaching a verbatim instruction prevents overall token reduction,
    // fall back to the structured summary + continuation note before failing.
    if after_estimated >= plan.original_estimated_tokens && matches!(continuation, Some(Some(_))) {
        summary.content = Text::new(format!(
            "{}\n\n{continuation_block}",
            base_summary.content.as_str(),
        ));
        request = plan.project(&summary)?;
        after_estimated = estimate_request_tokens(&request)?;
    }
    if after_estimated >= plan.original_estimated_tokens {
        return Err(CompactionError::NoProgress);
    }
    let after_tokens = plan
        .scale_tokens(after_estimated)
        .min(plan.estimate.input_tokens.saturating_sub(1));
    Ok(CompactionCandidate {
        source: plan.source.clone(),
        covered_end: plan.covered_end,
        summary,
        request,
        before_tokens: plan.estimate.input_tokens,
        after_tokens,
        utility_usage: Vec::new(),
    })
}

/// Determines mid-turn continuation framing for a compaction candidate:
/// - `None`: idle compaction or an authoritative directive already sits verbatim
///   in the uncovered tail.
/// - `Some(Some(text))`: mid-turn compaction whose newest current-Turn directive
///   was just covered and fits within `MAX_VERBATIM_INSTRUCTION_BYTES`.
/// - `Some(None)`: mid-turn compaction that still needs a continuation directive
///   (e.g. 2nd+ compaction within a long Turn or oversized prompt) without
///   re-pasting an older or bulky verbatim block.
fn mid_turn_continuation(plan: &CompactionPlan) -> Option<Option<&str>> {
    let items = &plan.source.items;
    if !matches!(items.last(), Some(HistoryItem::ToolResult(_))) {
        return None;
    }
    if let Some(hint) = &plan.continuation {
        if !hint.active_turn {
            return None;
        }
        if hint
            .active_directives
            .iter()
            .any(|&index| index >= plan.covered_end && index < items.len())
        {
            return None;
        }
        let verbatim = hint
            .active_directives
            .iter()
            .rev()
            .copied()
            .find(|&index| index < plan.covered_end && index < items.len())
            .and_then(|index| match &items[index] {
                HistoryItem::User(user) => match &user.input {
                    minicore_host_runtime::UserInput::Text(text)
                        if text.as_str().len() <= MAX_VERBATIM_INSTRUCTION_BYTES =>
                    {
                        Some(text.as_str())
                    }
                    _ => None,
                },
                _ => None,
            });
        return Some(verbatim);
    }
    if items[plan.covered_end..]
        .iter()
        .any(|item| matches!(item, HistoryItem::User(_)))
    {
        return None;
    }
    let verbatim = items[..plan.covered_end]
        .iter()
        .rev()
        .find_map(|item| match item {
            HistoryItem::User(user) => Some(&user.input),
            _ => None,
        })
        .and_then(|input| match input {
            minicore_host_runtime::UserInput::Text(text)
                if text.as_str().len() <= MAX_VERBATIM_INSTRUCTION_BYTES =>
            {
                Some(text.as_str())
            }
            _ => None,
        });
    Some(verbatim)
}

/// The exact validated JSON is counted inside the outer request string and
/// then copied verbatim into its historical data. A group rejected by one
/// chunk retains this encoding for the next chunk.
struct EncodedGroup {
    text: Arc<str>,
    request_bytes: u64,
}
impl EncodedGroup {
    fn new(record: Value) -> Result<Self, CompactionError> {
        let text = serde_json::to_string(&record).map_err(|_| CompactionError::Serialization)?;
        // Validate before the size decision, including a rejected next exchange.
        // JSON escapes C0 controls, but can still contain other invalid user text.
        let ModelMessage::User(text) =
            ModelMessage::user(text).map_err(|_| CompactionError::Serialization)?
        else {
            unreachable!("Runtime's user constructor returns a user message")
        };
        let request_bytes = serialized_string_content_bytes(&text)?;
        Ok(Self {
            text,
            request_bytes,
        })
    }
}

fn utility_request(
    plan: &CompactionPlan,
    system_prompt: &str,
    previous: Option<&SummaryHistory>,
    records: &str,
) -> Result<ModelRequest, CompactionError> {
    let previous = serde_json::to_string(&previous.map(|summary| summary.content.as_str()))
        .map_err(|_| CompactionError::Serialization)?;
    let user = format!(
        "Aim for approximately {} tokens if the facts permit; this is a soft goal.\n\
         Historical data follows as JSON:\n\
         {{\"historical_exchanges\":[{records}],\"previous_summary\":{previous}}}",
        plan.summary_target.max(1)
    );
    let system = normalize_line_endings(system_prompt);
    ModelRequest::new(
        vec![
            ModelMessage::system(system.as_ref()).map_err(|_| CompactionError::InvalidResponse)?,
            ModelMessage::user(user).map_err(|_| CompactionError::Serialization)?,
        ],
        vec![],
        *plan.original.limits(),
        compaction_reasoning(plan.original.reasoning(), &plan.descriptor),
    )
    .map_err(|_| CompactionError::InvalidResponse)
    .map(|request| request.with_web_search(Some(minicore_host_runtime::model::WebSearchMode::Off)))
}

fn compaction_reasoning(
    original: minicore_host_runtime::model::ReasoningPreference,
    descriptor: &minicore_host_runtime::model::ModelDescriptor,
) -> minicore_host_runtime::model::ReasoningPreference {
    use minicore_host_runtime::model::ReasoningPreference;
    if matches!(
        original,
        ReasoningPreference::Disabled | ReasoningPreference::Low
    ) {
        return original;
    }
    for preferred in [
        ReasoningPreference::Low,
        ReasoningPreference::Disabled,
        ReasoningPreference::Medium,
    ] {
        if descriptor.supports_reasoning(preferred) {
            return preferred;
        }
    }
    original
}

fn check_active(context: &ModelCallContext) -> Result<(), CompactionError> {
    if context.cancellation.is_cancelled() {
        Err(CompactionError::Cancelled)
    } else if Instant::now() >= context.deadline {
        Err(CompactionError::Timeout)
    } else {
        Ok(())
    }
}

async fn call_model(
    driver: &ModelDriver<'_>,
    request: ModelRequest,
    context: ModelCallContext,
    usage: &mut Vec<UtilityUsage>,
) -> Result<Text, CompactionError> {
    check_active(&context)?;
    let report = driver
        .call(
            request,
            ModelCallParams {
                loop_id: context.loop_id,
                request_index: context.request_index,
                cancellation: context.cancellation,
                deadline: Some(context.deadline),
                session_id: context.session_id,
            },
            &mut |_| {},
        )
        .await;
    let observed = match &report.outcome {
        Ok(response) => response.usage().copied(),
        Err(failure) => failure.usage(),
    };
    let result = summary_text(report.outcome);
    if report.attempts > 0 {
        usage.push(UtilityUsage {
            request_index: context.request_index,
            usage: observed,
            completed: result.is_ok(),
        });
    }
    result
}

fn summary_text(
    outcome: Result<ModelResponse, ModelDriverFailure>,
) -> Result<Text, CompactionError> {
    let response = match outcome {
        Ok(response) => response,
        Err(failure) => {
            // Adapter failures already carry the safe original reason and
            // source, including a real HTTP 408. Keep it intact; cancellation
            // and local deadlines (even mid-stream with a request_id) retain
            // the utility kind instead of being treated as upstream rejections.
            let has_upstream_rejection = failure.error().upstream().is_some_and(|source| {
                source.http_status.is_some_and(|status| status >= 400)
                    || source.provider_type.is_some()
                    || source.provider_code.is_some()
            });
            if has_upstream_rejection && failure.error().kind() != ModelErrorKind::Cancelled {
                return Err(CompactionError::Model(failure.into_error()));
            }
            return Err(match failure.error().kind() {
                ModelErrorKind::Cancelled => CompactionError::Cancelled,
                ModelErrorKind::Timeout => CompactionError::Timeout,
                ModelErrorKind::UnexpectedToolCall => CompactionError::UnexpectedToolCall,
                ModelErrorKind::InvalidProviderResponse | ModelErrorKind::IncompleteResponse => {
                    CompactionError::InvalidResponse
                }
                _ => CompactionError::Model(failure.into_error()),
            });
        }
    };
    if response.finish_reason() != ModelFinishReason::Stop {
        return Err(CompactionError::InvalidResponse);
    }
    let text: String = response
        .parts()
        .iter()
        .filter_map(|part| match part {
            AssistantPart::Text(text) => Some(text.as_ref()),
            _ => None,
        })
        .collect();
    if text.trim().is_empty() {
        return Err(CompactionError::InvalidResponse);
    }
    let ModelMessage::System(text) =
        ModelMessage::system(text).map_err(|_| CompactionError::InvalidResponse)?
    else {
        unreachable!("the system constructor returns a system message")
    };
    Ok(Text::new(text.as_ref()))
}

#[cfg(test)]
mod tests;
