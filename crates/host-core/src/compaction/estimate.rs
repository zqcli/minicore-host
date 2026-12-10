//! Context token estimation and upstream usage-anchor calibration for compaction.

use crate::compaction::CompactionError;
use minicore_host_protocol::CompactionSettings;
use minicore_host_runtime::model::{AssistantPart, ModelDescriptor, ModelMessage, ModelRequest};
use std::io;

/// Fixed per-message framing overhead in estimated tokens.
const MESSAGE_OVERHEAD_TOKENS: u64 = 4;
/// Upper bound on estimated tokens for an opaque encrypted reasoning block
/// without plaintext text/summary. Real upstream usage locks historical blocks
/// via [`UsageAnchor`]; this bound prevents large Base64 ciphertexts from
/// falsely triggering compaction during fallback or delta estimation.
const MAX_OPAQUE_REASONING_TOKENS: u64 = 256;

/// How [`ContextEstimate::input_tokens`] was derived.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EstimateBasis {
    /// Pure denoised semantic estimation (no compatible upstream usage anchor).
    Estimated,
    /// Hybrid count: anchored to upstream reported total input tokens plus
    /// denoised estimation of post-anchor messages only.
    Hybrid {
        anchor_input_tokens: u64,
        delta_tokens: u64,
    },
}

/// Upstream usage anchor from the latest compatible completed Assistant
/// response in the current effective history view.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UsageAnchor {
    /// Index inside `source.items` of that completed Assistant response.
    pub effective_item_index: usize,
    /// Total upstream prompt input tokens for that request
    /// (uncached + cache_read + cache_write).
    pub input_tokens: u64,
    /// Upstream visible output tokens for that response (excluding reasoning).
    pub output_tokens: Option<u64>,
}

/// Scheduling estimate for context compaction, combining upstream reported
/// usage when available with denoised semantic estimation for new items.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ContextEstimate {
    pub input_tokens: u64,
    pub context_window: u64,
    pub trigger_tokens: u64,
    pub target_tokens: u64,
    pub automatic_due: bool,
    pub basis: EstimateBasis,
}

pub(super) fn validate_history_indices(
    indices: &[usize],
    source_len: usize,
    messages_len: usize,
) -> Result<(), CompactionError> {
    if indices.len() != source_len {
        return Err(CompactionError::InvalidHistory);
    }
    if let Some(&last) = indices.last()
        && last >= messages_len
    {
        return Err(CompactionError::InvalidHistory);
    }
    if indices.windows(2).any(|w| w[0] >= w[1]) {
        return Err(CompactionError::InvalidHistory);
    }
    Ok(())
}

/// Estimate the actual prepared request and derive the Session's soft trigger
/// and target from the current model/configured context. Works even when no
/// prefix can be compacted, so context queries need not manufacture a plan.
pub fn estimate_context(
    descriptor: &ModelDescriptor,
    settings: &CompactionSettings,
    request: &ModelRequest,
) -> Result<ContextEstimate, CompactionError> {
    estimate_context_inner(descriptor, settings, request, 0, None, None)
}

/// Like [`estimate_context`], incorporating an optional upstream [`UsageAnchor`]
/// so the known prefix is fixed to real upstream token counts while only new
/// post-anchor messages are estimated.
pub fn estimate_context_with_anchor(
    descriptor: &ModelDescriptor,
    settings: &CompactionSettings,
    request: &ModelRequest,
    source_len: usize,
    anchor: Option<UsageAnchor>,
) -> Result<ContextEstimate, CompactionError> {
    estimate_context_inner(descriptor, settings, request, source_len, anchor, None)
}

pub(super) fn estimate_context_inner(
    descriptor: &ModelDescriptor,
    settings: &CompactionSettings,
    request: &ModelRequest,
    source_len: usize,
    anchor: Option<UsageAnchor>,
    history_indices: Option<&[usize]>,
) -> Result<ContextEstimate, CompactionError> {
    settings
        .validate()
        .map_err(|_| CompactionError::InvalidConfiguration)?;
    descriptor
        .validate()
        .map_err(|_| CompactionError::InvalidConfiguration)?;
    if !descriptor.supports_reasoning(request.reasoning())
        || (!descriptor.supports_tools && !request.tools().is_empty())
    {
        return Err(CompactionError::InvalidConfiguration);
    }
    if let Some(indices) = history_indices {
        validate_history_indices(indices, source_len, request.messages().len())?;
    }
    let context_window = request
        .limits()
        .context_window_tokens()
        .map_or(descriptor.context_window, |value| {
            descriptor.context_window.min(u64::from(value))
        });
    let percent = |value: u8| ((u128::from(context_window) * u128::from(value)) / 100) as u64;
    let (input_tokens, basis) = match anchor {
        Some(anchor)
            if anchor.input_tokens > 0
                && source_len > 0
                && source_len <= request.messages().len()
                && anchor.effective_item_index < source_len =>
        {
            let anchor_msg_index = match history_indices {
                Some(indices) => indices[anchor.effective_item_index],
                None => request.messages().len() - source_len + anchor.effective_item_index,
            };
            let anchor_self = match anchor.output_tokens {
                Some(tokens) if tokens > 0 => tokens,
                _ => estimate_message(&request.messages()[anchor_msg_index])?,
            };
            let post_anchor = estimate_messages(&request.messages()[anchor_msg_index + 1..])?;
            let delta_tokens = anchor_self.saturating_add(post_anchor);
            let total = anchor.input_tokens.saturating_add(delta_tokens);
            (
                total,
                EstimateBasis::Hybrid {
                    anchor_input_tokens: anchor.input_tokens,
                    delta_tokens,
                },
            )
        }
        _ => (estimate_request_tokens(request)?, EstimateBasis::Estimated),
    };
    Ok(ContextEstimate {
        input_tokens,
        context_window,
        trigger_tokens: percent(settings.trigger_percent),
        target_tokens: percent(settings.target_percent),
        automatic_due: settings.enabled && input_tokens >= percent(settings.trigger_percent),
        basis,
    })
}

pub(super) fn scale_by_estimate(
    tokens: u64,
    estimated_total: u64,
    effective_total: u64,
    basis: EstimateBasis,
) -> u64 {
    if !matches!(basis, EstimateBasis::Hybrid { .. }) || estimated_total == 0 {
        return tokens;
    }
    let min_eff = (estimated_total / 4).max(1);
    let max_eff = estimated_total.saturating_mul(4);
    let clamped = effective_total.clamp(min_eff, max_eff);
    ((u128::from(tokens) * u128::from(clamped)) / u128::from(estimated_total)) as u64
}

/// Semantic token estimate for a prepared [`ModelRequest`], stripping internal
/// `provider_replay` shells, reasoning signatures, and inflated Base64
/// encrypted reasoning byte counts.
pub fn estimate_request_tokens(request: &ModelRequest) -> Result<u64, CompactionError> {
    let messages = estimate_messages(request.messages())?;
    let tools = estimate_tools(request)?;
    Ok(messages.saturating_add(tools))
}

pub(crate) fn serialized_request_bytes(request: &ModelRequest) -> Result<u64, CompactionError> {
    let mut counter = ByteCounter::default();
    serde_json::to_writer(&mut counter, request).map_err(|_| CompactionError::Serialization)?;
    Ok(counter.0)
}

/// Bytes added inside a JSON string, excluding its two enclosing quotes.
pub(crate) fn serialized_string_content_bytes(text: &str) -> Result<u64, CompactionError> {
    let mut counter = ByteCounter::default();
    serde_json::to_writer(&mut counter, text).map_err(|_| CompactionError::Serialization)?;
    Ok(counter.0.saturating_sub(2))
}

fn estimate_text_tokens(text: &str) -> u64 {
    (text.len() as u64).div_ceil(4)
}

fn estimate_json_tokens(value: &serde_json::Value) -> Result<u64, CompactionError> {
    let mut counter = ByteCounter::default();
    serde_json::to_writer(&mut counter, value).map_err(|_| CompactionError::Serialization)?;
    Ok(counter.tokens())
}

fn estimate_message(message: &ModelMessage) -> Result<u64, CompactionError> {
    let body = match message {
        ModelMessage::System(text) | ModelMessage::User(text) => estimate_text_tokens(text),
        ModelMessage::Tool {
            tool_call_id,
            output,
            ..
        } => estimate_text_tokens(tool_call_id.as_str())
            .saturating_add(estimate_text_tokens(output.content().as_str())),
        ModelMessage::Assistant {
            parts,
            // Provider replay duplicates assistant content in wire form; never
            // double-count it against `parts`.
            provider_replay: _,
        } => {
            let mut sum = 0u64;
            for part in parts {
                let part_tokens = match part {
                    AssistantPart::Text(text) => estimate_text_tokens(text),
                    AssistantPart::ToolCall(call) => estimate_text_tokens(call.name().as_str())
                        .saturating_add(estimate_text_tokens(call.tool_call_id().as_str()))
                        .saturating_add(estimate_json_tokens(call.arguments())?),
                    AssistantPart::Reasoning(reasoning) => {
                        // Ignore cryptographic signatures completely; prefer
                        // readable text/summary when present; cap pure opaque
                        // ciphertext so Base64 size cannot trigger false compaction.
                        let readable = reasoning
                            .text()
                            .map_or(0, estimate_text_tokens)
                            .saturating_add(reasoning.summary().map_or(0, estimate_text_tokens));
                        if readable > 0 {
                            readable
                        } else if let Some(encrypted) = reasoning.encrypted() {
                            ((encrypted.len() as u64) / 32).clamp(1, MAX_OPAQUE_REASONING_TOKENS)
                        } else {
                            0
                        }
                    }
                    AssistantPart::WebSearch(call) => {
                        use minicore_host_runtime::model::WebSearchAction;
                        let mut tokens = estimate_text_tokens(call.id());
                        if let Some(action) = call.action() {
                            match action {
                                WebSearchAction::Search {
                                    query,
                                    queries,
                                    sources,
                                } => {
                                    if let Some(query) = query {
                                        tokens = tokens.saturating_add(estimate_text_tokens(query));
                                    }
                                    for query in queries {
                                        tokens = tokens.saturating_add(estimate_text_tokens(query));
                                    }
                                    for source in sources {
                                        tokens = tokens
                                            .saturating_add(estimate_text_tokens(source.url()));
                                    }
                                }
                                WebSearchAction::OpenPage { url } => {
                                    if let Some(url) = url {
                                        tokens = tokens.saturating_add(estimate_text_tokens(url));
                                    }
                                }
                                WebSearchAction::FindInPage { pattern, url } => {
                                    tokens = tokens.saturating_add(estimate_text_tokens(pattern));
                                    if let Some(url) = url {
                                        tokens = tokens.saturating_add(estimate_text_tokens(url));
                                    }
                                }
                            }
                        }
                        tokens
                    }
                };
                sum = sum.saturating_add(part_tokens);
            }
            sum
        }
    };
    Ok(body.saturating_add(MESSAGE_OVERHEAD_TOKENS))
}

pub(super) fn estimate_messages(messages: &[ModelMessage]) -> Result<u64, CompactionError> {
    let mut total = 0u64;
    for message in messages {
        total = total.saturating_add(estimate_message(message)?);
    }
    Ok(total)
}

pub(super) fn estimate_tools(request: &ModelRequest) -> Result<u64, CompactionError> {
    let mut total = 0u64;
    for tool in request.tools() {
        let tool_tokens = estimate_text_tokens(tool.name().as_str())
            .saturating_add(estimate_text_tokens(tool.description().as_str()))
            .saturating_add(estimate_json_tokens(tool.input_schema())?)
            .saturating_add(MESSAGE_OVERHEAD_TOKENS);
        total = total.saturating_add(tool_tokens);
    }
    Ok(total)
}

#[derive(Default)]
struct ByteCounter(u64);
impl ByteCounter {
    fn tokens(&self) -> u64 {
        self.0.div_ceil(4)
    }
}
impl io::Write for ByteCounter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(buffer.len() as u64);
        Ok(buffer.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
