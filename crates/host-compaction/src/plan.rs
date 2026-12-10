use crate::{CompactionError, source::exchange_ranges};
use minicore_host_protocol::CompactionSettings;
use minicore_host_runtime::{
    HistoryItem, SummaryHistory,
    model::{AssistantPart, ModelDescriptor, ModelMessage, ModelRequest},
};
use std::{io, ops::Range, sync::Arc};

/// Fixed per-message framing overhead in estimated tokens.
const MESSAGE_OVERHEAD_TOKENS: u64 = 4;
/// Upper bound on estimated tokens for an opaque encrypted reasoning block
/// without plaintext text/summary. Real upstream usage locks historical blocks
/// via [`UsageAnchor`]; this bound prevents large Base64 ciphertexts from
/// falsely triggering compaction during fallback or delta estimation.
const MAX_OPAQUE_REASONING_TOKENS: u64 = 256;

/// An immutable view with the Session owner's history version, not its general
/// controller revision. Queued messages are not consumed history.
#[derive(Clone, Debug)]
pub struct HistorySnapshot {
    pub revision: u64,
    pub items: Arc<[HistoryItem]>,
}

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

/// Optional turn-scoped continuation hints supplied by the Session owner.
/// When omitted (e.g. standalone engine callers), `generate()` infers mid-turn
/// continuation directly from `HistoryItem` variants.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ContinuationHint {
    /// Effective indices in `source.items` of authoritative directives belonging
    /// to the currently active Turn (excluding earlier completed Turns, child
    /// `[delegation result]` notifications, and non-controlling peer messages).
    pub active_directives: Vec<usize>,
    /// Whether compaction is running mid-Turn (automatic before a model step)
    /// rather than on an idle Session.
    pub active_turn: bool,
}

#[derive(Clone, Debug)]
pub struct CompactionPlan {
    pub(crate) source: HistorySnapshot,
    pub(crate) covered_end: usize,
    pub(crate) groups: Vec<Range<usize>>,
    pub(crate) descriptor: ModelDescriptor,
    pub(crate) original: ModelRequest,
    pub(crate) message_offset: usize,
    pub(crate) summary_target: u64,
    pub(crate) original_estimated_tokens: u64,
    pub(crate) estimate: ContextEstimate,
    pub(crate) continuation: Option<ContinuationHint>,
}
impl CompactionPlan {
    pub fn with_continuation(mut self, hint: ContinuationHint) -> Self {
        self.continuation = Some(hint);
        self
    }
    pub fn source(&self) -> &HistorySnapshot {
        &self.source
    }
    pub fn covered(&self) -> Range<usize> {
        0..self.covered_end
    }
    pub fn estimate(&self) -> ContextEstimate {
        self.estimate
    }
    pub(crate) fn scale_tokens(&self, estimated: u64) -> u64 {
        scale_by_estimate(
            estimated,
            self.original_estimated_tokens,
            self.estimate.input_tokens,
            self.estimate.basis,
        )
    }
    /// A candidate projection uses the exact fixed prefix and untouched tail
    /// of the caller's actual model request. Runtime validates the exchanges.
    pub(crate) fn project(
        &self,
        summary: &SummaryHistory,
    ) -> Result<ModelRequest, CompactionError> {
        let mut messages = self.original.messages()[..self.message_offset].to_vec();
        messages.push(summary_message(summary)?);
        messages
            .extend_from_slice(&self.original.messages()[self.message_offset + self.covered_end..]);
        self.original
            .with_messages(messages)
            .map_err(|_| CompactionError::InvalidHistory)
    }
}

/// Generated content and exact source evidence. No persistence or cancellation
/// race has been settled by constructing this value.
#[derive(Clone, Debug)]
pub struct CompactionCandidate {
    pub(crate) source: HistorySnapshot,
    pub(crate) covered_end: usize,
    pub summary: SummaryHistory,
    pub request: ModelRequest,
    pub before_tokens: u64,
    pub after_tokens: u64,
    pub utility_usage: Vec<crate::UtilityUsage>,
}
impl CompactionCandidate {
    pub fn source(&self) -> &HistorySnapshot {
        &self.source
    }
    pub fn covered(&self) -> Range<usize> {
        0..self.covered_end
    }
    /// The owner must check its own original operation/configuration and
    /// cancellation fences too. This is only immutable history evidence.
    pub fn matches(&self, current: &HistorySnapshot) -> bool {
        self.source.revision == current.revision
            && (Arc::ptr_eq(&self.source.items, &current.items)
                || self.source.items == current.items)
    }
    /// Returns a new effective context. The source history is never modified.
    /// Persisting this projection is the caller's separate responsibility.
    pub fn history(&self) -> Vec<HistoryItem> {
        let mut result = vec![HistoryItem::Summary(self.summary.clone())];
        result.extend_from_slice(&self.source.items[self.covered_end..]);
        result
    }
}

/// Plan a manual or automatic prefix compaction. `request` must end with one
/// message for each `source.items` entry, in the same order, after any fixed
/// instructions. Incomplete old calls must already have the model-appropriate
/// projection; this module does not rewrite the normal prompt policy.
///
/// `preserve_from` protects that item and every following item. At an automatic
/// boundary this protects the newly appended inputs not yet handed to the
/// Session owner. It is not the public Turn's starting position: older accepted
/// inputs and completed exchanges within a long Turn may be summarized too.
/// An index inside an exchange rounds toward older history. For manual use,
/// pass the history length. At least the final exchange/item is always kept.
/// `None` means there is no eligible older prefix, not that history was changed.
///
/// The trigger and target are soft policy signals. Manual use is allowed below
/// the trigger or when automatic compaction is disabled. A large indivisible
/// item is never truncated or rejected by this estimate.
pub fn prepare(
    source: HistorySnapshot,
    preserve_from: usize,
    descriptor: &ModelDescriptor,
    settings: &CompactionSettings,
    request: ModelRequest,
) -> Result<Option<CompactionPlan>, CompactionError> {
    prepare_with_anchor(source, preserve_from, descriptor, settings, request, None)
}

/// Like [`prepare`], calibrating the context estimate against an optional
/// upstream [`UsageAnchor`].
pub fn prepare_with_anchor(
    source: HistorySnapshot,
    preserve_from: usize,
    descriptor: &ModelDescriptor,
    settings: &CompactionSettings,
    request: ModelRequest,
    anchor: Option<UsageAnchor>,
) -> Result<Option<CompactionPlan>, CompactionError> {
    let source_len = source.items.len();
    let estimate = estimate_context_inner(descriptor, settings, &request, source_len, anchor)?;
    prepare_estimated(source, preserve_from, descriptor, request, estimate)
}

/// Estimate and plan the same automatic request once. The snapshot is only
/// obtained when the soft trigger is due; it must describe this request's
/// immutable history with the same contract as [`prepare`]. Manual callers
/// continue to use [`prepare`] regardless of the automatic trigger.
pub fn prepare_automatic(
    source: impl FnOnce() -> HistorySnapshot,
    preserve_from: usize,
    descriptor: &ModelDescriptor,
    settings: &CompactionSettings,
    request: ModelRequest,
) -> Result<Option<CompactionPlan>, CompactionError> {
    let estimate = estimate_context_inner(descriptor, settings, &request, 0, None)?;
    if !estimate.automatic_due {
        return Ok(None);
    }
    prepare_estimated(source(), preserve_from, descriptor, request, estimate)
}

/// Like [`prepare_automatic`], using an optional upstream [`UsageAnchor`] to
/// evaluate the soft trigger before taking a [`HistorySnapshot`].
pub fn prepare_automatic_with_anchor(
    source: impl FnOnce() -> HistorySnapshot,
    source_len: usize,
    preserve_from: usize,
    descriptor: &ModelDescriptor,
    settings: &CompactionSettings,
    request: ModelRequest,
    anchor: Option<UsageAnchor>,
) -> Result<Option<CompactionPlan>, CompactionError> {
    let estimate = estimate_context_inner(descriptor, settings, &request, source_len, anchor)?;
    if !estimate.automatic_due {
        return Ok(None);
    }
    prepare_estimated(source(), preserve_from, descriptor, request, estimate)
}

fn prepare_estimated(
    source: HistorySnapshot,
    preserve_from: usize,
    descriptor: &ModelDescriptor,
    request: ModelRequest,
    estimate: ContextEstimate,
) -> Result<Option<CompactionPlan>, CompactionError> {
    let length = source.items.len();
    if preserve_from > length || request.messages().len() < length {
        return Err(CompactionError::InvalidHistory);
    }
    let message_offset = request.messages().len() - length;
    let groups = exchange_ranges(&source.items)?;
    if groups.len() < 2 {
        return Ok(None);
    }
    // Hybrid trigger checks need only the new suffix. Full semantic estimation
    // is needed for proportional prefix selection, not for every model Step.
    let original_estimated_tokens = match estimate.basis {
        EstimateBasis::Estimated => estimate.input_tokens,
        EstimateBasis::Hybrid { .. } => estimate_request_tokens(&request)?,
    };
    let scale = |tokens: u64| {
        scale_by_estimate(
            tokens,
            original_estimated_tokens,
            estimate.input_tokens,
            estimate.basis,
        )
    };
    let fixed = scale(
        estimate_messages(&request.messages()[..message_offset])?
            .saturating_add(estimate_tools(&request)?),
    );
    // Divide the desired reduced history between summary and recent context.
    // Neither share is a hard cap; complete groups and protected inputs win.
    let tail_target = estimate.target_tokens.saturating_sub(fixed) / 2;
    let mut kept = groups.len() - 1;
    while kept > 0 && groups[kept].start > preserve_from {
        kept -= 1;
    }
    let mut tail_tokens = scale(estimate_messages(
        &request.messages()[message_offset + groups[kept].start..],
    )?);
    while kept > 0 {
        let previous = &groups[kept - 1];
        let tokens = scale(estimate_messages(
            &request.messages()[message_offset + previous.start..message_offset + previous.end],
        )?);
        if tail_tokens.saturating_add(tokens) > tail_target {
            break;
        }
        kept -= 1;
        tail_tokens = tail_tokens.saturating_add(tokens);
    }
    if kept == 0 {
        return Ok(None);
    }
    let covered_end = groups[kept].start;
    let summary_target = estimate
        .target_tokens
        .saturating_sub(fixed)
        .saturating_sub(tail_tokens);
    Ok(Some(CompactionPlan {
        source,
        covered_end,
        groups: groups[..kept].to_vec(),
        descriptor: descriptor.clone(),
        original: request,
        message_offset,
        summary_target,
        original_estimated_tokens,
        estimate,
        continuation: None,
    }))
}

/// Estimate the actual prepared request and derive the Session's soft trigger
/// and target from the current model/configured context. Works even when no
/// prefix can be compacted, so context queries need not manufacture a plan.
pub fn estimate_context(
    descriptor: &ModelDescriptor,
    settings: &CompactionSettings,
    request: &ModelRequest,
) -> Result<ContextEstimate, CompactionError> {
    estimate_context_inner(descriptor, settings, request, 0, None)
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
    estimate_context_inner(descriptor, settings, request, source_len, anchor)
}

fn estimate_context_inner(
    descriptor: &ModelDescriptor,
    settings: &CompactionSettings,
    request: &ModelRequest,
    source_len: usize,
    anchor: Option<UsageAnchor>,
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
            let message_offset = request.messages().len() - source_len;
            let anchor_msg_index = message_offset + anchor.effective_item_index;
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

fn scale_by_estimate(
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

fn estimate_messages(messages: &[ModelMessage]) -> Result<u64, CompactionError> {
    let mut total = 0u64;
    for message in messages {
        total = total.saturating_add(estimate_message(message)?);
    }
    Ok(total)
}

fn estimate_tools(request: &ModelRequest) -> Result<u64, CompactionError> {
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

pub(crate) fn summary_message(summary: &SummaryHistory) -> Result<ModelMessage, CompactionError> {
    // Keep Runtime's standard SummaryHistory projection so a later reload
    // produces the same message as this candidate's normal model request.
    ModelMessage::system(format!(
        "<compaction-summary>\n{}\n</compaction-summary>",
        summary.content
    ))
    .map_err(|_| CompactionError::InvalidResponse)
}
