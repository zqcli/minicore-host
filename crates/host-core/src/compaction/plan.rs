use crate::compaction::{
    CompactionError,
    estimate::{
        ContextEstimate, EstimateBasis, UsageAnchor, estimate_context_inner, estimate_messages,
        estimate_request_tokens, estimate_tools, scale_by_estimate, validate_history_indices,
    },
    source::exchange_ranges,
};
use minicore_host_protocol::CompactionSettings;
use minicore_host_runtime::{
    HistoryItem, SummaryHistory,
    model::{ModelDescriptor, ModelMessage, ModelRequest},
};
use std::{ops::Range, sync::Arc};

/// An immutable view with the Session owner's history version, not its general
/// controller revision. Queued messages are not consumed history.
#[derive(Clone, Debug)]
pub struct HistorySnapshot {
    pub revision: u64,
    pub items: Arc<[HistoryItem]>,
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
    pub(crate) history_indices: Option<Vec<usize>>,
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
    pub(crate) fn group_messages(
        &self,
        group: Range<usize>,
    ) -> std::borrow::Cow<'_, [ModelMessage]> {
        if let Some(indices) = &self.history_indices {
            if group.is_empty() {
                return std::borrow::Cow::Borrowed(&[]);
            }
            let start = indices[group.start];
            let end_inclusive = indices[group.end - 1];
            if end_inclusive - start + 1 == group.len() {
                std::borrow::Cow::Borrowed(&self.original.messages()[start..=end_inclusive])
            } else {
                std::borrow::Cow::Owned(
                    indices[group]
                        .iter()
                        .map(|&idx| self.original.messages()[idx].clone())
                        .collect(),
                )
            }
        } else {
            std::borrow::Cow::Borrowed(
                &self.original.messages()
                    [self.message_offset + group.start..self.message_offset + group.end],
            )
        }
    }
    /// A candidate projection uses the exact fixed prefix and untouched tail
    /// of the caller's actual model request. Runtime validates the exchanges.
    pub(crate) fn project(
        &self,
        summary: &SummaryHistory,
    ) -> Result<ModelRequest, CompactionError> {
        let mut messages = self.original.messages()[..self.message_offset].to_vec();
        messages.push(summary_message(summary)?);
        let tail_start = match &self.history_indices {
            Some(indices) => indices
                .get(self.covered_end)
                .copied()
                .unwrap_or(self.original.messages().len()),
            None => self.message_offset + self.covered_end,
        };
        messages.extend_from_slice(&self.original.messages()[tail_start..]);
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
    pub utility_usage: Vec<crate::compaction::UtilityUsage>,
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
    prepare_with_indices(
        source,
        preserve_from,
        descriptor,
        settings,
        request,
        anchor,
        None,
    )
}

/// Like [`prepare_with_anchor`], supporting non-contiguous `history_indices`
/// when runtime blocks (such as `<current-team>` snapshots) are interleaved
/// into `request.messages()`.
pub fn prepare_with_indices(
    source: HistorySnapshot,
    preserve_from: usize,
    descriptor: &ModelDescriptor,
    settings: &CompactionSettings,
    request: ModelRequest,
    anchor: Option<UsageAnchor>,
    history_indices: Option<Vec<usize>>,
) -> Result<Option<CompactionPlan>, CompactionError> {
    let source_len = source.items.len();
    let estimate = estimate_context_inner(
        descriptor,
        settings,
        &request,
        source_len,
        anchor,
        history_indices.as_deref(),
    )?;
    prepare_estimated(
        source,
        preserve_from,
        descriptor,
        request,
        estimate,
        history_indices,
    )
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
    let estimate = estimate_context_inner(descriptor, settings, &request, 0, None, None)?;
    if !estimate.automatic_due {
        return Ok(None);
    }
    prepare_estimated(source(), preserve_from, descriptor, request, estimate, None)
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
    prepare_automatic_with_indices(
        source,
        source_len,
        preserve_from,
        descriptor,
        settings,
        request,
        anchor,
        None,
    )
}

/// Like [`prepare_automatic_with_anchor`], supporting non-contiguous
/// `history_indices` when runtime blocks (such as `<current-team>` snapshots)
/// are interleaved into `request.messages()`.
#[allow(clippy::too_many_arguments)]
pub fn prepare_automatic_with_indices(
    source: impl FnOnce() -> HistorySnapshot,
    source_len: usize,
    preserve_from: usize,
    descriptor: &ModelDescriptor,
    settings: &CompactionSettings,
    request: ModelRequest,
    anchor: Option<UsageAnchor>,
    history_indices: Option<Vec<usize>>,
) -> Result<Option<CompactionPlan>, CompactionError> {
    let estimate = estimate_context_inner(
        descriptor,
        settings,
        &request,
        source_len,
        anchor,
        history_indices.as_deref(),
    )?;
    if !estimate.automatic_due {
        return Ok(None);
    }
    prepare_estimated(
        source(),
        preserve_from,
        descriptor,
        request,
        estimate,
        history_indices,
    )
}

fn prepare_estimated(
    source: HistorySnapshot,
    preserve_from: usize,
    descriptor: &ModelDescriptor,
    request: ModelRequest,
    estimate: ContextEstimate,
    history_indices: Option<Vec<usize>>,
) -> Result<Option<CompactionPlan>, CompactionError> {
    let length = source.items.len();
    if preserve_from > length || request.messages().len() < length {
        return Err(CompactionError::InvalidHistory);
    }
    if let Some(indices) = &history_indices {
        validate_history_indices(indices, length, request.messages().len())?;
    }
    let groups = exchange_ranges(&source.items)?;
    if groups.len() < 2 {
        return Ok(None);
    }
    let message_offset = history_indices
        .as_ref()
        .map_or(request.messages().len() - length, |indices| indices[0]);
    let msg_pos = |item_index: usize| -> usize {
        history_indices
            .as_ref()
            .map_or(message_offset + item_index, |indices| indices[item_index])
    };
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
    let history_end = history_indices
        .as_ref()
        .map_or(request.messages().len(), |indices| indices[length - 1] + 1);
    let fixed = scale(
        estimate_messages(&request.messages()[..message_offset])?
            .saturating_add(estimate_messages(&request.messages()[history_end..])?)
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
        &request.messages()[msg_pos(groups[kept].start)..history_end],
    )?);
    while kept > 0 {
        let prev_start = msg_pos(groups[kept - 1].start);
        let curr_start = msg_pos(groups[kept].start);
        let tokens = scale(estimate_messages(
            &request.messages()[prev_start..curr_start],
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
        history_indices,
        summary_target,
        original_estimated_tokens,
        estimate,
        continuation: None,
    }))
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
