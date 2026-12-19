use super::{
    HistoryEntry, HistoryItem, HistoryRecord, HistoryTree, ProjectionScope, Selection,
    select_history,
};
use crate::prompt_history::rewrite_history;
use crate::session::{SessionState, err};
use minicore_host_protocol::{Fault, FaultKind, HistoryScope, ReplayOrigin};
use minicore_host_runtime::{
    HistoryView, LoopId,
    model::ModelMessage,
    prompt::{PromptError, PromptHistory},
};
use std::sync::Arc;

/// Capture alongside RequestHistory under the Session lock. Projecting consumes
/// both leases before the first call into a prompt provider.
pub(in crate::session) struct NativeProjection {
    records: Arc<Vec<HistoryRecord>>,
    tree: Arc<HistoryTree>,
    origin: Option<ReplayOrigin>,
}

impl NativeProjection {
    pub(in crate::session) fn capture(state: &SessionState) -> Result<Self, Fault> {
        Self::capture_for(
            state,
            state
                .runner
                .active
                .as_ref()
                .and_then(|a| a.replay_origin.as_ref()),
        )
    }

    pub(in crate::session) fn capture_for(
        state: &SessionState,
        origin: Option<&ReplayOrigin>,
    ) -> Result<Self, Fault> {
        let records = state.transcript.records.clone().ok_or_else(|| {
            err(
                FaultKind::SessionHistoryLoadFailed,
                "native prompt history unavailable",
            )
        })?;
        Ok(Self {
            records,
            tree: Arc::clone(&state.transcript.tree),
            origin: origin.cloned(),
        })
    }

    pub(in crate::session) fn project(
        self,
        history: HistoryView<'_>,
        current_loop_id: LoopId,
    ) -> Result<Vec<ModelMessage>, PromptError> {
        let selection = select_history(
            &self.records,
            &self.tree,
            ProjectionScope::CurrentModelRequest { current_loop_id },
            HistoryScope::EffectiveContext,
        )?;
        project_for_target(history, self.origin.as_ref(), &selection)
    }
}

/// `selection` must describe the same effective prefix as `history`.
/// The live loop may append new items between selection and model dispatch.
/// Reject stale prefixes rather than transferring replay authority by index.
pub(super) fn project_for_target(
    history: HistoryView<'_>,
    target_origin: Option<&ReplayOrigin>,
    selection: &Selection<'_>,
) -> Result<Vec<ModelMessage>, PromptError> {
    let current = selection.current.ok_or(PromptError::InvalidHistory)?;
    if history.is_empty() {
        return Err(PromptError::EmptyPrompt);
    }
    let mut canonical = history.iter();
    let mut origins = Vec::with_capacity(history.len());
    for row in &selection.items {
        let entry = &row.record.entry;
        // Partials remain audit records. They never occupy a canonical Native
        // history slot and must not be promoted into a user instruction.
        if matches!(entry, HistoryEntry::Partial { .. }) {
            continue;
        }
        let matches = match (entry, canonical.next()) {
            (HistoryEntry::Compaction { summary, .. }, Some(HistoryItem::Summary(item))) => {
                summary == item
            }
            (HistoryEntry::Input { user, .. }, Some(HistoryItem::User(item))) => user == item,
            (HistoryEntry::Runtime { item, .. }, Some(other)) => item == other,
            _ => false,
        };
        if !matches {
            return Err(PromptError::InvalidHistory);
        }
        origins.push(row.record.replay_origin.as_ref());
    }
    if !canonical.all(|item| match item {
        HistoryItem::Assistant(a) => a.loop_id == current,
        HistoryItem::ToolResult(r) => r.loop_id == current,
        HistoryItem::User(u) => u.loop_id == current,
        HistoryItem::Summary(_) => false,
    }) {
        return Err(PromptError::InvalidHistory);
    }
    // Keep the source replay intact until the common rewrite has classified
    // non-portable display parts, even when the target origin differs.
    let mut messages = PromptHistory::Runtime(history).into_messages()?;
    rewrite_history(
        &mut messages,
        history,
        current,
        &selection.exchanges,
        |position| target_origin.is_some() && origins[position] == target_origin,
    )?;
    Ok(messages)
}
