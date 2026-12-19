use super::{HistoryEntry, HistoryItem, Selection};
use crate::prompt_history::rewrite_history;
use minicore_host_protocol::ReplayOrigin;
use minicore_host_runtime::prompt::{
    DefaultPromptProvider, PreparedPrompt, PromptError, PromptProvider, PromptRequest,
};

/// `selection` must describe the same effective prefix as `request.history`.
/// The live loop may append new items between selection and model dispatch.
/// Reject stale prefixes rather than transferring replay authority by index.
pub(crate) async fn prepare_prompt_history_for_target(
    request: PromptRequest<'_>,
    target_origin: Option<&ReplayOrigin>,
    selection: &Selection<'_>,
) -> Result<PreparedPrompt, PromptError> {
    let current = request.loop_id;
    let history = request.history;
    let mut prompt = DefaultPromptProvider::new(None).prepare(request).await?;
    if selection.current != Some(current) {
        return Err(PromptError::InvalidHistory);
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
    rewrite_history(
        &mut prompt,
        history,
        current,
        &selection.exchanges,
        |position| target_origin.is_some() && origins[position] == target_origin,
    )?;
    Ok(prompt)
}
