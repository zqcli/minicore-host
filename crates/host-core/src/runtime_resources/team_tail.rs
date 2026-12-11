//! Append-only per-Session `<current-team>` anchor projection without mutating
//! persisted Session history.

use minicore_host_protocol::SessionId;
use minicore_host_runtime::{HistoryItem, model::ModelMessage};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct TeamTailState {
    last_sent: Option<String>,
    /// Append-only `(after_history_len, block)` anchors so previously emitted
    /// `<current-team>` blocks stay at their exact historical index and never
    /// mutate earlier prompt prefixes.
    anchors: Vec<(usize, Arc<str>)>,
    first_item_marker: Option<String>,
}

/// Per-Session append-only `<current-team>` projection state shared across
/// Turns (and across reloads) without mutating persisted Session history.
#[derive(Clone, Default)]
pub(super) struct TeamTailRegistry {
    sessions: Arc<Mutex<HashMap<SessionId, TeamTailState>>>,
}

impl TeamTailRegistry {
    pub(super) fn remove(&self, session_id: &SessionId) {
        self.sessions
            .lock()
            .expect("team tail mutex poisoned")
            .remove(session_id);
    }

    pub(super) fn project_with_anchors(
        &self,
        session_id: &SessionId,
        first_item: Option<&HistoryItem>,
        mut projected: Vec<ModelMessage>,
        latest_block: Option<String>,
    ) -> (Vec<ModelMessage>, Option<Vec<usize>>) {
        let msg_len = projected.len();
        let first_marker = first_item.map(history_head_marker);
        let anchors_snapshot = {
            let mut map = self.sessions.lock().expect("team tail mutex poisoned");
            let state = map.entry(session_id.clone()).or_default();
            // Reset anchors if compaction shortened or replaced the history head.
            let head_changed =
                state.first_item_marker.is_some() && state.first_item_marker != first_marker;
            let shrunk = state.anchors.last().is_some_and(|(pos, _)| *pos > msg_len);
            if head_changed || shrunk {
                state.anchors.clear();
                state.last_sent = None;
            }
            if state.first_item_marker.is_none() || head_changed {
                state.first_item_marker = first_marker;
            }
            if let Some(block) = latest_block
                && state.last_sent.as_deref() != Some(block.as_str())
            {
                state.last_sent = Some(block.clone());
                let shared: Arc<str> = Arc::from(block);
                if let Some((pos, existing)) = state.anchors.last_mut()
                    && *pos == msg_len
                {
                    *existing = shared;
                } else {
                    state.anchors.push((msg_len, shared));
                }
            }
            if state.anchors.is_empty() {
                return (projected, None);
            }
            state.anchors.clone()
        };

        let mut out = Vec::with_capacity(projected.len() + anchors_snapshot.len());
        let mut indices = Vec::with_capacity(projected.len());
        let mut anchor_idx = 0;
        let total = projected.len();
        let mut iter = projected.drain(..);
        for item_idx in 0..=total {
            while anchor_idx < anchors_snapshot.len() && anchors_snapshot[anchor_idx].0 == item_idx
            {
                out.push(ModelMessage::User(Arc::clone(
                    &anchors_snapshot[anchor_idx].1,
                )));
                anchor_idx += 1;
            }
            if let Some(msg) = iter.next() {
                indices.push(out.len());
                out.push(msg);
            }
        }
        while anchor_idx < anchors_snapshot.len() {
            out.push(ModelMessage::User(Arc::clone(
                &anchors_snapshot[anchor_idx].1,
            )));
            anchor_idx += 1;
        }
        (out, Some(indices))
    }
}

fn history_head_marker(item: &HistoryItem) -> String {
    match item {
        HistoryItem::Summary(s) => format!("summary:{}", s.content.as_str()),
        HistoryItem::User(u) => format!("user:{}", u.loop_id),
        HistoryItem::Assistant(a) => format!("assistant:{}:{}", a.loop_id, a.request_index),
        HistoryItem::ToolResult(t) => format!("tool:{}:{}", t.loop_id, t.call_id),
    }
}

pub(super) struct TeamTailAttachment {
    pub(super) session_id: SessionId,
    pub(super) registry: TeamTailRegistry,
    pub(super) snapshot: Arc<dyn Fn() -> Option<String> + Send + Sync>,
}
