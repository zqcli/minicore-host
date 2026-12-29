//! Append-only per-Session `<delegations>` anchor projection without mutating
//! persisted Session history.

use crate::TurnCapability;
use minicore_host_protocol::SessionId;
use minicore_host_runtime::{model::ModelMessage, prompt::HistoryHead};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

/// Native steps and external protocol v4 `team_snapshot` use the same live view.
pub(super) fn delegation_snapshot_provider(
    cap: TurnCapability,
) -> Arc<dyn Fn() -> Option<String> + Send + Sync> {
    Arc::new(move || {
        cap.collaboration()
            .ok()
            .and_then(|registry| registry.render_delegations_tail(&cap.source().session, &cap))
    })
}

#[derive(Default)]
struct TeamTailState {
    /// Append-only `(after_history_len, block)` anchors so previously emitted
    /// `<delegations>` blocks stay at their exact historical index and never
    /// mutate earlier prompt prefixes.
    anchors: Vec<(usize, Arc<str>)>,
    head: Option<HistoryHead>,
}

/// Per-Session append-only `<delegations>` projection state shared across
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
        head: Option<HistoryHead>,
        mut projected: Vec<ModelMessage>,
        latest_block: Option<String>,
    ) -> (Vec<ModelMessage>, Option<Vec<usize>>) {
        let msg_len = projected.len();
        let anchors_snapshot = {
            let mut map = self.sessions.lock().expect("team tail mutex poisoned");
            let state = map.entry(session_id.clone()).or_default();
            // Reset anchors if compaction shortened or replaced the history head.
            let head_changed = state.head.is_some() && state.head != head;
            let shrunk = state.anchors.last().is_some_and(|(pos, _)| *pos > msg_len);
            if head_changed || shrunk {
                state.anchors.clear();
            }
            if state.head.is_none() || head_changed {
                state.head = head;
            }
            if let Some(block) = latest_block
                && state.anchors.last().map(|(_, text)| text.as_ref()) != Some(block.as_str())
            {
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

pub(super) struct TeamTailAttachment {
    pub(super) session_id: SessionId,
    pub(super) registry: TeamTailRegistry,
    pub(super) snapshot: Arc<dyn Fn() -> Option<String> + Send + Sync>,
}
