//! Combine a model-specific history projection with the provider's framing.
use super::*;
use crate::session::history_projection::{
    ProjectionScope, prepare_prompt_history_for_target, select_history,
};
use minicore_host_runtime::prompt::{PreparedPrompt, PromptError, PromptRequest};

/// Captured under the lock that creates or revalidates RequestHistory. Drop the journal and tree
/// leases before the next append or compaction so ordinary writes stay unique.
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

    pub(in crate::session) async fn compose(
        self,
        request: PromptRequest<'_>,
        frame: PreparedPrompt,
    ) -> Result<PreparedPrompt, PromptError> {
        let count = request.history.len();
        let selection = select_history(
            &self.records,
            &self.tree,
            ProjectionScope::CurrentModelRequest {
                current_loop_id: request.loop_id,
            },
            HistoryScope::EffectiveContext,
        )?;
        let history =
            prepare_prompt_history_for_target(request, self.origin.as_ref(), &selection).await?;
        compose(frame, history, count)
    }
}

/// Native projection replaces canonical messages only. The provider owns the
/// prefix and any team snapshots interleaved between those positions.
fn compose(
    mut frame: PreparedPrompt,
    history: PreparedPrompt,
    count: usize,
) -> Result<PreparedPrompt, PromptError> {
    let len = frame.messages.len();
    let offset = len.checked_sub(count).ok_or(PromptError::InvalidHistory)?;
    if history.messages.len() != count || history.history_indices.is_some() {
        return Err(PromptError::InvalidHistory);
    }
    if let Some(map) = &frame.history_indices {
        if map.len() != count
            || map.last().is_some_and(|&i| i >= len)
            || map.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(PromptError::InvalidHistory);
        }
        for (&position, message) in map.iter().zip(history.messages) {
            frame.messages[position] = message;
        }
    } else {
        frame.messages.truncate(offset);
        frame.messages.extend(history.messages);
    }
    Ok(frame)
}

#[cfg(test)]
mod tests {
    use super::*;
    use minicore_host_runtime::model::ModelMessage;

    fn prompt(text: &[&str], indices: Vec<usize>) -> PreparedPrompt {
        PreparedPrompt {
            messages: text
                .iter()
                .map(|s| ModelMessage::user(*s).unwrap())
                .collect(),
            history_indices: Some(indices),
        }
    }

    #[test]
    fn native_projection_preserves_prefix_and_interleaved_team_anchors() {
        let frame = prompt(&["prefix", "old1", "team1", "old2", "team2"], vec![1, 3]);
        let mut history = prompt(&["first", "second"], vec![]);
        history.history_indices = None;
        let merged = compose(frame, history, 2).unwrap();
        assert_eq!(merged.history_indices, Some(vec![1, 3]));
        assert_eq!(
            merged.messages,
            prompt(&["prefix", "first", "team1", "second", "team2"], vec![]).messages
        );
    }
}
