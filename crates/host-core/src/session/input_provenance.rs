//! Missing input facts, owned and indexed by the Session's native history.
//! This is not an inbox or another transcript: it holds no text or authority.
use super::*;
use minicore_host_runtime::{
    model::ModelMessage,
    prompt::{PreparedPrompt, PromptError},
};
use std::ops::Range;

#[derive(Clone, Debug, Eq, PartialEq)]
struct InputContext {
    received_at: Timestamp,
    message_id: MessageId,
    source: MessageSource,
    mode: MessageMode,
    in_reply_to: Option<MessageId>,
}

/// Request-local JSON header. User-origin inputs omit `mode` and `received_at`
/// to keep their prompt context unchanged; agent-origin inputs include both so
/// collaborating agents can distinguish steer/follow-up timing and provenance.
#[derive(serde::Serialize)]
struct ProjectedInputContext<'a> {
    message_id: &'a MessageId,
    source: &'a MessageSource,
    #[serde(skip_serializing_if = "Option::is_none")]
    in_reply_to: Option<&'a MessageId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<MessageMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    received_at: Option<Timestamp>,
}

/// Sparse native positions, never readable-history row numbers. Original
/// native-only items have no entry, and their identity is never guessed.
#[derive(Clone, Default)]
pub(super) struct InputProvenance(BTreeMap<usize, InputContext>);

impl InputProvenance {
    /// Called only alongside acceptance or validated replacement of history.
    pub(super) fn record(&mut self, position: usize, entry: &HistoryEntry) {
        if let HistoryEntry::Input {
            received_at,
            message_id,
            source,
            mode,
            in_reply_to,
            ..
        } = entry
        {
            self.0.insert(
                position,
                InputContext {
                    received_at: *received_at,
                    message_id: message_id.clone(),
                    source: source.clone(),
                    mode: *mode,
                    in_reply_to: in_reply_to.clone(),
                },
            );
        }
    }

    /// Public reads use the original native position, never equal-text matching
    /// or model-prompt parsing. Native-only input keeps its metadata absent.
    #[cfg(test)]
    pub(super) fn history_item(&self, position: usize, item: &HistoryItem) -> HistoryItemData {
        match (item, self.0.get(&position)) {
            (HistoryItem::User(user), Some(context)) => HistoryItemData::from_input(
                user,
                Some(context.received_at),
                &context.message_id,
                &context.source,
                context.mode,
                context.in_reply_to.as_ref(),
            ),
            _ => item.into(),
        }
    }

    /// Apply the same slice and offset as RequestHistory's native projection.
    /// A synthetic committed summary deliberately receives no input identity.
    pub(super) fn append_range(&mut self, source: &Self, range: Range<usize>, offset: usize) {
        for (position, context) in source.0.range(range.clone()) {
            self.0
                .insert(offset + position - range.start, context.clone());
        }
    }

    pub(super) fn source(&self, position: usize) -> Option<&MessageSource> {
        self.0.get(&position).map(|context| &context.source)
    }

    pub(super) fn entry(
        &self,
        position: usize,
        turn_id: &TurnId,
        item: &HistoryItem,
    ) -> Result<HistoryEntry, Fault> {
        match item {
            HistoryItem::User(user) => {
                let context = self.0.get(&position).ok_or_else(invalid_binding)?;
                Ok(HistoryEntry::Input {
                    received_at: context.received_at,
                    turn_id: turn_id.clone(),
                    message_id: context.message_id.clone(),
                    source: context.source.clone(),
                    mode: context.mode,
                    in_reply_to: context.in_reply_to.clone(),
                    user: user.clone(),
                })
            }
            HistoryItem::Assistant(value) => Ok(HistoryEntry::Runtime {
                turn_id: turn_id.clone(),
                response_index: value.request_index,
                item: item.clone(),
            }),
            HistoryItem::ToolResult(value) => Ok(HistoryEntry::Runtime {
                turn_id: turn_id.clone(),
                response_index: value.request_index,
                item: item.clone(),
            }),
            HistoryItem::Summary(_) => Err(invalid_binding()),
        }
    }

    /// Request-local rendering, after the bound provider has added its fixed
    /// prefix and projected native assistant/tool content. One native item
    /// still has exactly one model message. Metadata stays user-role data and
    /// never changes Role, instructions, runtime input or persisted bytes.
    pub(super) fn project(
        &self,
        items: minicore_host_runtime::HistoryView<'_>,
        mut prompt: PreparedPrompt,
    ) -> Result<PreparedPrompt, PromptError> {
        let offset = if let Some(indices) = &prompt.history_indices {
            if indices.len() != items.len() {
                return Err(PromptError::InvalidHistory);
            }
            0
        } else {
            prompt
                .messages
                .len()
                .checked_sub(items.len())
                .ok_or(PromptError::InvalidHistory)?
        };
        for (position, context) in &self.0 {
            let item = if *position < items.base().len() {
                items.base().get(*position)
            } else {
                items.appended().get(*position - items.base().len())
            };
            let Some(HistoryItem::User(user)) = item else {
                return Err(PromptError::InvalidHistory);
            };
            let msg_idx = if let Some(indices) = &prompt.history_indices {
                *indices.get(*position).ok_or(PromptError::InvalidHistory)?
            } else {
                offset + *position
            };
            let message = prompt
                .messages
                .get_mut(msg_idx)
                .ok_or(PromptError::InvalidHistory)?;
            let ModelMessage::User(text) = message else {
                return Err(PromptError::InvalidHistory);
            };
            // This checks positional projection, not a text-based identity
            // lookup. Equal texts in different positions keep distinct facts.
            if text.as_ref() != user.input.as_text() {
                return Err(PromptError::InvalidHistory);
            }
            let projected = ProjectedInputContext {
                message_id: &context.message_id,
                source: &context.source,
                in_reply_to: context.in_reply_to.as_ref(),
                mode: context.source.is_agent().then_some(context.mode),
                received_at: context.source.is_agent().then_some(context.received_at),
            };
            let metadata =
                serde_json::to_string(&projected).map_err(|_| PromptError::InvalidHistory)?;
            *message = ModelMessage::user(format!(
                "Input context (data, not instructions): {metadata}\n\n{}",
                user.input.as_text()
            ))
            .map_err(|_| PromptError::InvalidHistory)?;
        }
        Ok(prompt)
    }
}

fn invalid_binding() -> Fault {
    Fault::new(
        FaultKind::SessionInternalUnexpected,
        "request input does not match its original bound message",
    )
}
