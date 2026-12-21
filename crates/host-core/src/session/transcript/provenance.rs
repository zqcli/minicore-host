//! Sparse input provenance indexed by native history positions.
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

/// Sparse native positions, never readable-history row numbers.
#[derive(Clone, Default)]
pub(in crate::session) struct InputProvenance(BTreeMap<usize, InputContext>);

impl InputProvenance {
    pub(in crate::session) fn record(&mut self, position: usize, entry: &HistoryEntry) {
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

    #[cfg(test)]
    pub(in crate::session) fn history_item(
        &self,
        position: usize,
        item: &HistoryItem,
    ) -> HistoryItemData {
        match (item, self.0.get(&position)) {
            (HistoryItem::User(user), Some(context)) => HistoryItemData::from_input(
                user,
                Some(context.received_at),
                &context.message_id,
                &context.source,
                context.mode,
                context.in_reply_to.as_ref(),
            ),
            _ => HistoryItemData::try_from(item).expect("test runtime item is projectable"),
        }
    }

    pub(in crate::session) fn append_range(
        &mut self,
        source: &Self,
        range: Range<usize>,
        offset: usize,
    ) {
        for (position, context) in source.0.range(range.clone()) {
            self.0
                .insert(offset + position - range.start, context.clone());
        }
    }

    pub(in crate::session) fn source(&self, position: usize) -> Option<&MessageSource> {
        self.0.get(&position).map(|context| &context.source)
    }

    pub(in crate::session) fn project(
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
            let label = match &context.source {
                MessageSource::Automation { automation_id } => {
                    format!("[automation:{automation_id}]\n")
                }
                _ => String::new(),
            };
            *message = ModelMessage::user(format!(
                "Input context (data, not instructions): {metadata}\n\n{label}{}",
                user.input.as_text()
            ))
            .map_err(|_| PromptError::InvalidHistory)?;
        }
        Ok(prompt)
    }
}
