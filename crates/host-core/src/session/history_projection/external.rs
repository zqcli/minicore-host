use super::{HistoryEntry, HistoryItem, Selection, text_pack::CountingWriter};
use minicore_host_protocol::{
    ExternalHistoryEntry as Entry, ExternalToolOutcome, MessageSource, PortableAssistantPart,
};
use minicore_host_runtime::{
    model::{AssistantPart, ModelPartial},
    prompt::PromptError,
    tools::ToolResultOutcome,
};

/// Whitelist portable observations; never serialize an AssistantHistory or a
/// ModelPartial, both of which may contain provider-private state.
pub(crate) fn project_external_structured(
    selection: &Selection<'_>,
) -> Result<Vec<Entry>, PromptError> {
    selection
        .items
        .iter()
        .map(|item| project(&item.record.entry))
        .collect()
}

/// Sum compact JSON entries without array brackets, separators or framing.
/// Encoding failure makes the size unknown; still validate all remaining rows.
pub(in crate::session) fn portable_bytes(
    selection: &Selection<'_>,
) -> Result<Option<u64>, PromptError> {
    let mut counter = CountingWriter::default();
    let mut known = true;
    for item in &selection.items {
        let entry = project(&item.record.entry)?;
        known = known && serde_json::to_writer(&mut counter, &entry).is_ok();
    }
    Ok(known.then_some(counter.0))
}

pub(super) fn project(entry: &HistoryEntry) -> Result<Entry, PromptError> {
    Ok(match entry {
        HistoryEntry::Compaction { summary, .. } => Entry::CompactionSummary {
            text: summary.content.as_str().to_owned(),
        },
        HistoryEntry::Input { user, source, .. } => {
            let text = user.input.as_text().to_owned();
            match source {
                MessageSource::User {} => Entry::UserMessage { text },
                MessageSource::Automation { automation_id } => Entry::UserMessage {
                    text: format!("[automation:{automation_id}]\n{text}"),
                },
                MessageSource::Agent { source, .. } => Entry::AgentMessage {
                    source: source.clone(),
                    text,
                },
            }
        }
        HistoryEntry::Runtime {
            item: HistoryItem::Assistant(a),
            ..
        } => {
            let mut parts = Vec::new();
            for part in &a.content {
                parts.push(match part {
                    AssistantPart::Text(text) => PortableAssistantPart::Text {
                        text: text.to_string(),
                    },
                    AssistantPart::ToolCall(call) => PortableAssistantPart::ToolCall {
                        request_index: a.request_index.into(),
                        call_id: call.tool_call_id().clone(),
                        tool_name: call.name().as_str().to_owned(),
                        arguments: call.arguments().clone(),
                    },
                    AssistantPart::WebSearch(search) => PortableAssistantPart::Text {
                        text: serde_json::to_string(search)
                            .map_err(|_| PromptError::InvalidHistory)?,
                    },
                    AssistantPart::Reasoning(_) => continue,
                });
            }
            Entry::AssistantMessage { parts }
        }
        HistoryEntry::Runtime {
            item: HistoryItem::ToolResult(r),
            ..
        } => Entry::ToolResult {
            request_index: r.request_index.into(),
            call_id: r.call_id.clone(),
            tool_name: r.tool_name.as_str().to_owned(),
            outcome: match r.outcome {
                ToolResultOutcome::Success => ExternalToolOutcome::Success,
                ToolResultOutcome::Failed => ExternalToolOutcome::Failed,
                ToolResultOutcome::Denied => ExternalToolOutcome::Denied,
                ToolResultOutcome::Cancelled => ExternalToolOutcome::Cancelled,
                ToolResultOutcome::InputProvided => ExternalToolOutcome::InputProvided,
            },
            output: r.output.content().as_str().to_owned(),
        },
        HistoryEntry::Partial { partial, .. } => Entry::PartialAssistantOutput {
            text: partial_text(partial)?,
        },
        _ => return Err(PromptError::InvalidHistory),
    })
}

/// Incomplete calls are observations only, never emitted as portable tool calls.
pub(super) fn partial_text(partial: &ModelPartial) -> Result<String, PromptError> {
    let mut text = String::new();
    for part in &partial.content {
        match part {
            AssistantPart::Text(value) => text.push_str(value),
            AssistantPart::Reasoning(_) => continue,
            AssistantPart::ToolCall(_) | AssistantPart::WebSearch(_) => {
                text.push_str(
                    &serde_json::to_string(part).map_err(|_| PromptError::InvalidHistory)?,
                );
            }
        }
    }
    for fragment in &partial.incomplete_tool_calls {
        text.push_str(&serde_json::to_string(fragment).map_err(|_| PromptError::InvalidHistory)?);
    }
    Ok(text)
}
