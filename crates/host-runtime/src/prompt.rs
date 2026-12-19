use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use thiserror::Error;
use tokio_util::sync::CancellationToken;

use crate::history::{HistoryItem, HistoryView};
use crate::ids::{LoopId, ToolCallId};
use crate::model::{ModelDescriptor, ModelMessage, ReasoningPreference};
use crate::tools::ToolSpec;
use crate::value::Text;

/// Domain error returned by a `PromptProvider` while preparing a request.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum PromptError {
    #[error("prompt history cannot be projected for the requested model")]
    InvalidHistory,
    #[error("prompt preparation was cancelled")]
    Cancelled,
    #[error("prompt preparation produced no messages")]
    EmptyPrompt,
}

/// Identity of the first effective item for providers that anchor context to
/// history positions. Does not expose assistant content or provider replay.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HistoryHead {
    Summary(Text),
    User(LoopId),
    Assistant(LoopId, u32),
    ToolResult(LoopId, ToolCallId),
}

impl From<&HistoryItem> for HistoryHead {
    fn from(item: &HistoryItem) -> Self {
        match item {
            HistoryItem::Summary(s) => Self::Summary(s.content.clone()),
            HistoryItem::User(u) => Self::User(u.loop_id),
            HistoryItem::Assistant(a) => Self::Assistant(a.loop_id, a.request_index),
            HistoryItem::ToolResult(t) => Self::ToolResult(t.loop_id, t.call_id.clone()),
        }
    }
}

/// One authoritative input. A Session supplies only its target-safe projection;
/// providers cannot accidentally replay the original records across domains.
#[derive(Debug)]
pub enum PromptHistory<'a> {
    Runtime(HistoryView<'a>),
    Projected {
        messages: Vec<ModelMessage>,
        head: Option<HistoryHead>,
    },
}

impl PromptHistory<'_> {
    /// Move the Session projection unchanged, or project standalone Runtime items.
    pub fn into_messages(self) -> Result<Vec<ModelMessage>, PromptError> {
        self.with_system(None)
    }

    fn with_system(self, system: Option<ModelMessage>) -> Result<Vec<ModelMessage>, PromptError> {
        match self {
            Self::Projected { mut messages, .. } => {
                if let Some(system) = system {
                    messages.insert(0, system);
                }
                Ok(messages)
            }
            Self::Runtime(history) => {
                let mut messages =
                    Vec::with_capacity(history.len() + usize::from(system.is_some()));
                messages.extend(system);
                for item in history.iter() {
                    messages.push(project_history_item(item)?);
                }
                Ok(messages)
            }
        }
    }
}

/// Everything a `PromptProvider` may observe about one model request.
///
/// `deadline` uses Tokio clock semantics so providers can drive `sleep_until`
/// directly without converting a wall-clock instant.
#[derive(Debug)]
pub struct PromptRequest<'a> {
    pub loop_id: LoopId,
    pub request_index: u32,
    pub history: PromptHistory<'a>,
    pub model: &'a ModelDescriptor,
    pub reasoning: ReasoningPreference,
    pub tools: &'a [ToolSpec],
    pub cancellation: CancellationToken,
    pub deadline: tokio::time::Instant,
}

/// Final prompt output for a request.
///
/// Model, reasoning, and tools are taken from the active
/// `ExecutionConfig` snapshot by the Session; a provider only produces messages.
#[derive(Clone, Debug)]
pub struct PreparedPrompt {
    pub messages: Vec<ModelMessage>,
    /// Optional explicit mapping from each canonical history index
    /// to its exact index in `messages` when append-only runtime blocks (such as
    /// `<current-team>`) are interleaved after history items. When `None`,
    /// `messages` ends with the 1-to-1 projection of `history`.
    pub history_indices: Option<Vec<usize>>,
}

pub type PromptFuture<'a> =
    Pin<Box<dyn Future<Output = Result<PreparedPrompt, PromptError>> + Send + 'a>>;

/// The Session's context projection boundary for one prepared request.
///
/// The host injects request context (instructions, memory, retrieved content,
/// or an existing summary) through `prepare`. Session lifecycle, summary
/// generation policy, and durable compaction remain host responsibilities;
/// this interface does not schedule them. Preserve projected messages in order
/// and provide `history_indices` when inserting context between or after them.
pub trait PromptProvider: Send + Sync + 'static {
    fn prepare<'a>(&'a self, request: PromptRequest<'a>) -> PromptFuture<'a>;
}

impl<T: PromptProvider + ?Sized> PromptProvider for Arc<T> {
    fn prepare<'a>(&'a self, request: PromptRequest<'a>) -> PromptFuture<'a> {
        (**self).prepare(request)
    }
}

/// An order-preserving history projection with an optional leading system prompt.
///
/// The host is trusted for history semantics (no ledger revalidation here):
/// per-message construction failures and structurally inconsistent history
/// surface as `PromptError::InvalidHistory`. The Session rejects an empty
/// provider output at the request boundary, and `ModelRequest` construction
/// validates exchange-level tool-result consistency.
///
/// The fixed summary prefix and complete content are preserved without truncation.
pub struct DefaultPromptProvider {
    system_prompt: Option<Text>,
}

impl DefaultPromptProvider {
    /// `Some` text is emitted first only when it is non-empty.
    pub fn new(system_prompt: Option<Text>) -> Self {
        Self { system_prompt }
    }
}

impl std::fmt::Debug for DefaultPromptProvider {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DefaultPromptProvider")
            .field(
                "system_prompt_bytes",
                &self.system_prompt.as_ref().map(Text::byte_len),
            )
            .finish()
    }
}

impl PromptProvider for DefaultPromptProvider {
    fn prepare<'a>(&'a self, request: PromptRequest<'a>) -> PromptFuture<'a> {
        if request.cancellation.is_cancelled() || request.deadline <= tokio::time::Instant::now() {
            return Box::pin(async { Err(PromptError::Cancelled) });
        }
        let system = self
            .system_prompt
            .as_ref()
            .filter(|value| !value.is_empty())
            .map(|value| ModelMessage::System(value.shared()));
        Box::pin(async move {
            let messages = request.history.with_system(system)?;
            if messages.is_empty() {
                return Err(PromptError::EmptyPrompt);
            }
            Ok(PreparedPrompt {
                messages,
                history_indices: None,
            })
        })
    }
}

/// Synchronously projects native [`HistoryItem`] records into [`ModelMessage`]s.
pub fn project_history_messages(history: &[HistoryItem]) -> Result<Vec<ModelMessage>, PromptError> {
    PromptHistory::Runtime(HistoryView::new(history, &[])).into_messages()
}

fn project_history_item(item: &HistoryItem) -> Result<ModelMessage, PromptError> {
    match item {
        HistoryItem::User(user) => Ok(ModelMessage::User(user.input.shared())),
        HistoryItem::Assistant(assistant) => assistant_message(assistant),
        HistoryItem::ToolResult(result) => ModelMessage::tool_with_outcome(
            result.call_id.clone(),
            result.output.clone(),
            result.outcome,
        ),
        HistoryItem::Summary(summary) => summary_message(summary),
    }
    .map_err(|_| PromptError::InvalidHistory)
}

/// Assistant messages reuse typed parts and provider metadata verbatim. Empty
/// parts require validated replay metadata; no display content is synthesized.
fn assistant_message(
    assistant: &crate::history::AssistantHistory,
) -> Result<ModelMessage, crate::model::ModelValueError> {
    ModelMessage::assistant_with_provider_replay(
        assistant.content.clone(),
        assistant.provider_replay.clone(),
    )
}

/// Fixed XML-style framing of a projected summary; always preserved verbatim.
fn summary_message(
    summary: &crate::history::SummaryHistory,
) -> Result<ModelMessage, crate::model::ModelValueError> {
    ModelMessage::system(format!(
        "<compaction-summary>\n{}\n</compaction-summary>",
        summary.content.as_str()
    ))
}
