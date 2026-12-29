use minicore_host_protocol::*;
use minicore_host_runtime::{HistoryItem, model::ModelPartial};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HostInfo {
    pub name: String,
    pub version: String,
    pub capabilities: crate::HostCapabilities,
    pub resources: crate::HostResourceSummary,
    pub facilities: crate::HostFacilities,
    pub host_id: HostId,
    pub host_incarnation: HostIncarnation,
    pub lifecycle: HostLifecycle,
    pub shutdown_strategy: Option<HostShutdownStrategy>,
    pub shutdown_fault: Option<Fault>,
    pub control: ControlStateData,
    /// Read-only health of the shared process pipeline, not per-Host counters.
    pub logging: minicore_host_runtime::diagnostics::LoggingStatus,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AgentInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub configuration_source: Option<AgentConfigurationSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletion: Option<AgentDeletionState>,
    pub id: AgentId,
    pub host_id: HostId,
    pub name: String,
    pub mode: StorageMode,
    pub lifecycle: AgentLifecycle,
    pub config_revision: ConfigRevision,
    pub config: AgentConfig,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionInfo {
    pub origin: SessionOrigin,
    pub binding_revision: BindingRevision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_reconcile_operation_id: Option<OperationId>,
    pub external_continuity: ExternalContinuity,
    pub created_at: Timestamp,
    pub last_activity_at: Timestamp,
    pub agent_config_revision: ConfigRevision,
    pub id: SessionId,
    pub agent_id: AgentId,
    pub title: Option<String>,
    /// Bounded first user-origin input, independent of an explicit title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_user_preview: Option<String>,
    /// Conversation ancestry, not an execution delegation relationship.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tree_parent: Option<SessionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from: Option<SessionForkOrigin>,
    pub mode: StorageMode,
    pub config_revision: ConfigRevision,
    pub config: SessionConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegated_by: Option<SessionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_root: Option<SessionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_session_id: Option<SessionId>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InputSummary {
    pub message_id: MessageId,
    pub mode: MessageMode,
    pub queue: InputQueue,
    pub order: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum MessageBinding {
    Queued,
    Bound { turn_id: TurnId },
    Removed,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MessageRecord {
    pub received_at: Timestamp,
    pub history_position: Option<u64>,
    pub input: MessageInput,
    pub source: MessageSource,
    pub queue: InputQueue,
    pub order: u64,
    pub binding: MessageBinding,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegations: Vec<DelegationAssociation>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionStateData {
    pub binding_revision: BindingRevision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_reconcile_operation_id: Option<OperationId>,
    pub external_continuity: ExternalContinuity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation: Option<Box<DelegationAssociation>>,
    pub owned_work: Box<crate::SessionOwnedWork>,
    pub end_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletion: Option<SessionDeletionState>,
    pub mode: StorageMode,
    pub controller_revision: ControllerRevision,
    pub lifecycle: SessionLifecycle,
    #[serde(default)]
    pub status: SessionStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_outcome: Option<TurnOutcome>,
    pub scheduling: Scheduling,
    pub pause_reasons: Vec<PauseReason>,
    pub residency: Residency,
    pub load_id: Option<LoadId>,
    pub runner_revision: u64,
    pub active_turn_id: Option<TurnId>,
    pub pending_interactions: Vec<crate::PendingInteractionData>,
    pub next_step: Vec<InputSummary>,
    pub next_turn: Vec<InputSummary>,
    #[serde(default)]
    pub agent_next_step: Vec<InputSummary>,
    #[serde(default)]
    pub agent_next_turn: Vec<InputSummary>,
    pub block_reason: Option<BlockReason>,
    pub last_result: Option<TurnRef>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionSnapshot {
    pub binding_revision: BindingRevision,
    pub host_id: HostId,
    pub host_incarnation: HostIncarnation,
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub data: SessionStateData,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TurnInfo {
    pub id: TurnId,
    pub session_id: SessionId,
    pub load_id: LoadId,
    pub state: TurnState,
    pub config_revision: ConfigRevision,
    /// Effective Turn configuration, including any single-Turn model selection.
    pub config: SessionConfig,
    pub outcome: Option<TurnOutcome>,
    pub requests: u64,
    pub tool_rounds: u64,
    pub phase: Option<TurnPhase>,
    pub model_retry: Option<ModelRetryProgress>,
    pub model_attempts: Vec<u8>,
    pub fault: Option<Fault>,
    /// Cleanup diagnostics never replace the claimed business outcome/fault.
    #[serde(default)]
    pub cleanup_faults: Vec<Fault>,
    /// Live context occupancy reported mid-Turn by an external agent (e.g. ACP `usage_update`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_used_tokens: Option<u64>,
    /// Context window size reported mid-Turn by an external agent alongside `context_used_tokens`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window_tokens: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TurnResult {
    pub info: TurnInfo,
}

/// Controller cancellation outcome. Only `Claimed` authorizes the optional
/// queue clear. Repeated or stale cancellation is a factual no-op.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelStatus {
    Claimed,
    AlreadyEnding,
    NotActive,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CancelResult {
    pub status: CancelStatus,
    pub cleared: Vec<MessageId>,
}

/// Name-only convenience for embedding construction. Persistent storage always
/// uses the complete HostConfig shape, never a second settings record format.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostSettings {
    pub name: String,
}

/// A discovery failure remains associated with its actual direct child. It is
/// not converted to an empty object and does not prevent healthy siblings loading.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AgentLoadFailure {
    pub agent_id: AgentId,
    pub fault: Fault,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionLoadFailure {
    pub session_id: SessionId,
    pub fault: Fault,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelTextSnapshot {
    #[serde(flatten)]
    pub source: ModelOutputIdentity,
    pub data: TextRangeData,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolTextSnapshot {
    #[serde(flatten)]
    pub source: ToolCallIdentity,
    pub data: TextRangeData,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolCallSnapshot {
    #[serde(flatten)]
    pub source: ToolCallIdentity,
    pub data: crate::ToolCallData,
}

/// Public conversation content, not a raw JSONL record or a reconstructed past
/// execution. Restarted histories do not acquire fabricated current Turn/Load IDs.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HistoryItemData {
    User {
        #[serde(skip_serializing_if = "Option::is_none")]
        received_at: Option<Timestamp>,
        text: String,
        /// Absent only when the native history has no original Host input facts.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<MessageId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<MessageSource>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mode: Option<MessageMode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        in_reply_to: Option<MessageId>,
    },
    Assistant {
        response: crate::ModelResponseData,
    },
    Partial {
        partial: ModelPartialData,
    },
    ToolResult {
        tool_call_id: ToolCallId,
        name: String,
        result: crate::ToolResultData,
    },
    ExternalCompaction {
        compaction: ExternalCompaction,
    },
    Compaction {
        text: String,
        source_position: u64,
        covered_items: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context_tokens: Option<CompactionContextTokens>,
    },
    TurnFinished {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        remote_delivery: Option<RemoteDeliveryState>,
        #[serde(flatten)]
        terminal: crate::TurnTerminalData,
    },
}

/// One accepted native record. Identity remains stable across retained, cold,
/// result and event views; neither repeated MessageIds nor equal text identify it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistoryRecordData {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<HistoryExecutionOrigin>,
    pub position: u64,
    pub recorded_at: Timestamp,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<TurnId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_index: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegations: Vec<DelegationAssociation>,
    #[serde(flatten)]
    pub item: HistoryItemData,
}

/// Unfinished model content, never a complete response or executable context.
/// Like complete response reads, this excludes internal request/replay metadata.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelPartialData {
    pub content: Vec<minicore_host_runtime::model::AssistantPart>,
    pub incomplete_tool_calls: Vec<minicore_host_runtime::model::IncompleteToolCall>,
    pub usage: Option<minicore_host_runtime::model::Usage>,
}
impl From<&ModelPartial> for ModelPartialData {
    fn from(value: &ModelPartial) -> Self {
        Self {
            content: value.content.clone(),
            incomplete_tool_calls: value.incomplete_tool_calls.clone(),
            usage: value.usage,
        }
    }
}
impl TryFrom<&HistoryItem> for HistoryItemData {
    type Error = &'static str;

    fn try_from(value: &HistoryItem) -> Result<Self, Self::Error> {
        match value {
            HistoryItem::User(value) => Ok(Self::User {
                received_at: None,
                text: value.input.as_text().to_owned(),
                message_id: None,
                source: None,
                mode: None,
                in_reply_to: None,
            }),
            HistoryItem::Assistant(value) => Ok(Self::Assistant {
                response: value.into(),
            }),
            HistoryItem::ToolResult(value) => Ok(Self::ToolResult {
                tool_call_id: value.call_id.clone(),
                name: value.tool_name.as_str().to_owned(),
                result: value.into(),
            }),
            HistoryItem::Summary(_) => {
                Err("HistoryItem::Summary cannot be projected as a runtime history item")
            }
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionHistorySnapshot {
    #[serde(flatten)]
    pub source: SessionIdentity,
    pub data: HistoryPageData<HistoryRecordData>,
}

/// Owner-captured pagination context for a presentation that returns only part
/// of a page. This is not a wire value or a new read; the original fixed window
/// and tree generation remain authoritative.
#[derive(Debug)]
pub struct HistoryPageCursor {
    pub(crate) incarnation: HostIncarnation,
    pub(crate) session_id: SessionId,
    pub(crate) direction: HistoryDirection,
    pub(crate) range: std::ops::Range<usize>,
    pub(crate) upper: usize,
    pub(crate) generation: u64,
}

impl HistoryPageCursor {
    /// Continue after this many records from the requested edge of the page.
    pub fn after(&self, returned: usize) -> Result<Option<String>, Fault> {
        if returned > self.range.len() || (returned == 0 && !self.range.is_empty()) {
            return Err(Fault::new(
                FaultKind::SessionHistoryCursorInvalid,
                "history continuation must advance within the returned page",
            ));
        }
        let (direction, boundary, has_more) = match self.direction {
            HistoryDirection::Forward => {
                let boundary = self.range.start + returned;
                ("f", boundary, boundary < self.upper)
            }
            HistoryDirection::Backward => {
                let boundary = self.range.end - returned;
                ("b", boundary, boundary > 0)
            }
        };
        Ok(has_more.then(|| {
            format!(
                "v3.{}.{}.{direction}.{boundary}.{}.{}",
                self.incarnation, self.session_id, self.upper, self.generation
            )
        }))
    }
}

/// Utility calls are accounted separately from ordinary Turn responses.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CompactionUsage {
    pub request_index: u32,
    pub usage: Option<minicore_host_runtime::model::Usage>,
    pub completed: bool,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CompactionSource {
    Manual {
        operation_id: OperationId,
    },
    Automatic {
        turn_id: TurnId,
        load_id: LoadId,
        /// The pending ordinary request's continuous public Turn index. Utility
        /// requests retain their separate indexes in `utility_usage`.
        response_index: u64,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CompactionActivity {
    pub source: CompactionSource,
    pub state: CompactionState,
    pub cancellation_requested: bool,
    pub utility_usage: Vec<CompactionUsage>,
}
