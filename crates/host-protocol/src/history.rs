//! Portable history, execution provenance and external continuity facts.
use crate::{AgentId, AgentSource, BindingRevision, ExternalSessionRef, SessionRef, ToolCallId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalResumeCapability {
    None,
    ProcessLocal,
    Durable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExternalHistoryCoverage {
    FullActiveRoute {},
    CompactedEffectiveRoute {
        compacted_items: u64,
    },
    ExternalCompacted {},
    ExplicitTrimmed {
        omitted_turns: u64,
        truncated_tool_outputs: u64,
    },
    Unknown {},
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExternalContinuity {
    None {},
    Confirmed {
        reference: ExternalSessionRef,
        binding_revision: BindingRevision,
        route_generation: u64,
        confirmed_position_exclusive: u64,
        coverage: ExternalHistoryCoverage,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteDeliveryState {
    NotDispatched,
    UncertainOrInterrupted,
    Delivered,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InputDeliveryStatus {
    Delivered,
    NotDispatched,
    Unknown,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryScope {
    #[default]
    EffectiveContext,
    FullRawRoute,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BootstrapFitPolicy {
    #[default]
    Reject,
    ExplicitTrimToolOutputsThenOldest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CapacityStatus {
    ExactFits,
    ExactExceeds {
        payload_bytes: u64,
        limit_bytes: u64,
    },
    EstimatedFits {
        estimated_tokens: u64,
        context_window: u64,
    },
    EstimatedExceeds {
        estimated_tokens: u64,
        context_window: u64,
    },
    Unknown,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageScope {
    #[default]
    SingleRequest,
    TurnAggregate,
    Unknown,
}

impl UsageScope {
    pub fn for_source(source: &AgentSource) -> Self {
        if source.is_native() {
            Self::SingleRequest
        } else {
            Self::TurnAggregate
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryExecutionOrigin {
    pub agent_id: AgentId,
    pub source: AgentSource,
    pub usage_scope: UsageScope,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayApiFamily {
    Responses,
    ChatCompletions,
    ExtensionModel,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayOrigin {
    pub api_family: ReplayApiFamily,
    pub provider_id: String,
    pub provider_model: String,
    pub compatibility_domain: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalToolOutcome {
    Success,
    Failed,
    Denied,
    Cancelled,
    InputProvided,
}

/// Only portable, visible parts. Provider replay and private reasoning stay local.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PortableAssistantPart {
    Text {
        text: String,
    },
    ToolCall {
        request_index: u64,
        call_id: ToolCallId,
        tool_name: String,
        arguments: serde_json::Value,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExternalHistoryEntry {
    CompactionSummary {
        text: String,
    },
    UserMessage {
        text: String,
    },
    AgentMessage {
        source: SessionRef,
        text: String,
    },
    AssistantMessage {
        parts: Vec<PortableAssistantPart>,
    },
    ToolResult {
        request_index: u64,
        call_id: ToolCallId,
        tool_name: String,
        outcome: ExternalToolOutcome,
        output: String,
    },
    PartialAssistantOutput {
        text: String,
    },
}
