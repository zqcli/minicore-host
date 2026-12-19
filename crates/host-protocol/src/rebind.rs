//! Session binding previews, optimistic changes, reconciliation and scope retirement.
use crate::*;
use serde::{Deserialize, Serialize};

/// Omission preserves the Session's independent selections. Only nullable
/// selections allow an explicit clear.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RebindOverrides {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::present"
    )]
    pub model: Option<ModelRef>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::present"
    )]
    pub reasoning: Option<ReasoningPreference>,
    #[serde(default, skip_serializing_if = "NullablePatch::is_unchanged")]
    pub web_search: NullablePatch<WebSearchMode>,
    #[serde(default, skip_serializing_if = "NullablePatch::is_unchanged")]
    pub workspace: NullablePatch<WorkspaceRef>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRebindPreviewRequest {
    pub target: SessionTarget,
    pub target_agent_id: AgentId,
    #[serde(default)]
    pub overrides: RebindOverrides,
}

pub type RebindHistoryCoverage = ExternalHistoryCoverage;

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RebindToolsDiff {
    pub added: Vec<String>,
    pub removed: Vec<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RebindApprovalDiff {
    pub from: ApprovalMode,
    pub to: ApprovalMode,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRebindPreview {
    pub host_incarnation: HostIncarnation,
    pub host_config_revision: ConfigRevision,
    pub session_id: SessionId,
    pub binding_revision: BindingRevision,
    pub session_config_revision: ConfigRevision,
    pub source_agent_id: AgentId,
    pub target_agent_id: AgentId,
    pub target_agent_config_revision: ConfigRevision,
    pub route_generation: Option<u64>,
    pub history_position: Option<u64>,
    pub source_changed: bool,
    pub model_compatible: bool,
    pub effective_model: Option<ModelRef>,
    pub suggested_model: Option<ModelRef>,
    pub effective_workspace: Option<WorkspaceRef>,
    pub effective_external_cwd_fallback: bool,
    pub history_coverage: RebindHistoryCoverage,
    pub estimated_payload_bytes: Option<u64>,
    pub estimated_tokens: Option<u64>,
    pub target_context_window: Option<u64>,
    pub capacity_status: CapacityStatus,
    pub tools_diff: RebindToolsDiff,
    pub approval_diff: Option<RebindApprovalDiff>,
    pub cross_backend_disclosure: bool,
    pub blocking_reasons: Vec<String>,
    pub overrides: RebindOverrides,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRebindRequest {
    pub target: SessionTarget,
    pub operation_id: OperationId,
    pub target_agent_id: AgentId,
    pub expected_host_incarnation: HostIncarnation,
    pub expected_host_config_revision: ConfigRevision,
    pub binding: BindingExpectation,
    pub expected_session_config_revision: ConfigRevision,
    pub expected_target_agent_config_revision: ConfigRevision,
    pub expected_route_generation: Option<u64>,
    pub expected_history_position: Option<u64>,
    #[serde(default)]
    pub overrides: RebindOverrides,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRebindResult {
    pub binding_revision: BindingRevision,
    pub config_revision: ConfigRevision,
    pub agent_id: AgentId,
    pub effective_config: SessionConfig,
    pub external_continuity: ExternalContinuity,
}
control_receipt!(SessionRebindReceipt, SessionRebindResult, session_id: SessionId);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionReconcileRequest {
    pub host_incarnation: HostIncarnation,
    pub target: SessionTarget,
    pub operation_id: OperationId,
    pub reconcile_operation_id: OperationId,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionReconcileResult {
    pub resolved_agent_id: AgentId,
    pub binding_revision: BindingRevision,
    pub config_revision: ConfigRevision,
}
control_receipt!(SessionReconcileReceipt, SessionReconcileResult, session_id: SessionId);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TeamRetireScopeRequest {
    pub target: SessionTarget,
    pub operation_id: OperationId,
    pub binding: BindingExpectation,
    pub drain_handoffs: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TeamRetireScopeResult {
    pub retired: bool,
    pub closed_memory_members: usize,
    pub detached_persistent_members: usize,
    pub drained_handoffs: usize,
}
control_receipt!(TeamRetireScopeReceipt, TeamRetireScopeResult, session_id: SessionId);
