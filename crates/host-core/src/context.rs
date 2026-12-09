//! Read-only context facts. Counts describe retained native history, not token
//! usage or an assembled next request. Queries never prepare a model prompt.
use crate::CompactionActivity;
use minicore_host_protocol::*;
use minicore_host_runtime::{
    SummaryHistory,
    model::{ModelDescriptor, Usage},
};
use serde::{Deserialize, Serialize};

/// Context and execution facts from the actual Session owner. Reading this
/// snapshot neither loads a Runner nor resumes input consumption.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionContextSnapshot {
    #[serde(flatten)]
    pub source: SessionIdentity,
    pub data: SessionContextData,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionContextData {
    pub controller_revision: ControllerRevision,
    pub residency: Residency,
    pub load_id: Option<LoadId>,
    /// Whether the owner has loaded and validated its execution history. A
    /// retained or cold content read does not change this execution fact.
    pub history_loaded: bool,
    /// The committed configuration for the next Turn, not the active binding.
    pub config_revision: ConfigRevision,
    pub model: ModelRef,
    #[serde(default)]
    pub source: AgentSource,
    /// Source-aware occupancy; the owner reports unavailable counts as absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub occupancy: Option<ContextOccupancy>,
    #[serde(default)]
    pub reasoning: ReasoningPreference,
    pub compaction_settings: CompactionSettings,
    pub active_turn: Option<ContextTurnBinding>,
    /// Unbound queue entries only. Bound input is authored by the Session as
    /// readable native history; required save confirmation remains separate.
    pub queued_inputs: ContextQueuedInputs,
    /// None until this Session has actually accepted or loaded native history.
    /// A cold persistent Session is unknown, not an empty context. This query
    /// does not open JSONL; explicit session.load/resume owns validation.
    pub history: Option<ContextHistory>,
    /// The owner's current utility operation, or its last completed operation.
    /// Its before/after token values remain the compaction engine's estimates,
    /// and utility_usage remains distinct from ordinary model responses.
    pub compaction: Option<CompactionActivity>,
    pub history_save: ContextHistorySave,
    pub block_reason: Option<Fault>,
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
    pub(crate) fn for_source(source: AgentSource) -> Self {
        if source.is_native() {
            Self::SingleRequest
        } else {
            Self::TurnAggregate
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextOccupancySource {
    ExternalReported,
    LastRequest,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ContextOccupancy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_tokens: Option<u64>,
    pub source: ContextOccupancySource,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ContextQueuedInputs {
    pub next_step: u64,
    pub next_turn: u64,
    #[serde(default)]
    pub agent_next_step: u64,
    #[serde(default)]
    pub agent_next_turn: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContextTurnBinding {
    pub turn_id: TurnId,
    pub load_id: LoadId,
    pub config_revision: ConfigRevision,
    /// Descriptor of that Turn's actual prepared model, not today's Host list.
    pub model: ContextBoundModel,
    #[serde(default)]
    pub reasoning: ReasoningPreference,
    /// Captured at Turn admission and unchanged through internal continuations.
    pub compaction_settings: CompactionSettings,
    /// Live context occupancy reported mid-Turn by an external harness (e.g. ACP `usage_update`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_used_tokens: Option<u64>,
    /// Context window size reported mid-Turn by an external harness alongside `context_used_tokens`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window_tokens: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ContextBoundModel {
    pub model: minicore_host_runtime::model::ModelRef,
    /// The model descriptor's declared context window, not measured usage or a
    /// new admission limit. No output allowance or safety margin is invented.
    pub context_window: u64,
}

/// Value-only facts held by the existing active Turn; no extra resource owner.
pub(crate) struct BoundContextConfiguration {
    pub(crate) compaction_settings: CompactionSettings,
    pub(crate) reasoning: ReasoningPreference,
    pub(crate) model: ContextBoundModel,
}
impl BoundContextConfiguration {
    pub(crate) fn new(config: &SessionConfig, model: &ModelDescriptor) -> Self {
        Self {
            compaction_settings: config.execution.compaction.clone(),
            reasoning: config.reasoning,
            model: ContextBoundModel {
                model: model.model_ref.clone(),
                context_window: model.context_window,
            },
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContextHistory {
    /// Exclusive native journal entry position, including markers and partials;
    /// not a client cursor or a persistence watermark.
    pub position: u64,
    /// Complete native items only. Excludes queued input, partial model output,
    /// finish records, and compaction markers.
    pub raw_items: u64,
    /// Committed summary (if any) plus uncovered raw suffix, including bound
    /// unsaved input. Excludes fixed instructions, tool schemas and queued input.
    pub effective_items: u64,
    pub projection: Option<ContextProjection>,
    /// Latest complete assistant record in raw history, if any. It is a past
    /// response's reported usage, never the size of today's effective context.
    /// A response without usage stays here with absent counts, rather than
    /// falling back to an older response's usage.
    pub latest_response: Option<ContextResponseUsage>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContextProjection {
    pub source_position: u64,
    pub covered_items: u64,
    /// The actual committed summary; pending candidates never appear here.
    pub summary: SummaryHistory,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContextResponseUsage {
    /// Zero-based item index in this Session's raw native history.
    pub raw_item_index: u64,
    pub model: minicore_host_runtime::model::ModelRef,
    pub covered_by_compaction: bool,
    /// Whether this response was recorded before the latest compaction boundary
    /// (`raw_item_index < projection.source_items`), including responses kept in
    /// the preserved post-summary suffix.
    #[serde(default)]
    pub predates_compaction: bool,
    #[serde(default)]
    pub scope: UsageScope,
    /// Whether this request belongs to the active model and projection.
    #[serde(default)]
    pub valid_for_current_context: bool,
    /// Runtime preserves absent provider fields as None. No counters are
    /// inferred from text length, combined, or copied from utility calls.
    pub usage: Usage,
    /// Full reported prompt input, including cache reads and writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_tokens: Option<u64>,
    /// Full reported generated output, including reasoning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated_tokens: Option<u64>,
}

pub(crate) fn usage_prompt_tokens(usage: &Usage) -> Option<u64> {
    usage.provider_input_tokens().or_else(|| {
        usage
            .input_tokens()?
            .checked_add(usage.cache_read_tokens()?)?
            .checked_add(usage.cache_write_tokens()?)
    })
}

pub(crate) fn usage_generated_tokens(usage: &Usage) -> Option<u64> {
    usage.provider_output_tokens().or_else(|| {
        usage
            .output_tokens()?
            .checked_add(usage.reasoning_tokens()?)
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContextHistorySave {
    /// An original save remains owned, including a failed save awaiting explicit
    /// reconciliation. False does not assert that cold readable bytes synced.
    pub pending: bool,
    pub running: bool,
    pub fault: Option<Fault>,
}
