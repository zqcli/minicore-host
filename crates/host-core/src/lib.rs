//! Direct owners and the in-process Host entry point.
//!
//! A connection supplies authority, not an entity selector. Every operation
//! resolves through Host -> Agent -> SessionController; Runtime is bound to
//! one Turn and never owns public scheduling.

mod agent;
mod backend;
mod collaboration;
mod turn_binding;
pub use turn_binding::{PreparedTurnBinding, TurnCapability, TurnSource};
mod configuration;
mod context;
mod control;
mod diagnostics;
pub use collaboration::*;
pub use configuration::{
    DEFAULT_MAX_ACTIVE_TEAM_MEMBERS, DIRECT_NETWORK, DollarValue, HeaderStringSource,
    HeaderValueSource, HeadersConfig, HostConfig, HostConfigSnapshot, HostConfigurationFuture,
    HostConfigurationPreparer, HostPrompts, HostReloadResult, LogLevel, LogOutput, LogSettings,
    ModelDescription, ModelSettings, NetworkDescription, NetworkProfile, PreparedHostConfiguration,
    ProviderApi, ProviderDescription, ProviderHeaderEntry, ProviderSettings, RemoteSettings,
    ResponsesStream, RestartField, ToolEnvironmentExclusions, default_coding_role_prompt,
    default_compaction_continuation_prompt, default_compaction_prompt, default_subagent_prompt,
    is_valid_env_identifier, parse_dollar_value, provider_endpoint,
};
pub use context::*;
pub use minicore_host_compaction::CompactionPrompts;
mod host;
mod persistence;
mod prompt_history;
pub use prompt_history::prepare_prompt_history;
mod query;
pub use query::*;
mod discovery;
pub use discovery::*;
mod session;
mod session_tree;
pub use session_tree::*;
mod types;
mod usage;
pub use usage::{
    DailyUsageRow, KeyUsageRow, ModelUsageRow, QuotaAgentTarget, QuotaBucketRow, QuotaGroupRow,
    QuotaProfileRow, QuotaStatus, SessionUsageRow, ToolUsageRow, UsageAmount, UsageMessageTotals,
    UsageQueryRequest, UsageQueryResult, UsageQuotaRequest, UsageQuotaResult, UsageRangeKind,
    UsageRateTotals, UsageTokenTotals, UsageTotalCoverage,
};

pub use backend::{
    HistoryBackend, HistoryReadFuture, JournalHistory, LoadFuture, MemoryHistory, SaveFuture,
    TreeCheckpoint, TreePageFuture,
};
mod resources;
pub use control::{CallerContext, ConnectionHandle, NetworkStatus};
pub use host::{Host, HostProcessControl, HostProcessSnapshot, WorkspaceSnapshot};
pub use resources::{
    BoundCompactionResources, BoundHarnessResources, BoundResources, CompactionResourceFuture,
    HarnessResourceFuture, HarnessRunner, HarnessTurnRequest, HarnessTurnSink, PromptRefreshFuture,
    QuotaQueryFuture, ResourceFuture, ResourceResolver,
};
pub use session::{
    ApprovalAnswer, InteractionAnswerData, SessionSubscription, ToolOutputBinding, ToolOutputLease,
    ToolOutputSink, TurnToolCleanup,
};
pub use types::*;

mod observation;
pub use observation::{
    ActivityEvent, ApprovalRiskData, EventSubscription, HostStateData, InteractionRequestData,
    InteractionResolution, InteractionResolvedData, MessageEventData, ModelFinishedData,
    ModelResponseData, ObservationEvent, ObservationNotification, PendingInteractionData,
    StateEvent, ToolCallData, ToolCallState, ToolCallStateData, ToolFinishedData,
    ToolInvocationData, ToolProgressData, ToolResultData, TurnSnapshot, TurnStateData,
    WebSearchEventData,
};
