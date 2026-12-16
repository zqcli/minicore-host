//! Direct owners and the in-process Host entry point.
//!
//! A connection supplies authority, not an entity selector. Every operation
//! resolves through Host -> Agent -> SessionController; Runtime is bound to
//! one Turn and never owns public scheduling.

pub mod acp;
mod agent;
mod backend;
mod collaboration;
pub mod compaction;
pub mod config;
pub mod extensions;
pub use extensions::DriverQuotaTarget;
pub mod hooks;
pub use hooks::*;
pub mod local_tools;
pub mod runtime_resources;
pub mod storage;
pub mod team;
pub mod tools;
mod turn_binding;
pub mod workspace;
pub use turn_binding::{PreparedTurnBinding, TurnCapability, TurnSource};
mod configuration;
mod context;
mod control;
mod diagnostics;
pub use collaboration::*;
pub use compaction::CompactionPrompts;
pub use configuration::{
    DEFAULT_MAX_ACTIVE_TEAM_MEMBERS, DIRECT_NETWORK, DollarValue, HeaderStringSource,
    HeaderValueSource, HeadersConfig, HostConfig, HostConfigurationFuture,
    HostConfigurationPreparer, HostPrompts, HostReloadResult, LogLevel, LogOutput, LogSettings,
    ModelDescription, ModelSettings, NetworkDescription, NetworkProfile, PreparedHostConfiguration,
    ProviderApi, ProviderDescription, ProviderHeaderEntry, ProviderSettings, RemoteSettings,
    ResponsesStream, RestartField, ToolEnvironmentExclusions, default_coding_role_prompt,
    default_compaction_continuation_prompt, default_compaction_prompt, default_subagent_prompt,
    is_valid_env_identifier, parse_dollar_value, provider_endpoint,
};
pub use context::*;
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
    DailyUsageRow, KeyUsageRow, ModelUsageRow, QuotaBucketRow, QuotaGroupRow, QuotaProfileRow,
    QuotaStatus, SessionUsageRow, ToolUsageRow, UsageAmount, UsageMessageTotals, UsageQueryRequest,
    UsageQueryResult, UsageQuotaRequest, UsageQuotaResult, UsageRangeKind, UsageRateTotals,
    UsageTokenTotals, UsageTotalCoverage,
};

pub use backend::{
    HistoryBackend, HistoryReadFuture, JournalHistory, LoadFuture, MemoryHistory, SaveFuture,
    TreeCheckpoint, TreePageFuture,
};
mod resources;
pub use control::{CallerContext, ConnectionHandle, NetworkStatus};
pub use host::{Host, HostProcessControl, HostProcessSnapshot, WorkspaceSnapshot};
pub use minicore_host_protocol::{ApprovalDecision, ApprovalRisk};
pub use resources::{
    BoundCompactionResources, BoundExternalAgentResources, BoundResources,
    CompactionResourceFuture, ExternalAgentCapabilities, ExternalAgentCompactionFuture,
    ExternalAgentCompactionRequest, ExternalAgentCompactionResult, ExternalAgentResourceFuture,
    ExternalAgentRunner, ExternalAgentTurnRequest, ExternalAgentTurnSink, PromptRefreshFuture,
    QuotaQueryFuture, ResourceFuture, ResourceResolver,
};
pub use session::{SessionSubscription, ToolOutputLease, TurnToolCleanup};
pub use types::*;

mod observation;
pub use observation::{
    ActivityEvent, EventSubscription, HostStateData, InteractionRequestData, InteractionResolution,
    InteractionResolvedData, MessageEventData, ModelFinishedData, ModelResponseData,
    ObservationEvent, ObservationNotification, PendingInteractionData, StateEvent, ToolCallData,
    ToolCallState, ToolCallStateData, ToolFinishedData, ToolInvocationData, ToolResultData,
    TurnSnapshot, TurnStateData, WebSearchEventData,
};

#[cfg(test)]
extern crate self as minicore_host_core;
