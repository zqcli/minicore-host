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
    DIRECT_NETWORK, DollarValue, HeaderStringSource, HeaderValueSource, HeadersConfig, HostConfig,
    HostConfigSnapshot, HostConfigurationFuture, HostConfigurationPreparer, HostReloadResult,
    LogLevel, LogOutput, LogSettings, ModelDescription, ModelHeaderEntry, NetworkDescription,
    NetworkProfile, OpenAiModelApi, OpenAiModelSettings, OpenAiWebSearch,
    PreparedHostConfiguration, ProviderDescription, ProviderSettings, RemoteSettings,
    ResponsesStream, RestartField, ToolEnvironmentExclusions, is_valid_env_identifier,
    parse_dollar_value,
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
    DailyUsageRow, KeyUsageRow, ModelUsageRow, SessionUsageRow, ToolUsageRow, UsageMessageTotals,
    UsageQueryRequest, UsageQueryResult, UsageRangeKind, UsageRateTotals, UsageTokenTotals,
};

pub use backend::{
    HistoryBackend, HistoryReadFuture, JournalHistory, LoadFuture, MemoryHistory, SaveFuture,
    TreeCheckpoint, TreePageFuture,
};
mod resources;
pub use control::{CallerContext, ConnectionHandle, NetworkStatus};
pub use host::{Host, HostProcessControl, HostProcessSnapshot, WorkspaceSnapshot};
pub use resources::{
    BoundCompactionResources, BoundResources, CompactionResourceFuture, ResourceFuture,
    ResourceResolver,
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
};
