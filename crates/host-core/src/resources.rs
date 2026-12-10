//! Immutable resource contracts supplied by the application and bound by a Session.
use crate::{
    ApprovalRiskData, PreparedTurnBinding, QuotaAgentTarget, ToolOutputBinding, UsageQuotaRequest,
    UsageQuotaResult,
};
use minicore_host_protocol::*;
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions, HistoryItem, LoopId,
    model::{Model, ModelDescriptor, ModelUsageSource, ReasoningPreference},
    prompt::PromptProvider,
    tools::ToolSpec,
};
use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub type ResourceFuture<'a> =
    Pin<Box<dyn Future<Output = Result<BoundResources, Fault>> + Send + 'a>>;

pub type HarnessResourceFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<BoundHarnessResources>, Fault>> + Send + 'a>>;

pub type QuotaQueryFuture<'a> =
    Pin<Box<dyn Future<Output = Result<UsageQuotaResult, Fault>> + Send + 'a>>;

pub type PromptRefreshFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<Arc<dyn PromptProvider>>, Fault>> + Send + 'a>>;

/// Real-time execution callbacks exposed by `SessionController` to an active
/// external harness Turn.
pub trait HarnessTurnSink: Send + Sync + 'static {
    /// Marks a new model response step (`response_index`) as active (`TurnPhase::Model`).
    fn begin_model_step(&self, response_index: u64);
    /// Streams incremental `"text"` or `"reasoning"` UTF-8 output deltas.
    fn emit_model_delta(&self, response_index: u64, channel: &str, delta: &str);
    /// Registers and starts an observed tool call on the active Turn.
    fn start_tool_call(
        &self,
        response_index: u64,
        call_id: &str,
        name: &str,
        arguments: serde_json::Value,
    );
    /// Emits incremental live output for an active tool call (`"stdout"` / `"stderr"`).
    fn emit_tool_output(&self, call_id: &str, channel: &str, text: &str);
    /// Updates progress text for an active tool call.
    fn emit_tool_progress(&self, call_id: &str, message: Option<String>);
    /// Commits complete `HistoryItem`s (`Assistant` / `ToolResult`) to the Session
    /// timeline and publishes `ModelFinished` / `ToolFinished` observations.
    fn commit_history_items<'a>(
        &'a self,
        items: Vec<HistoryItem>,
    ) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send + 'a>>;
    /// Requests user approval through the Session's standard interaction channel.
    fn request_approval<'a>(
        &'a self,
        call_id: &'a str,
        tool_name: &'a str,
        prompt: String,
        risk: ApprovalRiskData,
    ) -> Pin<Box<dyn Future<Output = Result<bool, Fault>> + Send + 'a>>;
    /// Persists the external harness's conversation/session ID on `session.json`
    /// for subsequent resume across restarts.
    fn record_external_session(&self, reference: ExternalSessionRef);
    /// Whether mid-Turn steering inputs are currently ready to be claimed.
    fn has_pending_steering(&self) -> bool {
        false
    }
    /// Claims and binds any pending mid-Turn steering inputs into Session history.
    ///
    /// Called by the harness runner *after* flushing any open uncommitted assistant
    /// wave so pre-steer output is always persisted ahead of the steer input.
    fn claim_steering(&self) -> Option<String> {
        None
    }
    /// Publishes live mid-Turn context window occupancy reported by an external
    /// harness (such as ACP `usage_update`) without mutating billed history usage.
    fn report_context_usage(&self, _used_tokens: u64, _window_tokens: Option<u64>) {}
    /// Records an auto-generated Session title reported by an external harness
    /// (such as ACP `session_info_update`) when the Session has no title yet.
    fn report_external_title(&self, _title: String) {}
    /// Returns the active Turn's `ToolOutputBinding` so MCP-invoked MiniCore
    /// local tools stream stdout/stderr onto their correlated tool call ID.
    fn tool_output_binding(&self) -> Option<ToolOutputBinding> {
        None
    }
}

/// Inputs bound to one public Turn executed by an external agent harness.
pub struct HarnessTurnRequest {
    pub session_id: SessionId,
    pub turn_id: TurnId,
    pub loop_id: LoopId,
    pub prompt_text: String,
    pub resume_session_id: Option<String>,
    pub cancellation: CancellationToken,
    /// Wakeup signal emitted when mid-Turn steering inputs become available to
    /// claim via [`HarnessTurnSink::claim_steering`].
    pub steer_rx: mpsc::UnboundedReceiver<()>,
    pub sink: Arc<dyn HarnessTurnSink>,
}

/// Turn execution contract implemented by external agent harness integrations
/// (such as `minicore-host-acp` for Antigravity).
pub trait HarnessRunner: Send + Sync + 'static {
    fn descriptor(&self) -> &ModelDescriptor;
    fn usage_source(&self) -> Option<&ModelUsageSource>;
    /// Attach the Turn's live `ToolOutputBinding` to the harness's bound MCP tools.
    fn attach_tool_output(&self, _output: ToolOutputBinding) {}
    fn run_turn(
        self: Arc<Self>,
        request: HarnessTurnRequest,
    ) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send>>;
}

#[derive(Clone)]
pub struct BoundHarnessResources {
    pub runner: Arc<dyn HarnessRunner>,
    pub options: ExecutionOptions,
}

/// The application composes resources. An immutable result is bound for the
/// whole public Turn. No default substitution.
pub trait ResourceResolver: Send + Sync + 'static {
    /// Pure structural/reference validation. Do not call a model, tool, network,
    /// or filesystem here; resource preparation belongs in `resolve`.
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault>;
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a>;
    /// Prepare the complete selected tool set before any input is claimed.
    fn resolve_for_turn<'a>(
        &'a self,
        config: &'a SessionConfig,
        _binding: PreparedTurnBinding,
    ) -> ResourceFuture<'a> {
        self.resolve(config)
    }
    /// Prepare an external harness Turn runner when `!config.source.is_native()`.
    /// Resolvers without external harness support return `Ok(None)` by default.
    fn resolve_for_harness<'a>(
        &'a self,
        _config: &'a SessionConfig,
        _binding: PreparedTurnBinding,
    ) -> HarnessResourceFuture<'a> {
        Box::pin(async { Ok(None) })
    }
    /// Release any live external harness session associated with `session_id`.
    fn close_external_session(&self, _session_id: &SessionId) {}
    /// Invalidate any cached system-prompt prefix bound to `session_id` so the
    /// next model request reassembles a fresh prefix from current configuration.
    fn invalidate_session_prefix(&self, _session_id: &SessionId) {}
    /// Rebuild a fresh `PromptProvider` for an active Turn (typically right
    /// after mid-Turn automatic compaction commits) using the latest published
    /// Host configuration and Session configuration.
    fn refresh_turn_prompt<'a>(
        &'a self,
        _config: &'a SessionConfig,
        _binding: PreparedTurnBinding,
    ) -> PromptRefreshFuture<'a> {
        Box::pin(async { Ok(None) })
    }
    /// On-demand account quota query for external harness profiles (`usage.quota`).
    fn query_quota<'a>(
        &'a self,
        _request: UsageQuotaRequest,
        _targets: Vec<QuotaAgentTarget>,
    ) -> QuotaQueryFuture<'a> {
        Box::pin(async { Ok(UsageQuotaResult::default()) })
    }
    /// Prepare model, fixed prompt and selected schemas without a Turn or tool
    /// execution authority. The returned future owns its immutable resource view.
    fn resolve_for_compaction(self: Arc<Self>, config: SessionConfig) -> CompactionResourceFuture {
        Box::pin(async move {
            let bound = self.resolve(&config).await?;
            let names = config
                .tools
                .iter()
                .map(|tool| tool.name.parse())
                .collect::<Result<_, _>>()
                .map_err(|_| {
                    Fault::new(
                        FaultKind::SessionConfigInvalid,
                        "invalid selected tool name",
                    )
                })?;
            Ok(BoundCompactionResources {
                model: bound.execution.model().clone(),
                reasoning: bound.execution.reasoning(),
                tools: bound.execution.tools().specs_for(&names),
                prompt: bound.execution.prompt().clone(),
            })
        })
    }
    /// Attach only the original Turn's output sink to already-prepared tools.
    /// This infallible, non-I/O step must not select resources or prepare business authority.
    /// Those fallible steps belong in `resolve`, before input is consumed.
    fn bind_tool_output(
        &self,
        execution: &ExecutionConfig,
        _output: ToolOutputBinding,
    ) -> ExecutionConfig {
        execution.clone()
    }
    /// Reports whether a configured outbound network profile is currently ready
    /// to serve requests. Resolvers that do not manage outbound transports treat
    /// profiles as available.
    fn check_network(&self, _name: &str) -> Result<(), Fault> {
        Ok(())
    }
    /// Updates runtime per-provider outbound network overrides.
    /// Existing in-flight Turns keep their already-bound model transports.
    fn set_network_overrides(&self, _providers: BTreeMap<String, String>) -> Result<(), Fault> {
        Ok(())
    }
    /// Resolved compaction prompts frozen on this resource publication.
    fn compaction_prompts(&self) -> minicore_host_compaction::CompactionPrompts {
        minicore_host_compaction::CompactionPrompts::default()
    }
}
#[derive(Clone)]
pub struct BoundResources {
    pub execution: ExecutionConfig,
    pub options: ExecutionOptions,
}

pub type CompactionResourceFuture =
    Pin<Box<dyn Future<Output = Result<BoundCompactionResources, Fault>> + Send>>;
#[derive(Clone)]
pub struct BoundCompactionResources {
    pub model: Arc<dyn Model>,
    pub reasoning: ReasoningPreference,
    pub tools: Vec<ToolSpec>,
    pub prompt: Arc<dyn PromptProvider>,
}
