//! Immutable resource contracts supplied by the application and bound by a Session.
use crate::PreparedTurnBinding;
use futures_util::future::BoxFuture;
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

pub type ExternalAgentResourceFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<BoundExternalAgentResources>, Fault>> + Send + 'a>>;

pub type PromptRefreshFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<Arc<dyn PromptProvider>>, Fault>> + Send + 'a>>;

/// Manual backend utility work, without a Turn or tool execution capability.
pub struct ExternalAgentCompactionRequest {
    /// Read the live exclusions at child launch, including explicit env overrides.
    pub environment_exclusions: crate::ToolEnvironmentExclusions,
    /// Expected profile identity to check at launch. Never log or print it.
    pub recovery_scope: Option<String>,
    pub host_incarnation: HostIncarnation,
    pub session_id: SessionId,
    pub remote_generation: u64,
    pub config: SessionConfig,
    pub external_session: ExternalSessionRef,
    pub(crate) expected_instance_id: Option<u64>,
    pub context: Option<ExternalContextSnapshot>,
    pub cancellation: CancellationToken,
    pub(crate) unconfirmed_cleanup: Arc<std::sync::Mutex<Option<Fault>>>,
}
impl ExternalAgentCompactionRequest {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        host_incarnation: HostIncarnation,
        session_id: SessionId,
        remote_generation: u64,
        config: SessionConfig,
        external_session: ExternalSessionRef,
        context: Option<ExternalContextSnapshot>,
        cancellation: CancellationToken,
        environment_exclusions: crate::ToolEnvironmentExclusions,
    ) -> Self {
        Self {
            environment_exclusions,
            recovery_scope: None,
            host_incarnation,
            session_id,
            remote_generation,
            config,
            external_session,
            expected_instance_id: None,
            context,
            cancellation,
            unconfirmed_cleanup: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    /// Records an unconfirmed external process cleanup failure independently of
    /// the compaction business outcome so Session keeps its barrier closed.
    pub fn record_unconfirmed_cleanup(&self, fault: Fault) {
        let fault = normalize_unconfirmed_cleanup_fault(fault);
        self.unconfirmed_cleanup
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert(fault);
    }
}

pub(crate) fn normalize_unconfirmed_cleanup_fault(fault: Fault) -> Fault {
    let fault = fault.ensure_diagnostic_id();
    if fault.kind() == Some(FaultKind::HostLifecycleUnavailable) {
        return fault;
    }
    let normalized = Fault::new(FaultKind::HostLifecycleUnavailable, fault.message());
    match fault.diagnostic_id() {
        Some(id) => normalized.with_diagnostic_id(id),
        None => normalized,
    }
}

/// One-shot preflight result. The Session persists the dispatch boundary before
/// passing this exact request and its immutable binding back to the resolver.
pub struct PreparedExternalCompaction {
    pub(crate) request: ExternalAgentCompactionRequest,
    pub(crate) recovery_scope: Option<String>,
    pub(crate) binding: Option<(std::path::PathBuf, String, String)>,
    pub(crate) close_routes: Option<Arc<crate::configuration::ExternalCloseRoutes>>,
}

impl PreparedExternalCompaction {
    pub fn new(mut request: ExternalAgentCompactionRequest) -> Self {
        Self {
            recovery_scope: request.recovery_scope.take(),
            request,
            binding: None,
            close_routes: None,
        }
    }

    pub fn into_request(mut self) -> ExternalAgentCompactionRequest {
        self.request.recovery_scope = self.recovery_scope;
        self.request
    }
}

pub type ExternalCompactionPreparation<'a> =
    Pin<Box<dyn Future<Output = Result<PreparedExternalCompaction, Fault>> + Send + 'a>>;

pub struct ExternalAgentCompactionResult {
    pub outcome: CompactionOutcome,
    pub context: Option<ExternalContextSnapshot>,
    pub usage: Option<minicore_host_runtime::model::Usage>,
    pub usage_source: Option<ModelUsageSource>,
}

pub type ExternalAgentCompactionFuture =
    Pin<Box<dyn Future<Output = Result<ExternalAgentCompactionResult, Fault>> + Send>>;

/// Real-time execution callbacks exposed by `SessionController` to an active
/// external agent Turn.
pub trait ExternalAgentTurnSink: Send + Sync + 'static {
    /// Begin a peer wave and return its authoritative index among all Turn responses.
    fn begin_model_step(&self) -> u32;
    /// Only this entry admits Host execution. The caller never assigns an execution ID.
    fn execute_host_tool<'a>(
        &'a self,
        name: &'a str,
        arguments: serde_json::Value,
        cancel: CancellationToken,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<minicore_host_runtime::ToolResultHistory, Fault>>
                + Send
                + 'a,
        >,
    >;
    /// After flushing the current prompt, atomically claim completion or return a continuation.
    fn try_complete_turn(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>, Fault>> + Send + '_>>;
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
    /// Commits complete `HistoryItem`s (`Assistant` / `ToolResult`) to the Session
    /// timeline and publishes `ModelFinished` / `ToolFinished` observations.
    fn commit_history_items<'a>(
        &'a self,
        items: Vec<HistoryItem>,
    ) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send + 'a>>;
    /// Requests user approval through the Session's standard interaction channel.
    fn request_approval<'a>(
        &'a self,
        tool_name: &'a str,
        prompt: String,
        risk: ApprovalRisk,
        cancel: CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<bool, Fault>> + Send + 'a>>;
    /// A cleanup candidate only. Never establishes durable continuity.
    fn register_provisional_remote(&self, reference: ExternalSessionRef);
    /// Strict drivers must await this immediately before dispatching session/new.
    fn begin_remote_creation(&self) -> BoxFuture<'_, Result<(), Fault>> {
        Box::pin(async {
            Err(Fault::new(
                FaultKind::SessionConfigInvalid,
                "remote creation is unsupported",
            ))
        })
    }
    /// Only a definitive rejection proving no session was created permits rollback.
    fn abort_remote_creation(&self) -> BoxFuture<'_, Result<(), Fault>> {
        Box::pin(async {
            Err(Fault::new(
                FaultKind::SessionConfigInvalid,
                "remote creation rollback is unsupported",
            ))
        })
    }
    /// Await immediately upon creation, before any further setup or business input.
    fn persist_recovery(&self, reference: ExternalSessionRef) -> BoxFuture<'_, Result<(), Fault>>;
    /// Called at business prompt dispatch, never for setup, replay or cleanup.
    fn mark_business_input_dispatched(&self);
    /// Whether mid-Turn steering inputs are currently ready to be claimed.
    fn has_pending_steering(&self) -> bool {
        false
    }
    /// Claims and binds any pending mid-Turn steering inputs into Session history.
    ///
    /// Called by the external agent runner *after* flushing any open uncommitted assistant
    /// wave so pre-steer output is always persisted ahead of the steer input.
    fn claim_steering(&self) -> Option<String> {
        None
    }
    /// Publishes live mid-Turn context window occupancy reported by an external
    /// external agent (such as ACP `usage_update`) without mutating billed history usage.
    fn report_context_usage(&self, _used_tokens: u64, _window_tokens: Option<u64>) {}
    /// Records an auto-generated Session title reported by an external agent
    /// (such as ACP `session_info_update`) when the Session has no title yet.
    fn report_external_title(&self, _title: String) {}
    /// A confirmed backend compaction boundary; occupancy changes alone are not proof.
    fn report_external_compaction(&self) {}
    /// Records an unconfirmed external process cleanup failure so the Session
    /// keeps its cross-generation barrier closed while preserving the Turn outcome.
    fn record_unconfirmed_cleanup(&self, _fault: Fault) {}
}

/// Inputs bound to one public Turn executed by an external agent.
pub struct ExternalAgentTurnRequest {
    pub session_id: SessionId,
    pub remote_generation: u64,
    pub turn_id: TurnId,
    pub loop_id: LoopId,
    pub prompt_text: String,
    pub prompt_fragments: Vec<String>,
    pub history_mode: ExternalTurnHistoryMode,
    pub cancellation: CancellationToken,
    /// Wakeup signal emitted when mid-Turn steering inputs become available to
    /// claim via [`ExternalAgentTurnSink::claim_steering`].
    pub steer_rx: mpsc::Receiver<()>,
    /// True only while a peer approval interaction is registered.
    pub approval_active: tokio::sync::watch::Receiver<bool>,
    pub sink: Arc<dyn ExternalAgentTurnSink>,
}

/// Features implemented by the driver. A live peer may negotiate fewer features.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExternalAgentCapabilities {
    pub dynamic_prompt_fragments: bool,
    pub system_prompt_append: bool,
    pub compaction: bool,
    pub approval: bool,
    pub resume_capability: ExternalResumeCapability,
    pub structured_history_replay: bool,
    pub chunked_history_import: bool,
    pub separate_session_prepare: bool,
}
impl ExternalAgentCapabilities {
    pub(crate) fn accepts_checkpoint(
        &self,
        source: &AgentSource,
        domain: &crate::extensions::ExternalResumeDomain,
        instance: Option<u64>,
        reference: &ExternalSessionRef,
        expected_instance: Option<u64>,
    ) -> bool {
        source.is_external()
            && &reference.external_agent == source
            && domain.accepts(reference.resume_domain.as_deref())
            && match self.resume_capability {
                ExternalResumeCapability::None => false,
                ExternalResumeCapability::Durable => expected_instance.is_none(),
                ExternalResumeCapability::ProcessLocal => {
                    instance.is_some() && instance == expected_instance
                }
            }
    }
}
impl Default for ExternalAgentCapabilities {
    fn default() -> Self {
        Self {
            dynamic_prompt_fragments: false,
            system_prompt_append: false,
            compaction: false,
            approval: false,
            resume_capability: ExternalResumeCapability::None,
            structured_history_replay: false,
            chunked_history_import: false,
            separate_session_prepare: false,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExternalTurnHistoryMode {
    Fresh,
    Resume { reference: ExternalSessionRef },
    StructuredBootstrap { entries: Vec<ExternalHistoryEntry> },
    TextBootstrap { packed_prompt: String },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RemoteContinuityEvidence {
    None,
    Confirmed {
        reference: ExternalSessionRef,
        capability: ExternalResumeCapability,
    },
}
#[derive(Clone, Debug)]
pub struct ExternalTurnSettlement {
    pub result: Result<(), Fault>,
    pub delivery: RemoteDeliveryState,
    pub continuity: RemoteContinuityEvidence,
}
impl ExternalTurnSettlement {
    pub fn not_dispatched(fault: Fault) -> Self {
        Self {
            result: Err(fault),
            delivery: RemoteDeliveryState::NotDispatched,
            continuity: RemoteContinuityEvidence::None,
        }
    }
}
#[derive(Clone, Debug)]
pub enum ExternalPrepareOutcome {
    Ready,
    RemoteSessionNotFound { reason: String },
    Failed(Fault),
}

/// Turn execution contract implemented by external agent integrations.
pub trait ExternalAgentRunner: Send + Sync + 'static {
    /// A bound profile requires resuming the same durable conversation or failing closed.
    fn recovery_scope(&self) -> Option<&str> {
        None
    }
    fn descriptor(&self) -> &ModelDescriptor;
    fn usage_source(&self) -> Option<&ModelUsageSource>;
    /// Live process instance identifier for `ProcessLocal` continuity checks.
    fn extension_instance_id(&self) -> Option<u64> {
        None
    }
    /// Maximum wire payload byte budget for Host-owned text bootstrap.
    fn text_bootstrap_limit_bytes(&self) -> u64 {
        u64::MAX
    }
    /// Serialize the actual dispatch envelope for text-bootstrap byte sizing.
    fn write_text_bootstrap_frame(
        &self,
        _turn_id: &TurnId,
        packed_prompt: &str,
        _prompt_fragments: &[String],
        writer: &mut dyn std::io::Write,
    ) -> serde_json::Result<()> {
        serde_json::to_writer(writer, packed_prompt)
    }
    /// Called by the Session only for separate_session_prepare drivers, before run_turn.
    fn prepare_session<'a>(
        &'a self,
        _request: &'a ExternalAgentTurnRequest,
    ) -> BoxFuture<'a, ExternalPrepareOutcome> {
        Box::pin(async { ExternalPrepareOutcome::Ready })
    }
    fn run_turn(&self, request: ExternalAgentTurnRequest) -> BoxFuture<'_, ExternalTurnSettlement>;
}

#[derive(Clone)]
pub struct BoundExternalAgentResources {
    pub resume_domain: crate::extensions::ExternalResumeDomain,
    pub capabilities: ExternalAgentCapabilities,
    pub runner: Arc<dyn ExternalAgentRunner>,
    /// Executable bindings stay on the Session side of the driver boundary.
    pub tools: Option<(
        minicore_host_runtime::tools::ToolSet,
        Arc<dyn minicore_host_runtime::tools::ToolPolicy>,
        ReasoningPreference,
    )>,
    pub options: ExecutionOptions,
}

/// The application composes resources. An immutable result is bound for the
/// whole public Turn. No default substitution.
pub trait ResourceResolver: Send + Sync + 'static {
    /// Configured tool whose owning extension is explicitly disabled.
    fn dormant_tool(&self, _name: &str) -> bool {
        false
    }
    /// Validate saved directory references independently from execution admission.
    fn prepare_directory_agent_config(&self, config: AgentConfig) -> Result<AgentConfig, Fault> {
        self.prepare_agent_config(config)
    }
    fn extension_packages(&self) -> Vec<ExtensionPackageDescription> {
        Vec::new()
    }
    fn extension_command(
        &self,
        _id: &ExtensionId,
        _name: &str,
    ) -> Option<&crate::extensions::CommandBinding> {
        None
    }
    /// Resolve a pre-scope durable checkpoint before replacing its original configuration.
    fn external_recovery_scope(
        &self,
        _config: &SessionConfig,
        _exclusions: &crate::ToolEnvironmentExclusions,
    ) -> Result<Option<String>, Fault> {
        Ok(None)
    }
    /// Pure identity lookup for saved external references, independent of peer health.
    fn external_resume_domain(
        &self,
        _source: &AgentSource,
    ) -> crate::extensions::ExternalResumeDomain {
        crate::extensions::ExternalResumeDomain::Unscoped
    }
    /// Facts from this resolver's leased external driver generation. No proof means no resume.
    fn external_resume_binding(
        &self,
        _source: &AgentSource,
    ) -> Option<(ExternalAgentCapabilities, Option<u64>)> {
        None
    }
    fn ensure_driver(&self, source: &AgentSource) -> Result<(), Fault> {
        if source.is_external() {
            return Err(Fault::new(
                FaultKind::SessionResourceMissing,
                format!("external agent driver {source} is not registered"),
            ));
        }
        Ok(())
    }
    fn prepare_agent_config(&self, mut config: AgentConfig) -> Result<AgentConfig, Fault> {
        let effective = SessionConfig::from_agent(&config, &SessionOverrides::default())
            .map_err(|e| Fault::new(FaultKind::AgentConfigInvalid, e.to_string()))?;
        if config.source.is_external() {
            self.ensure_driver(&config.source)
                .map_err(|e| Fault::new(FaultKind::AgentConfigInvalid, e.message()))?;
        }
        config.external_agent = self.prepare_session_config(effective)?.external_agent;
        Ok(config)
    }
    fn prepare_session_config(&self, config: SessionConfig) -> Result<SessionConfig, Fault> {
        self.ensure_driver(&config.source)?;
        self.validate(&config)?;
        Ok(config)
    }
    fn classify_config_change(
        &self,
        old: &SessionConfig,
        new: &SessionConfig,
    ) -> crate::extensions::ExternalConfigChangeEffect {
        use crate::extensions::ExternalConfigChangeEffect::*;
        if old.source == new.source && old.external_agent == new.external_agent {
            PreserveRemote
        } else {
            InvalidateRemote
        }
    }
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
    /// Prepare an external agent Turn runner when `config.source.is_external()`.
    /// Resolvers without external agent support return `Ok(None)` by default.
    fn resolve_for_external_agent<'a>(
        &'a self,
        _config: &'a SessionConfig,
        _binding: PreparedTurnBinding,
    ) -> ExternalAgentResourceFuture<'a> {
        Box::pin(async { Ok(None) })
    }
    /// Validate and bind immutable inputs without dispatching remote work.
    fn prepare_external_compaction(
        &self,
        request: ExternalAgentCompactionRequest,
    ) -> ExternalCompactionPreparation<'_> {
        Box::pin(async move {
            self.validate(&request.config)?;
            Ok(PreparedExternalCompaction::new(request))
        })
    }
    /// Compacts an existing external conversation using its original backend.
    fn compact_external_session(
        self: Arc<Self>,
        _prepared: PreparedExternalCompaction,
    ) -> ExternalAgentCompactionFuture {
        Box::pin(async {
            Err(Fault::new(
                FaultKind::SessionCompactionFailed,
                "external compaction is not supported by this resource resolver",
            ))
        })
    }
    /// Release any live external agent session associated with `session_id`.
    fn close_external_session(&self, _session_id: &SessionId) {}
    /// Registered builtin external agent drivers owned by this resolver.
    fn builtin_drivers(&self) -> Vec<Arc<dyn crate::extensions::ExternalAgentDriver>> {
        Vec::new()
    }
    /// Retire exactly one remote candidate without touching a newer binding.
    fn close_external_session_generation(&self, _session_id: &SessionId, _remote_generation: u64) {}
    /// Clean up alongside a Published Host's physical close. Custom resolvers
    /// that manage their own drivers still receive the appropriate close hook.
    fn close_published_external_session(
        &self,
        session_id: &SessionId,
        remote_generation: Option<u64>,
    ) {
        match remote_generation {
            Some(generation) => self.close_external_session_generation(session_id, generation),
            None => self.close_external_session(session_id),
        }
    }
    /// Collaboration scopes shared by resource generations of the same builder.
    fn team_manager(&self) -> Option<Arc<crate::team::TeamManager>> {
        None
    }
    /// Retire the previous binding's dynamic team prompt independently of the prefix.
    fn clear_team_tail(&self, _session_id: &SessionId) {}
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
                replay_origin: bound.replay_origin,
                model: bound.execution.model().clone(),
                reasoning: bound.execution.reasoning(),
                tools: bound.execution.tools().specs_for(&names),
                prompt: bound.execution.prompt().clone(),
            })
        })
    }
    /// Reports whether a configured outbound network profile is currently ready
    /// to serve requests. Resolvers that do not manage outbound transports treat
    /// profiles as available.
    fn check_network(&self, _name: &str) -> Result<(), Fault> {
        Ok(())
    }
    /// Pure validation: reload candidates may share the live resolver. A validated
    /// map must remain applicable to this resolver across the Host record save.
    fn validate_network_overrides(
        &self,
        providers: &BTreeMap<String, String>,
    ) -> Result<(), Fault> {
        for name in providers.values() {
            self.check_network(name)?;
        }
        Ok(())
    }
    /// Infallible publication of a validated map. No I/O or owner callbacks;
    /// in-flight Turns keep their already-bound transports.
    fn apply_network_overrides(&self, _providers: BTreeMap<String, String>) {}
    /// Resolved compaction prompts frozen on this resource publication.
    fn compaction_prompts(&self) -> crate::compaction::CompactionPrompts {
        crate::compaction::CompactionPrompts::default()
    }
    /// Signal outstanding business operations without waiting for cleanup.
    fn begin_force_shutdown(&self) {}
    /// Gracefully shuts down any subprocesses or background transport resources
    /// owned by this resolver during Host shutdown.
    fn shutdown(&self) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }
}
#[derive(Clone)]
pub struct BoundResources {
    pub replay_origin: Option<ReplayOrigin>,
    pub execution: ExecutionConfig,
    pub options: ExecutionOptions,
}

pub type CompactionResourceFuture =
    Pin<Box<dyn Future<Output = Result<BoundCompactionResources, Fault>> + Send>>;
#[derive(Clone)]
pub struct BoundCompactionResources {
    pub replay_origin: Option<ReplayOrigin>,
    pub model: Arc<dyn Model>,
    pub reasoning: ReasoningPreference,
    pub tools: Vec<ToolSpec>,
    pub prompt: Arc<dyn PromptProvider>,
}
