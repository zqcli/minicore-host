//! Public Turn scheduling, runner lifecycle, resource preparation, and terminalization.
pub(super) mod external_agent;
pub(super) mod interaction;
pub(super) mod model_fault;
pub(super) mod native;
pub(super) mod steering;
pub(super) mod tool_cleanup;

pub(in crate::session) use model_fault::{model_fault_with_kind, runtime_model_fault};

use super::*;
use crate::diagnostics::{self as diagnostic, Record};
use crate::resources::BoundResources;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(in crate::session) struct RunnerState {
    pub(in crate::session) active: Option<ActiveTurn>,
    pub(in crate::session) completed: BTreeMap<TurnId, RetainedTurnResult>,
    pub(in crate::session) last_visible_result: Option<TurnId>,
    pub(in crate::session) last_outcome: Option<TurnOutcome>,
    pub(in crate::session) preparing: bool,
    pub(in crate::session) driver_running: bool,
    pub(in crate::session) executor: Option<tokio::runtime::Handle>,
    pub(in crate::session) driver_task: Option<tokio::task::JoinHandle<()>>,
    pub(in crate::session) load_task: Option<tokio::task::JoinHandle<()>>,
    pub(in crate::session) append_task: Option<tokio::task::JoinHandle<()>>,
}

#[derive(Clone)]
pub(in crate::session) struct ProcessLocalContinuity {
    pub(in crate::session) extension_instance_id: u64,
    pub(in crate::session) continuity: ExternalContinuity,
}

pub(in crate::session) struct ExternalAgentState {
    pub(in crate::session) creation: Option<crate::storage::ExternalCreation>,
    pub(in crate::session) recovery: Option<crate::storage::ExternalRecovery>,
    pub(in crate::session) continuity: ExternalContinuity,
    pub(in crate::session) process_local: Option<ProcessLocalContinuity>,
    pub(in crate::session) next_remote_generation: u64,
    pub(in crate::session) context: Option<ExternalContextSnapshot>,
}
impl Default for ExternalAgentState {
    fn default() -> Self {
        Self {
            continuity: ExternalContinuity::None {},
            recovery: None,
            creation: None,
            process_local: None,
            next_remote_generation: 0,
            context: None,
        }
    }
}
impl ExternalAgentState {
    pub(in crate::session) fn protects_source(&self, source: &AgentSource) -> bool {
        self.creation.as_ref().is_some_and(|c| &c.source == source)
            || self
                .recovery
                .as_ref()
                .is_some_and(|r| &r.reference.external_agent == source)
    }
    pub(in crate::session) fn has_remote(&self) -> bool {
        self.creation.is_some()
            || self.recovery.is_some()
            || matches!(self.current(), ExternalContinuity::Confirmed { .. })
    }
    pub(in crate::session) fn check_replay(
        &self,
        source: &AgentSource,
        scope: HistoryScope,
    ) -> Result<(), Fault> {
        if scope == HistoryScope::FullRawRoute
            && (self.protects_source(source)
                || matches!(self.current(), ExternalContinuity::Confirmed { .. }))
        {
            return Err(err(
                FaultKind::SessionConfigInvalid,
                "cannot replay the full route into an existing remote session; use /new or /fork",
            ));
        }
        Ok(())
    }
    pub(in crate::session) fn current(&self) -> &ExternalContinuity {
        self.process_local
            .as_ref()
            .map_or(&self.continuity, |local| &local.continuity)
    }
    pub(in crate::session) fn retire_generation(&mut self) -> u64 {
        let old = self.next_remote_generation;
        self.next_remote_generation += 1;
        self.continuity = ExternalContinuity::None {};
        self.process_local = None;
        self.context = None;
        old
    }
}

struct TurnPreparation {
    config: SessionConfig,
    revision: ConfigRevision,
    publication_revision: Option<ConfigRevision>,
    binding_revision: BindingRevision,
    task: Option<MessageId>,
    overridden: bool,
}
impl TurnPreparation {
    fn capture(s: &SessionState, publication_revision: Option<ConfigRevision>) -> Self {
        let candidate = input::peek_next_turn_candidate(s);
        let mut config = s.info.config.clone();
        let selection = candidate.and_then(|d| d.turn_override.as_ref());
        if let Some(selection) = selection {
            if let Some(model) = &selection.model {
                config.model = model.clone();
            }
            if let Some(reasoning) = selection.reasoning {
                config.reasoning = reasoning;
            }
        }
        Self {
            config,
            revision: s.info.config_revision,
            publication_revision,
            binding_revision: s.binding.binding_revision,
            task: candidate.map(|d| d.context.task_message_id.clone()),
            overridden: selection.is_some(),
        }
    }
    fn stale(&self, s: &SessionState, publication_revision: Option<ConfigRevision>) -> bool {
        self.revision != s.info.config_revision
            || self.binding_revision != s.binding.binding_revision
            || self.publication_revision != publication_revision
            || self.task.as_ref()
                != input::peek_next_turn_candidate(s).map(|d| &d.context.task_message_id)
    }
}

pub(in crate::session) struct ActiveTurn {
    pub(in crate::session) delegation: Option<crate::DelegationContext>,
    pub(in crate::session) delegation_accepted_at: Option<Timestamp>,
    pub(in crate::session) binding_revision: BindingRevision,
    pub(in crate::session) remote_generation: u64,
    pub(in crate::session) external_turn: external_agent::ExternalTurnState,
    pub(in crate::session) replay_origin: Option<ReplayOrigin>,
    pub(in crate::session) history_scope: HistoryScope,
    pub(in crate::session) binding_epoch: u64,
    pub(in crate::session) started_at: Instant,
    pub(in crate::session) _activation: crate::turn_binding::ActivationLease,
    pub(in crate::session) tool_cleanup: tool_cleanup::ToolCleanupWork,
    pub(in crate::session) context_binding: crate::context::BoundContextConfiguration,
    pub(in crate::session) usage_source: Option<minicore_host_runtime::model::ModelUsageSource>,
    pub(in crate::session) info: TurnInfo,
    pub(in crate::session) loop_id: LoopId,
    pub(in crate::session) cancellation: CancellationToken,
    pub(in crate::session) bound_inputs: Vec<MessageId>,
    pub(in crate::session) start_history: usize,
    pub(in crate::session) start_record: usize,
    pub(in crate::session) save_cursor: usize,
    pub(in crate::session) pending_partial: Option<minicore_host_runtime::model::ModelPartial>,
    pub(in crate::session) deadline_expired: bool,
    pub(in crate::session) partial_accepted: bool,
    pub(in crate::session) terminal_accepted: bool,
    pub(in crate::session) pending_interaction: Option<interaction::PendingAnswer>,
    pub(in crate::session) approval_active: Option<tokio::sync::watch::Sender<bool>>,
}
impl ActiveTurn {
    pub(in crate::session) fn is_cancellable(&self) -> bool {
        matches!(self.info.state, TurnState::Starting | TurnState::Running)
    }
    pub(in crate::session) fn claim_cancel(&mut self) -> Option<CancellationToken> {
        self.is_cancellable().then(|| {
            self._activation.expire();
            self.info.state = TurnState::Cancelling;
            self.cancellation.clone()
        })
    }
    pub(in crate::session) fn claim_terminal(
        &mut self,
        outcome: TurnOutcome,
        fault: Option<Fault>,
    ) -> bool {
        let newly = self.info.outcome.is_none();
        if newly {
            let fault = fault.map(Fault::ensure_diagnostic_id);
            if self.info.state == TurnState::Cancelling {
                self.info.outcome = Some(TurnOutcome::Cancelled);
                self.info.cleanup_faults.extend(fault);
            } else {
                self.info.outcome = Some(outcome);
                self.info.fault = fault;
            }
        }
        self._activation.expire();
        self.cancellation.cancel();
        self.info.state = TurnState::Finalizing;
        self.info.phase = Some(TurnPhase::Finalizing);
        newly
    }
}

pub(in crate::session) struct RetainedTurnResult {
    pub(in crate::session) result: TurnResult,
    pub(in crate::session) records: std::ops::Range<usize>,
}
impl std::ops::Deref for RetainedTurnResult {
    type Target = TurnResult;
    fn deref(&self) -> &Self::Target {
        &self.result
    }
}

pub(in crate::session) enum PreparedTurnResources {
    Native(BoundResources, crate::compaction::CompactionPrompts),
    ExternalAgent(crate::BoundExternalAgentResources),
}
impl PreparedTurnResources {
    fn descriptor(&self) -> &minicore_host_runtime::model::ModelDescriptor {
        match self {
            Self::Native(b, _) => b.execution.descriptor(),
            Self::ExternalAgent(b) => b.runner.descriptor(),
        }
    }
    fn usage_source(&self) -> Option<minicore_host_runtime::model::ModelUsageSource> {
        match self {
            Self::Native(b, _) => b.execution.model().usage_source().cloned(),
            Self::ExternalAgent(b) => b.runner.usage_source().cloned(),
        }
    }
}

impl SessionController {
    async fn prepare_resources(
        &self,
        config: &SessionConfig,
        binding: crate::PreparedTurnBinding,
    ) -> Result<PreparedTurnResources, Fault> {
        // The owner checks the frozen revision again after async preparation,
        // before the Session may consume any queued input.
        let res = self.resources_owned()?;
        let fut = async {
            if config.source.is_native() {
                res.resolve_for_turn(config, binding)
                    .await
                    .map(|(b, prompts)| PreparedTurnResources::Native(b, prompts))
            } else {
                res.resolve_for_external_agent(config, binding)
                    .await?
                    .map(PreparedTurnResources::ExternalAgent)
                    .ok_or_else(|| {
                        err(
                            FaultKind::SessionResourceMissing,
                            format!(
                                "external agent source `{}` is not enabled on this Host",
                                config.source
                            ),
                        )
                    })
            }
        };
        tokio::pin!(fut);
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let s = self.lock();
                if s.lifecycle.deleting {
                    return Err(err(
                        FaultKind::SessionLifecycleClosing,
                        "Session deletion fenced unfinished Turn preparation",
                    ));
                }
                if s.lifecycle.host_stopping || !self.access.execution_allowed_owned() {
                    return Err(err(
                        FaultKind::HostLifecycleUnavailable,
                        "Host stopped before resource preparation completed",
                    ));
                }
            }
            tokio::select! { r = &mut fut => return r, _ = changed => {} }
        }
    }

    pub(in crate::session) fn ensure_executor(&self) -> Result<(), Fault> {
        let mut s = self.lock();
        if s.runner.executor.is_none() {
            s.runner.executor = tokio::runtime::Handle::try_current().ok();
        }
        s.runner.executor.as_ref().map(|_| ()).ok_or_else(|| {
            err(
                FaultKind::SessionResourceMissing,
                "execution requires a live Tokio runtime before input can be accepted",
            )
        })
    }

    pub(crate) fn executor(&self) -> Option<tokio::runtime::Handle> {
        self.lock().runner.executor.clone()
    }
    pub(crate) fn wake_owned(self: &Arc<Self>) {
        self.wake();
    }

    pub(in crate::session) fn wake(self: &Arc<Self>) {
        self.checkpoint_activity();
        let mut s = self.lock();
        if s.runner.driver_running
            || s.runner.preparing
            || !self.schedulable(&s)
            || !s.inbox.has_any_input()
        {
            return;
        }
        let Some(executor) = s
            .runner
            .executor
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            return;
        };
        s.runner.executor = Some(executor.clone());
        s.runner.driver_running = true;
        let (owner, prev) = (Arc::clone(self), s.runner.driver_task.take());
        s.runner.driver_task = Some(executor.spawn(async move {
            if let Some(p) = prev {
                let _ = p.await;
            }
            owner.drive().await;
        }));
    }

    async fn load_for_drive(self: &Arc<Self>) -> Result<(), Fault> {
        if self.lock().transcript.loaded {
            return Ok(());
        }
        {
            let mut s = self.lock();
            s.lifecycle.residency = Residency::Loading;
            self.publish(&mut s);
        }
        let history = AssertUnwindSafe(self.backend.load())
            .catch_unwind()
            .await
            .unwrap_or_else(|_| {
                Err(err(
                    FaultKind::SessionHistoryLoadFailed,
                    "history loader failed unexpectedly",
                ))
            })?;
        let mut s = self.lock();
        s.replace_history_locked(history)?;
        s.transcript.loaded = true;
        self.checkpoint_activity_locked(&mut s);
        s.lifecycle.residency = Residency::Unloaded;
        s.lifecycle.load_id = None;
        self.finish_load_resume(&mut s);
        self.publish(&mut s);
        drop(s);
        self.catch_up_loaded_usage();
        Ok(())
    }

    fn publication_revision(&self) -> Option<ConfigRevision> {
        self.access
            .configuration
            .upgrade()
            .map(|owner| owner.snapshot().revision)
    }
    pub(in crate::session) async fn drive(self: Arc<Self>) {
        loop {
            let publication_revision = self.publication_revision();
            let prep = {
                let mut s = self.lock();
                if !self.schedulable(&s)
                    || s.runner.preparing
                    || s.runner.active.is_some()
                    || !s.inbox.has_any_input()
                {
                    let prev = s.lifecycle.lifecycle;
                    Self::finish_memory_close(&mut s);
                    s.runner.driver_running = false;
                    self.publish(&mut s);
                    let closed = self.closed_record(&s, prev);
                    drop(s);
                    diagnostic::emit(closed);
                    self.notify_idle_owned();
                    return;
                }
                s.transcript.cold_cache = None;
                s.runner.preparing = true;
                if s.info.config.source.is_external()
                    && matches!(s.external.current(), ExternalContinuity::None {})
                {
                    s.external.next_remote_generation += 1;
                }
                let cand = TurnPreparation::capture(&s, publication_revision);
                self.publish(&mut s);
                cand
            };
            if let Err(fault) = self.load_for_drive().await {
                self.preparation_failed(fault);
                return;
            }
            let (Ok(turn_id), Ok(load_id), Ok(loop_id)) =
                (TurnId::new(), LoadId::new(), LoopId::new())
            else {
                self.preparation_failed(err(
                    FaultKind::SessionInternalUnexpected,
                    "failed to allocate Turn/Load/Loop id",
                ));
                return;
            };
            let source = crate::TurnSource {
                host_id: self.host_id.clone(),
                host_incarnation: self.incarnation.clone(),
                task_message_id: prep.task.clone(),
                session: SessionRef {
                    agent_id: self.agent_id(),
                    session_id: self.id.clone(),
                },
                turn: TurnRef {
                    session_id: self.id.clone(),
                    turn_id: turn_id.clone(),
                },
            };
            let mut binding = crate::PreparedTurnBinding::new(&self, source, &self.access);
            if let Some(owner) = self.access.configuration.upgrade() {
                let (snapshot, lease) = match owner.acquire_generation() {
                    Ok(pair) => pair,
                    Err(fault) => {
                        if self.handle_resource_refusal(&prep, fault) {
                            continue;
                        }
                        return;
                    }
                };
                if prep.overridden
                    && matches!(
                        prep.config.web_search,
                        Some(WebSearchMode::Live | WebSearchMode::Cached)
                    )
                    && snapshot
                        .config
                        .models
                        .iter()
                        .find(|m| m.model == prep.config.model)
                        .is_some_and(|m| !snapshot.config.model_supports_web_search(m))
                {
                    let fault = err(
                        FaultKind::SessionConfigInvalid,
                        "Selected model does not support this Session's web_search setting",
                    );
                    if self.handle_resource_refusal(&prep, fault) {
                        continue;
                    }
                    return;
                }
                binding.hooks = snapshot.hooks.bind(binding.source(), &prep.config);
                binding.observers = snapshot.observers.clone();
                binding.generation_lease = Some(lease);
                binding.snapshot = Some(snapshot);
            }
            let resources =
                match AssertUnwindSafe(self.prepare_resources(&prep.config, binding.clone()))
                    .catch_unwind()
                    .await
                    .unwrap_or_else(|_| {
                        Err(err(
                            FaultKind::SessionInternalUnexpected,
                            "resource preparation panicked; accepted inputs remain queued",
                        ))
                    }) {
                    Ok(r) => r,
                    Err(fault) => {
                        if self.handle_resource_refusal(&prep, fault) {
                            continue;
                        }
                        return;
                    }
                };
            let context_binding = crate::context::BoundContextConfiguration::new(
                &prep.config,
                resources.descriptor(),
            );
            let current_publication = self.publication_revision();
            let (batch, records, context, running) = {
                let mut s = self.lock();
                s.runner.preparing = false;
                if prep.stale(&s, current_publication) || !self.schedulable(&s) {
                    self.publish(&mut s);
                    continue;
                }
                let batch = take_batch(&mut s, true, &turn_id);
                if batch.is_empty() {
                    continue;
                }
                let load_id = s.lifecycle.load_id.get_or_insert(load_id).clone();
                s.lifecycle.residency = Residency::Loaded;
                let start_history = s.transcript.runtime_items.len();
                let (activation, cleanup) = binding.activate();
                let cancellation = activation
                    .generation_lease
                    .as_ref()
                    .map(|lease| lease.cancellation())
                    .unwrap_or_default();
                let initiator = batch.iter().find(|i| {
                    matches!(i.source, MessageSource::User {})
                        && i.message.mode == MessageMode::FollowUp
                });
                let task = batch.first().filter(|i| i.delegation.is_some());
                s.runner.active = Some(ActiveTurn {
                    delegation: task.and_then(|i| i.delegation.as_ref().map(|d| d.context.clone())),
                    delegation_accepted_at: task.map(|i| i.received_at),
                    binding_revision: s.binding.binding_revision,
                    remote_generation: binding.remote_generation,
                    external_turn: Default::default(),
                    replay_origin: match &resources {
                        PreparedTurnResources::Native(b, _) => b.replay_origin.clone(),
                        _ => None,
                    },
                    history_scope: initiator.and_then(|i| i.history_scope).unwrap_or_default(),
                    binding_epoch: s.binding_epoch,
                    started_at: Instant::now(),
                    _activation: activation,
                    tool_cleanup: tool_cleanup::ToolCleanupWork::new(cleanup),
                    context_binding,
                    usage_source: resources.usage_source(),
                    loop_id,
                    cancellation,
                    bound_inputs: batch.iter().map(|i| i.message.message_id.clone()).collect(),
                    start_history,
                    start_record: s.transcript.position as usize,
                    save_cursor: start_history,
                    pending_partial: None,
                    deadline_expired: false,
                    partial_accepted: false,
                    terminal_accepted: false,
                    pending_interaction: None,
                    approval_active: None,
                    info: TurnInfo {
                        id: turn_id.clone(),
                        session_id: self.id.clone(),
                        load_id,
                        state: TurnState::Starting,
                        config_revision: prep.revision,
                        config: prep.config.clone(),
                        outcome: None,
                        requests: 0,
                        tool_rounds: 0,
                        phase: None,
                        model_retry: None,
                        model_attempts: Vec::new(),
                        fault: None,
                        cleanup_faults: Vec::new(),
                        context_used_tokens: None,
                        context_window_tokens: None,
                    },
                });
                self.publish(&mut s);
                let active = s.runner.active.as_ref().expect("bound Turn");
                let tid = self.turn_identity(&active.info);
                (
                    batch,
                    vec![diagnostics::turn_started(
                        &tid,
                        &active.info,
                        s.controller_revision,
                    )],
                    diagnostic::turn_context(&tid),
                    active.delegation_accepted_at,
                )
            };
            if let (Some(task), Some(at), Ok(host)) =
                (&prep.task, running, self.access.host_owned())
            {
                host.collaboration
                    .mark_running(task, &binding.source().session, &turn_id, at);
            }
            diagnostic::emit(records);
            self.run_turn(turn_id, batch, resources, binding)
                .instrument(context.span())
                .await;
        }
    }

    fn finish_prep_failure(
        &self,
        mut s: std::sync::MutexGuard<'_, SessionState>,
        schedule: diagnostics::Schedule,
        fault: Fault,
        record: Record,
        event: &'static str,
    ) {
        let prev = s.lifecycle.lifecycle;
        s.runner.preparing = false;
        s.lifecycle.set_block_reason(fault);
        s.runner.driver_running = false;
        Self::finish_memory_close(&mut s);
        self.publish(&mut s);
        let record = record.published(s.controller_revision, s.runner_revision);
        let (sched, closed) = (
            self.scheduling_record(&s, schedule, event, None),
            self.closed_record(&s, prev),
        );
        drop(s);
        record.emit();
        diagnostic::emit(sched);
        diagnostic::emit(closed);
        self.notify_idle_owned();
    }

    fn handle_resource_refusal(&self, prep: &TurnPreparation, fault: Fault) -> bool {
        let current_publication = self.publication_revision();
        let mut s = self.lock();
        if prep.stale(&s, current_publication) || !self.schedulable(&s) {
            s.runner.preparing = false;
            self.publish(&mut s);
            return true;
        }
        if prep.overridden
            && matches!(
                fault.kind(),
                Some(FaultKind::SessionConfigInvalid | FaultKind::SessionResourceMissing)
            )
            && let Some(task) = &prep.task
        {
            let entry = input::take_task(&mut s, task).expect("validated candidate");
            let dropped = input::clear_entries(&mut s, [entry], fault).dropped;
            s.runner.preparing = false;
            self.publish(&mut s);
            drop(s);
            self.settle_dropped_owned(dropped);
            return true;
        }
        let schedule = diagnostics::Schedule::capture(&s);
        let refused = self.resource_refused(&s, &fault);
        self.finish_prep_failure(s, schedule, fault, refused, "resource_prepare_failed");
        false
    }

    pub(in crate::session) fn preparation_failed(&self, fault: Fault) {
        let fault = fault.ensure_diagnostic_id();
        let mut s = self.lock();
        let schedule = diagnostics::Schedule::capture(&s);
        let record = if fault.kind() == Some(FaultKind::SessionHistoryLoadFailed) {
            s.lifecycle.residency = Residency::Unloaded;
            s.lifecycle.load_id = None;
            diagnostics::history_failed(
                diagnostic::session_context(&self.identity()),
                &fault,
                "prepare_load",
                s.controller_revision,
            )
        } else {
            diagnostics::preparation_failed(
                diagnostic::session_context(&self.identity()),
                &fault,
                s.controller_revision,
            )
        };
        s.lifecycle.resume_after_load = None;
        self.finish_prep_failure(s, schedule, fault, record, "preparation_failed");
    }
}
