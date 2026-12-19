//! One Session owner for manual/automatic compaction admission, cancellation, and barriers.
pub(super) mod commit;
pub(super) mod execute;
mod external;
pub(super) mod prompt;

use super::*;
use crate::compaction::{self as engine, HistorySnapshot};
use crate::diagnostics::{self as diagnostic, Record};
use crate::storage::CompactionProjection;
use minicore_host_runtime::model::{Model, ModelCallContext};
use prompt::RequestHistory;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(in crate::session) struct CompactorState {
    pub(in crate::session) active: Option<CompactionWork>,
    pub(in crate::session) task: Option<tokio::task::JoinHandle<()>>,
    pub(in crate::session) last: Option<CompactionActivity>,
    pub(in crate::session) finished_manual:
        BTreeMap<(OperationId, usize), FinishedManualCompaction>,
    pub(in crate::session) prompt_inheritance: PromptInheritance,
}

#[derive(Clone, Debug, PartialEq)]
pub(in crate::session) struct ProjectionAtSource {
    pub(in crate::session) marker: CompactionProjection,
    pub(in crate::session) source_items: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::session) enum CompactionBinding {
    Manual {
        operation_id: OperationId,
        receipt_index: usize,
        config_revision: u64,
    },
    Automatic {
        turn_id: TurnId,
        load_id: LoadId,
        loop_id: LoopId,
        request_index: u32,
    },
}

pub(in crate::session) struct CompactionWork {
    pub(in crate::session) binding: CompactionBinding,
    pub(in crate::session) activity: CompactionActivity,
    pub(super) source: HistorySnapshot,
    pub(super) previous_coverage: u64,
    external_dispatched: bool,
    pub(super) unconfirmed_cleanup: Option<Arc<std::sync::Mutex<Option<Fault>>>>,
    pub(super) cancellation: CancellationToken,
    pub(super) completion: watch::Sender<Option<Result<(), Fault>>>,
    pub(super) started: Instant,
}
impl CompactionWork {
    fn new(
        binding: CompactionBinding,
        source_assoc: CompactionSource,
        source: HistorySnapshot,
        previous_coverage: u64,
        cancellation: CancellationToken,
    ) -> Self {
        Self {
            activity: CompactionActivity {
                source: source_assoc,
                state: CompactionState::Preparing {},
                cancellation_requested: false,
                utility_usage: Vec::new(),
            },
            binding,
            source,
            previous_coverage,
            external_dispatched: false,
            unconfirmed_cleanup: None,
            cancellation,
            completion: watch::channel(None).0,
            started: Instant::now(),
        }
    }
    pub(super) fn committing(&self) -> bool {
        matches!(
            self.activity.state,
            CompactionState::Committing { .. } | CompactionState::CommittingExternal { .. }
        )
    }
}

pub(in crate::session) struct FinishedManualCompaction {
    pub(super) outcome: CompactionOutcome,
    pub(super) cancellation_requested: bool,
}

impl SessionController {
    pub(crate) fn compact(
        self: &Arc<Self>,
        caller: &CallerContext,
        request: CompactRequest,
    ) -> Result<CompactReceipt, Fault> {
        self.ensure_executor()?;
        let info = self.info(caller)?;
        let owner_resources = self.resources_owned()?;
        let (resources, lease) = owner_resources.acquire_leased()?;
        resources.ensure_driver(&info.config.source)?;
        let resume = info
            .config
            .source
            .is_external()
            .then(|| resources.external_resume_binding(&info.config.source))
            .flatten()
            .map(|(caps, id)| {
                (
                    caps,
                    id,
                    resources.external_resume_domain(&info.config.source),
                )
            });
        let native = if info.config.source.is_native() {
            Some((
                resources.compaction_prompts(),
                resources
                    .clone()
                    .resolve_for_compaction(info.config.clone()),
                RequestHistory::new(&self.lock())?,
            ))
        } else {
            None
        };
        let (receipt, record) = self.access.accept_business(caller, || {
            let mut state = self.lock();
            Self::check_binding(&state, request.binding)?;
            self.check_compact_admissible(&state, info.config_revision)?;
            let reference = match state.external.current() {
                ExternalContinuity::Confirmed { reference, .. } => Some(reference.clone()),
                ExternalContinuity::None {} => None,
            };
            let expected_instance = state
                .external
                .process_local
                .as_ref()
                .map(|p| p.extension_instance_id);
            if let Some(reference) = &reference
                && !resume.as_ref().is_some_and(|(caps, id, domain)| {
                    caps.compaction
                        && caps.accepts_checkpoint(
                            &info.config.source,
                            domain,
                            *id,
                            reference,
                            expected_instance,
                        )
                })
            {
                return Err(err(
                    FaultKind::SessionConfigInvalid,
                    "external checkpoint cannot be compacted by the current driver generation",
                ));
            }
            let op_id = request.operation_id;
            let idx = manual_compactions(&state, &op_id).count();
            if native
                .as_ref()
                .is_some_and(|(_, _, snapshot)| !snapshot.matches(&state))
            {
                return Err(stale());
            }
            let binding = CompactionBinding::Manual {
                operation_id: op_id.clone(),
                receipt_index: idx,
                config_revision: info.config_revision,
            };
            let (source, previous_coverage) = native.as_ref().map_or_else(
                || {
                    (
                        HistorySnapshot {
                            revision: state.transcript.position,
                            items: Arc::from([]),
                        },
                        0,
                    )
                },
                |(_, _, snapshot)| (snapshot.snapshot(), snapshot.previous_coverage),
            );
            let rec = self.admit_compaction_locked(
                &mut state,
                &binding,
                CompactionSource::Manual {
                    operation_id: op_id.clone(),
                },
                source,
                previous_coverage,
                lease
                    .as_ref()
                    .map(|lease| lease.cancellation())
                    .unwrap_or_default(),
            );
            let work = state.compactor.active.as_ref().expect("accepted");
            let receipt = self.compact_receipt(&state, op_id, &work.activity);
            let external = reference.map(|external_session| {
                let mut request = crate::ExternalAgentCompactionRequest::new(
                    self.incarnation.clone(),
                    self.id.clone(),
                    state.external.next_remote_generation,
                    info.config.clone(),
                    external_session,
                    state.external.context.clone(),
                    work.cancellation.clone(),
                    owner_resources.tool_environment_exclusions(),
                );
                request.expected_instance_id = expected_instance;
                request
            });
            if let Some(request) = &external {
                let work = state.compactor.active.as_mut().expect("accepted");
                work.unconfirmed_cleanup = Some(Arc::clone(&request.unconfirmed_cleanup));
            }
            let epoch = state.binding_epoch;
            let close_routes = owner_resources.close_routes();
            self.spawn_compaction_task(&mut state, binding.clone(), true, async move |owner| {
                let _lease = lease;
                match native {
                    Some((prompts, preparation, snapshot)) => {
                        owner
                            .run_manual(&binding, &info.config, snapshot, preparation, prompts)
                            .await
                    }
                    None => {
                        owner
                            .run_external(&binding, external, epoch, resources, close_routes)
                            .await
                    }
                }
            });
            Ok((receipt, rec))
        })?;
        record.emit();
        Ok(receipt)
    }

    fn admit_compaction_locked(
        &self,
        state: &mut SessionState,
        binding: &CompactionBinding,
        assoc: CompactionSource,
        source: HistorySnapshot,
        previous_coverage: u64,
        cancellation: CancellationToken,
    ) -> Record {
        let work = CompactionWork::new(
            binding.clone(),
            assoc,
            source,
            previous_coverage,
            cancellation,
        );
        state.compactor.active = Some(work);
        self.publish(state);
        let act = &state.compactor.active.as_ref().expect("accepted").activity;
        diagnostics::compaction(
            &self.identity(),
            binding,
            act,
            diagnostics::CompactionEvent::Started,
        )
        .published(state.controller_revision, state.runner_revision)
    }

    fn compact_receipt(
        &self,
        state: &SessionState,
        operation_id: OperationId,
        act: &CompactionActivity,
    ) -> CompactReceipt {
        CompactReceipt {
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            operation_id,
            agent_id: state.binding.agent_id.clone(),
            session_id: self.id.clone(),
            result: compact_facts(state, act),
        }
    }

    fn check_compact_admissible(&self, state: &SessionState, rev: u64) -> Result<(), Fault> {
        Self::open(state)?;
        self.access.ensure_execution_owned()?;
        Self::check_team_admission(state)?;
        if state.lifecycle.host_draining || !state.agent_enabled.load(Ordering::SeqCst) {
            return Err(err(
                FaultKind::AgentLifecycleUnavailable,
                "Session is not accepting utility work",
            ));
        }
        if state.runner.active.is_some()
            || state.runner.preparing
            || state.compactor.active.is_some()
        {
            return Err(err(
                FaultKind::SessionBusy,
                "Session owns execution, preparation or compaction",
            ));
        }
        if !state.transcript.loaded {
            return Err(err(
                FaultKind::SessionHistoryLoadFailed,
                "load the Session history before compacting",
            ));
        }
        if let Some(f) = &state.lifecycle.block_reason {
            return Err(f.clone());
        }
        if state.info.config_revision != rev {
            return Err(err(
                FaultKind::SessionConfigConflict,
                "Session configuration changed before compaction admission",
            ));
        }
        Ok(())
    }

    pub(crate) fn compact_cancel(
        &self,
        caller: &CallerContext,
        request: CompactCancelRequest,
    ) -> Result<CompactCancelReceipt, Fault> {
        let (receipt, record) = self.access.accept(caller, || {
            let mut state = self.lock();
            Self::check_binding(&state, request.binding)?;
            Self::available(&state)?;
            let finished: Vec<_> =
                manual_compactions(&state, &request.target_operation_id).collect();
            let active_match = state.compactor.active.as_ref().is_some_and(|w| {
                matches!(
                    &w.binding,
                    CompactionBinding::Manual { operation_id, .. }
                        if operation_id == &request.target_operation_id
                )
            });
            let total = finished.len() + usize::from(active_match);
            if total == 0 {
                return Err(err(
                    FaultKind::SessionCompactionNotFound,
                    "the original manual compaction is not retained by this Session",
                ));
            }
            if total > 1 {
                return Err(err(
                    FaultKind::SessionCompactionNotFound,
                    "operation_id identifies multiple compaction invocations",
                ));
            }
            let claimed = active_match && Self::cancel_compaction_locked(&mut state);
            self.publish(&mut state);
            let record = claimed.then(|| {
                let w = state
                    .compactor
                    .active
                    .as_ref()
                    .expect("claimed cancellation");
                diagnostics::compaction(
                    &self.identity(),
                    &w.binding,
                    &w.activity,
                    diagnostics::CompactionEvent::Cancelled(Some(&request.operation_id)),
                )
                .published(state.controller_revision, state.runner_revision)
            });
            let target = if active_match {
                compact_facts(
                    &state,
                    &state.compactor.active.as_ref().expect("work").activity,
                )
            } else {
                let f = &state.compactor.finished_manual
                    [&(request.target_operation_id.clone(), finished[0])];
                CompactFacts {
                    state: CompactionState::Finished {
                        result: f.outcome.clone(),
                    },
                    cancellation_requested: f.cancellation_requested,
                    controller_revision: state.controller_revision,
                }
            };
            Ok((
                CompactCancelReceipt {
                    host_id: self.host_id.clone(),
                    host_incarnation: self.incarnation.clone(),
                    operation_id: request.operation_id,
                    target_operation_id: request.target_operation_id,
                    agent_id: state.binding.agent_id.clone(),
                    session_id: self.id.clone(),
                    result: CompactCancelResult {
                        cancel_claimed: claimed,
                        target,
                    },
                },
                record,
            ))
        })?;
        diagnostic::emit(record);
        Ok(receipt)
    }

    pub(in crate::session) fn cancel_compaction_locked(state: &mut SessionState) -> bool {
        let Some(work) = &mut state.compactor.active else {
            return false;
        };
        if work.committing() || work.activity.cancellation_requested {
            return false;
        }
        work.activity.cancellation_requested = true;
        work.cancellation.cancel();
        true
    }

    pub(in crate::session) async fn wait_compaction_boundary(&self) -> Result<(), Fault> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.lock().compactor.active.is_none() {
                return Ok(());
            }
            changed.await;
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn start_automatic(
        self: &Arc<Self>,
        binding: CompactionBinding,
        source: HistorySnapshot,
        previous_coverage: u64,
        plan: engine::CompactionPlan,
        model: Arc<dyn Model>,
        prompts: engine::CompactionPrompts,
        cancellation: CancellationToken,
        deadline: tokio::time::Instant,
    ) -> Result<watch::Receiver<Option<Result<(), Fault>>>, Fault> {
        let mut state = self.lock();
        if state.lifecycle.host_stopping
            || !self.access.execution_allowed_owned()
            || state.lifecycle.lifecycle != SessionLifecycle::Open
            || state.compactor.active.is_some()
            || state.transcript.position != source.revision
            || cancellation.is_cancelled()
        {
            return Err(stale());
        }
        let CompactionBinding::Automatic {
            turn_id,
            load_id,
            loop_id,
            request_index,
        } = &binding
        else {
            return Err(stale());
        };
        state
            .runner
            .active
            .as_ref()
            .filter(|a| {
                &a.info.id == turn_id
                    && &a.info.load_id == load_id
                    && a.loop_id == *loop_id
                    && a.info.state == TurnState::Running
            })
            .ok_or_else(stale)?;
        let assoc = CompactionSource::Automatic {
            turn_id: turn_id.clone(),
            load_id: load_id.clone(),
            response_index: u64::from(*request_index),
        };
        let context = ModelCallContext::new(
            *loop_id,
            *request_index,
            cancellation.clone(),
            deadline.into_std(),
        );
        let record = self.admit_compaction_locked(
            &mut state,
            &binding,
            assoc,
            source,
            previous_coverage,
            cancellation,
        );
        let completion = state
            .compactor
            .active
            .as_ref()
            .expect("accepted")
            .completion
            .subscribe();
        self.spawn_compaction_task(&mut state, binding.clone(), false, async move |owner| {
            owner
                .generate_and_commit(&binding, plan, model, context, &prompts)
                .await;
        });
        drop(state);
        record.emit();
        Ok(completion)
    }

    fn spawn_compaction_task<F, Fut>(
        self: &Arc<Self>,
        state: &mut SessionState,
        binding: CompactionBinding,
        wake_after: bool,
        run: F,
    ) where
        F: FnOnce(Arc<Self>) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send,
    {
        let previous = state.compactor.task.take();
        let owner = Arc::clone(self);
        state.compactor.task = Some(
            state
                .runner
                .executor
                .as_ref()
                .expect("checked executor")
                .spawn(async move {
                    if let Some(prev) = previous {
                        let _ = prev.await;
                    }
                    if AssertUnwindSafe(run(Arc::clone(&owner)))
                        .catch_unwind()
                        .await
                        .is_err()
                    {
                        owner
                            .fail_compaction(&binding, failure("compaction worker panicked"))
                            .await;
                    }
                    owner.handoff_delegation_owned();
                    if wake_after {
                        owner.wake();
                    }
                }),
        );
    }
}

fn manual_compactions<'a>(
    state: &'a SessionState,
    op_id: &OperationId,
) -> impl Iterator<Item = usize> + 'a {
    state
        .compactor
        .finished_manual
        .range((op_id.clone(), 0)..=(op_id.clone(), usize::MAX))
        .map(|((_, i), _)| *i)
}

fn compact_facts(state: &SessionState, activity: &CompactionActivity) -> CompactFacts {
    CompactFacts {
        state: activity.state.clone(),
        cancellation_requested: activity.cancellation_requested,
        controller_revision: state.controller_revision,
    }
}
pub(super) fn failure(message: impl Into<String>) -> Fault {
    err(FaultKind::SessionCompactionFailed, message)
}
pub(super) fn stale() -> Fault {
    failure("compaction no longer matches its original Session history and execution")
}
