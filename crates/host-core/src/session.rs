use crate::control::{CallerContext, ConnectionRegistry};
use crate::diagnostics::{self as diagnostic, Record};
use crate::types::*;
use futures_util::FutureExt;
use minicore_host_protocol::*;
use minicore_host_storage::{HistoryEntry, HistoryRecord, SessionRecord, SessionStore};

mod close;
mod collaboration;
pub(crate) use collaboration::SessionSenderFacts;
mod compaction;
mod context;
mod controls;
mod deletion;
mod diagnostics;
mod discovery;
mod execution;
mod harness;
mod history;
mod input;
mod input_provenance;
mod interaction;
mod loading;
pub use interaction::{ApprovalAnswer, InteractionAnswerData};
mod metadata;
mod model;
mod observation;
mod query;
pub(crate) use query::UsageHistoryDelta;
mod tool_edits;
mod tool_output;
mod tree;
pub use tool_output::{ToolOutputBinding, ToolOutputLease, ToolOutputSink};
mod tool_cleanup;
pub use tool_cleanup::TurnToolCleanup;
mod retirement;
pub(crate) use retirement::SessionShutdownStatus;
mod persistent;
use minicore_host_runtime::{
    ExecutionConfig, HistoryItem, LoopId, Text, UserInput,
    error::{DiagnosticCategory, DiagnosticCode, DiagnosticSummary},
};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::time::Instant;
use tokio::sync::{Notify, watch};
use tracing::Instrument;

use crate::backend::HistoryBackend;
use crate::resources::{BoundResources, ResourceResolver};
use execution::runtime_model_fault;
use input::{InputLanes, QueuedInput, clear_inbox, mark_message, take_batch};
pub use observation::SessionSubscription;
use tokio_util::sync::CancellationToken;

#[cfg(test)]
use crate::{HistoryReadFuture, LoadFuture, MemoryHistory, ResourceFuture, SaveFuture};
#[cfg(test)]
use minicore_host_runtime::ExecutionOptions;
#[cfg(test)]
use std::pin::Pin;

struct ActiveTurn {
    started_at: Instant,
    _activation: crate::turn_binding::ActivationLease,
    tool_cleanup: tool_cleanup::ToolCleanupWork,
    context_binding: crate::context::BoundContextConfiguration,
    usage_source: Option<minicore_host_runtime::model::ModelUsageSource>,
    info: TurnInfo,
    loop_id: LoopId,
    cancellation: CancellationToken,
    bound_inputs: Vec<MessageId>,
    start_history: usize,
    // Native position already handed to the original save owner, not a
    // durability claim. An unconfirmed range remains in HistorySaveWork.
    save_cursor: usize,
    partials: Vec<PartialResult>,
    pending_partial: Option<minicore_host_runtime::model::ModelPartial>,
    deadline_expired: bool,
    partial_accepted: bool,
    terminal_accepted: bool,
    pending_interaction: Option<interaction::PendingAnswer>,
}
impl ActiveTurn {
    fn claim_terminal(&mut self, outcome: TurnOutcome, fault: Option<Fault>) -> bool {
        let newly_claimed = self.info.outcome.is_none();
        if newly_claimed {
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
        newly_claimed
    }
}
/// Native execution result. Public records are projected from the Session's
/// accepted history, without another input index or projected transcript.
struct RetainedTurnResult {
    result: TurnResult,
}
impl std::ops::Deref for RetainedTurnResult {
    type Target = TurnResult;

    fn deref(&self) -> &Self::Target {
        &self.result
    }
}

struct SessionState {
    info: SessionInfo,
    // A reopened record without a preview must load history before new input can fill it.
    preview_needs_history: bool,
    lifecycle: SessionLifecycle,
    end_reason: Option<String>,
    paused: bool,
    parent_paused: bool,
    pause_generation: u64,
    unloaded_with_input: bool,
    agent_enabled: Arc<AtomicBool>,
    residency: Residency,
    load_id: Option<LoadId>,
    controller_revision: u64,
    runner_revision: u64,
    user_inputs: InputLanes,
    agent_inputs: InputLanes,
    messages: Vec<MessageRecord>,
    active: Option<ActiveTurn>,
    completed: BTreeMap<TurnId, RetainedTurnResult>,
    controls: BTreeMap<OperationId, Vec<Receipt>>,
    completion_order: Vec<TurnId>,
    last_visible_result: Option<TurnId>,
    last_outcome: Option<TurnOutcome>,
    history: Arc<Vec<HistoryItem>>,
    input_provenance: input_provenance::InputProvenance,
    history_position: u64,
    inherited_history_len: u64,
    projection: Option<compaction::ProjectionAtSource>,
    compaction: Option<compaction::CompactionWork>,
    compaction_task: Option<tokio::task::JoinHandle<()>>,
    last_compaction: Option<CompactionActivity>,
    finished_manual_compactions:
        BTreeMap<(OperationId, usize), compaction::FinishedManualCompaction>,
    // Accepted content in original order, not model context or save confirmation.
    // None until loaded; retained on unload and released with the Session body.
    readable_history: Option<Vec<HistoryRecord>>,
    tree: minicore_host_storage::HistoryTree,
    cold_tree: Option<minicore_host_storage::HistoryTree>,
    cold_history: Option<query::ColdHistoryCache>,
    output: BTreeMap<TurnId, observation::TurnObservation>,
    edits: minicore_host_workspace::EditJournal,
    edits_complete: bool,
    closed_published: bool,
    published: bool,
    history_loaded: bool,
    preparing: bool,
    history_work: Option<history::HistorySaveWork>,
    history_task: Option<tokio::task::JoinHandle<()>>,
    resume_after_saves: Option<u64>,
    resume_after_load: Option<u64>,
    host_draining: bool,
    host_stopping: bool,
    releasing: bool,
    released: bool,
    reclaimed: bool,
    deleting: bool,
    deletion: Option<SessionDeletionState>,
    block_reason: Option<Fault>,
    executor: Option<tokio::runtime::Handle>,
    driver_running: bool,
    driver_task: Option<tokio::task::JoinHandle<()>>,
    record_base: Option<SessionRecord>,
    record_work: Option<metadata::SessionRecordWork>,
    record_task: Option<tokio::task::JoinHandle<()>>,
    load_task: Option<tokio::task::JoinHandle<()>>,
    close_fault: Option<Fault>,
    root_scope: Option<Arc<crate::collaboration::ScopeState>>,
    scope_task: Option<tokio::task::JoinHandle<()>>,
    scope_cleanup_pending: bool,
    delegation: Option<collaboration::DelegationSlot>,
    handoff_pending: bool,
    external_session: Option<ExternalSessionRef>,
    external_context: Option<ExternalContextSnapshot>,
    sync_role_on_compaction: bool,
    sync_instructions_on_compaction: bool,
}
impl SessionState {
    fn lanes_mut(&mut self, channel: InputChannel) -> &mut InputLanes {
        match channel {
            InputChannel::User => &mut self.user_inputs,
            InputChannel::Agent => &mut self.agent_inputs,
        }
    }
    fn has_any_input(&self) -> bool {
        !self.user_inputs.is_empty() || !self.agent_inputs.is_empty()
    }
    fn has_any_next_step(&self) -> bool {
        self.user_inputs.has_next_step() || self.agent_inputs.has_next_step()
    }
    fn total_next_step_len(&self) -> usize {
        self.user_inputs.next_step_len() + self.agent_inputs.next_step_len()
    }
    fn total_next_turn_len(&self) -> usize {
        self.user_inputs.next_turn_len() + self.agent_inputs.next_turn_len()
    }
    pub(super) fn is_step_paused(&self) -> bool {
        self.paused || self.parent_paused
    }
}

pub(crate) type SharedAgentPrompts = Arc<Mutex<(Role, String)>>;

pub(crate) struct SessionController {
    pub(crate) id: SessionId,
    pub(crate) agent_id: AgentId,
    host_id: HostId,
    incarnation: HostIncarnation,
    access: Arc<ConnectionRegistry>,
    resources: Mutex<Option<Arc<dyn ResourceResolver>>>,
    agent_prompts: Mutex<Option<SharedAgentPrompts>>,
    backend: Arc<dyn HistoryBackend>,
    state: Mutex<SessionState>,
    store: Mutex<Option<SessionStore>>,
    root_lease: Mutex<Option<Arc<dyn Send + Sync>>>,
    // A completion notification carries no parent state or mutation authority.
    parent_changed: Option<Arc<Notify>>,
    changed: Notify,
    snapshots: watch::Sender<SessionSnapshot>,
}

impl SessionController {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        id: SessionId,
        agent_id: AgentId,
        host_id: HostId,
        incarnation: HostIncarnation,
        config: SessionConfig,
        access: Arc<ConnectionRegistry>,
        resources: Arc<dyn ResourceResolver>,
        backend: Arc<dyn HistoryBackend>,
        history: Vec<HistoryItem>,
        agent_enabled: Arc<AtomicBool>,
    ) -> Arc<Self> {
        let created_at = Timestamp::now();
        let readable_history = (backend.mode() == StorageMode::Memory).then(|| {
            history
                .iter()
                .filter_map(|item| match item {
                    HistoryItem::Summary(summary) => Some(summary.clone()),
                    _ => None, // Unbound Runtime test fixtures have no accepted Host records.
                })
                .enumerate()
                .map(|(position, summary)| {
                    HistoryRecord::at(
                        id.clone(),
                        position as u64,
                        created_at,
                        HistoryEntry::Summary { summary },
                    )
                })
                .collect::<Vec<_>>()
        });
        let tree = minicore_host_storage::HistoryTree::from_records(
            readable_history.as_deref().unwrap_or_default(),
        )
        .expect("new history contains literal summaries only");
        let state = SessionState {
            info: SessionInfo {
                created_at,
                last_activity_at: created_at,
                agent_config_revision: 0,
                id: id.clone(),
                agent_id: agent_id.clone(),
                title: None,
                first_user_preview: None,
                tree_parent: None,
                forked_from: None,
                mode: backend.mode(),
                config_revision: 0,
                config,
                delegated_by: None,
                delegation_root: None,
            },
            preview_needs_history: false,
            lifecycle: SessionLifecycle::Open,
            end_reason: None,
            paused: false,
            parent_paused: false,
            pause_generation: 0,
            unloaded_with_input: false,
            agent_enabled,
            residency: Residency::Unloaded,
            load_id: None,
            controller_revision: 0,
            runner_revision: 0,
            user_inputs: InputLanes::default(),
            agent_inputs: InputLanes::default(),
            messages: Vec::new(),
            active: None,
            completed: BTreeMap::new(),
            controls: BTreeMap::new(),
            completion_order: Vec::new(),
            last_visible_result: None,
            last_outcome: None,
            edits_complete: history.is_empty(),
            history_position: history.len() as u64,
            inherited_history_len: 0,
            history: Arc::new(history),
            input_provenance: Default::default(),
            projection: None,
            compaction: None,
            compaction_task: None,
            last_compaction: None,
            finished_manual_compactions: BTreeMap::new(),
            readable_history,
            tree,
            cold_tree: None,
            cold_history: None,
            output: BTreeMap::new(),
            edits: minicore_host_workspace::EditJournal::new(id.clone()),
            closed_published: false,
            published: false,
            history_loaded: backend.mode() == StorageMode::Memory,
            preparing: false,
            history_work: None,
            history_task: None,
            resume_after_saves: None,
            resume_after_load: None,
            host_draining: false,
            host_stopping: false,
            releasing: false,
            released: false,
            reclaimed: false,
            deleting: false,
            deletion: None,
            block_reason: None,
            executor: tokio::runtime::Handle::try_current().ok(),
            driver_running: false,
            driver_task: None,
            record_base: None,
            record_work: None,
            record_task: None,
            load_task: None,
            close_fault: None,
            root_scope: None,
            scope_task: None,
            scope_cleanup_pending: false,
            delegation: None,
            handoff_pending: false,
            external_session: None,
            external_context: None,
            sync_role_on_compaction: false,
            sync_instructions_on_compaction: false,
        };
        let snapshot = Self::make_snapshot(&state, &host_id, &incarnation, &agent_id, &id);
        let (snapshots, _) = watch::channel(snapshot);
        Arc::new(Self {
            id,
            agent_id,
            host_id,
            incarnation,
            access,
            resources: Mutex::new(Some(resources)),
            agent_prompts: Mutex::new(None),
            backend,
            store: Mutex::new(None),
            root_lease: Mutex::new(None),
            parent_changed: None,
            state: Mutex::new(state),
            changed: Notify::new(),
            snapshots,
        })
    }
    fn available(state: &SessionState) -> Result<(), Fault> {
        if state.deleting {
            return Err(Fault::new(
                FaultKind::SessionBusy,
                "Session deletion has fenced new controls",
            ));
        }
        if state.reclaimed {
            return Err(Fault::new(
                FaultKind::AgentSessionNotFound,
                "memory Session was reclaimed",
            ));
        }
        if state.releasing || state.released {
            return Err(Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "Session resources were retired",
            ));
        }
        Ok(())
    }
    fn open(state: &SessionState) -> Result<(), Fault> {
        Self::available(state)?;
        if state
            .root_scope
            .as_ref()
            .is_some_and(|scope| scope.sealed.load(Ordering::SeqCst))
            || state
                .delegation
                .as_ref()
                .is_some_and(|slot| slot.scope_closed())
        {
            return Err(Fault::new(
                FaultKind::SessionLifecycleClosing,
                "the root collaboration scope is closing",
            ));
        }
        match state.lifecycle {
            SessionLifecycle::Open => Ok(()),
            SessionLifecycle::Closing => Err(Fault::new(
                FaultKind::SessionLifecycleClosing,
                "Session is closing",
            )),
            SessionLifecycle::Closed => Err(Fault::new(
                FaultKind::SessionLifecycleClosed,
                "Session is closed",
            )),
        }
    }
    fn schedulable(&self, state: &SessionState) -> bool {
        if !self.access.execution_allowed_owned()
            || state.host_stopping
            || state.releasing
            || state.released
            || state.reclaimed
        {
            return false;
        }
        state.lifecycle == SessionLifecycle::Open
            && !state
                .root_scope
                .as_ref()
                .is_some_and(|scope| scope.sealed.load(Ordering::SeqCst))
            && !state.paused
            && !state.parent_paused
            && state.compaction.is_none()
            && !state.unloaded_with_input
            && state.agent_enabled.load(Ordering::SeqCst)
            && state.block_reason.is_none()
            && state.resume_after_saves.is_none()
    }
    pub(crate) fn is_open_owned(&self) -> bool {
        let state = self.state.lock().expect("Session mutex poisoned");
        state.lifecycle == SessionLifecycle::Open
            && !state.reclaimed
            && !state.releasing
            && !state.released
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
fn test_history_records(
    session_id: &SessionId,
    entries: impl IntoIterator<Item = HistoryEntry>,
) -> Vec<HistoryRecord> {
    entries
        .into_iter()
        .enumerate()
        .map(|(position, entry)| HistoryRecord::new(session_id.clone(), position as u64, entry))
        .collect()
}
