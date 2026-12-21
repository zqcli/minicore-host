use crate::backend::HistoryBackend;
use crate::configuration::OwnerResources;
use crate::control::{
    AutomationMethod, AutomationPolicy, CallerContext, ConnectionRegistry, forbidden,
};
use crate::diagnostics::{self as diagnostic, Record};
use crate::storage::{HistoryEntry, HistoryRecord, PromptInheritance, SessionRecord, SessionStore};
use crate::types::*;
use futures_util::FutureExt;
use minicore_host_protocol::*;
use minicore_host_runtime::{ExecutionConfig, HistoryItem, LoopId, Text, UserInput};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::time::Instant;
use tokio::sync::{Notify, watch};
use tracing::Instrument;

mod close;
mod compactor;
mod controls;
mod deletion;
mod diagnostics;
pub(crate) mod history_projection;
mod input;
mod live_output;
mod loading;
mod metadata;
mod persistent;
mod query;
mod rebind;
pub(crate) use rebind::*;
mod retirement;
mod runner;
mod team_slot;
mod transcript;

pub(crate) use controls::SessionCancelReceiptKind;
pub use live_output::baseline::SessionSubscription;
pub use live_output::tool_stream::ToolOutputLease;
pub(crate) use loading::SessionControlAction;
pub use runner::tool_cleanup::TurnToolCleanup;
pub(crate) use team_slot::SessionSenderFacts;

use input::{InputLanes, QueuedInput, clear_inbox, take_batch};
use runner::runtime_model_fault;
use tokio_util::sync::CancellationToken;

#[cfg(test)]
use crate::resources::{BoundResources, ResourceResolver};
#[cfg(test)]
use crate::{LoadFuture, MemoryHistory, ResourceFuture, SaveFuture};
#[cfg(test)]
use minicore_host_runtime::ExecutionOptions;
#[cfg(test)]
use std::pin::Pin;

pub(crate) type SharedAgentPrompts = Arc<Mutex<(Role, String)>>;

pub(in crate::session) struct LifecycleState {
    pub(in crate::session) lifecycle: SessionLifecycle,
    pub(in crate::session) end_reason: Option<String>,
    pub(in crate::session) paused: bool,
    pub(in crate::session) parent_paused: bool,
    pub(in crate::session) pause_generation: u64,
    pub(in crate::session) unloaded_with_input: bool,
    pub(in crate::session) residency: Residency,
    pub(in crate::session) load_id: Option<LoadId>,
    pub(in crate::session) resume_after_load: Option<u64>,
    pub(in crate::session) host_draining: bool,
    pub(in crate::session) host_stopping: bool,
    pub(in crate::session) releasing: bool,
    pub(in crate::session) released: bool,
    pub(in crate::session) reclaimed: bool,
    pub(in crate::session) deleting: bool,
    pub(in crate::session) deletion: Option<SessionDeletionState>,
    pub(in crate::session) block_reason: Option<Fault>,
    pub(in crate::session) close_fault: Option<Fault>,
}
impl Default for LifecycleState {
    fn default() -> Self {
        Self {
            lifecycle: SessionLifecycle::Open,
            end_reason: None,
            paused: false,
            parent_paused: false,
            pause_generation: 0,
            unloaded_with_input: false,
            residency: Residency::Unloaded,
            load_id: None,
            resume_after_load: None,
            host_draining: false,
            host_stopping: false,
            releasing: false,
            released: false,
            reclaimed: false,
            deleting: false,
            deletion: None,
            block_reason: None,
            close_fault: None,
        }
    }
}
impl LifecycleState {
    fn lifecycle_block(&self) -> Option<&Fault> {
        self.block_reason
            .as_ref()
            .filter(|f| f.kind() == Some(FaultKind::HostLifecycleUnavailable))
    }

    fn set_block_reason(&mut self, fault: Fault) {
        // Unconfirmed cleanup outranks recoverable faults and retains its first diagnostic.
        if self.lifecycle_block().is_none() {
            self.block_reason = Some(fault);
        }
    }

    fn set_lifecycle_block(&mut self, fault: Fault) {
        self.set_block_reason(crate::resources::normalize_unconfirmed_cleanup_fault(fault));
    }

    pub(in crate::session) fn is_step_paused(&self) -> bool {
        self.paused || self.parent_paused
    }
}

#[derive(Default)]
pub(in crate::session) struct InboxState {
    pub(in crate::session) user: InputLanes,
    pub(in crate::session) agent: InputLanes,
    pub(in crate::session) bound_ids: HashSet<MessageId>,
    pub(in crate::session) first_preview: Option<String>,
}
impl InboxState {
    pub(in crate::session) fn lanes_mut(&mut self, channel: InputChannel) -> &mut InputLanes {
        match channel {
            InputChannel::User => &mut self.user,
            InputChannel::Agent => &mut self.agent,
        }
    }
    pub(in crate::session) fn has_any_input(&self) -> bool {
        !self.user.is_empty() || !self.agent.is_empty()
    }
    pub(in crate::session) fn has_any_next_step(&self) -> bool {
        self.user.has_next_step() || self.agent.has_next_step()
    }
    pub(in crate::session) fn total_next_step_len(&self) -> usize {
        self.user.next_step_len() + self.agent.next_step_len()
    }
    pub(in crate::session) fn total_next_turn_len(&self) -> usize {
        self.user.next_turn_len() + self.agent.next_turn_len()
    }
}

pub(crate) struct SessionState {
    binding: SessionBinding,
    rebind_barrier: Option<u64>,
    team_retiring: bool,
    pending_reconcile_op: Option<OperationId>,
    initial_delivery_pending: bool,
    metadata_revision: u64,
    pub(in crate::session) info: SessionInfo,
    pub(in crate::session) agent_enabled: Arc<AtomicBool>,
    pub(in crate::session) controller_revision: u64,
    pub(in crate::session) runner_revision: u64,
    pub(in crate::session) lifecycle: LifecycleState,
    pub(in crate::session) metadata: metadata::MetadataState,
    pub(in crate::session) inbox: InboxState,
    pub(in crate::session) transcript: transcript::TranscriptState,
    pub(in crate::session) runner: runner::RunnerState,
    pub(in crate::session) compactor: compactor::CompactorState,
    pub(in crate::session) live_output: live_output::LiveOutputState,
    pub(in crate::session) team: team_slot::TeamSlot,
    pub(in crate::session) external: runner::ExternalAgentState,
    pub(in crate::session) binding_epoch: u64,
}
impl SessionState {
    pub(in crate::session) fn next_runner_rev(&mut self) -> u64 {
        self.runner_revision = self
            .runner_revision
            .checked_add(1)
            .expect("runner revision exhausted");
        self.runner_revision
    }
    pub(in crate::session) fn replace_history_locked(
        &mut self,
        entries: Vec<HistoryRecord>,
    ) -> Result<(), Fault> {
        self.transcript.replace_history(
            entries,
            &mut self.info,
            self.inbox.first_preview.as_deref(),
            &mut self.runner.last_outcome,
        )
    }
}

pub(crate) struct SessionController {
    pub(crate) id: SessionId,
    host_id: HostId,
    incarnation: HostIncarnation,
    access: Arc<ConnectionRegistry>,
    resources: Mutex<Option<OwnerResources>>,
    agent_prompts: Mutex<Option<SharedAgentPrompts>>,
    backend: Arc<dyn HistoryBackend>,
    state: Mutex<SessionState>,
    store: Mutex<Option<SessionStore>>,
    root_lease: Mutex<Option<Arc<dyn Send + Sync>>>,
    parent_changed: Option<Arc<Notify>>,
    changed: Notify,
    snapshots: watch::Sender<SessionSnapshot>,
    append_lock: tokio::sync::Mutex<()>,
    metadata_lock: tokio::sync::Mutex<()>,
    usage_sink: Mutex<Option<Weak<dyn crate::usage::SessionUsageSink>>>,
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
        resources: impl Into<OwnerResources>,
        backend: Arc<dyn HistoryBackend>,
        history: Vec<HistoryItem>,
        binding_revision: BindingRevision,
        agent_enabled: Arc<AtomicBool>,
        agent_lifecycle_epoch: u64,
        store: Option<SessionStore>,
        origin: SessionOrigin,
    ) -> Arc<Self> {
        let created_at = Timestamp::now();
        let edits_complete = history.is_empty();
        let (transcript, seeded) =
            transcript::TranscriptState::new(&id, created_at, backend.mode(), history);
        if let Some(records) = seeded
            && let Some(memory) =
                (backend.as_ref() as &dyn std::any::Any).downcast_ref::<crate::MemoryHistory>()
        {
            memory.seed(records);
        }
        let runner = runner::RunnerState {
            executor: tokio::runtime::Handle::try_current().ok(),
            ..Default::default()
        };
        let state = SessionState {
            binding: SessionBinding {
                agent_id: agent_id.clone(),
                binding_revision,
                last_applied_agent_lifecycle_epoch: agent_lifecycle_epoch,
            },
            rebind_barrier: None,
            team_retiring: false,
            pending_reconcile_op: None,
            initial_delivery_pending: false,
            metadata_revision: 0,
            binding_epoch: 0,
            info: SessionInfo {
                origin,
                pending_reconcile_operation_id: None,
                binding_revision,
                external_continuity: ExternalContinuity::None {},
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
            agent_enabled,
            controller_revision: 0,
            runner_revision: 0,
            lifecycle: LifecycleState::default(),
            metadata: metadata::MetadataState::default(),
            inbox: InboxState::default(),
            transcript,
            runner,
            compactor: compactor::CompactorState::default(),
            live_output: live_output::LiveOutputState::new(id.clone(), edits_complete),
            team: team_slot::TeamSlot::default(),
            external: runner::ExternalAgentState::default(),
        };
        let snapshot = Self::make_snapshot(&state, &host_id, &incarnation, &agent_id, &id);
        let (snapshots, _) = watch::channel(snapshot);
        Arc::new(Self {
            id,
            host_id,
            incarnation,
            access,
            resources: Mutex::new(Some(resources.into())),
            agent_prompts: Mutex::new(None),
            backend,
            store: Mutex::new(store),
            root_lease: Mutex::new(None),
            parent_changed: None,
            state: Mutex::new(state),
            changed: Notify::new(),
            snapshots,
            append_lock: tokio::sync::Mutex::new(()),
            metadata_lock: tokio::sync::Mutex::new(()),
            usage_sink: Mutex::new(None),
        })
    }

    pub(in crate::session) fn lock(&self) -> std::sync::MutexGuard<'_, SessionState> {
        self.state.lock().expect("Session mutex poisoned")
    }

    pub(crate) fn is_automation_visible_locked(state: &SessionState) -> bool {
        !state.info.origin.is_agent()
            && state.info.delegated_by.is_none()
            && state.binding.binding_revision == 0
            && state.info.forked_from.is_none()
            && state.transcript.inherited_len == 0
            && state.pending_reconcile_op.is_none()
            && !state.lifecycle.reclaimed
    }

    pub(crate) fn is_automation_visible_for(&self, policy: &AutomationPolicy) -> bool {
        let state = self.lock();
        policy.allows_agent(&state.binding.agent_id) && Self::is_automation_visible_locked(&state)
    }

    pub(crate) fn check_automation_visible_locked(
        state: &SessionState,
        policy: &AutomationPolicy,
    ) -> Result<(), Fault> {
        if policy.allows_agent(&state.binding.agent_id) && Self::is_automation_visible_locked(state)
        {
            Ok(())
        } else {
            Err(forbidden("session is not accessible to this automation"))
        }
    }

    fn check_automation_control_locked(
        state: &SessionState,
        policy: &AutomationPolicy,
    ) -> Result<(), Fault> {
        Self::check_automation_visible_locked(state, policy)?;
        if state.initial_delivery_pending {
            return Err(err(
                FaultKind::SessionBusy,
                "initial message delivery is pending",
            ));
        }
        Ok(())
    }

    fn available(state: &SessionState) -> Result<(), Fault> {
        if state.lifecycle.deleting {
            return Err(err(
                FaultKind::SessionBusy,
                "Session deletion has fenced new controls",
            ));
        }
        if state.lifecycle.reclaimed {
            return Err(err(
                FaultKind::AgentSessionNotFound,
                "memory Session was reclaimed",
            ));
        }
        if state.lifecycle.releasing || state.lifecycle.released {
            return Err(err(
                FaultKind::HostLifecycleUnavailable,
                "Session resources were retired",
            ));
        }
        Ok(())
    }

    fn open(state: &SessionState) -> Result<(), Fault> {
        Self::available(state)?;
        if state.team.root_sealed {
            return Err(err(
                FaultKind::SessionLifecycleClosing,
                "the root collaboration scope is closing",
            ));
        }
        match state.lifecycle.lifecycle {
            SessionLifecycle::Open => Ok(()),
            SessionLifecycle::Closing => Err(err(
                FaultKind::SessionLifecycleClosing,
                "Session is closing",
            )),
            SessionLifecycle::Closed => {
                Err(err(FaultKind::SessionLifecycleClosed, "Session is closed"))
            }
        }
    }

    fn schedulable(&self, state: &SessionState) -> bool {
        self.access.execution_allowed_owned()
            && state.rebind_barrier.is_none()
            && state.pending_reconcile_op.is_none()
            && state.metadata.invalidating_prefix == 0
            && !state.lifecycle.host_stopping
            && !state.lifecycle.releasing
            && !state.lifecycle.released
            && !state.lifecycle.reclaimed
            && state.lifecycle.lifecycle == SessionLifecycle::Open
            && !state.team.root_sealed
            && !state.lifecycle.paused
            && !state.lifecycle.parent_paused
            && state.compactor.active.is_none()
            && !state.lifecycle.unloaded_with_input
            && state.agent_enabled.load(Ordering::SeqCst)
            && state.lifecycle.block_reason.is_none()
    }

    #[cfg(test)]
    pub(crate) fn session_ref(&self) -> SessionRef {
        SessionRef {
            agent_id: self.agent_id(),
            session_id: self.id.clone(),
        }
    }
}

pub(in crate::session) fn err(kind: FaultKind, msg: impl Into<String>) -> Fault {
    Fault::new(kind, msg)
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
        .map(|(pos, entry)| HistoryRecord::new(session_id.clone(), pos as u64, entry))
        .collect()
}
