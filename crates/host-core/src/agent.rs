use crate::MemoryHistory;
use crate::configuration::OwnerResources;
use crate::control::{CallerContext, ConnectionRegistry};
use crate::session::SessionController;
use crate::storage::{AgentRecord, AgentStore, PromptInheritance};
use crate::types::{AgentInfo, SessionLoadFailure};

mod close;
mod collaboration;
mod controls;
mod create;
mod deletion;
mod diagnostics;
mod discovery;
mod fork;
mod metadata;
#[cfg(test)]
pub(crate) use metadata::AgentMetadataSaveGate;
mod persistent;
pub(crate) use persistent::PersistentAgent;
mod retirement;
pub(crate) mod shutdown;
use minicore_host_protocol::*;
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};
use tracing::{Instrument, instrument::WithSubscriber};

pub(crate) enum AgentEnabledReceipt {
    Start(AgentStartReceipt),
    Stop(AgentStopReceipt),
}

pub(crate) struct AgentOwner {
    pub(crate) id: AgentId,
    host_id: HostId,
    incarnation: HostIncarnation,
    access: Arc<ConnectionRegistry>,
    resources: Mutex<Option<OwnerResources>>,
    state: Mutex<AgentState>,
    pub(crate) enabled: Arc<AtomicBool>,
    pub(crate) agent_prompts: crate::session::SharedAgentPrompts,
    store: Mutex<Option<AgentStore>>,
    changed: Arc<tokio::sync::Notify>,
    root_lease: Mutex<Option<Arc<dyn Send + Sync>>>,
    usage_sink: Mutex<Option<Weak<dyn crate::usage::SessionUsageSink>>>,
    metadata_io: tokio::sync::Mutex<()>,
}
pub(super) struct AgentState {
    info: AgentInfo,
    sessions: BTreeMap<SessionId, Arc<SessionController>>,
    reclaimed_sessions: std::collections::BTreeSet<SessionId>,
    load_failures: BTreeMap<SessionId, Fault>,
    creations: BTreeMap<SessionId, SessionCreateReceipt>,
    create_tasks: BTreeMap<SessionId, tokio::task::JoinHandle<()>>,
    creating: usize,
    creation_committed: bool,
    resources_released: bool,
    host_shutdown_strategy: Option<HostShutdownStrategy>,
    retirement_joining: bool,
    executor: Option<tokio::runtime::Handle>,
    stop_task: Option<tokio::task::JoinHandle<()>>,
    metadata_saving: usize,
    metadata_task: Option<tokio::task::JoinHandle<()>>,
    #[cfg(test)]
    metadata_save_gate: Option<Arc<metadata::AgentMetadataSaveGate>>,
    record_base: Option<AgentRecord>,
    closing: std::collections::BTreeSet<SessionId>,
    close_tasks: BTreeMap<SessionId, tokio::task::JoinHandle<()>>,
    close_running: std::collections::BTreeSet<SessionId>,
    deleting_sessions: std::collections::BTreeSet<SessionId>,
    delete_tasks: BTreeMap<SessionId, tokio::task::JoinHandle<()>>,
    deleting: bool,
}
impl AgentOwner {
    pub(super) fn lock_state(&self) -> std::sync::MutexGuard<'_, AgentState> {
        self.state.lock().expect("Agent mutex poisoned")
    }
    pub(crate) fn name_owned(&self) -> String {
        self.state
            .lock()
            .expect("Agent mutex poisoned")
            .info
            .name
            .clone()
    }
    pub(crate) fn quota_target_owned(&self) -> Option<crate::DriverQuotaTarget> {
        let state = self.state.lock().expect("Agent mutex poisoned");
        if state.info.config.source.is_native() {
            return None;
        }
        Some(crate::DriverQuotaTarget {
            agent_name: state.info.name.clone(),
            source: state.info.config.source.clone(),
            external_agent: state.info.config.external_agent.as_deref().cloned(),
        })
    }
    pub(crate) fn new(
        id: AgentId,
        host_id: HostId,
        incarnation: HostIncarnation,
        name: String,
        config: AgentConfig,
        access: Arc<ConnectionRegistry>,
        resources: impl Into<OwnerResources>,
    ) -> Arc<Self> {
        let info = AgentInfo {
            configuration_source: None,
            deletion: None,
            id,
            host_id,
            name,
            mode: StorageMode::Memory,
            lifecycle: AgentLifecycle::Active,
            config_revision: 0,
            config,
            default_session_id: None,
        };
        Self::build_owner(
            info,
            incarnation,
            access,
            resources,
            None,
            None,
            None,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn build_owner(
        info: AgentInfo,
        incarnation: HostIncarnation,
        access: Arc<ConnectionRegistry>,
        resources: impl Into<OwnerResources>,
        store: Option<AgentStore>,
        root_lease: Option<Arc<dyn Send + Sync>>,
        record_base: Option<AgentRecord>,
        creation_committed: bool,
    ) -> Arc<Self> {
        let prompts = (info.config.role.clone(), info.config.instructions.clone());
        Arc::new(Self {
            id: info.id.clone(),
            host_id: info.host_id.clone(),
            incarnation,
            access,
            resources: Mutex::new(Some(resources.into())),
            enabled: Arc::new(AtomicBool::new(true)),
            agent_prompts: Arc::new(Mutex::new(prompts)),
            store: Mutex::new(store),
            root_lease: Mutex::new(root_lease),
            usage_sink: Mutex::new(None),
            metadata_io: tokio::sync::Mutex::new(()),
            changed: Arc::new(tokio::sync::Notify::new()),
            state: Mutex::new(AgentState {
                info,
                sessions: BTreeMap::new(),
                reclaimed_sessions: Default::default(),
                load_failures: BTreeMap::new(),
                creations: BTreeMap::new(),
                create_tasks: BTreeMap::new(),
                creating: 0,
                creation_committed,
                resources_released: false,
                host_shutdown_strategy: None,
                retirement_joining: false,
                executor: tokio::runtime::Handle::try_current().ok(),
                stop_task: None,
                metadata_saving: 0,
                metadata_task: None,
                #[cfg(test)]
                metadata_save_gate: None,
                record_base,
                closing: Default::default(),
                close_tasks: BTreeMap::new(),
                close_running: Default::default(),
                deleting_sessions: Default::default(),
                delete_tasks: BTreeMap::new(),
                deleting: false,
            }),
        })
    }
    fn resources_owned(&self) -> Result<OwnerResources, Fault> {
        self.resources
            .lock()
            .expect("Agent resources mutex poisoned")
            .clone()
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::HostLifecycleUnavailable,
                    "Host execution resources were retired",
                )
            })
    }
    fn store(&self) -> Option<AgentStore> {
        self.store
            .lock()
            .expect("Agent store mutex poisoned")
            .clone()
    }
    fn root_lease(&self) -> Option<Arc<dyn Send + Sync>> {
        self.root_lease
            .lock()
            .expect("Agent lease mutex poisoned")
            .clone()
    }
    pub(crate) fn hold_root(self: Arc<Self>, lease: Option<Arc<dyn Send + Sync>>) -> Arc<Self> {
        *self.root_lease.lock().expect("Agent lease mutex poisoned") = lease;
        self
    }
    pub(crate) fn attach_usage_sink(&self, sink: Weak<dyn crate::usage::SessionUsageSink>) {
        *self
            .usage_sink
            .lock()
            .expect("Agent usage sink mutex poisoned") = Some(sink.clone());
        for session in self.session_handles() {
            session.attach_usage_sink(sink.clone());
        }
    }
    pub(super) fn usage_sink(&self) -> Option<Weak<dyn crate::usage::SessionUsageSink>> {
        self.usage_sink
            .lock()
            .expect("Agent usage sink mutex poisoned")
            .clone()
    }
    pub(crate) fn with_change_signal(
        mut self: Arc<Self>,
        changed: Arc<tokio::sync::Notify>,
    ) -> Arc<Self> {
        Arc::get_mut(&mut self).expect("unpublished Agent").changed = changed;
        self
    }
    pub(crate) fn info(&self, caller: &CallerContext) -> Result<AgentInfo, Fault> {
        self.access.read(caller, || {
            Ok(self
                .state
                .lock()
                .expect("Agent mutex poisoned")
                .info
                .clone())
        })
    }
    pub(crate) fn session(&self, id: &SessionId) -> Result<Arc<SessionController>, Fault> {
        let state = self.state.lock().expect("Agent mutex poisoned");
        if let Some(fault) = state.load_failures.get(id) {
            return Err(fault.clone());
        }
        if state.reclaimed_sessions.contains(id) {
            return Err(Fault::new(
                FaultKind::AgentSessionNotFound,
                "memory Session has been reclaimed",
            ));
        }
        state.sessions.get(id).cloned().ok_or_else(|| {
            Fault::new(
                FaultKind::AgentSessionNotFound,
                "Session does not belong to this Agent",
            )
        })
    }

    pub(crate) fn default_session(&self) -> Result<Arc<SessionController>, Fault> {
        let state = self.state.lock().expect("Agent mutex poisoned");
        let id = state.info.default_session_id.as_ref().ok_or_else(|| {
            Fault::new(
                FaultKind::AgentDefaultSessionUnavailable,
                "Agent has no default Session",
            )
        })?;
        state.sessions.get(id).cloned().ok_or_else(|| {
            Fault::new(
                FaultKind::AgentDefaultSessionUnavailable,
                "Agent default Session is unavailable",
            )
        })
    }
    pub(crate) fn list_sessions(
        &self,
        caller: &CallerContext,
    ) -> Result<Vec<Arc<SessionController>>, Fault> {
        self.access.read(caller, || {
            Ok(self
                .state
                .lock()
                .expect("Agent mutex poisoned")
                .sessions
                .values()
                .cloned()
                .collect())
        })
    }
    pub(crate) fn clear_default_if(&self, id: &SessionId) {
        let mut state = self.state.lock().expect("Agent mutex poisoned");
        if state.info.default_session_id.as_ref() == Some(id) {
            state.info.default_session_id = None;
        }
    }
    pub(crate) fn set_enabled(
        self: &Arc<Self>,
        caller: &CallerContext,
        enabled: bool,
        operation: Option<OperationId>,
    ) -> Result<Option<AgentEnabledReceipt>, Fault> {
        let span = self.diagnostic_context().span();
        let (children, receipt, diagnostic) = self.access.accept(caller, || {
            if enabled {
                self.access.ensure_execution_owned()?;
            }
            let mut state = self.state.lock().expect("Agent mutex poisoned");
            if enabled
                && !matches!(
                    state.info.lifecycle,
                    AgentLifecycle::Active | AgentLifecycle::Stopped
                )
            {
                return Err(Fault::new(
                    FaultKind::AgentLifecycleUnavailable,
                    "Agent can start only after initialization or stop work has settled",
                ));
            }
            if !enabled
                && matches!(
                    state.info.lifecycle,
                    AgentLifecycle::Retiring | AgentLifecycle::Retired
                )
            {
                return Err(Fault::new(
                    FaultKind::AgentLifecycleUnavailable,
                    "retiring Agents cannot reenter stop or start",
                ));
            }
            if (!enabled
                && matches!(
                    state.info.lifecycle,
                    AgentLifecycle::Stopping | AgentLifecycle::Stopped
                ))
                || (enabled && state.info.lifecycle == AgentLifecycle::Active)
            {
                let receipt = self.enabled_receipt(&state, operation.clone(), enabled);
                return Ok((None, receipt, None));
            }
            self.enabled.store(enabled, Ordering::SeqCst);
            state.info.lifecycle = if enabled {
                AgentLifecycle::Active
            } else {
                AgentLifecycle::Stopping
            };
            let children = state.sessions.values().cloned().collect::<Vec<_>>();
            let diagnostic = self.lifecycle_record(
                if enabled {
                    "agent.started"
                } else {
                    "agent.stop_accepted"
                },
                if enabled { "active" } else { "stopping" },
                state.info.mode,
                operation.clone(),
            );
            let receipt = self.enabled_receipt(&state, operation.clone(), enabled);
            Ok((Some(children), receipt, Some(diagnostic)))
        })?;
        crate::diagnostics::emit(diagnostic);
        let Some(children) = children else {
            return Ok(receipt);
        };
        for child in &children {
            child.set_agent_enabled(enabled, operation.as_ref());
        }
        if enabled {
            return Ok(receipt);
        }
        let executor = self
            .state
            .lock()
            .expect("Agent mutex poisoned")
            .executor
            .clone()
            .or_else(|| children.iter().find_map(|child| child.executor()));
        if self.stop_settled(operation.clone()) {
            return Ok(receipt);
        }
        let executor = executor.expect("accepted child work has an execution runtime");
        let owner = Arc::clone(self);
        let task = executor.spawn(
            async move {
                loop {
                    // Every child publishes to this narrow notification token too.
                    // A child checked earlier may acquire independent metadata/load
                    // work while we await a later sibling; its completion must wake
                    // the aggregate without giving it access to Agent state.
                    let notified = owner.changed.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    let children = owner
                        .state
                        .lock()
                        .expect("Agent mutex poisoned")
                        .sessions
                        .values()
                        .cloned()
                        .collect::<Vec<_>>();
                    for child in children {
                        child.wait_quiescent_owned().await;
                    }
                    if owner.stop_settled(operation.clone()) {
                        return;
                    }
                    notified.await;
                }
            }
            .instrument(span)
            .with_current_subscriber(),
        );
        self.state.lock().expect("Agent mutex poisoned").stop_task = Some(task);
        Ok(receipt)
    }
    fn stop_settled(&self, operation: Option<OperationId>) -> bool {
        if self.metadata_io.try_lock().is_err() {
            return false;
        }
        let children = {
            let state = self.state.lock().expect("Agent mutex poisoned");
            if state.creating != 0 || state.metadata_saving != 0 || !state.close_running.is_empty()
            {
                return false;
            }
            state.sessions.values().cloned().collect::<Vec<_>>()
        };
        if !children.iter().all(|child| child.is_quiescent_owned()) {
            return false;
        }
        let mut state = self.state.lock().expect("Agent mutex poisoned");
        if state.creating != 0
            || state.metadata_saving != 0
            || !state.close_running.is_empty()
            || self.metadata_io.try_lock().is_err()
        {
            return false;
        }
        let diagnostic = if state.info.lifecycle == AgentLifecycle::Stopping {
            state.info.lifecycle = AgentLifecycle::Stopped;
            Some(self.lifecycle_record("agent.stopped", "stopped", state.info.mode, operation))
        } else {
            None
        };
        self.changed.notify_waiters();
        drop(state);
        crate::diagnostics::emit(diagnostic);
        true
    }
    pub(super) fn take_background_tasks(
        state: &mut AgentState,
    ) -> Vec<tokio::task::JoinHandle<()>> {
        let mut tasks: Vec<_> = std::mem::take(&mut state.create_tasks)
            .into_values()
            .collect();
        tasks.extend(std::mem::take(&mut state.close_tasks).into_values());
        tasks.extend(std::mem::take(&mut state.delete_tasks).into_values());
        tasks.extend(state.stop_task.take());
        tasks.extend(state.metadata_task.take());
        tasks
    }
    pub(super) fn release_owner_handles(&self) {
        drop(
            self.store
                .lock()
                .expect("Agent store mutex poisoned")
                .take(),
        );
        drop(
            self.root_lease
                .lock()
                .expect("Agent lease mutex poisoned")
                .take(),
        );
        drop(
            self.resources
                .lock()
                .expect("Agent resources mutex poisoned")
                .take(),
        );
    }
    pub(crate) fn session_handles(&self) -> Vec<Arc<SessionController>> {
        self.state
            .lock()
            .expect("Agent mutex poisoned")
            .sessions
            .values()
            .cloned()
            .collect()
    }
}
