use crate::ResourceResolver;
use crate::agent::AgentOwner;
use crate::configuration::{ConfigurationOwner, HostConfig, PreparedHostConfiguration};
use crate::control::{CallerContext, ConnectionHandle, ConnectionRegistry};
use crate::session::{SessionController, SessionSubscription};
use crate::storage::{HostRecord, HostStore};
use crate::types::*;
use minicore_host_protocol::*;

mod collaboration;
mod configuration;
mod configuration_directory;
mod controls;
mod create;
mod deletion;
mod diagnostics;
mod directories;
mod discovery;
mod network;
mod observation;
mod persistent;
mod query;
mod retirement;
mod shutdown;
mod usage;
mod workspace;
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};
pub use workspace::WorkspaceSnapshot;

/// In-process entry point. Persistent initialization and memory construction
/// share the same direct owners, input queues and Runtime execution path.
pub struct Host {
    observers: Mutex<Option<Arc<crate::hooks::ObserveDispatcher>>>,
    self_weak: Weak<Self>,
    pub(crate) configuration_directory: std::sync::OnceLock<std::path::PathBuf>,
    id: HostId,
    incarnation: HostIncarnation,
    // Construction mode remains factual after shutdown releases the store.
    mode: StorageMode,
    access: Arc<ConnectionRegistry>,
    resources: Mutex<Option<Arc<dyn ResourceResolver>>>,
    state: Mutex<HostState>,
    store: Mutex<Option<HostStore>>,
    changed: Arc<tokio::sync::Notify>,
    process_changed: tokio::sync::Notify,
    pub(crate) configuration: Arc<ConfigurationOwner>,
    pub(crate) usage_ledger: Mutex<crate::usage::UsageLedger>,
    usage_io_lock: Arc<tokio::sync::Mutex<()>>,
    usage_flush_notify: Arc<tokio::sync::Notify>,
    usage_flush_stopped: AtomicBool,
    logging_health: std::sync::OnceLock<minicore_host_runtime::diagnostics::Health>,
    #[cfg(test)]
    directory_gate: Mutex<Option<Arc<directories::tests::DirectoryGate>>>,
    #[cfg(test)]
    usage_write_gate: Mutex<Option<Arc<usage::tests::UsageWriteGate>>>,
}
pub(super) struct HostState {
    lifecycle: HostLifecycle,
    shutdown_strategy: Option<HostShutdownStrategy>,
    shutdown_fault: Option<Fault>,
    shutdown_task: Option<tokio::task::JoinHandle<()>>,
    creating: usize,
    directory_writes: usize,
    retirement_watch: Option<tokio::task::JoinHandle<()>>,
    usage_flush_task: Option<tokio::task::JoinHandle<()>>,
    retirement_epoch: u64,
    agents: BTreeMap<AgentId, Arc<AgentOwner>>,
    // The generated object identity distinguishes accepted invocations.
    creations: BTreeMap<AgentId, AgentCreateReceipt>,
    deleting: usize,
    delete_tasks: BTreeMap<AgentId, tokio::task::JoinHandle<()>>,
    load_failures: BTreeMap<AgentId, Fault>,
    create_tasks: BTreeMap<AgentId, tokio::task::JoinHandle<()>>,
    configuration_creation_failures: BTreeMap<String, Fault>,
}
impl Host {
    pub(super) fn lock_state(&self) -> std::sync::MutexGuard<'_, HostState> {
        self.state.lock().expect("Host mutex poisoned")
    }
    pub(super) fn config_state(
        &self,
    ) -> std::sync::MutexGuard<'_, crate::configuration::ConfigurationState> {
        self.configuration
            .state
            .lock()
            .expect("Host configuration mutex poisoned")
    }
    pub fn memory(resources: Arc<dyn ResourceResolver>) -> Result<Arc<Self>, Fault> {
        Self::memory_configured(PreparedHostConfiguration::new(
            HostConfig::default(),
            resources,
            Vec::new(),
            None,
        )?)
    }
    pub fn memory_configured(candidate: PreparedHostConfiguration) -> Result<Arc<Self>, Fault> {
        let id = HostId::new()
            .map_err(|error| Fault::new(FaultKind::HostInternalUnexpected, error.to_string()))?;
        let owner = Self::construct(id, 0, candidate, None, HostLifecycle::Running)?;
        owner
            .lifecycle_record("host.started", "running", StorageMode::Memory, None)
            .emit();
        Ok(owner)
    }
    fn construct(
        id: HostId,
        revision: ConfigRevision,
        candidate: PreparedHostConfiguration,
        store: Option<HostStore>,
        lifecycle: HostLifecycle,
    ) -> Result<Arc<Self>, Fault> {
        let incarnation = HostIncarnation::new()
            .map_err(|error| Fault::new(FaultKind::HostInternalUnexpected, error.to_string()))?;
        let observers = candidate.hooks.dispatcher()?;
        let access = ConnectionRegistry::with_hooks(
            id.clone(),
            incarnation.clone(),
            candidate.hooks.clone(),
            observers.as_ref(),
        );
        let (configuration, key) = ConfigurationOwner::new(candidate, revision);
        access.publish_network(key, || Ok(()))?;
        let resources: Arc<dyn ResourceResolver> = configuration.clone();
        let has_store = store.is_some();
        let owner = Arc::new_cyclic(|weak| Self {
            observers: Mutex::new(observers),
            self_weak: weak.clone(),
            configuration_directory: std::sync::OnceLock::new(),
            id,
            incarnation,
            mode: if has_store {
                StorageMode::Persistent
            } else {
                StorageMode::Memory
            },
            access,
            resources: Mutex::new(Some(resources)),
            store: Mutex::new(store),
            changed: Arc::new(tokio::sync::Notify::new()),
            process_changed: tokio::sync::Notify::new(),
            configuration,
            usage_ledger: Mutex::new(if has_store {
                crate::usage::UsageLedger::default()
            } else {
                crate::usage::UsageLedger::new_ready()
            }),
            usage_io_lock: Arc::new(tokio::sync::Mutex::new(())),
            usage_flush_notify: Arc::new(tokio::sync::Notify::new()),
            usage_flush_stopped: AtomicBool::new(false),
            logging_health: std::sync::OnceLock::new(),
            #[cfg(test)]
            directory_gate: Mutex::new(None),
            #[cfg(test)]
            usage_write_gate: Mutex::new(None),
            state: Mutex::new(HostState {
                lifecycle,
                shutdown_strategy: None,
                shutdown_fault: None,
                shutdown_task: None,
                creating: 0,
                directory_writes: 0,
                retirement_watch: None,
                usage_flush_task: None,
                retirement_epoch: 0,
                agents: BTreeMap::new(),
                creations: BTreeMap::new(),
                deleting: 0,
                delete_tasks: BTreeMap::new(),
                load_failures: BTreeMap::new(),
                create_tasks: BTreeMap::new(),
                configuration_creation_failures: BTreeMap::new(),
            }),
        });
        owner.access.attach_host(&owner);
        Ok(owner)
    }
    fn resources_owned(&self) -> Result<Arc<dyn ResourceResolver>, Fault> {
        self.resources
            .lock()
            .expect("Host resources mutex poisoned")
            .clone()
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::HostLifecycleUnavailable,
                    "Host execution resources were retired",
                )
            })
    }
    fn store(&self) -> Option<HostStore> {
        self.store
            .lock()
            .expect("Host store mutex poisoned")
            .clone()
    }
    /// The embedding process is trusted. A network adapter must authenticate
    /// before it can invoke an equivalent trusted initialization path.
    pub fn connect(&self) -> Result<ConnectionHandle, Fault> {
        let connection = self.access.connect()?;
        self.publish_host_state_owned();
        Ok(connection)
    }
    fn agent(&self, caller: &CallerContext, id: &AgentId) -> Result<Arc<AgentOwner>, Fault> {
        self.access.read(caller, || {
            let state = self.state.lock().expect("Host mutex poisoned");
            if let Some(fault) = state.load_failures.get(id) {
                return Err(fault.clone());
            }
            state.agents.get(id).cloned().ok_or_else(|| {
                Fault::new(
                    FaultKind::HostAgentNotFound,
                    "Agent is not registered in this Host",
                )
            })
        })
    }

    pub(crate) fn session(
        &self,
        caller: &CallerContext,
        target: &SessionRef,
    ) -> Result<Arc<SessionController>, Fault> {
        // Deliberately no Host Session index or direct Session fast path.
        self.agent(caller, &target.agent_id)?
            .session(&target.session_id)
    }
    fn check_host(&self, id: &HostId) -> Result<(), Fault> {
        if id == &self.id {
            Ok(())
        } else {
            Err(Fault::new(
                FaultKind::HostOwnershipMismatch,
                "the target belongs to another Host",
            ))
        }
    }
    pub(crate) fn agent_name_owned(&self, id: &AgentId) -> Option<String> {
        let agent = {
            let state = self.state.lock().expect("Host mutex poisoned");
            state.agents.get(id).cloned()
        }?;
        let name = agent.name_owned();
        (!name.is_empty()).then_some(name)
    }
    pub(crate) fn session_owned(&self, target: &SessionRef) -> Option<Arc<SessionController>> {
        let agent = {
            let state = self.state.lock().expect("Host mutex poisoned");
            state.agents.get(&target.agent_id).cloned()
        }?;
        agent.session(&target.session_id).ok()
    }
    pub(crate) fn enrich_agent_source(
        &self,
        sender_ref: &SessionRef,
        receiver_ref: &SessionRef,
        message_kind: AgentMessageKind,
    ) -> MessageSource {
        self.enrich_agent_source_with(sender_ref, receiver_ref, message_kind, None, None)
    }
    pub(crate) fn enrich_agent_source_with(
        &self,
        sender_ref: &SessionRef,
        receiver_ref: &SessionRef,
        message_kind: AgentMessageKind,
        relation_override: Option<AgentMessageRelation>,
        member_fallback: Option<&str>,
    ) -> MessageSource {
        let agent_name = self.agent_name_owned(&sender_ref.agent_id);
        let sender_facts = self
            .session_owned(sender_ref)
            .map(|session| session.sender_facts_owned());
        let receiver_facts = if relation_override.is_none() {
            self.session_owned(receiver_ref)
                .map(|session| session.sender_facts_owned())
        } else {
            None
        };
        let role = sender_facts
            .as_ref()
            .map(|facts| facts.role.clone())
            .filter(|role| !role.is_empty());
        let member = sender_facts
            .as_ref()
            .and_then(|facts| facts.member.clone())
            .or_else(|| member_fallback.map(str::to_owned));
        let relation = relation_override.unwrap_or_else(|| {
            compute_agent_relation(
                sender_ref,
                sender_facts.as_ref(),
                receiver_ref,
                receiver_facts.as_ref(),
            )
        });
        MessageSource::agent_with(
            sender_ref.clone(),
            AgentSenderContext {
                member,
                agent_name,
                role,
                relation: Some(relation),
                message_kind: Some(message_kind),
            },
        )
    }
    pub fn send(
        &self,
        caller: &CallerContext,
        request: SendMessage,
    ) -> Result<MessageAccepted, Fault> {
        let session = match &request.target {
            MessageTarget::AgentDefault { host_id, agent_id } => {
                self.check_host(host_id)?;
                self.agent(caller, agent_id)?.default_session()?
            }
            MessageTarget::Session {
                agent_id,
                session_id,
            } => self.agent(caller, agent_id)?.session(session_id)?,
        };
        let source = match caller.source() {
            MessageSource::Agent {
                source: sender_ref, ..
            } => {
                let target_ref = SessionRef {
                    agent_id: session.agent_id.clone(),
                    session_id: session.id.clone(),
                };
                self.enrich_agent_source(&sender_ref, &target_ref, AgentMessageKind::Message)
            }
            other => other,
        };
        session.send_with_source(caller, request.input(), source)
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.usage_flush_stopped.store(true, Ordering::Release);
        self.usage_flush_notify.notify_waiters();
        let state = self.state.get_mut().expect("Host mutex poisoned");
        // This monitor is observational, not an accepted execution/save owner.
        if let Some(task) = state.retirement_watch.take() {
            task.abort();
        }
        if let Some(task) = state.usage_flush_task.take() {
            task.abort();
        }
    }
}

fn compute_agent_relation(
    sender_ref: &SessionRef,
    sender_facts: Option<&crate::session::SessionSenderFacts>,
    receiver_ref: &SessionRef,
    receiver_facts: Option<&crate::session::SessionSenderFacts>,
) -> AgentMessageRelation {
    if receiver_facts
        .and_then(|facts| facts.delegated_by.as_ref())
        .is_some_and(|parent| parent == sender_ref)
    {
        return AgentMessageRelation::Parent;
    }
    if sender_facts
        .and_then(|facts| facts.delegated_by.as_ref())
        .is_some_and(|parent| parent == receiver_ref)
    {
        return AgentMessageRelation::Child;
    }
    let sender_root = sender_facts.and_then(|facts| {
        facts
            .delegation_root
            .as_ref()
            .or_else(|| facts.is_root_scope.then_some(sender_ref))
    });
    let receiver_root = receiver_facts.and_then(|facts| {
        facts
            .delegation_root
            .as_ref()
            .or_else(|| facts.is_root_scope.then_some(receiver_ref))
    });
    if let (Some(left), Some(right)) = (sender_root, receiver_root)
        && left == right
    {
        return if left == sender_ref {
            AgentMessageRelation::Parent
        } else {
            AgentMessageRelation::Peer
        };
    }
    AgentMessageRelation::External
}

/// Trusted application lifecycle capability, not a connection or a business caller.
#[derive(Clone)]
pub struct HostProcessControl {
    host: Weak<Host>,
}

/// Actual owner facts for process supervision, independent of client operation rights.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostProcessSnapshot {
    pub host_id: HostId,
    pub host_incarnation: HostIncarnation,
    pub lifecycle: HostLifecycle,
    pub shutdown_strategy: Option<HostShutdownStrategy>,
    pub shutdown_fault: Option<Fault>,
}

impl Host {
    /// Give the trusted embedding only lifecycle supervision, never a client slot.
    pub fn process_control(self: &Arc<Self>) -> HostProcessControl {
        HostProcessControl {
            host: Arc::downgrade(self),
        }
    }
}

impl HostProcessControl {
    fn owner(&self) -> Result<Arc<Host>, Fault> {
        self.host.upgrade().ok_or_else(|| {
            Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "Host process owner is no longer available",
            )
        })
    }
    pub fn snapshot(&self) -> Result<HostProcessSnapshot, Fault> {
        let host = self.owner()?;
        let s = host.lock_state();
        Ok(HostProcessSnapshot {
            host_id: host.id.clone(),
            host_incarnation: host.incarnation.clone(),
            lifecycle: s.lifecycle,
            shutdown_strategy: s.shutdown_strategy,
            shutdown_fault: s.shutdown_fault.clone(),
        })
    }
    /// Observe a changed snapshot; cancelling this wait changes no business work.
    pub async fn changed(
        &self,
        previous: &HostProcessSnapshot,
    ) -> Result<HostProcessSnapshot, Fault> {
        let host = self.owner()?;
        loop {
            let notified = host.process_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let current = self.snapshot()?;
            if current != *previous {
                return Ok(current);
            }
            notified.await;
        }
    }
    /// Accept an explicit application shutdown at the same Host admission boundary.
    pub fn shutdown(&self, request: HostShutdownRequest) -> Result<HostShutdownReceipt, Fault> {
        self.owner()?.shutdown_owned(None, request)
    }
}
