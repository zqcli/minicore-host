use super::CollaborationRegistry;
use crate::{AgentInfo, Host, control::ConnectionRegistry};
use minicore_host_protocol::*;
use serde::Serialize;
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Weak},
};

pub const DEFAULT_MAX_RETAINED_MEMORY_SESSIONS: usize = 64;
pub const MAX_SETTLED_GLOBAL: usize = 512;
pub const MAX_SETTLED_PER_SESSION: usize = 128;
pub(crate) const MAX_RESULT_PREVIEW_CHARS: usize = 400;

pub type OwnerFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, Fault>> + Send + 'a>>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DelegationContext {
    pub task_message_id: MessageId,
    pub operation_id: Option<OperationId>,
    pub automation_id: Option<ExtensionId>,
    pub caller: Option<SessionRef>,
    pub origin: Option<ToolCallRef>,
    pub label: Option<String>,
    pub ancestor_tasks: Vec<(MessageId, SessionId)>,
    pub depth: usize,
    pub allow_delegation: bool,
}

impl DelegationContext {
    pub(crate) fn parent_task_message_id(&self) -> Option<MessageId> {
        self.ancestor_tasks.last().map(|(id, _)| id.clone())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueuedDelegation {
    pub context: DelegationContext,
    pub turn_override: Option<TurnModelOverride>,
}

#[derive(Clone, Debug)]
pub struct DroppedDelegation {
    pub task_message_id: MessageId,
    pub target: SessionRef,
    pub accepted_at: Timestamp,
    pub fault: Fault,
    pub closed: bool,
}

#[derive(Clone, Debug)]
pub struct ExecutedSettlement {
    pub task_message_id: MessageId,
    pub target: SessionRef,
    pub turn_id: TurnId,
    pub outcome: TurnOutcome,
    pub response_text: Option<String>,
    pub partial_text: Option<String>,
    pub fault: Option<Fault>,
    pub cleanup_faults: Vec<Fault>,
    pub closed: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InternalCollabOp {
    Create,
    Delegate,
    Send,
    Inspect,
    Wait,
    Cancel,
    Close,
}

#[derive(Clone, Debug)]
pub struct ReserveParams {
    pub task_message_id: MessageId,
    pub operation_id: Option<OperationId>,
    pub automation_id: Option<ExtensionId>,
    pub caller: Option<SessionRef>,
    pub caller_context: Option<DelegationContext>,
    pub target_session_id: Option<SessionId>,
    pub origin: Option<ToolCallRef>,
    pub label: Option<String>,
    pub alias: Option<String>,
    pub allow_delegation: Option<bool>,
    pub max_active: usize,
    pub max_depth: usize,
}

#[derive(Debug)]
pub struct DelegationReservation {
    pub(super) registry: Option<Weak<CollaborationRegistry>>,
    pub(super) context: Arc<DelegationContext>,
}

impl DelegationReservation {
    pub fn task_message_id(&self) -> &MessageId {
        &self.context.task_message_id
    }
    pub fn context(&self) -> &DelegationContext {
        &self.context
    }
    pub fn disarm(&mut self) {
        self.registry = None;
    }
}

impl Drop for DelegationReservation {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.take().and_then(|r| r.upgrade()) {
            registry.release_reservation(&self.context);
        }
    }
}

#[derive(Debug)]
pub struct InitialDelegation {
    pub input: MessageInput,
    pub source: MessageSource,
    pub delegation: QueuedDelegation,
    pub reservation: DelegationReservation,
}

pub struct EvictionPermit {
    pub(super) registry: Arc<CollaborationRegistry>,
    pub(super) session_id: SessionId,
}

impl Drop for EvictionPermit {
    fn drop(&mut self) {
        self.registry.lock().evicting.remove(&self.session_id);
        self.registry.finish_work();
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AvailableAgentEntry {
    pub agent: String,
    #[serde(skip_serializing)]
    pub agent_id: AgentId,
    pub role: String,
    pub description: String,
    pub default_model: ModelRef,
    pub tools: Vec<String>,
    #[serde(rename = "self")]
    pub is_self: bool,
}

pub(crate) fn available_agents_from_infos(
    infos: &[AgentInfo],
    caller: &AgentId,
) -> Vec<AvailableAgentEntry> {
    let mut entries: Vec<_> = infos
        .iter()
        .map(|info| AvailableAgentEntry {
            agent: info
                .configuration_source
                .as_ref()
                .map_or_else(|| info.id.as_str().to_owned(), |s| s.key.clone()),
            agent_id: info.id.clone(),
            role: info.config.role.name.clone(),
            description: info.config.role.description.clone(),
            default_model: info.config.session_defaults.model.clone(),
            tools: info
                .config
                .session_defaults
                .tools
                .iter()
                .map(|t| t.name.clone())
                .collect(),
            is_self: &info.id == caller,
        })
        .collect();
    entries.sort_by(|l, r| l.agent.cmp(&r.agent));
    entries
}

#[derive(Clone)]
pub struct CollaborationHostHandle {
    access: Weak<ConnectionRegistry>,
    pub(crate) host_id: HostId,
    pub(crate) host_incarnation: HostIncarnation,
}

impl CollaborationHostHandle {
    pub(crate) fn new(
        access: Weak<ConnectionRegistry>,
        host_id: HostId,
        host_incarnation: HostIncarnation,
    ) -> Self {
        Self {
            access,
            host_id,
            host_incarnation,
        }
    }

    fn host(&self) -> Result<Arc<Host>, Fault> {
        self.access.upgrade().ok_or_else(unavailable)?.host_owned()
    }

    pub(crate) fn deliver_handoff(
        &self,
        snapshot: &DelegationSnapshot,
        input: MessageInput,
    ) -> Result<MessageAccepted, Fault> {
        self.host()?
            .deliver_delegation_handoff_owned(snapshot, input)
    }

    pub(crate) fn publish_delegation_event(&self, snapshot: DelegationSnapshot) {
        if let Ok(host) = self.host() {
            host.publish_delegation_event(snapshot);
        }
    }

    pub(crate) async fn reclaim_memory_if_idle(&self, id: &SessionId) -> Result<bool, Fault> {
        self.host()?.reclaim_memory_if_idle_owned(id).await
    }
}

pub(super) fn unavailable() -> Fault {
    Fault::new(
        FaultKind::SessionLifecycleClosing,
        "original collaboration Host unavailable",
    )
}

pub(super) fn invalid(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::SessionInputInvalid, message.into())
}

pub(super) fn id_fault(e: IdGenerationError) -> Fault {
    Fault::new(FaultKind::HostInternalUnexpected, e.to_string())
}
