use crate::{
    AgentInfo, TurnCapability,
    collaboration::{ChildDelegationSpec, TeamHostHandle},
};
use minicore_host_protocol::*;
use serde::Serialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{
    Arc, Mutex, MutexGuard, Weak,
    atomic::{AtomicBool, AtomicU64},
};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

pub const MAX_RETAINED_TEMPORARY_CHILDREN: usize = 64;
pub(crate) const MAX_SETTLED_RECEIPTS: usize = 128;
pub(crate) const MAX_RESULT_PREVIEW_CHARS: usize = 400;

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

pub(crate) fn available_agents(
    capability: &TurnCapability,
) -> Result<Vec<AvailableAgentEntry>, Fault> {
    Ok(available_agents_from_infos(
        &capability.agent_infos()?,
        &capability.source().session.agent_id,
    ))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberPromptSnapshot {
    pub self_member: String,
    pub parent: SessionRef,
    pub root: SessionRef,
    pub allow_delegation: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct ScopeCloseAccepted {
    pub operation_id: OperationId,
    pub accepted: bool,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct PendingInboxCounts {
    pub steer: usize,
    pub follow_up: usize,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct ProjectedMember {
    pub member: String,
    pub agent: String,
    pub role: String,
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub parent_member: Option<String>,
    pub parent_session_id: Option<SessionId>,
    pub depth: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temporary: Option<bool>,
    pub state: SessionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ephemeral_released: Option<bool>,
    pub last_outcome: Option<String>,
    pub can_send: bool,
    pub pending_inbox: PendingInboxCounts,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivered: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result_preview: Option<String>,
}

pub(crate) enum MemberInspectTarget {
    Active(SessionRef),
    Settled {
        session: SessionRef,
        projection: Box<ProjectedMember>,
    },
}

pub(crate) enum ResolvedSendTarget {
    Message(SessionRef),
    DelegatedReply(Box<ChildDelegationSpec>),
    ContinueMember {
        target: SessionRef,
        member: String,
        temporary: bool,
        allow_delegation: bool,
    },
}

pub struct DispatchContext {
    pub(crate) origin: ToolCallRef,
    cancellation: Option<CancellationToken>,
    deadline: Option<Instant>,
}

impl DispatchContext {
    pub fn new(origin: ToolCallRef, context: &minicore_host_runtime::tools::ToolContext) -> Self {
        Self {
            origin,
            cancellation: Some(context.cancellation.clone()),
            deadline: Some(context.deadline),
        }
    }
    pub fn check(&self) -> Result<(), Fault> {
        let expired = self
            .cancellation
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
            || self.deadline.is_some_and(|d| Instant::now() >= d);
        if expired {
            Err(Fault::new(
                FaultKind::SessionInputInvalid,
                "startup tool was cancelled or reached its deadline before task acceptance",
            ))
        } else {
            Ok(())
        }
    }
}

/// Unified single-track team scope and lifecycle manager for one Host incarnation.
pub struct TeamManager {
    pub(crate) state: Mutex<Registry>,
    pub(crate) retained_temporary_limit: usize,
}

impl Default for TeamManager {
    fn default() -> Self {
        Self {
            state: Mutex::new(Registry::default()),
            retained_temporary_limit: MAX_RETAINED_TEMPORARY_CHILDREN,
        }
    }
}

#[derive(Default)]
pub(crate) struct Registry {
    pub last_incarnation: u64,
    pub host: Option<(HostId, HostIncarnation)>,
    pub roots: HashMap<SessionId, Arc<TeamScope>>,
    pub members: HashMap<SessionId, Weak<TeamScope>>,
    pub pending_creates: HashMap<SessionId, HashSet<String>>,
    pub retained_lru: VecDeque<(Weak<TeamScope>, SessionRef)>,
    pub evicting: HashSet<SessionId>,
    pub lru_running: bool,
    pub lru_requested: bool,
}

impl Registry {
    pub(crate) fn member_scope(&self, session: &SessionRef) -> Option<Arc<TeamScope>> {
        self.live_member_scope(&session.session_id)
    }
    pub(crate) fn live_member_scope(&self, id: &SessionId) -> Option<Arc<TeamScope>> {
        let scope = self.members.get(id)?.upgrade()?;
        self.is_current(&scope).then_some(scope)
    }
    pub(crate) fn is_current(&self, scope: &TeamScope) -> bool {
        self.roots
            .get(&scope.root.session_id)
            .is_some_and(|current| {
                current.binding_revision == scope.binding_revision
                    && current.scope_incarnation == scope.scope_incarnation
                    && !current.closing.is_cancelled()
            })
    }
    pub(crate) fn caller_scope(&self, caller: &SessionRef) -> Option<Arc<TeamScope>> {
        self.member_scope(caller).or_else(|| {
            self.roots
                .get(&caller.session_id)
                .filter(|s| !s.closing.is_cancelled())
                .cloned()
        })
    }
    pub(crate) fn pending_count(&self, root: &SessionRef) -> usize {
        self.pending_creates
            .get(&root.session_id)
            .map_or(0, HashSet::len)
    }
    pub(crate) fn remove_scope_members(&mut self, scope: &Arc<TeamScope>) {
        self.members
            .retain(|_, ws| ws.upgrade().is_some_and(|s| !Arc::ptr_eq(&s, scope)));
    }
    pub(crate) fn remove_root_if_same(&mut self, scope: &Arc<TeamScope>) {
        if self
            .roots
            .get(&scope.root.session_id)
            .is_some_and(|c| Arc::ptr_eq(c, scope))
        {
            self.roots.remove(&scope.root.session_id);
        }
    }
    pub(crate) fn prune_retired_lru(&mut self) {
        self.retained_lru.retain(|(ws, s)| {
            ws.upgrade().is_some_and(|sc| {
                sc.entries()
                    .get(&s.session_id)
                    .is_some_and(|e| !e.is_active() && e.temporary && !e.closed && !e.released)
            })
        });
    }
}

pub(crate) struct TeamScope {
    pub root: SessionRef,
    pub binding_revision: BindingRevision,
    pub scope_incarnation: u64,
    pub operations: Arc<tokio::sync::RwLock<()>>,
    pub(super) work: Mutex<super::retire::ScopeWork>,
    pub host_handle: TeamHostHandle,
    pub closing: Arc<CancellationToken>,
    pub root_bound: AtomicBool,
    pub bind_gate: Mutex<()>,
    pub entries: Mutex<HashMap<SessionId, MemberEntry>>,
    pub settled_seq: AtomicU64,
    pub state_changed: Notify,
    pub cleanup_once: tokio::sync::OnceCell<()>,
}

impl TeamScope {
    pub(crate) fn new(
        root: SessionRef,
        binding_revision: BindingRevision,
        scope_incarnation: u64,
        host_handle: TeamHostHandle,
    ) -> Arc<Self> {
        Arc::new(Self {
            root,
            binding_revision,
            scope_incarnation,
            operations: Arc::default(),
            work: Mutex::default(),
            host_handle,
            closing: Arc::new(CancellationToken::new()),
            root_bound: AtomicBool::new(false),
            bind_gate: Mutex::new(()),
            entries: Mutex::new(HashMap::new()),
            settled_seq: AtomicU64::new(0),
            state_changed: Notify::new(),
            cleanup_once: tokio::sync::OnceCell::new(),
        })
    }
    pub(crate) fn ensure_open(&self) -> Result<(), Fault> {
        if self.closing.is_cancelled() {
            Err(closed())
        } else {
            Ok(())
        }
    }
    pub(crate) fn entries(&self) -> MutexGuard<'_, HashMap<SessionId, MemberEntry>> {
        self.entries.lock().expect("scope entries poisoned")
    }
}

#[derive(Clone)]
pub(crate) struct MemberEntry {
    pub session: SessionRef,
    pub parent: SessionRef,
    pub member: String,
    pub depth: usize,
    pub temporary: bool,
    pub allow_delegation: bool,
    pub started_at: Instant,
    pub started_at_ms: i64,
    pub last_task_message_id: MessageId,
    pub active_spec: Option<ChildDelegationSpec>,
    pub closed: bool,
    pub released: bool,
    pub last_outcome: Option<String>,
    pub finished_at_ms: Option<i64>,
    pub delivered: Option<bool>,
    pub result_preview: Option<String>,
}

impl MemberEntry {
    pub(crate) fn is_active(&self) -> bool {
        self.active_spec.is_some()
    }
    pub(crate) fn new_active(
        spec: ChildDelegationSpec,
        depth: usize,
        allow_delegation: bool,
    ) -> Self {
        Self {
            session: spec.child.clone(),
            parent: spec.parent.clone(),
            member: spec.member.clone(),
            depth,
            temporary: spec.temporary,
            allow_delegation,
            started_at: Instant::now(),
            started_at_ms: now_unix_ms(),
            last_task_message_id: spec.task_message_id.clone(),
            active_spec: Some(spec),
            closed: false,
            released: false,
            last_outcome: None,
            finished_at_ms: None,
            delivered: None,
            result_preview: None,
        }
    }
}

impl TeamManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    pub fn with_retained_temporary_limit(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(Registry::default()),
            retained_temporary_limit: limit,
        })
    }
    pub(crate) fn registry(&self) -> MutexGuard<'_, Registry> {
        self.state.lock().expect("scope registry poisoned")
    }
    pub fn touch_retained(&self, session: &SessionRef) {
        let mut reg = self.registry();
        reg.prune_retired_lru();
        if let Some(i) = reg
            .retained_lru
            .iter()
            .position(|(_, s)| s.session_id == session.session_id)
            && let Some(e) = reg.retained_lru.remove(i)
        {
            reg.retained_lru.push_back(e);
        }
    }
    pub fn member_prompt_snapshot(&self, session: &SessionRef) -> Option<MemberPromptSnapshot> {
        let scope = self.registry().member_scope(session)?;
        let entries = scope.entries();
        let entry = entries.get(&session.session_id)?;
        let spec = entry.active_spec.as_ref()?;
        Some(MemberPromptSnapshot {
            self_member: entry.member.clone(),
            parent: spec.parent.clone(),
            root: scope.root.clone(),
            allow_delegation: entry.allow_delegation,
        })
    }
    pub(crate) fn caller_member_handle(&self, caller: &SessionRef) -> Option<String> {
        let scope = self.registry().caller_scope(caller)?;
        if scope.root.session_id == caller.session_id {
            return Some("root".to_owned());
        }
        scope
            .entries()
            .get(&caller.session_id)
            .map(|e| e.member.clone())
    }
    pub(crate) fn is_root(&self, caller: &SessionRef) -> bool {
        self.registry()
            .roots
            .get(&caller.session_id)
            .is_some_and(|s| !s.closing.is_cancelled())
    }
    pub(crate) fn remove_root(&self, scope: &Arc<TeamScope>) {
        self.registry().remove_root_if_same(scope);
    }
}

pub(crate) fn closed() -> Fault {
    Fault::new(
        FaultKind::SessionLifecycleClosing,
        "delegation scope is closed",
    )
}
pub(crate) fn id_fault(e: IdGenerationError) -> Fault {
    Fault::new(FaultKind::HostInternalUnexpected, e.to_string())
}
pub(crate) fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}
