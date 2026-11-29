use crate::{action::DelegationGrant, *};
use minicore_host_protocol::*;
use serde::Serialize;
use std::collections::VecDeque;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use std::{
    collections::HashMap,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::sync::{Notify, OnceCell};
use tokio_util::sync::CancellationToken;

/// Root-scope active delegation ceiling preventing runaway multi-level fan-out.
pub const MAX_SCOPE_ACTIVE_CHILDREN: usize = 12;
/// Global LRU cap on completed temporary (memory) child Sessions kept open for
/// inspection across the Host. Active/running children are never counted here
/// and are never evicted.
pub const MAX_RETAINED_TEMPORARY_CHILDREN: usize = 64;
const MAX_SETTLED_RECEIPTS: usize = 128;
const MAX_RESULT_PREVIEW_CHARS: usize = 400;

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// Lightweight terminal receipt retained per root scope for released memory
/// (or closed) delegated children so later `inspect` calls return factual
/// closure state instead of `AGENT_SESSION_NOT_FOUND`.
#[derive(Clone, Debug, Serialize)]
pub struct SettledMember {
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub parent_session_id: SessionId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub depth: usize,
    pub temporary: bool,
    pub ephemeral_released: bool,
    pub lifecycle: &'static str,
    pub outcome: String,
    pub started_at_ms: i64,
    pub finished_at_ms: i64,
    pub delivered: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result_preview: Option<String>,
}

/// One adapter instance belongs to one Host incarnation. Only active scope
/// membership, bounded retained temporary children, and pending handoffs live
/// here, not a Host task/result table.
pub struct ScopeManager {
    state: Mutex<Registry>,
    retained_temporary_limit: usize,
}
impl Default for ScopeManager {
    fn default() -> Self {
        Self {
            state: Mutex::new(Registry::default()),
            retained_temporary_limit: MAX_RETAINED_TEMPORARY_CHILDREN,
        }
    }
}
#[derive(Default)]
struct Registry {
    host: Option<(HostId, HostIncarnation)>,
    roots: HashMap<SessionRef, Arc<Scope>>,
    members: HashMap<SessionRef, RegisteredMember>,
    retained_temporary: VecDeque<RetainedTemporary>,
}
struct RetainedTemporary {
    session: SessionRef,
    depth: usize,
    scope: Weak<Scope>,
    permit: Arc<dyn DelegationPort>,
}
struct RegisteredMember {
    scope: Weak<Scope>,
    // Release at unregistration, even if another operation still holds Member.
    _parent_slot: Option<ChildSlot>,
}
impl Registry {
    fn member_scope(&self, session: &SessionRef) -> Option<Arc<Scope>> {
        self.members.get(session)?.scope.upgrade()
    }
}
struct Scope {
    root: SessionRef,
    manager: Weak<ScopeManager>,
    closing: CancellationToken,
    permit: OnceCell<Arc<dyn ScopePort>>,
    members: Mutex<HashMap<SessionRef, Arc<Member>>>,
    settled: Mutex<VecDeque<SettledMember>>,
    state_changed: Notify,
    cleanup_gate: tokio::sync::Mutex<()>,
    cleanup_done: AtomicBool,
}
struct Member {
    registration: DelegationRegistration,
    // Used only to preserve descendant-first cleanup, not as an admission limit.
    depth: usize,
    started_at: Instant,
    started_at_ms: i64,
    child_quota: Option<Arc<ChildQuota>>,
    scope: Weak<Scope>,
    permit: OnceCell<Arc<dyn DelegationPort>>,
    dispatch: tokio::sync::Mutex<()>,
    accepted: AtomicBool,
    finishing: AtomicBool,
    settled: AtomicBool,
    finish_result: Mutex<Option<Result<(), Fault>>>,
    done: Notify,
}
struct Sink(Weak<Member>);

#[derive(Default)]
pub(crate) struct DelegationStart {
    pub grant: Option<DelegationGrant>,
    pub temporary: bool,
    pub name: Option<String>,
    pub reservation: Option<CreateReservation>,
}

/// Reserve before owner creation I/O. Carry the same slot into registration,
/// or release it on failure without touching the active relationship tables.
pub(crate) struct CreateReservation(Option<ChildSlot>);
impl CreateReservation {
    fn into_slot(self, quota: Option<&Arc<ChildQuota>>) -> Result<Option<ChildSlot>, Fault> {
        match (&self.0, quota) {
            (None, None) => Ok(None),
            (Some(slot), Some(quota)) if Arc::ptr_eq(&slot.0, quota) => Ok(self.0),
            _ => Err(Fault::new(
                FaultKind::SessionOwnershipMismatch,
                "caller delegation changed before task acceptance",
            )),
        }
    }
}
struct ChildQuota {
    limit: NonZeroUsize,
    used: AtomicUsize,
}
struct ChildSlot(Arc<ChildQuota>);
impl ChildQuota {
    fn reserve(self: &Arc<Self>) -> Result<ChildSlot, Fault> {
        self.used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                (used < self.limit.get()).then(|| used + 1)
            })
            .map_err(|_| {
                Fault::new(
                    FaultKind::SessionBusy,
                    format!("active direct child limit ({}) reached", self.limit),
                )
            })?;
        Ok(ChildSlot(Arc::clone(self)))
    }
}
impl Drop for ChildSlot {
    fn drop(&mut self) {
        self.0.used.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ScopeCloseAccepted {
    pub operation_id: OperationId,
    pub accepted: bool,
}

/// Invocation-local cancellation stays separate from the admitted Turn and
/// from independent child delivery permits. The Runtime cancels this token
/// before dropping a timed-out/cancelled tool future.
pub struct DispatchContext {
    origin: ToolCallRef,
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
        if self
            .cancellation
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
            || self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
        {
            Err(Fault::new(
                FaultKind::SessionInputInvalid,
                "startup tool was cancelled or reached its deadline before task acceptance",
            ))
        } else {
            Ok(())
        }
    }
}
impl From<ToolCallRef> for DispatchContext {
    fn from(origin: ToolCallRef) -> Self {
        Self {
            origin,
            cancellation: None,
            deadline: None,
        }
    }
}

impl ScopeManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Creates a `ScopeManager` with a custom global LRU cap for settled
    /// temporary (memory) child Sessions.
    pub fn with_retained_temporary_limit(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(Registry::default()),
            retained_temporary_limit: limit,
        })
    }

    /// Refreshes LRU recency for a retained settled temporary child Session.
    pub fn touch_retained(&self, session: &SessionRef) {
        let mut registry = self.state.lock().expect("scope registry poisoned");
        Self::prune_retired_locked(&mut registry);
        if let Some(index) = registry
            .retained_temporary
            .iter()
            .position(|entry| entry.session == *session)
            && let Some(entry) = registry.retained_temporary.remove(index)
        {
            registry.retained_temporary.push_back(entry);
        }
    }

    fn prune_retired_locked(registry: &mut Registry) {
        let mut keep = VecDeque::with_capacity(registry.retained_temporary.len());
        while let Some(entry) = registry.retained_temporary.pop_front() {
            if entry.permit.is_retired() {
                if let Some(scope) = entry.scope.upgrade() {
                    scope.mark_settled_released(&entry.session);
                }
            } else {
                keep.push_back(entry);
            }
        }
        registry.retained_temporary = keep;
    }

    pub(crate) fn reserve_create(
        &self,
        source: &SessionRef,
        grant: Option<DelegationGrant>,
    ) -> Result<CreateReservation, Fault> {
        let registry = self.state.lock().expect("scope registry poisoned");
        let Some(scope) = registry.member_scope(source) else {
            if let Some(scope) = registry.roots.get(source) {
                scope.ensure_open()?;
            }
            return Ok(CreateReservation(None));
        };
        scope.ensure_open()?;
        let members = scope.members.lock().expect("scope members poisoned");
        let slot = members[source].quota_for_delegation(grant)?.reserve()?;
        Ok(CreateReservation(Some(slot)))
    }

    async fn scope(self: &Arc<Self>, port: &Arc<dyn TurnPort>) -> Result<Arc<Scope>, Fault> {
        port.check_active()?;
        let source = port.source();
        let scope = {
            let mut registry = self.state.lock().expect("scope registry poisoned");
            let identity = (source.host_id.clone(), source.host_incarnation.clone());
            if registry.host.as_ref().is_some_and(|host| host != &identity) {
                return Err(Fault::new(
                    FaultKind::HostOwnershipMismatch,
                    "scope manager belongs to another Host incarnation",
                ));
            }
            registry.host.get_or_insert(identity);
            if let Some(scope) = registry.member_scope(&source.session) {
                scope
            } else if let Some(scope) = registry.roots.get(&source.session) {
                Arc::clone(scope)
            } else {
                let scope = Arc::new(Scope {
                    root: source.session.clone(),
                    manager: Arc::downgrade(self),
                    closing: CancellationToken::new(),
                    permit: OnceCell::new(),
                    members: Mutex::new(HashMap::new()),
                    settled: Mutex::new(VecDeque::new()),
                    state_changed: Notify::new(),
                    cleanup_gate: tokio::sync::Mutex::new(()),
                    cleanup_done: AtomicBool::new(false),
                });
                registry
                    .roots
                    .insert(source.session.clone(), Arc::clone(&scope));
                scope
            }
        };
        scope.ensure_open()?;
        let prepared = scope
            .permit
            .get_or_try_init(|| async {
                port.prepare_scope(Arc::clone(&scope) as Arc<dyn ScopeHooks>)
            })
            .await;
        if let Err(error) = prepared {
            scope.closing.cancel();
            self.remove_root(&scope);
            return Err(error);
        }
        scope.ensure_open()?;
        Ok(scope)
    }

    /// Returns the original relation for an existing member of this caller's
    /// scope. The caller cannot move that member to a new parent or root.
    fn existing(
        &self,
        source: &SessionRef,
        child: &SessionRef,
    ) -> Result<Option<Arc<Member>>, Fault> {
        let registry = self.state.lock().expect("scope registry poisoned");
        let Some(child_scope) = registry.member_scope(child) else {
            return Ok(None);
        };
        let source_scope = registry
            .member_scope(source)
            .or_else(|| registry.roots.get(source).cloned());
        if !source_scope.is_some_and(|scope| Arc::ptr_eq(&scope, &child_scope)) {
            return Err(Fault::new(
                FaultKind::SessionOwnershipMismatch,
                "Session already belongs to another delegation scope",
            ));
        }
        child_scope.ensure_open()?;
        let member = child_scope
            .members
            .lock()
            .expect("scope members poisoned")
            .get(child)
            .cloned();
        Ok(member)
    }

    /// Ordinary messages to an existing relation keep the existing receiver.
    /// `delegate:false` neither revokes that relationship nor creates a new one.
    pub async fn send(
        self: &Arc<Self>,
        port: Arc<dyn TurnPort>,
        dispatch: impl Into<DispatchContext>,
        target: SessionRef,
        input: MessageInput,
        delegate: bool,
        temporary: bool,
    ) -> Result<MessageAccepted, Fault> {
        self.dispatch_message(
            port,
            dispatch,
            target,
            input,
            delegate.then_some(DelegationStart {
                temporary,
                ..DelegationStart::default()
            }),
        )
        .await
    }

    pub(crate) async fn dispatch_message(
        self: &Arc<Self>,
        port: Arc<dyn TurnPort>,
        dispatch: impl Into<DispatchContext>,
        target: SessionRef,
        input: MessageInput,
        start: Option<DelegationStart>,
    ) -> Result<MessageAccepted, Fault> {
        let dispatch = dispatch.into();
        dispatch.check()?;
        let origin = dispatch.origin.clone();
        port.check_active()?;
        let delegate = start.is_some();
        if delegate && target == port.source().session {
            return Err(Fault::new(
                FaultKind::SessionOwnershipMismatch,
                "a Session cannot delegate to itself",
            ));
        }
        let existing = match self.existing(&port.source().session, &target) {
            Err(error)
                if !delegate && error.kind() == Some(FaultKind::SessionOwnershipMismatch) =>
            {
                None
            }
            result => result?,
        };
        let member = match (existing, start) {
            (Some(member), start) => {
                check_append(start.as_ref())?;
                member
            }
            (None, None) => {
                self.touch_retained(&target);
                return port.send(SendMessage::new(input, target)).await;
            }
            (None, Some(start)) => {
                let scope = self.scope(&port).await?;
                let source = port.source();
                let mut registry = self.state.lock().expect("scope registry poisoned");
                scope.ensure_open()?;
                if registry.roots.contains_key(&target) {
                    return Err(Fault::new(
                        FaultKind::SessionOwnershipMismatch,
                        "a root scope holder cannot be its own delegated member",
                    ));
                }
                if let Some(other) = registry.member_scope(&target) {
                    if !Arc::ptr_eq(&scope, &other) {
                        return Err(Fault::new(
                            FaultKind::SessionOwnershipMismatch,
                            "Session already belongs to another delegation scope",
                        ));
                    }
                    check_append(Some(&start))?;
                    let members = scope.members.lock().expect("scope members poisoned");
                    Arc::clone(members.get(&target).expect("registered member"))
                } else {
                    registry
                        .retained_temporary
                        .retain(|entry| entry.session != target);
                    let mut members = scope.members.lock().expect("scope members poisoned");
                    if members.len() >= MAX_SCOPE_ACTIVE_CHILDREN {
                        return Err(Fault::new(
                            FaultKind::SessionBusy,
                            format!(
                                "root delegation scope active child limit ({MAX_SCOPE_ACTIVE_CHILDREN}) reached"
                            ),
                        ));
                    }
                    let parent = members.get(&source.session);
                    if parent.is_none() && source.session != scope.root {
                        return Err(Fault::new(
                            FaultKind::SessionOwnershipMismatch,
                            "caller no longer belongs to this delegation scope",
                        ));
                    }
                    let quota = parent
                        .map(|parent| parent.quota_for_delegation(start.grant))
                        .transpose()?;
                    let slot = match start.reservation {
                        None => quota.map(ChildQuota::reserve).transpose()?,
                        Some(reservation) => reservation.into_slot(quota)?,
                    };
                    let member = Arc::new(Member {
                        registration: DelegationRegistration {
                            host_id: source.host_id.clone(),
                            host_incarnation: source.host_incarnation.clone(),
                            root: scope.root.clone(),
                            parent: source.session.clone(),
                            child: target.clone(),
                            task_message_id: input.message_id.clone(),
                            origin: origin.clone(),
                            temporary: start.temporary,
                            name: start.name,
                        },
                        depth: parent.map_or(1, |parent| parent.depth + 1),
                        started_at: Instant::now(),
                        started_at_ms: now_unix_ms(),
                        child_quota: match start.grant {
                            Some(DelegationGrant::Allowed(limit)) => Some(Arc::new(ChildQuota {
                                limit,
                                used: AtomicUsize::new(0),
                            })),
                            _ => None,
                        },
                        scope: Arc::downgrade(&scope),
                        permit: OnceCell::new(),
                        dispatch: tokio::sync::Mutex::new(()),
                        accepted: AtomicBool::new(false),
                        finishing: AtomicBool::new(false),
                        settled: AtomicBool::new(false),
                        finish_result: Mutex::new(None),
                        done: Notify::new(),
                    });
                    members.insert(target.clone(), Arc::clone(&member));
                    registry.members.insert(
                        target,
                        RegisteredMember {
                            scope: Arc::downgrade(&scope),
                            _parent_slot: slot,
                        },
                    );
                    scope.state_changed.notify_waiters();
                    member
                }
            }
        };
        let _dispatch = member.dispatch.lock().await;
        let scope = member.scope.upgrade().ok_or_else(closed)?;
        if let Err(error) = dispatch.check().and_then(|()| scope.ensure_open()) {
            if !member.accepted.load(Ordering::Acquire) && !member.finishing.load(Ordering::Acquire)
            {
                if let Some(permit) = member.permit.get() {
                    permit.release(DelegationDisposition::NotAccepted).await?;
                }
                member.finish(Ok(()));
            }
            return Err(error);
        }
        if member.finishing.load(Ordering::Acquire) || member.settled.load(Ordering::Acquire) {
            return Err(Fault::new(
                FaultKind::SessionBusy,
                "this delegation has already handed off its final result",
            ));
        }
        let prepared = member
            .permit
            .get_or_try_init(|| async {
                port.prepare_delegation(
                    member.registration.clone(),
                    Arc::new(Sink(Arc::downgrade(&member))),
                )
                .await
            })
            .await;
        let permit = match prepared {
            Ok(permit) => Arc::clone(permit),
            Err(error) => {
                member.finish(Err(error.clone()));
                let _ = self.finish_member(&member, None);
                return Err(error);
            }
        };
        let result = async {
            scope.ensure_open()?;
            dispatch.check()?;
            port.check_active()?;
            port.send_delegated(&member.registration, input).await
        }
        .await;
        if result.is_ok() {
            member.accepted.store(true, Ordering::Release);
            // Projection follows the real acceptance and must never turn an
            // accepted message into an error implying non-execution.
            if let Some(association) = permit.association() {
                port.record_delegation(&origin, &association);
            }
        } else if !member.finishing.load(Ordering::Acquire) {
            // The owner's reject-before-accept contract makes this safe only for
            // a first task; additional rejected sends leave the original alive.
            if !member.accepted.load(Ordering::Acquire) {
                permit.release(DelegationDisposition::NotAccepted).await?;
                member.finish(Ok(()));
            }
        }
        result
    }

    /// Seal synchronously, then let an independent owner task close descendants
    /// and the root. Awaiting root close here would join this very ToolCall.
    pub fn close_scope(self: &Arc<Self>, port: &dyn TurnPort) -> Result<ScopeCloseAccepted, Fault> {
        port.check_active()?;
        let scope = {
            let registry = self.state.lock().expect("scope registry poisoned");
            registry
                .roots
                .get(&port.source().session)
                .cloned()
                .ok_or_else(|| {
                    Fault::new(
                        FaultKind::SessionOwnershipMismatch,
                        "caller is not a root scope holder",
                    )
                })?
        };
        let operation_id = OperationId::new().map_err(id_fault)?;
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
            Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "scope cleanup requires a Tokio runtime",
            )
        })?;
        scope.permit.get().ok_or_else(closed)?.seal()?;
        scope.closing.cancel();
        let operation = operation_id.clone();
        runtime.spawn(async move {
            // The root owner invokes the registered cleanup hook once. A failed
            // close is not immediately retried by a second adapter cleanup pass.
            if let Some(permit) = scope.permit.get() {
                let _ = permit.close_root(operation).await;
            }
        });
        Ok(ScopeCloseAccepted {
            operation_id,
            accepted: true,
        })
    }

    /// Resolves and enforces delegation-scope send routing (`H7`):
    /// - Delegated children may use `kind:parent` to target their exact direct parent.
    /// - Delegated children cannot send via `kind:agent_default` or outside their scope.
    pub(crate) fn resolve_send_target(
        &self,
        caller: &SessionRef,
        target: SendTarget,
        delegate: bool,
    ) -> Result<MessageTarget, Fault> {
        let registry = self.state.lock().expect("scope registry poisoned");
        let caller_scope = registry.member_scope(caller);
        if let Some(scope) = caller_scope {
            match target {
                SendTarget::Parent => {
                    let members = scope.members.lock().expect("scope members poisoned");
                    let parent = members
                        .get(caller)
                        .map(|m| m.registration.parent.clone())
                        .ok_or_else(|| {
                            Fault::new(
                                FaultKind::SessionOwnershipMismatch,
                                "caller no longer belongs to this delegation scope",
                            )
                        })?;
                    Ok(MessageTarget::Session {
                        agent_id: parent.agent_id,
                        session_id: parent.session_id,
                    })
                }
                SendTarget::AgentDefault { .. } => Err(Fault::new(
                    FaultKind::SessionOwnershipMismatch,
                    "delegated sessions cannot send to agent_default; use kind:parent or an exact session within the delegation scope",
                )),
                SendTarget::Session {
                    agent_id,
                    session_id,
                } => {
                    let dest = SessionRef {
                        agent_id: agent_id.clone(),
                        session_id: session_id.clone(),
                    };
                    if !delegate {
                        let in_scope = dest == scope.root
                            || scope
                                .members
                                .lock()
                                .expect("scope members poisoned")
                                .contains_key(&dest);
                        if !in_scope {
                            return Err(Fault::new(
                                FaultKind::SessionOwnershipMismatch,
                                "delegated sessions cannot send outside their delegation scope; use kind:parent or a session within this scope",
                            ));
                        }
                    }
                    Ok(MessageTarget::Session {
                        agent_id,
                        session_id,
                    })
                }
            }
        } else {
            match target {
                SendTarget::Parent => Err(invalid(
                    "kind:parent is only valid inside a delegated child session",
                )),
                SendTarget::AgentDefault { host_id, agent_id } => {
                    Ok(MessageTarget::AgentDefault { host_id, agent_id })
                }
                SendTarget::Session {
                    agent_id,
                    session_id,
                } => Ok(MessageTarget::Session {
                    agent_id,
                    session_id,
                }),
            }
        }
    }

    /// Looks up a settled (e.g. released memory) child receipt in the caller's scope (`H2`).
    pub(crate) fn settled_member(
        &self,
        caller: &SessionRef,
        target: &SessionRef,
    ) -> Option<SettledMember> {
        let scope = {
            let registry = self.state.lock().expect("scope registry poisoned");
            registry
                .member_scope(caller)
                .or_else(|| registry.roots.get(caller).cloned())?
        };
        let settled = scope.settled.lock().expect("scope settled poisoned");
        settled
            .iter()
            .rev()
            .find(|item| item.agent_id == target.agent_id && item.session_id == target.session_id)
            .cloned()
    }

    /// Compact batch overview of all active and recently settled delegated children
    /// in the caller's scope (`H3`), without reading any session history bodies.
    pub(crate) fn children_summary(
        &self,
        caller: &SessionRef,
        port: &dyn TurnPort,
    ) -> serde_json::Value {
        let scope = {
            let registry = self.state.lock().expect("scope registry poisoned");
            registry
                .member_scope(caller)
                .or_else(|| registry.roots.get(caller).cloned())
        };
        let Some(scope) = scope else {
            return serde_json::json!({
                "scope_root": caller,
                "active_count": 0,
                "settled_count": 0,
                "active": [],
                "settled": [],
            });
        };
        let active_members: Vec<Arc<Member>> = {
            let mut list: Vec<_> = scope
                .members
                .lock()
                .expect("scope members poisoned")
                .values()
                .cloned()
                .collect();
            list.sort_by_key(|m| (m.depth, m.started_at_ms));
            list
        };
        let active: Vec<serde_json::Value> = active_members
            .iter()
            .map(|member| {
                let child = &member.registration.child;
                let title = port
                    .session_snapshot(child)
                    .ok()
                    .and_then(|snap| snap.title);
                serde_json::json!({
                    "agent_id": child.agent_id,
                    "session_id": child.session_id,
                    "parent_session_id": member.registration.parent.session_id,
                    "name": member.registration.name.as_deref().or(title.as_deref()),
                    "depth": member.depth,
                    "temporary": member.registration.temporary,
                    "state": if member.finishing.load(Ordering::Acquire) {
                        "finishing"
                    } else if member.accepted.load(Ordering::Acquire) {
                        "running"
                    } else {
                        "starting"
                    },
                    "elapsed_ms": member.started_at.elapsed().as_millis() as u64,
                })
            })
            .collect();
        let settled: Vec<SettledMember> = scope
            .settled
            .lock()
            .expect("scope settled poisoned")
            .iter()
            .cloned()
            .collect();
        serde_json::json!({
            "scope_root": scope.root,
            "active_count": active.len(),
            "settled_count": settled.len(),
            "active": active,
            "settled": settled,
        })
    }

    /// Waits for watched delegated children in the caller's scope (`H10`).
    /// Returns `None` if the caller has no scope (nothing to wait on).
    pub(crate) async fn wait_children(
        &self,
        caller: &SessionRef,
        targets: Option<&[SessionRef]>,
        mode: WaitMode,
    ) -> &'static str {
        let scope = {
            let registry = self.state.lock().expect("scope registry poisoned");
            registry
                .member_scope(caller)
                .or_else(|| registry.roots.get(caller).cloned())
        };
        let Some(scope) = scope else {
            return "all_settled";
        };
        // Snapshot the initial settled count so WaitMode::Any wakes on the next transition
        // (or immediately if explicit targets are already settled).
        let initial_settled_count = scope.settled.lock().expect("scope settled poisoned").len();
        loop {
            let notified = scope.state_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let done_status = {
                let members = scope.members.lock().expect("scope members poisoned");
                let settled = scope.settled.lock().expect("scope settled poisoned");
                match targets {
                    Some(list) => {
                        let any_settled = list.iter().any(|t| !members.contains_key(t));
                        let all_settled = list.iter().all(|t| !members.contains_key(t));
                        match mode {
                            WaitMode::All if all_settled => Some("all_settled"),
                            WaitMode::Any if any_settled => Some("child_settled"),
                            _ => None,
                        }
                    }
                    None => match mode {
                        WaitMode::All if members.is_empty() => Some("all_settled"),
                        WaitMode::Any if settled.len() > initial_settled_count => {
                            Some("child_settled")
                        }
                        WaitMode::Any if members.is_empty() => Some("all_settled"),
                        _ => None,
                    },
                }
            };
            if let Some(status) = done_status {
                return status;
            }
            notified.await;
        }
    }

    fn remove_root(&self, scope: &Arc<Scope>) {
        let mut registry = self.state.lock().expect("scope registry poisoned");
        if registry
            .roots
            .get(&scope.root)
            .is_some_and(|current| Arc::ptr_eq(current, scope))
        {
            registry.roots.remove(&scope.root);
        }
    }
    fn finish_member(
        &self,
        member: &Arc<Member>,
        retain_temporary: Option<Arc<dyn DelegationPort>>,
    ) -> Vec<RetainedTemporary> {
        let Some(scope) = member.scope.upgrade() else {
            return Vec::new();
        };
        let mut registry = self.state.lock().expect("scope registry poisoned");
        let mut members = scope.members.lock().expect("scope members poisoned");
        if members
            .get(&member.registration.child)
            .is_some_and(|current| Arc::ptr_eq(current, member))
        {
            members.remove(&member.registration.child);
            registry.members.remove(&member.registration.child);
            scope.state_changed.notify_waiters();
        }
        drop(members);

        Self::prune_retired_locked(&mut registry);

        let mut to_evict = Vec::new();
        if let Some(permit) = retain_temporary {
            registry
                .retained_temporary
                .retain(|entry| entry.session != member.registration.child);
            let entry = RetainedTemporary {
                session: member.registration.child.clone(),
                depth: member.depth,
                scope: member.scope.clone(),
                permit,
            };
            if scope.closing.is_cancelled() || self.retained_temporary_limit == 0 {
                to_evict.push(entry);
            } else {
                registry.retained_temporary.push_back(entry);
                while registry.retained_temporary.len() > self.retained_temporary_limit {
                    let Some(index) = registry
                        .retained_temporary
                        .iter()
                        .position(|candidate| !candidate.permit.is_active())
                    else {
                        break;
                    };
                    if let Some(evicted) = registry.retained_temporary.remove(index) {
                        to_evict.push(evicted);
                    }
                }
            }
        }
        to_evict
    }
}
impl Scope {
    fn ensure_open(&self) -> Result<(), Fault> {
        if self.closing.is_cancelled() {
            Err(closed())
        } else {
            Ok(())
        }
    }
    fn record_settled(&self, receipt: SettledMember) {
        let mut settled = self.settled.lock().expect("scope settled poisoned");
        settled.retain(|item| {
            !(item.agent_id == receipt.agent_id && item.session_id == receipt.session_id)
        });
        if settled.len() >= MAX_SETTLED_RECEIPTS {
            settled.pop_front();
        }
        settled.push_back(receipt);
        self.state_changed.notify_waiters();
    }
    fn mark_settled_released(&self, target: &SessionRef) {
        let mut settled = self.settled.lock().expect("scope settled poisoned");
        for item in settled.iter_mut() {
            if item.agent_id == target.agent_id && item.session_id == target.session_id {
                if item.temporary {
                    item.ephemeral_released = true;
                }
                item.lifecycle = "closed";
            }
        }
    }
}
impl ScopeHooks for Scope {
    fn root_closed(&self) {
        if let Some(manager) = self.manager.upgrade() {
            let mut registry = manager.state.lock().expect("scope registry poisoned");
            if registry
                .roots
                .get(&self.root)
                .is_some_and(|scope| std::ptr::eq(scope.as_ref(), self))
            {
                registry.roots.remove(&self.root);
            }
        }
    }
    fn closing(&self) -> CancellationToken {
        self.closing.clone()
    }
    fn close_members(&self) -> PortFuture<'_, ()> {
        self.closing.cancel();
        Box::pin(async move {
            let _gate = self.cleanup_gate.lock().await;
            if self.cleanup_done.load(Ordering::Acquire) {
                return Ok(());
            }
            let mut members = self
                .members
                .lock()
                .expect("scope members poisoned")
                .values()
                .cloned()
                .collect::<Vec<_>>();
            members.sort_by_key(|member| std::cmp::Reverse(member.depth));
            let mut first_error = None;
            for member in members {
                if let Err(error) = member.stop().await {
                    first_error.get_or_insert(error);
                }
            }
            let retained = if let Some(manager) = self.manager.upgrade() {
                let mut registry = manager.state.lock().expect("scope registry poisoned");
                let mut owned = Vec::new();
                let mut keep = VecDeque::with_capacity(registry.retained_temporary.len());
                while let Some(entry) = registry.retained_temporary.pop_front() {
                    if entry
                        .scope
                        .upgrade()
                        .is_some_and(|scope| std::ptr::eq(scope.as_ref(), self))
                    {
                        owned.push(entry);
                    } else {
                        keep.push_back(entry);
                    }
                }
                registry.retained_temporary = keep;
                owned.sort_by_key(|entry| std::cmp::Reverse(entry.depth));
                owned
            } else {
                Vec::new()
            };
            let mut failed_retained = Vec::new();
            for entry in retained {
                match OperationId::new().map_err(id_fault) {
                    Ok(operation) => match entry.permit.close(operation).await {
                        Ok(()) => self.mark_settled_released(&entry.session),
                        Err(error) => {
                            first_error.get_or_insert(error);
                            failed_retained.push(entry);
                        }
                    },
                    Err(error) => {
                        first_error.get_or_insert(error);
                        failed_retained.push(entry);
                    }
                }
            }
            if !failed_retained.is_empty()
                && let Some(manager) = self.manager.upgrade()
            {
                let mut registry = manager.state.lock().expect("scope registry poisoned");
                registry.retained_temporary.extend(failed_retained);
            }
            if let Some(error) = first_error {
                return Err(error);
            }
            self.cleanup_done.store(true, Ordering::Release);
            Ok(())
        })
    }
}
impl Member {
    fn quota_for_delegation(
        &self,
        grant: Option<DelegationGrant>,
    ) -> Result<&Arc<ChildQuota>, Fault> {
        if matches!(grant, Some(DelegationGrant::Allowed(_))) {
            return Err(invalid("only a root Session can grant delegation"));
        }
        self.child_quota.as_ref().ok_or_else(|| {
            invalid("this delegated Session is not allowed to start new delegated work")
        })
    }

    async fn wait_done(&self) -> Result<(), Fault> {
        loop {
            let changed = self.done.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.settled.load(Ordering::Acquire) {
                return self
                    .finish_result
                    .lock()
                    .expect("member result poisoned")
                    .clone()
                    .expect("settled result");
            }
            changed.await;
        }
    }
    fn finish(self: &Arc<Self>, result: Result<(), Fault>) {
        let _ = self.finish_with_retention(result, None);
    }
    fn finish_with_retention(
        self: &Arc<Self>,
        result: Result<(), Fault>,
        retain_temporary: Option<Arc<dyn DelegationPort>>,
    ) -> Vec<RetainedTemporary> {
        let succeeded = result.is_ok();
        *self.finish_result.lock().expect("member result poisoned") = Some(result);
        self.settled.store(true, Ordering::Release);
        self.done.notify_waiters();
        if succeeded
            && let Some(manager) = self
                .scope
                .upgrade()
                .and_then(|scope| scope.manager.upgrade())
        {
            return manager.finish_member(self, retain_temporary);
        }
        Vec::new()
    }
    async fn stop(self: &Arc<Self>) -> Result<(), Fault> {
        // Serialize against target registration/acceptance, never against a
        // lifecycle owner lock. The independent completion task need not take it.
        let _dispatch = self.dispatch.lock().await;
        if self.settled.load(Ordering::Acquire) {
            if self.wait_done().await.is_ok() {
                return Ok(());
            }
            // A later explicit scope close can continue the original owner
            // cleanup. Never retry notification or replay the child execution.
            if let Some(permit) = self.permit.get() {
                permit.close(OperationId::new().map_err(id_fault)?).await?;
                permit.release(DelegationDisposition::ScopeClosed).await?;
            }
            self.finish(Ok(()));
            return Ok(());
        }
        if let Some(permit) = self.permit.get() {
            permit.close(OperationId::new().map_err(id_fault)?).await?;
            if self.finishing.load(Ordering::Acquire) {
                return self.wait_done().await;
            }
            permit.release(DelegationDisposition::ScopeClosed).await?;
        }
        self.finish(Ok(()));
        Ok(())
    }
    async fn complete(self: Arc<Self>, completion: DelegationCompletion) {
        let mut delivered = false;
        let scope_closed = self
            .scope
            .upgrade()
            .is_none_or(|scope| scope.closing.is_cancelled());
        let outcome = async {
            let permit = self
                .permit
                .get()
                .expect("task accepted only after preparation");
            let disposition = if scope_closed {
                DelegationDisposition::ScopeClosed
            } else {
                let message = MessageInput {
                    message_id: MessageId::new().map_err(id_fault)?,
                    mode: MessageMode::FollowUp,
                    text: notification_text(&self.registration, &completion)?,
                    in_reply_to: Some(self.registration.task_message_id.clone()),
                };
                match permit.notify(message).await {
                    Ok(receipt) => {
                        delivered = true;
                        DelegationDisposition::Notified(receipt)
                    }
                    Err(error) => DelegationDisposition::NotificationFailed(error),
                }
            };
            // This records the true disposition once without retaining text or
            // retrying a failed/uncertain delivery. Memory child Sessions stay
            // open in Host memory under bounded global LRU until their root
            // scope closes, LRU eviction reclaims them, or Host shuts down.
            if scope_closed && self.registration.temporary {
                permit.close(OperationId::new().map_err(id_fault)?).await?;
            }
            permit.release(disposition).await
        }
        .await;
        if let Some(scope) = self.scope.upgrade() {
            scope.record_settled(self.settled_receipt(&completion, delivered, scope_closed));
        }
        let retain = (!scope_closed && self.registration.temporary && outcome.is_ok())
            .then(|| self.permit.get().cloned())
            .flatten();
        let evicted = self.finish_with_retention(outcome, retain);
        for entry in evicted {
            if let Ok(operation) = OperationId::new()
                && entry.permit.close(operation).await.is_ok()
                && let Some(scope) = entry.scope.upgrade()
            {
                scope.mark_settled_released(&entry.session);
            }
        }
    }

    fn settled_receipt(
        &self,
        completion: &DelegationCompletion,
        delivered: bool,
        scope_closed: bool,
    ) -> SettledMember {
        use minicore_host_runtime::{HistoryItem, model::AssistantPart};
        let outcome = completion
            .results
            .last()
            .and_then(|r| r.info.outcome)
            .map(|o| match o {
                TurnOutcome::Completed => "completed",
                TurnOutcome::Failed => "failed",
                TurnOutcome::Cancelled => "cancelled",
            })
            .unwrap_or("not_executed")
            .to_owned();
        let preview = completion.results.last().and_then(|result| {
            result.history.iter().rev().find_map(|item| match item {
                HistoryItem::Assistant(response) => {
                    let text: String = response
                        .content
                        .iter()
                        .filter_map(|part| match part {
                            AssistantPart::Text(text) => Some(text.as_ref()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    let trimmed = text.trim();
                    (!trimmed.is_empty()).then(|| {
                        let clipped: String =
                            trimmed.chars().take(MAX_RESULT_PREVIEW_CHARS).collect();
                        if trimmed.chars().count() > MAX_RESULT_PREVIEW_CHARS {
                            format!("{clipped}…")
                        } else {
                            clipped
                        }
                    })
                }
                _ => None,
            })
        });
        SettledMember {
            agent_id: self.registration.child.agent_id.clone(),
            session_id: self.registration.child.session_id.clone(),
            parent_session_id: self.registration.parent.session_id.clone(),
            name: self.registration.name.clone(),
            depth: self.depth,
            temporary: self.registration.temporary,
            ephemeral_released: scope_closed && self.registration.temporary,
            lifecycle: if scope_closed { "closed" } else { "open" },
            outcome,
            started_at_ms: self.started_at_ms,
            finished_at_ms: now_unix_ms(),
            delivered,
            result_preview: preview,
        }
    }
}
impl DelegationSink for Sink {
    fn handoff(&self, completion: DelegationCompletion) -> Result<(), Fault> {
        let member = self.0.upgrade().ok_or_else(closed)?;
        // The direct Session owner supplies the accepted delegated subset of
        // each shared Turn. An appended steer may bind before the first task.
        let bound = completion
            .inputs
            .iter()
            .any(|range| !range.delegated_message_ids.is_empty());
        let discarded = completion
            .discarded_inputs
            .contains(&member.registration.task_message_id);
        if !bound && !discarded {
            return Err(Fault::new(
                FaultKind::SessionInputInvalid,
                "completion includes neither a real Turn input binding nor explicit removal of its task input",
            ));
        }
        if (bound && completion.results.is_empty())
            || (!bound && !completion.results.is_empty())
            || completion.inputs.len() != completion.results.len()
            || completion
                .inputs
                .iter()
                .zip(&completion.results)
                .any(|(range, result)| {
                    range.turn.session_id != member.registration.child.session_id
                        || result.info.session_id != range.turn.session_id
                        || result.info.id != range.turn.turn_id
                        || range
                            .delegated_message_ids
                            .iter()
                            .any(|id| !range.message_ids.contains(id))
                        || result.info.state != TurnState::Finished
                        || result.info.outcome.is_none()
                })
        {
            return Err(Fault::new(
                FaultKind::SessionInputInvalid,
                "only tasks bound to a real Turn can report settled Turn results",
            ));
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
            Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "result handoff requires a Tokio runtime",
            )
        })?;
        if member.finishing.swap(true, Ordering::AcqRel) {
            return Err(Fault::new(
                FaultKind::SessionInputAlreadyBound,
                "delegation result was already handed off",
            ));
        }
        runtime.spawn(member.complete(completion));
        Ok(())
    }
}
fn check_append(start: Option<&DelegationStart>) -> Result<(), Fault> {
    if start.is_some_and(|start| start.grant.is_some()) {
        return Err(invalid(
            "delegation grant fields cannot change an existing relationship",
        ));
    }
    Ok(())
}
fn closed() -> Fault {
    Fault::new(
        FaultKind::SessionLifecycleClosing,
        "delegation scope is closed",
    )
}
fn id_fault(error: IdGenerationError) -> Fault {
    Fault::new(FaultKind::HostInternalUnexpected, error.to_string())
}
fn notification_text(
    registration: &DelegationRegistration,
    completion: &DelegationCompletion,
) -> Result<String, Fault> {
    use minicore_host_runtime::{HistoryItem, model::AssistantPart};
    // Transfer only the actual last response's public text and marked partial
    // text, not the child's history, reasoning, tool trace, or replay metadata.
    let results = completion
        .results
        .iter()
        .map(|result| {
            let output = result.history.iter().rev().find_map(|item| match item {
                HistoryItem::Assistant(response) => Some(
                    response
                        .content
                        .iter()
                        .filter_map(|part| match part {
                            AssistantPart::Text(text) => Some(text.as_ref()),
                            _ => None,
                        })
                        .collect::<Vec<_>>(),
                ),
                _ => None,
            });
            let partials = result
                .partials
                .iter()
                .map(|partial| {
                    serde_json::json!({
                        "response_index":partial.response_index,
                        "text":partial.partial.content.iter().filter_map(|part|match part {
                            AssistantPart::Text(text) => Some(text.as_ref()), _ => None,
                        }).collect::<Vec<_>>()
                    })
                })
                .collect::<Vec<_>>();
            serde_json::json!({"turn_id":result.info.id,"outcome":result.info.outcome,
            "persistence":result.info.persistence,"fault":result.info.fault,
            "persistence_fault":result.info.persistence_fault,"output":output,"partials":partials})
        })
        .collect::<Vec<_>>();
    serde_json::to_string(&serde_json::json!({
        "source":registration.child,"task_message_id":registration.task_message_id,
        "origin":registration.origin,"inputs":completion.inputs,"discarded_inputs":completion.discarded_inputs,
        "status":if completion.results.is_empty() {"not_executed"} else {"ended"},"results":results,
    }))
    .map_err(|error| Fault::new(FaultKind::HostInternalUnexpected, error.to_string()))
}
