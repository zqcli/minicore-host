use crate::*;
use minicore_host_protocol::*;
use serde::Serialize;
use std::collections::{HashSet, VecDeque};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use std::{
    collections::HashMap,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::sync::{Notify, OnceCell};
use tokio_util::sync::CancellationToken;

/// Global LRU cap on completed temporary (memory) child Sessions kept open for
/// inspection across the Host. Active/running children are never counted here
/// and are never evicted.
pub const MAX_RETAINED_TEMPORARY_CHILDREN: usize = 64;
const MAX_SETTLED_RECEIPTS: usize = 128;
const MAX_RESULT_PREVIEW_CHARS: usize = 400;

/// Turn-static snapshot of an active delegated member's immutable identity and
/// delegation grant for System prompt injection. Live teammate roster and
/// runtime status are queried on demand via `agent(inspect, target:{"kind":"team"})`
/// so `[System 0..5]` stays constant for Prefix Prompt Cache hits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberPromptSnapshot {
    pub self_member: String,
    pub parent: SessionRef,
    pub root: SessionRef,
    pub allow_delegation: bool,
}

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
    pub member: Option<String>,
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

/// Unified lifecycle summary for any member (root or delegated) within a scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MemberStatusSummary {
    pub state: &'static str,
    pub last_outcome: Option<String>,
    pub can_send: bool,
}

fn turn_outcome_str(outcome: TurnOutcome) -> &'static str {
    match outcome {
        TurnOutcome::Completed => "completed",
        TurnOutcome::Failed => "failed",
        TurnOutcome::Cancelled => "cancelled",
    }
}

fn can_send_for_state(state: &str) -> bool {
    !matches!(state, "closing" | "closed" | "released")
}

/// Resolution result for `inspect({ target: { kind: "member", member } })`.
pub(crate) enum MemberInspectTarget {
    Active(SessionRef),
    Settled(SettledMember),
}

/// Resolution result for `send`: either a direct `MessageTarget` or a
/// direct-parent continuation of a settled, still-retained scope member.
pub(crate) enum ResolvedSendTarget {
    Message(MessageTarget),
    ContinueMember {
        target: SessionRef,
        member: String,
        temporary: bool,
    },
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
    members: HashMap<SessionRef, Weak<Scope>>,
    pending_creates: HashMap<SessionRef, HashSet<String>>,
    retained_temporary: VecDeque<RetainedTemporary>,
}
struct RetainedTemporary {
    host_id: HostId,
    host_incarnation: HostIncarnation,
    session: SessionRef,
    parent_session_id: SessionId,
    name: Option<String>,
    depth: usize,
    scope: Weak<Scope>,
    permit: Arc<dyn DelegationPort>,
    evicted_for_lru: bool,
}
impl Registry {
    fn member_scope(&self, session: &SessionRef) -> Option<Arc<Scope>> {
        self.members.get(session)?.upgrade()
    }
    fn pending_count(&self, root: &SessionRef) -> usize {
        self.pending_creates.get(root).map_or(0, HashSet::len)
    }
    fn check_admission(
        &self,
        root: &SessionRef,
        members: Option<&HashMap<SessionRef, Arc<Member>>>,
        name: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<(), Fault> {
        if self.pending_count(root) + members.map_or(0, HashMap::len) >= limit.get() {
            return Err(Fault::new(
                FaultKind::SessionBusy,
                format!("active team member limit ({limit}) reached"),
            ));
        }
        if let Some(name) = name
            && (self
                .pending_creates
                .get(root)
                .is_some_and(|pending| pending.contains(name))
                || members.is_some_and(|members| {
                    members
                        .values()
                        .any(|m| m.registration.name.as_deref() == Some(name))
                }))
        {
            return Err(duplicate_member_fault(
                &members.map(registered_member_names).unwrap_or_default(),
            ));
        }
        Ok(())
    }
}
struct Scope {
    root: SessionRef,
    manager: Weak<ScopeManager>,
    closing: CancellationToken,
    permit: OnceCell<Arc<dyn ScopePort>>,
    members: Mutex<HashMap<SessionRef, Arc<Member>>>,
    settled: Mutex<VecDeque<SettledMember>>,
    settled_seq: AtomicU64,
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
    allow_delegation: bool,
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
    // Explicit false is a startup-only field just like true.
    pub allow_delegation: Option<bool>,
    pub temporary: bool,
    pub name: Option<String>,
    pub reservation: Option<CreateReservation>,
}

/// The reserved name also represents one team slot until registration.
pub(crate) struct CreateReservation {
    manager: Weak<ScopeManager>,
    root: SessionRef,
    name: Option<String>,
}
impl CreateReservation {
    fn release(&mut self, registry: &mut Registry) {
        let Some(name) = self.name.take() else {
            return;
        };
        let pending = registry
            .pending_creates
            .get_mut(&self.root)
            .expect("an outstanding reservation has a pending create");
        pending.remove(&name);
        if pending.is_empty() {
            registry.pending_creates.remove(&self.root);
        }
    }
}
impl Drop for CreateReservation {
    fn drop(&mut self) {
        if self.name.is_some()
            && let Some(manager) = self.manager.upgrade()
            && let Ok(mut registry) = manager.state.lock()
        {
            self.release(&mut registry);
        }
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
        self: &Arc<Self>,
        port: &dyn TurnPort,
        name: &str,
        allow_delegation: Option<bool>,
    ) -> Result<CreateReservation, Fault> {
        let limit = port.max_active_team_members()?;
        let source = &port.source().session;
        let mut registry = self.state.lock().expect("scope registry poisoned");
        let scope = registry
            .member_scope(source)
            .or_else(|| registry.roots.get(source).cloned());
        let root = scope.as_ref().map_or(source, |scope| &scope.root);
        if let Some(scope) = &scope {
            scope.ensure_open()?;
        }
        let members = scope
            .as_ref()
            .map(|scope| scope.members.lock().expect("scope members poisoned"));
        delegation_depth(
            root,
            source,
            members.as_ref().and_then(|members| members.get(source)),
            allow_delegation,
        )?;
        let active_count =
            registry.pending_count(root) + members.as_deref().map_or(0, HashMap::len);
        if let Err(fault) = registry.check_admission(root, members.as_deref(), Some(name), limit) {
            let root = root.clone();
            drop(members);
            drop(registry);
            if fault.kind() == Some(FaultKind::SessionBusy) {
                crate::diagnostics::delegation_capacity_rejected(
                    port.source(),
                    &root,
                    Some(name),
                    active_count,
                    limit.get(),
                    &fault,
                );
            }
            return Err(fault);
        }
        registry
            .pending_creates
            .entry(root.clone())
            .or_default()
            .insert(name.to_owned());
        Ok(CreateReservation {
            manager: Arc::downgrade(self),
            root: root.clone(),
            name: Some(name.to_owned()),
        })
    }

    async fn scope(
        self: &Arc<Self>,
        port: &Arc<dyn TurnPort>,
        reserved_root: Option<&SessionRef>,
    ) -> Result<Arc<Scope>, Fault> {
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
            let existing = registry
                .member_scope(&source.session)
                .or_else(|| registry.roots.get(&source.session).cloned());
            let root = existing
                .as_ref()
                .map_or(&source.session, |scope| &scope.root);
            if reserved_root.is_some_and(|reserved| reserved != root) {
                return Err(Fault::new(
                    FaultKind::SessionOwnershipMismatch,
                    "caller delegation changed before task acceptance",
                ));
            }
            if let Some(scope) = existing {
                scope
            } else {
                let scope = Arc::new(Scope {
                    root: source.session.clone(),
                    manager: Arc::downgrade(self),
                    closing: CancellationToken::new(),
                    permit: OnceCell::new(),
                    members: Mutex::new(HashMap::new()),
                    settled: Mutex::new(VecDeque::new()),
                    settled_seq: AtomicU64::new(0),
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
                check_append(start.as_ref(), &member)?;
                member
            }
            (None, None) => {
                self.touch_retained(&target);
                return port.send(SendMessage::new(input, target)).await;
            }
            (None, Some(mut start)) => {
                let scope = self
                    .scope(&port, start.reservation.as_ref().map(|r| &r.root))
                    .await?;
                let source = port.source();
                let limit = start
                    .reservation
                    .is_none()
                    .then(|| port.max_active_team_members())
                    .transpose()?;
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
                    let members = scope.members.lock().expect("scope members poisoned");
                    let registered = Arc::clone(members.get(&target).expect("registered member"));
                    check_append(Some(&start), &registered)?;
                    registered
                } else {
                    let mut members = scope.members.lock().expect("scope members poisoned");
                    let depth = delegation_depth(
                        &scope.root,
                        &source.session,
                        members.get(&source.session),
                        start.allow_delegation,
                    )?;
                    if let Some(mut reservation) = start.reservation.take() {
                        // Convert the held slot under the same registry lock.
                        reservation.release(&mut registry);
                    } else {
                        let limit = limit.expect("unreserved start has a sampled limit");
                        let active_count = registry.pending_count(&scope.root) + members.len();
                        if let Err(fault) = registry.check_admission(
                            &scope.root,
                            Some(&members),
                            start.name.as_deref(),
                            limit,
                        ) {
                            let root = scope.root.clone();
                            let name = start.name.clone();
                            drop(members);
                            drop(registry);
                            if fault.kind() == Some(FaultKind::SessionBusy) {
                                crate::diagnostics::delegation_capacity_rejected(
                                    source,
                                    &root,
                                    name.as_deref(),
                                    active_count,
                                    limit.get(),
                                    &fault,
                                );
                            }
                            return Err(fault);
                        }
                    }
                    registry
                        .retained_temporary
                        .retain(|entry| entry.session != target);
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
                        depth,
                        started_at: Instant::now(),
                        started_at_ms: now_unix_ms(),
                        allow_delegation: start.allow_delegation == Some(true),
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
                    registry.members.insert(target, Arc::downgrade(&scope));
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
            let first_accept = !member.accepted.swap(true, Ordering::AcqRel);
            // If this Session was previously settled in this scope, clear its
            // old settled receipt now that the new delegated run is accepted so
            // team inspection reports it solely in its active state.
            let was_settled = {
                let mut settled = scope.settled.lock().expect("scope settled poisoned");
                let before = settled.len();
                settled.retain(|item| {
                    !(item.agent_id == member.registration.child.agent_id
                        && item.session_id == member.registration.child.session_id)
                });
                settled.len() < before
            };
            if first_accept {
                let active_members = scope.members.lock().expect("scope members poisoned").len();
                if was_settled {
                    crate::diagnostics::delegation_continued(
                        &member.registration,
                        member.depth,
                        active_members,
                    );
                } else {
                    crate::diagnostics::delegation_started(
                        &member.registration,
                        member.depth,
                        member.allow_delegation,
                        active_members,
                    );
                }
            }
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
        let host_id = port.source().host_id.clone();
        let host_incarnation = port.source().host_incarnation.clone();
        runtime.spawn(async move {
            // The root owner invokes the registered cleanup hook once. A failed
            // close is not immediately retried by a second adapter cleanup pass.
            if let Some(permit) = scope.permit.get()
                && let Err(fault) = permit.close_root(operation.clone()).await
            {
                crate::diagnostics::delegation_scope_close_failed(
                    &host_id,
                    &host_incarnation,
                    &scope.root,
                    &operation,
                    &fault,
                );
            }
        });
        Ok(ScopeCloseAccepted {
            operation_id,
            accepted: true,
        })
    }

    /// Turn-static snapshot of an active delegated member's immutable identity
    /// and delegation grant for System prompt injection.
    pub fn member_prompt_snapshot(&self, caller: &SessionRef) -> Option<MemberPromptSnapshot> {
        let scope = {
            let registry = self.state.lock().expect("scope registry poisoned");
            registry.member_scope(caller)?
        };
        let members = scope.members.lock().expect("scope members poisoned");
        let self_member = members.get(caller)?;
        let self_name = self_member
            .registration
            .name
            .clone()
            .unwrap_or_else(|| caller.session_id.as_str().to_owned());
        Some(MemberPromptSnapshot {
            self_member: self_name,
            parent: self_member.registration.parent.clone(),
            root: scope.root.clone(),
            allow_delegation: self_member.allow_delegation,
        })
    }

    /// Resolves and enforces delegation-scope send routing (`H7`):
    /// - Delegated children may use `kind:parent` to target their exact direct parent.
    /// - Both parents and delegated members may use `kind:member` within their scope,
    ///   regardless of whether the member is currently active or already settled
    ///   (only its original direct parent continues a settled member as a new
    ///   delegated run; peers send ordinary messages without changing ownership).
    /// - Delegated children cannot send outside their scope.
    pub(crate) fn resolve_send_target(
        &self,
        caller: &SessionRef,
        target: SendTarget,
        delegate: bool,
    ) -> Result<ResolvedSendTarget, Fault> {
        let registry = self.state.lock().expect("scope registry poisoned");
        let caller_scope = registry.member_scope(caller);
        let scope_for_member = caller_scope
            .clone()
            .or_else(|| registry.roots.get(caller).cloned());
        if let SendTarget::Member { member } = target {
            let Some(scope) = scope_for_member else {
                return Err(invalid(
                    "no active delegation scope; create a delegated member first",
                ));
            };
            scope.ensure_open()?;
            let members = scope.members.lock().expect("scope members poisoned");
            if let Some(found) = members
                .values()
                .find(|entry| entry.registration.name.as_deref() == Some(member.as_str()))
            {
                if found.registration.child == *caller {
                    return Err(invalid("cannot send a message to yourself"));
                }
                if found.finishing.load(Ordering::Acquire) || found.settled.load(Ordering::Acquire)
                {
                    return Err(Fault::new(
                        FaultKind::SessionBusy,
                        format!(
                            "target member '{member}' is finishing its current handoff; retry momentarily"
                        ),
                    ));
                }
                return Ok(ResolvedSendTarget::Message(MessageTarget::Session {
                    agent_id: found.registration.child.agent_id.clone(),
                    session_id: found.registration.child.session_id.clone(),
                }));
            }
            let settled = scope.settled.lock().expect("scope settled poisoned");
            if let Some(found) = settled
                .iter()
                .rev()
                .find(|entry| entry.member.as_deref() == Some(member.as_str()))
            {
                if found.agent_id == caller.agent_id && found.session_id == caller.session_id {
                    return Err(invalid("cannot send a message to yourself"));
                }
                if found.ephemeral_released || found.lifecycle != "open" {
                    return Err(invalid(format!(
                        "target member '{member}' session was already released or closed and cannot continue; create a new member instead"
                    )));
                }
                let target = SessionRef {
                    agent_id: found.agent_id.clone(),
                    session_id: found.session_id.clone(),
                };
                if registry.roots.contains_key(&target)
                    || registry
                        .member_scope(&target)
                        .is_some_and(|current| !Arc::ptr_eq(&current, &scope))
                {
                    return Err(Fault::new(
                        FaultKind::SessionOwnershipMismatch,
                        "target member now belongs to another delegation scope",
                    ));
                }
                return if found.parent_session_id == caller.session_id {
                    Ok(ResolvedSendTarget::ContinueMember {
                        target,
                        member: found.member.clone().unwrap_or(member),
                        temporary: found.temporary,
                    })
                } else {
                    Ok(ResolvedSendTarget::Message(target.into()))
                };
            }
            let known = known_member_names(&members, &settled);
            return Err(unknown_scope_member_fault(&known));
        }
        if matches!(target, SendTarget::Children) {
            return Err(invalid(
                "kind:children broadcast is handled via active_direct_children",
            ));
        }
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
                    Ok(ResolvedSendTarget::Message(MessageTarget::Session {
                        agent_id: parent.agent_id,
                        session_id: parent.session_id,
                    }))
                }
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
                                "delegated sessions cannot send outside their delegation scope; use kind:parent, kind:member, or a session within this scope",
                            ));
                        }
                    }
                    Ok(ResolvedSendTarget::Message(MessageTarget::Session {
                        agent_id,
                        session_id,
                    }))
                }
                SendTarget::Member { .. } | SendTarget::Children => unreachable!(),
            }
        } else {
            match target {
                SendTarget::Parent => Err(invalid(
                    "kind:parent is only valid inside a delegated child session",
                )),
                SendTarget::Session {
                    agent_id,
                    session_id,
                } => Ok(ResolvedSendTarget::Message(MessageTarget::Session {
                    agent_id,
                    session_id,
                })),
                SendTarget::Member { .. } | SendTarget::Children => unreachable!(),
            }
        }
    }

    /// Returns all currently active direct children owned by `caller` in deterministic order.
    pub(crate) fn active_direct_children(
        &self,
        caller: &SessionRef,
    ) -> Result<Vec<(String, SessionRef)>, Fault> {
        let scope = {
            let registry = self.state.lock().expect("scope registry poisoned");
            registry
                .member_scope(caller)
                .or_else(|| registry.roots.get(caller).cloned())
        };
        let Some(scope) = scope else {
            return Err(invalid("caller has no active direct children to send to"));
        };
        scope.ensure_open()?;
        let members = scope.members.lock().expect("scope members poisoned");
        let mut children: Vec<_> = members
            .values()
            .filter(|entry| {
                entry.registration.parent == *caller
                    && !entry.finishing.load(Ordering::Acquire)
                    && !entry.settled.load(Ordering::Acquire)
            })
            .collect();
        if children.is_empty() {
            return Err(invalid("caller has no active direct children to send to"));
        }
        children.sort_by(|left, right| {
            (
                left.started_at_ms,
                left.registration.name.as_deref().unwrap_or(""),
                left.registration.child.session_id.as_str(),
            )
                .cmp(&(
                    right.started_at_ms,
                    right.registration.name.as_deref().unwrap_or(""),
                    right.registration.child.session_id.as_str(),
                ))
        });
        Ok(children
            .into_iter()
            .map(|entry| {
                let handle = entry
                    .registration
                    .name
                    .clone()
                    .unwrap_or_else(|| entry.registration.child.session_id.as_str().to_owned());
                (handle, entry.registration.child.clone())
            })
            .collect())
    }

    /// Resolves `kind:parent` for `inspect` inside a delegated child Session.
    pub(crate) fn resolve_parent_session(&self, caller: &SessionRef) -> Result<SessionRef, Fault> {
        let scope = {
            let registry = self.state.lock().expect("scope registry poisoned");
            registry.member_scope(caller)
        };
        let Some(scope) = scope else {
            return Err(invalid(
                "kind:parent is only valid inside a delegated child session",
            ));
        };
        let members = scope.members.lock().expect("scope members poisoned");
        members
            .get(caller)
            .map(|member| member.registration.parent.clone())
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionOwnershipMismatch,
                    "caller no longer belongs to this delegation scope",
                )
            })
    }

    /// Resolves `kind:member` for `inspect` within the caller's delegation scope,
    /// preferring active members and falling back to the latest settled receipt.
    pub(crate) fn resolve_member_for_inspect(
        &self,
        caller: &SessionRef,
        member_name: &str,
    ) -> Result<MemberInspectTarget, Fault> {
        let scope = {
            let registry = self.state.lock().expect("scope registry poisoned");
            registry
                .member_scope(caller)
                .or_else(|| registry.roots.get(caller).cloned())
        };
        let Some(scope) = scope else {
            return Err(invalid("no delegation scope exists for this session"));
        };
        let members = scope.members.lock().expect("scope members poisoned");
        if let Some(found) = members
            .values()
            .find(|entry| entry.registration.name.as_deref() == Some(member_name))
        {
            return Ok(MemberInspectTarget::Active(
                found.registration.child.clone(),
            ));
        }
        let settled = scope.settled.lock().expect("scope settled poisoned");
        if let Some(found) = settled
            .iter()
            .rev()
            .find(|entry| entry.member.as_deref() == Some(member_name))
        {
            return Ok(MemberInspectTarget::Settled(found.clone()));
        }
        let known = known_member_names(&members, &settled);
        Err(unknown_scope_member_fault(&known))
    }

    /// Resolves and validates `wait` selectors (`members` or `targets`) against the
    /// caller's delegation scope before polling input so a pending steer cannot hide
    /// an invalid or self-referential wait. Both selectors share the exact same scope
    /// membership check: active members are watched, confirmed settled members return
    /// Resolves and validates explicit `wait` member handles against the caller's
    /// delegation scope before blocking. Unknown, cross-scope, root, or self
    /// targets are rejected instead of being misreported as settled.
    pub(crate) fn resolve_wait(
        &self,
        caller: &SessionRef,
        member_names: Option<&[String]>,
    ) -> Result<Option<Vec<SessionRef>>, Fault> {
        let Some(member_names) = member_names else {
            return Ok(None);
        };
        let scope = {
            let registry = self.state.lock().expect("scope registry poisoned");
            registry
                .member_scope(caller)
                .or_else(|| registry.roots.get(caller).cloned())
        };
        let Some(scope) = scope else {
            return Err(invalid("no delegation scope exists for this session"));
        };
        let members = scope.members.lock().expect("scope members poisoned");
        let settled = scope.settled.lock().expect("scope settled poisoned");
        let mut resolved = Vec::with_capacity(member_names.len());
        for name in member_names {
            let target = members
                .values()
                .find(|entry| entry.registration.name.as_deref() == Some(name.as_str()))
                .map(|entry| entry.registration.child.clone())
                .or_else(|| {
                    settled
                        .iter()
                        .rev()
                        .find(|entry| entry.member.as_deref() == Some(name.as_str()))
                        .map(|entry| SessionRef {
                            agent_id: entry.agent_id.clone(),
                            session_id: entry.session_id.clone(),
                        })
                });
            let Some(target) = target else {
                let known = known_member_names(&members, &settled);
                return Err(unknown_scope_member_fault(&known));
            };
            if &target == caller {
                return Err(invalid("wait targets must not include the calling session"));
            }
            if !resolved.contains(&target) {
                resolved.push(target);
            }
        }
        Ok(Some(resolved))
    }

    pub(crate) fn is_root(&self, caller: &SessionRef) -> bool {
        self.state
            .lock()
            .expect("scope registry poisoned")
            .roots
            .contains_key(caller)
    }

    /// Resolves a `control` `SessionSelector` (`{ member }` or `{ agent_id, session_id }`).
    pub(crate) fn resolve_session_selector(
        &self,
        caller: &SessionRef,
        selector: SessionSelector,
    ) -> Result<SessionRef, Fault> {
        match selector {
            SessionSelector::Session(target) => Ok(target),
            SessionSelector::Member { member } => {
                match self.resolve_member_for_inspect(caller, &member)? {
                    MemberInspectTarget::Active(target) => Ok(target),
                    MemberInspectTarget::Settled(settled) => Ok(SessionRef {
                        agent_id: settled.agent_id,
                        session_id: settled.session_id,
                    }),
                }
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

    /// Marks a retained settled member as explicitly closed after `control(close_session)`.
    pub(crate) fn mark_session_closed(&self, caller: &SessionRef, target: &SessionRef) {
        let scope = {
            let registry = self.state.lock().expect("scope registry poisoned");
            registry
                .member_scope(caller)
                .or_else(|| registry.roots.get(caller).cloned())
        };
        if let Some(scope) = scope {
            let mut settled = scope.settled.lock().expect("scope settled poisoned");
            for item in settled.iter_mut() {
                if item.agent_id == target.agent_id && item.session_id == target.session_id {
                    item.lifecycle = "closed";
                    item.ephemeral_released = false;
                }
            }
        }
    }

    /// Reports the unified lifecycle status (`state`, `last_outcome`, `can_send`)
    /// of `target` (root or delegated member) within `caller`'s collaboration scope.
    pub(crate) fn member_status(
        &self,
        caller: &SessionRef,
        target: &SessionRef,
        port: &dyn TurnPort,
    ) -> Option<MemberStatusSummary> {
        let scope = {
            let registry = self.state.lock().expect("scope registry poisoned");
            registry
                .member_scope(caller)
                .or_else(|| registry.roots.get(caller).cloned())?
        };
        if target == &scope.root {
            let rt = port.session_runtime_status(target).ok().flatten();
            let state = rt.map_or("idle", |rt| rt.status.as_str());
            return Some(MemberStatusSummary {
                state,
                last_outcome: rt
                    .and_then(|rt| rt.last_outcome)
                    .map(|o| turn_outcome_str(o).to_owned()),
                can_send: can_send_for_state(state),
            });
        }
        let active = {
            let members = scope.members.lock().expect("scope members poisoned");
            members.get(target).cloned()
        };
        if let Some(member) = active {
            let rt = port.session_runtime_status(target).ok().flatten();
            let state = if member.finishing.load(Ordering::Acquire) {
                "finishing"
            } else if !member.accepted.load(Ordering::Acquire) {
                "starting"
            } else if let Some(rt) = rt {
                rt.status.as_str()
            } else {
                "running"
            };
            return Some(MemberStatusSummary {
                state,
                last_outcome: rt
                    .and_then(|rt| rt.last_outcome)
                    .map(|o| turn_outcome_str(o).to_owned()),
                can_send: can_send_for_state(state),
            });
        }
        let settled = scope.settled.lock().expect("scope settled poisoned");
        settled
            .iter()
            .rev()
            .find(|item| item.agent_id == target.agent_id && item.session_id == target.session_id)
            .map(|item| {
                let rt = (!item.ephemeral_released && item.lifecycle == "open")
                    .then(|| port.session_runtime_status(target).ok().flatten())
                    .flatten();
                settled_member_status(item, rt)
            })
    }

    /// Compact batch overview of all delegated children in the caller's scope (`H3`),
    /// without reading any session history bodies.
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
                "running_count": 0,
                "idle_count": 0,
                "closed_count": 0,
                "members": [],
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
        let active_refs: HashSet<(AgentId, SessionId)> = active_members
            .iter()
            .map(|m| {
                (
                    m.registration.child.agent_id.clone(),
                    m.registration.child.session_id.clone(),
                )
            })
            .collect();
        let settled_members: Vec<SettledMember> = scope
            .settled
            .lock()
            .expect("scope settled poisoned")
            .iter()
            .filter(|entry| {
                !active_refs.contains(&(entry.agent_id.clone(), entry.session_id.clone()))
            })
            .cloned()
            .collect();
        let (members, counts) = project_scope_members(
            &scope.root,
            caller,
            &active_members,
            &settled_members,
            port,
            &available_agent_lookup(port),
            false,
        );
        serde_json::json!({
            "scope_root": scope.root,
            "running_count": counts.running,
            "idle_count": counts.idle,
            "closed_count": counts.closed,
            "members": members,
        })
    }

    /// Complete live collaboration-scope snapshot for `inspect({ target: { kind: "team" } })`,
    /// unifying root and all delegated members under the same lifecycle (`state`,
    /// `last_outcome`, `can_send`, `pending_inbox`) together with live `available_agents`
    /// and mandatory `available_models`. Calling this appends a normal `ToolResult` at
    /// the tail and never perturbs the static System prompt prefix.
    pub(crate) fn team_summary(
        &self,
        caller: &SessionRef,
        port: &dyn TurnPort,
    ) -> Result<serde_json::Value, Fault> {
        let available_agents = port.available_agents().unwrap_or_default();
        let available_models = port.available_models().unwrap_or_default();
        let agents: HashMap<AgentId, String> = available_agents
            .iter()
            .map(|entry| (entry.agent_id.clone(), entry.agent.clone()))
            .collect();
        let agent_name = |agent_id: &AgentId| -> String {
            agents
                .get(agent_id)
                .cloned()
                .unwrap_or_else(|| agent_id.to_string())
        };
        let limit = port.max_active_team_members()?;
        let (scope, mut active_members, used) = {
            let registry = self.state.lock().expect("scope registry poisoned");
            let scope = registry
                .member_scope(caller)
                .or_else(|| registry.roots.get(caller).cloned());
            let active_members: Vec<_> = scope
                .as_ref()
                .map(|scope| {
                    scope
                        .members
                        .lock()
                        .expect("scope members poisoned")
                        .values()
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();
            let root = scope.as_ref().map_or(caller, |scope| &scope.root);
            let used = registry.pending_count(root) + active_members.len();
            (scope, active_members, used)
        };
        let capacity = serde_json::json!({"used": used, "limit": limit.get()});
        let Some(scope) = scope else {
            let root_entry =
                project_root_member(caller, caller, &agent_name(&caller.agent_id), port);
            let counts = ScopeCounts::from_members(std::slice::from_ref(&root_entry));
            let self_obj = project_member_context(&root_entry, true);
            return Ok(serde_json::json!({
                "kind": "team.inspect",
                "host_id": port.source().host_id,
                "scope_root": caller,
                "delegation_capacity": capacity,
                "self": self_obj,
                "parent": serde_json::Value::Null,
                "running_count": counts.running,
                "idle_count": counts.idle,
                "closed_count": counts.closed,
                "members": [root_entry],
                "available_agents": available_agents,
                "available_models": available_models,
            }));
        };
        active_members.sort_by_key(|m| (m.depth, m.started_at_ms));
        let active_refs: HashSet<(AgentId, SessionId)> = active_members
            .iter()
            .map(|m| {
                (
                    m.registration.child.agent_id.clone(),
                    m.registration.child.session_id.clone(),
                )
            })
            .collect();
        let settled_members: Vec<SettledMember> = scope
            .settled
            .lock()
            .expect("scope settled poisoned")
            .iter()
            .filter(|entry| {
                !active_refs.contains(&(entry.agent_id.clone(), entry.session_id.clone()))
            })
            .cloned()
            .collect();
        let (members, counts) = project_scope_members(
            &scope.root,
            caller,
            &active_members,
            &settled_members,
            port,
            &agents,
            true,
        );
        let caller_index = active_members
            .iter()
            .position(|m| &m.registration.child == caller);
        let self_obj = project_member_context(&members[caller_index.map_or(0, |i| i + 1)], true);
        let parent_obj = if let Some(index) = caller_index {
            let parent = &active_members[index].registration.parent;
            if let Some(entry) = members.iter().find(|entry| {
                entry["agent_id"] == parent.agent_id.as_str()
                    && entry["session_id"] == parent.session_id.as_str()
            }) {
                project_member_context(entry, false)
            } else {
                // The bounded settled receipt can expire while descendants are
                // still working. Read the parent owner, not an invented role.
                let mut entry =
                    project_root_member(parent, caller, &agent_name(&parent.agent_id), port);
                entry["member"] = serde_json::json!(parent.session_id);
                project_member_context(&entry, false)
            }
        } else {
            serde_json::Value::Null
        };
        Ok(serde_json::json!({
            "kind": "team.inspect",
            "host_id": port.source().host_id,
            "scope_root": scope.root,
            "delegation_capacity": capacity,
            "self": self_obj,
            "parent": parent_obj,
            "running_count": counts.running,
            "idle_count": counts.idle,
            "closed_count": counts.closed,
            "members": members,
            "available_agents": available_agents,
            "available_models": available_models,
        }))
    }

    /// Renders a compact `<current-team>` runtime block listing every delegated
    /// subagent in the caller's collaboration scope (regardless of `running`,
    /// `idle`, or `closed` state). Returns `None` until at least one subagent
    /// exists in the scope so single-agent sessions pay zero overhead.
    pub fn render_current_team_block(
        &self,
        caller: &SessionRef,
        port: &dyn TurnPort,
    ) -> Option<String> {
        let limit = port.max_active_team_members().ok()?;
        let (scope, mut active_members, used) = {
            let registry = self.state.lock().expect("scope registry poisoned");
            let scope = registry
                .member_scope(caller)
                .or_else(|| registry.roots.get(caller).cloned())?;
            let active_members: Vec<_> = scope
                .members
                .lock()
                .expect("scope members poisoned")
                .values()
                .cloned()
                .collect();
            let used = registry.pending_count(&scope.root) + active_members.len();
            (scope, active_members, used)
        };
        active_members.sort_by_key(|m| (m.depth, m.started_at_ms));
        let active_refs: HashSet<(AgentId, SessionId)> = active_members
            .iter()
            .map(|m| {
                (
                    m.registration.child.agent_id.clone(),
                    m.registration.child.session_id.clone(),
                )
            })
            .collect();
        let settled_members: Vec<SettledMember> = scope
            .settled
            .lock()
            .expect("scope settled poisoned")
            .iter()
            .filter(|entry| {
                !active_refs.contains(&(entry.agent_id.clone(), entry.session_id.clone()))
            })
            .cloned()
            .collect();
        if active_members.is_empty() && settled_members.is_empty() {
            return None;
        }
        let agents = available_agent_lookup(port);
        let (members, _) = project_scope_members(
            &scope.root,
            caller,
            &active_members,
            &settled_members,
            port,
            &agents,
            true,
        );
        // `members[0]` is the scope root; emit all delegated subagents (index 1..)
        // regardless of state so both root and child members observe the full team.
        let subagents = members.get(1..).unwrap_or(&[]);
        if subagents.is_empty() {
            return None;
        }
        let counts = ScopeCounts::from_members(subagents);
        let mut lines = Vec::with_capacity(subagents.len() + 3);
        lines.push("<current-team>".to_owned());
        lines.push(format!(
            "capacity: {used}/{} (running={}, idle={}, closed={})",
            limit.get(),
            counts.running,
            counts.idle,
            counts.closed
        ));
        for entry in subagents {
            let member = entry["member"].as_str().unwrap_or("unknown");
            let agent = entry["agent"].as_str().unwrap_or("unknown");
            let state = entry["state"].as_str().unwrap_or("unknown");
            let parent = entry["parent_member"].as_str().unwrap_or("root");
            let can_send = entry["can_send"].as_bool().unwrap_or(false);
            let mut parts = vec![
                format!("- {member}"),
                format!("agent={agent}"),
                format!("state={state}"),
            ];
            if let Some(outcome) = entry["last_outcome"].as_str() {
                parts.push(format!("last_outcome={outcome}"));
            }
            parts.push(format!("parent={parent}"));
            parts.push(format!("can_send={can_send}"));
            if entry["self"].as_bool() == Some(true) {
                parts.push("self=true".to_owned());
            }
            let steer = entry["pending_inbox"]["steer"].as_u64().unwrap_or(0);
            let follow_up = entry["pending_inbox"]["follow_up"].as_u64().unwrap_or(0);
            if steer > 0 || follow_up > 0 {
                parts.push(format!("pending_inbox=steer:{steer},follow_up:{follow_up}"));
            }
            lines.push(parts.join(" | "));
        }
        lines.push("</current-team>".to_owned());
        Some(lines.join("\n"))
    }

    /// Waits for watched delegated members in the caller's scope (`H10`).
    /// Returns `"all_settled"` when every watched member (or the root's whole
    /// scope) has settled, or `"child_settled"` as soon as any previously
    /// running watched member finishes.
    pub(crate) async fn wait_children(
        &self,
        caller: &SessionRef,
        targets: Option<&[SessionRef]>,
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
        let initial_settled_seq = scope.settled_seq.load(Ordering::Acquire);
        let initially_running: Vec<SessionRef> = targets
            .map(|list| {
                let members = scope.members.lock().expect("scope members poisoned");
                list.iter()
                    .filter(|t| members.contains_key(*t))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        loop {
            let notified = scope.state_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let done_status = {
                let members = scope.members.lock().expect("scope members poisoned");
                match targets {
                    Some(list) => {
                        if list.iter().all(|t| !members.contains_key(t)) {
                            Some("all_settled")
                        } else if scope.settled_seq.load(Ordering::Acquire) > initial_settled_seq
                            && initially_running.iter().any(|t| !members.contains_key(t))
                        {
                            Some("child_settled")
                        } else {
                            None
                        }
                    }
                    None => {
                        if members.is_empty() {
                            Some("all_settled")
                        } else if scope.settled_seq.load(Ordering::Acquire) > initial_settled_seq {
                            Some("child_settled")
                        } else {
                            None
                        }
                    }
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
                host_id: member.registration.host_id.clone(),
                host_incarnation: member.registration.host_incarnation.clone(),
                session: member.registration.child.clone(),
                parent_session_id: member.registration.parent.session_id.clone(),
                name: member.registration.name.clone(),
                depth: member.depth,
                scope: member.scope.clone(),
                permit,
                evicted_for_lru: false,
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
                    if let Some(mut evicted) = registry.retained_temporary.remove(index) {
                        evicted.evicted_for_lru = true;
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
        self.settled_seq.fetch_add(1, Ordering::Release);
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
        let receipt = self.settled_receipt(&completion, delivered, scope_closed);
        let settled_outcome = receipt.outcome.clone();
        if let Some(scope) = self.scope.upgrade() {
            scope.record_settled(receipt);
        }
        let retain = (!scope_closed && self.registration.temporary && outcome.is_ok())
            .then(|| self.permit.get().cloned())
            .flatten();
        let fault = outcome.as_ref().err().cloned();
        let evicted = self.finish_with_retention(outcome, retain);
        crate::diagnostics::delegation_settled(
            &self.registration,
            self.depth,
            &settled_outcome,
            delivered,
            scope_closed,
            u64::try_from(self.started_at.elapsed().as_millis()).ok(),
            fault.as_ref(),
        );
        let retained_limit = self
            .scope
            .upgrade()
            .and_then(|scope| scope.manager.upgrade())
            .map_or(MAX_RETAINED_TEMPORARY_CHILDREN, |manager| {
                manager.retained_temporary_limit
            });
        for entry in evicted {
            let closed_ok = match OperationId::new() {
                Ok(operation) => entry.permit.close(operation).await.is_ok(),
                Err(_) => false,
            };
            if closed_ok && let Some(scope) = entry.scope.upgrade() {
                scope.mark_settled_released(&entry.session);
            }
            if entry.evicted_for_lru {
                crate::diagnostics::delegation_memory_evicted(
                    &entry.host_id,
                    &entry.host_incarnation,
                    &entry.session,
                    &entry.parent_session_id,
                    entry.name.as_deref(),
                    retained_limit,
                    closed_ok,
                );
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
            member: self.registration.name.clone(),
            name: self.registration.name.clone(),
            depth: self.depth,
            temporary: self.registration.temporary,
            ephemeral_released: false,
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
fn registered_member_names(members: &HashMap<SessionRef, Arc<Member>>) -> Vec<String> {
    let mut names: Vec<String> = members
        .values()
        .filter_map(|entry| entry.registration.name.clone())
        .collect();
    names.sort();
    names.dedup();
    names
}
fn known_member_names(
    members: &HashMap<SessionRef, Arc<Member>>,
    settled: &VecDeque<SettledMember>,
) -> Vec<String> {
    let mut names: Vec<String> = members
        .values()
        .filter_map(|entry| entry.registration.name.clone())
        .chain(settled.iter().filter_map(|entry| entry.member.clone()))
        .collect();
    names.sort();
    names.dedup();
    names
}
fn duplicate_member_fault(active: &[String]) -> Fault {
    if active.is_empty() {
        invalid(
            "member name is already reserved or active in this delegation scope; choose a unique member name",
        )
    } else {
        invalid(format!(
            "member name is already active in this delegation scope (active members: {}); choose a unique member name",
            active.join(", ")
        ))
    }
}
fn unknown_scope_member_fault(known: &[String]) -> Fault {
    if known.is_empty() {
        invalid("target member does not exist in this delegation scope (no named members in scope)")
    } else {
        invalid(format!(
            "target member does not exist in this delegation scope (known members: {})",
            known.join(", ")
        ))
    }
}
fn check_append(start: Option<&DelegationStart>, existing: &Member) -> Result<(), Fault> {
    if start.is_some_and(|start| start.allow_delegation.is_some()) {
        return Err(invalid(
            "delegation grant fields cannot change an existing relationship",
        ));
    }
    if let Some(requested_name) = start.and_then(|start| start.name.as_deref())
        && existing.registration.name.as_deref() != Some(requested_name)
    {
        return Err(invalid(
            "cannot rename an existing delegated member on append",
        ));
    }
    Ok(())
}
fn delegation_depth(
    root: &SessionRef,
    caller: &SessionRef,
    parent: Option<&Arc<Member>>,
    grant: Option<bool>,
) -> Result<usize, Fault> {
    if let Some(parent) = parent {
        if grant == Some(true) {
            return Err(invalid("only a root Session can grant delegation"));
        }
        if !parent.allow_delegation {
            return Err(invalid(
                "this delegated Session is not allowed to start new delegated work",
            ));
        }
        Ok(parent.depth + 1)
    } else if caller == root {
        Ok(1)
    } else {
        Err(Fault::new(
            FaultKind::SessionOwnershipMismatch,
            "caller no longer belongs to this delegation scope",
        ))
    }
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
fn available_agent_lookup(port: &dyn TurnPort) -> HashMap<AgentId, String> {
    port.available_agents()
        .unwrap_or_default()
        .into_iter()
        .map(|entry| (entry.agent_id, entry.agent))
        .collect()
}

fn scope_member_name_map(
    root: &SessionRef,
    active: &[Arc<Member>],
    settled: &[SettledMember],
) -> HashMap<SessionId, String> {
    let mut names = HashMap::new();
    names.insert(root.session_id.clone(), "root".to_owned());
    for entry in settled {
        let label = entry
            .member
            .clone()
            .or_else(|| entry.name.clone())
            .unwrap_or_else(|| entry.session_id.as_str().to_owned());
        names.insert(entry.session_id.clone(), label);
    }
    for member in active {
        let label = member
            .registration
            .name
            .clone()
            .unwrap_or_else(|| member.registration.child.session_id.as_str().to_owned());
        names.insert(member.registration.child.session_id.clone(), label);
    }
    names
}

#[derive(Clone, Copy, Default)]
struct ScopeCounts {
    running: usize,
    idle: usize,
    closed: usize,
}

impl ScopeCounts {
    fn from_members(members: &[serde_json::Value]) -> Self {
        let mut counts = Self::default();
        for entry in members {
            match entry.get("state").and_then(|v| v.as_str()) {
                Some("idle") => counts.idle += 1,
                Some("closing" | "closed" | "released") => counts.closed += 1,
                _ => counts.running += 1,
            }
        }
        counts
    }
}

pub(crate) fn settled_member_status(
    entry: &SettledMember,
    runtime: Option<SessionRuntimeStatus>,
) -> MemberStatusSummary {
    let state = if entry.ephemeral_released {
        "released"
    } else if entry.lifecycle != "open" {
        "closed"
    } else if let Some(rt) = runtime {
        rt.status.as_str()
    } else {
        "idle"
    };
    let last_outcome = runtime
        .and_then(|rt| rt.last_outcome)
        .map(|o| turn_outcome_str(o).to_owned())
        .or_else(|| Some(entry.outcome.clone()));
    MemberStatusSummary {
        state,
        last_outcome,
        can_send: can_send_for_state(state),
    }
}

fn project_member_context(entry: &serde_json::Value, include_depth: bool) -> serde_json::Value {
    let mut result = serde_json::json!({
        "member": entry["member"].as_str().or(entry["session_id"].as_str()),
        "agent": entry["agent"],
        "role": entry["role"],
        "state": entry["state"],
        "last_outcome": entry["last_outcome"],
        "can_send": entry["can_send"],
        "agent_id": entry["agent_id"],
        "session_id": entry["session_id"],
    });
    if include_depth {
        result["depth"] = entry["depth"].clone();
    }
    result
}

fn project_root_member(
    root: &SessionRef,
    caller: &SessionRef,
    agent: &str,
    port: &dyn TurnPort,
) -> serde_json::Value {
    let summary = port.session_summary(root).ok().flatten();
    let rt = summary.as_ref().map(SessionRuntimeStatus::from);
    let default_state = if root == caller { "running" } else { "idle" };
    let state = rt.map_or(default_state, |s| s.status.as_str());
    let last_outcome = rt.and_then(|s| s.last_outcome).map(turn_outcome_str);
    let (pending_steer, pending_follow_up) =
        rt.map_or((0, 0), |s| (s.pending_steer, s.pending_follow_up));
    let title = summary
        .as_ref()
        .and_then(|summary| summary.title.as_deref());
    let role = summary.as_ref().map_or("", |summary| summary.role.as_str());
    serde_json::json!({
        "member": "root",
        "agent": agent,
        "role": role,
        "agent_id": root.agent_id,
        "session_id": root.session_id,
        "parent_member": serde_json::Value::Null,
        "parent_session_id": serde_json::Value::Null,
        "name": title.unwrap_or("root"),
        "depth": 0,
        "state": state,
        "last_outcome": last_outcome,
        "can_send": can_send_for_state(state),
        "pending_inbox": {
            "steer": pending_steer,
            "follow_up": pending_follow_up,
        },
    })
}

fn project_scope_members(
    root: &SessionRef,
    caller: &SessionRef,
    active_members: &[Arc<Member>],
    settled_members: &[SettledMember],
    port: &dyn TurnPort,
    agents: &HashMap<AgentId, String>,
    include_root: bool,
) -> (Vec<serde_json::Value>, ScopeCounts) {
    let names = scope_member_name_map(root, active_members, settled_members);
    let agent_name = |agent_id: &AgentId| -> String {
        agents
            .get(agent_id)
            .cloned()
            .unwrap_or_else(|| agent_id.to_string())
    };
    let mut members = Vec::with_capacity(
        usize::from(include_root) + active_members.len() + settled_members.len(),
    );
    if include_root {
        members.push(project_root_member(
            root,
            caller,
            &agent_name(&root.agent_id),
            port,
        ));
    }
    for member in active_members {
        let child = &member.registration.child;
        let summary = port.session_summary(child).ok().flatten();
        let title = summary
            .as_ref()
            .and_then(|summary| summary.title.as_deref());
        let runtime = summary.as_ref().map(SessionRuntimeStatus::from);
        let state = if member.finishing.load(Ordering::Acquire) {
            "finishing"
        } else if !member.accepted.load(Ordering::Acquire) {
            "starting"
        } else if let Some(rt) = runtime {
            rt.status.as_str()
        } else {
            "running"
        };
        let last_outcome = runtime.and_then(|rt| rt.last_outcome).map(turn_outcome_str);
        let (pending_steer, pending_follow_up) =
            runtime.map_or((0, 0), |rt| (rt.pending_steer, rt.pending_follow_up));
        let agent = agent_name(&child.agent_id);
        let role = summary.as_ref().map_or("", |summary| summary.role.as_str());
        let parent_member = names
            .get(&member.registration.parent.session_id)
            .cloned()
            .unwrap_or_else(|| member.registration.parent.session_id.as_str().to_owned());
        members.push(serde_json::json!({
            "member": member.registration.name,
            "agent": agent,
            "role": role,
            "agent_id": child.agent_id,
            "session_id": child.session_id,
            "parent_member": parent_member,
            "parent_session_id": member.registration.parent.session_id,
            "name": member.registration.name.as_deref().or(title),
            "depth": member.depth,
            "temporary": member.registration.temporary,
            "state": state,
            "last_outcome": last_outcome,
            "can_send": can_send_for_state(state),
            "pending_inbox": {
                "steer": pending_steer,
                "follow_up": pending_follow_up,
            },
            "elapsed_ms": member.started_at.elapsed().as_millis() as u64,
        }));
    }
    for entry in settled_members {
        let agent = agent_name(&entry.agent_id);
        let parent_member = names
            .get(&entry.parent_session_id)
            .cloned()
            .unwrap_or_else(|| entry.parent_session_id.as_str().to_owned());
        let child_ref = SessionRef {
            agent_id: entry.agent_id.clone(),
            session_id: entry.session_id.clone(),
        };
        let summary = if entry.ephemeral_released {
            None
        } else {
            port.session_summary(&child_ref).ok().flatten()
        };
        let role = summary.as_ref().map_or("", |summary| summary.role.as_str());
        let runtime = (entry.lifecycle == "open")
            .then(|| summary.as_ref().map(SessionRuntimeStatus::from))
            .flatten();
        let status = settled_member_status(entry, runtime);
        let (pending_steer, pending_follow_up) =
            runtime.map_or((0, 0), |rt| (rt.pending_steer, rt.pending_follow_up));
        let mut value = serde_json::to_value(entry).unwrap_or_else(|_| serde_json::json!({}));
        if let Some(obj) = value.as_object_mut() {
            obj.insert(
                "state".into(),
                serde_json::Value::String(status.state.into()),
            );
            obj.insert(
                "last_outcome".into(),
                status
                    .last_outcome
                    .map(serde_json::Value::String)
                    .unwrap_or(serde_json::Value::Null),
            );
            obj.insert("can_send".into(), serde_json::Value::Bool(status.can_send));
            obj.insert("agent".into(), serde_json::Value::String(agent));
            obj.insert("role".into(), serde_json::Value::String(role.to_owned()));
            obj.insert(
                "parent_member".into(),
                serde_json::Value::String(parent_member),
            );
            obj.insert(
                "pending_inbox".into(),
                serde_json::json!({
                    "steer": pending_steer,
                    "follow_up": pending_follow_up,
                }),
            );
        }
        members.push(value);
    }
    let counts = ScopeCounts::from_members(&members);
    (members, counts)
}

fn notification_text(
    registration: &DelegationRegistration,
    completion: &DelegationCompletion,
) -> Result<String, Fault> {
    use minicore_host_runtime::{HistoryItem, model::AssistantPart};
    // Deliver a structured `<delegation-result ...>` XML envelope with raw
    // Markdown body so the model distinguishes child handoffs from user input
    // without double-escaped JSON.
    let mut header = String::from("<delegation-result");
    if let Some(member) = registration
        .name
        .as_deref()
        .map(str::trim)
        .filter(|member| !member.is_empty())
    {
        header.push_str(" member=\"");
        header.push_str(member);
        header.push('"');
    }
    let last = completion.results.last();
    if let Some(result) = last {
        let outcome = match result.info.outcome {
            Some(TurnOutcome::Completed) => "completed",
            Some(TurnOutcome::Failed) => "failed",
            Some(TurnOutcome::Cancelled) => "cancelled",
            None => "ended",
        };
        header.push_str(" outcome=\"");
        header.push_str(outcome);
        header.push('"');
    } else {
        header.push_str(" status=\"not_executed\"");
    }
    header.push_str(" session=\"");
    header.push_str(registration.child.session_id.as_str());
    header.push_str("\">");

    let mut meta_lines = Vec::new();
    if let Some(fault) = last.and_then(|r| r.info.fault.as_ref()) {
        meta_lines.push(format!("fault: {}", fault.message()));
    }
    if let Some(fault) = last.and_then(|r| r.info.persistence_fault.as_ref()) {
        meta_lines.push(format!("persistence_fault: {}", fault.message()));
    }
    if !completion.discarded_inputs.is_empty() {
        let ids: Vec<&str> = completion
            .discarded_inputs
            .iter()
            .map(MessageId::as_str)
            .collect();
        meta_lines.push(format!("discarded_inputs: {}", ids.join(", ")));
    }

    let mut body_sections: Vec<String> = Vec::new();
    for result in &completion.results {
        let output = result
            .history
            .iter()
            .rev()
            .find_map(|item| match item {
                HistoryItem::Assistant(response) => {
                    let parts: Vec<&str> = response
                        .content
                        .iter()
                        .filter_map(|part| match part {
                            AssistantPart::Text(text) => Some(text.as_ref()),
                            _ => None,
                        })
                        .collect();
                    let joined = parts.join("\n\n");
                    (!joined.trim().is_empty()).then_some(joined)
                }
                _ => None,
            })
            .or_else(|| {
                let partial: String = result
                    .partials
                    .iter()
                    .flat_map(|partial| {
                        partial
                            .partial
                            .content
                            .iter()
                            .filter_map(|part| match part {
                                AssistantPart::Text(text) => Some(text.as_ref()),
                                _ => None,
                            })
                    })
                    .collect();
                (!partial.trim().is_empty()).then(|| format!("{partial}\n\n(partial response)"))
            });
        if let Some(text) = output {
            body_sections.push(text);
        }
    }

    let mut out = header;
    if !meta_lines.is_empty() {
        out.push('\n');
        out.push_str(&meta_lines.join("\n"));
    }
    if !body_sections.is_empty() {
        out.push_str(if meta_lines.is_empty() { "\n" } else { "\n\n" });
        out.push_str(&body_sections.join("\n\n---\n\n"));
    }
    out.push_str("\n</delegation-result>");
    Ok(out)
}
