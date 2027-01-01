//! Trusted capabilities bound to one active public Turn.
//! No capability is decoded from model arguments or persisted history.
use crate::{
    control::{CallerContext, ConnectionRegistry, InternalAuthority},
    session::SessionController,
    *,
};
use minicore_host_protocol::*;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};

/// Factual execution identity supplied by an authenticated Turn capability.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnSource {
    pub host_id: HostId,
    pub host_incarnation: HostIncarnation,
    pub session: SessionRef,
    pub turn: TurnRef,
    /// The delegation claimed by this Turn, if any. Ordinary inputs have no task.
    pub task_message_id: Option<MessageId>,
}

/// Candidate binding supplied to the resource assembler before Session claims input.
#[derive(Clone)]
pub struct PreparedTurnBinding {
    pub(crate) remote_generation: u64,
    pub(crate) snapshot: Option<Arc<crate::configuration::PublishedConfiguration>>,
    pub(crate) generation_lease: Option<crate::extensions::GenerationLease>,
    pub(crate) observers: Option<Arc<crate::ObserveDispatcher>>,
    pub(crate) hooks: Option<Arc<crate::hooks::TurnHooks>>,
    pub(crate) close_routes: Option<Arc<crate::configuration::ExternalCloseRoutes>>,
    capability: TurnCapability,
    cleanup: Arc<Mutex<Option<ToolCleanupHandles>>>,
}
type ToolCleanupHandles = Vec<Arc<dyn crate::TurnToolCleanup>>;

impl PreparedTurnBinding {
    pub(crate) fn for_external_rebind(mut self, generation: u64) -> Self {
        self.remote_generation = generation;
        self.cleanup = Arc::new(Mutex::new(Some(Vec::new())));
        self
    }

    pub(crate) fn take_rebound_cleanup(&self) -> ToolCleanupHandles {
        self.cleanup
            .lock()
            .expect("prepared cleanup mutex poisoned")
            .take()
            .expect("remote rebound handles transferred once")
    }
    /// A resolver may retain the binding after the Turn (including for a
    /// rejected candidate). Only the runner and activation own the generation;
    /// handing its snapshot back to the resolver would also create a cycle.
    pub(crate) fn into_resolver_binding(self) -> Self {
        Self {
            snapshot: None,
            generation_lease: None,
            observers: None,
            hooks: None,
            ..self
        }
    }

    pub(crate) fn new(
        owner: &Arc<SessionController>,
        source: TurnSource,
        access: &Arc<ConnectionRegistry>,
    ) -> Self {
        let authority = Arc::new(TurnAuthority {
            source,
            binding_revision: owner.binding_revision(),
            owner: Arc::downgrade(owner),
            active: AtomicBool::new(false),
            agent_targets: Mutex::default(),
        });
        Self {
            snapshot: None,
            generation_lease: None,
            observers: None,
            hooks: None,
            close_routes: None,
            remote_generation: owner.remote_generation(),
            cleanup: Arc::new(Mutex::new(Some(Vec::new()))),
            capability: TurnCapability {
                access: Arc::downgrade(access),
                authority,
                invocation: None,
            },
        }
    }
    pub fn source(&self) -> &TurnSource {
        self.capability.source()
    }
    pub fn collaboration(&self) -> Result<Arc<CollaborationRegistry>, Fault> {
        self.capability.collaboration()
    }
    pub fn capability(&self) -> TurnCapability {
        self.capability.clone()
    }
    pub fn tool_environment_exclusions(&self) -> Result<ToolEnvironmentExclusions, Fault> {
        Ok(self.capability.host()?.tool_environment_exclusions())
    }
    pub fn register_tool_cleanup(
        &self,
        cleanup: Arc<dyn crate::TurnToolCleanup>,
    ) -> Result<(), Fault> {
        let mut handles = self
            .cleanup
            .lock()
            .expect("prepared cleanup mutex poisoned");
        let list = handles.as_mut().ok_or_else(|| {
            Fault::new(
                FaultKind::SessionConfigInvalid,
                "tool cleanup registration is closed for this Turn binding",
            )
        })?;
        list.push(cleanup);
        Ok(())
    }
    pub(crate) fn activate(&self) -> (ActivationLease, ToolCleanupHandles) {
        let cleanup = self
            .cleanup
            .lock()
            .expect("prepared cleanup mutex poisoned")
            .take()
            .expect("candidate activates only once");
        self.capability
            .authority
            .active
            .store(true, Ordering::SeqCst);
        (
            ActivationLease {
                generation_lease: self.generation_lease.clone(),
                observers: self.observers.clone(),
                authority: Arc::clone(&self.capability.authority),
                hooks: self.hooks.clone(),
                approvals: Arc::default(),
            },
            cleanup,
        )
    }
}

pub(crate) struct ActivationLease {
    pub(crate) generation_lease: Option<crate::extensions::GenerationLease>,
    pub(crate) observers: Option<Arc<crate::ObserveDispatcher>>,
    authority: Arc<TurnAuthority>,
    pub(crate) hooks: Option<Arc<crate::hooks::TurnHooks>>,
    pub(crate) approvals: Arc<tokio::sync::Mutex<()>>,
}
impl ActivationLease {
    pub(crate) fn expire(&self) {
        self.authority.active.store(false, Ordering::SeqCst);
    }
    pub(crate) fn discard_agent_target(&self, call_id: &ToolCallId) {
        self.authority.discard_agent_target(call_id);
    }
}
impl Drop for ActivationLease {
    fn drop(&mut self) {
        self.expire();
        // A resolver can retain its capability after a batch is interrupted.
        self.authority
            .agent_targets
            .lock()
            .expect("agent approval mutex poisoned")
            .clear();
    }
}

pub(crate) struct ResolvedTarget {
    pub(crate) session: SessionRef,
    pub(crate) binding_revision: BindingRevision,
}

/// Frozen before the asynchronous gate, even when policy allows the call.
/// Runtime still owns the decision, cancellation and invocation lifecycle.
pub(crate) enum ApprovedAgentTarget {
    Single(ResolvedTarget),
    Children(Vec<ResolvedTarget>),
    Failed(Fault),
}

struct TurnAuthority {
    source: TurnSource,
    binding_revision: BindingRevision,
    owner: Weak<SessionController>,
    active: AtomicBool,
    agent_targets: Mutex<HashMap<ToolCallId, ApprovedAgentTarget>>,
}
impl TurnAuthority {
    fn take_agent_target(&self, call_id: &ToolCallId) -> Option<ApprovedAgentTarget> {
        self.agent_targets
            .lock()
            .expect("agent approval mutex poisoned")
            .remove(call_id)
    }
    pub(crate) fn discard_agent_target(&self, call_id: &ToolCallId) {
        let _ = self.take_agent_target(call_id);
    }
}
impl InternalAuthority for TurnAuthority {
    fn check(&self) -> Result<(), Fault> {
        if self.active.load(Ordering::SeqCst)
            && self
                .owner
                .upgrade()
                .is_some_and(|owner| owner.published_binding_revision() == self.binding_revision)
        {
            Ok(())
        } else {
            Err(inactive())
        }
    }
    fn source(&self) -> MessageSource {
        MessageSource::agent(self.source.session.clone())
    }
}

/// Ordinary tool operations always recheck this admitted Turn.
#[derive(Clone)]
pub struct TurnCapability {
    access: Weak<ConnectionRegistry>,
    authority: Arc<TurnAuthority>,
    invocation: Option<Arc<dyn InternalAuthority>>,
}

struct InvocationAuthority {
    turn: Arc<TurnAuthority>,
    check: Box<dyn Fn() -> Result<(), Fault> + Send + Sync>,
}
impl InternalAuthority for InvocationAuthority {
    fn check(&self) -> Result<(), Fault> {
        self.turn.check()?;
        (self.check)()
    }
    fn source(&self) -> MessageSource {
        self.turn.source()
    }
}

impl TurnCapability {
    pub(crate) fn for_invocation(
        &self,
        check: impl Fn() -> Result<(), Fault> + Send + Sync + 'static,
    ) -> Self {
        Self {
            access: self.access.clone(),
            authority: self.authority.clone(),
            invocation: Some(Arc::new(InvocationAuthority {
                turn: self.authority.clone(),
                check: Box::new(check),
            })),
        }
    }
    pub(crate) fn record_approved_agent_target(
        &self,
        call: &ToolCallId,
        target: ApprovedAgentTarget,
    ) {
        self.authority
            .agent_targets
            .lock()
            .expect("agent approval mutex poisoned")
            .insert(call.clone(), target);
    }
    pub(crate) fn take_approved_agent_target(
        &self,
        call: &ToolCallId,
    ) -> Option<ApprovedAgentTarget> {
        self.authority.take_agent_target(call)
    }
    pub fn source(&self) -> &TurnSource {
        &self.authority.source
    }
    fn access(&self) -> Result<Arc<ConnectionRegistry>, Fault> {
        self.access.upgrade().ok_or_else(inactive)
    }
    fn owner(&self) -> Result<Arc<SessionController>, Fault> {
        self.authority.owner.upgrade().ok_or_else(inactive)
    }
    pub(crate) fn caller(&self) -> Result<CallerContext, Fault> {
        let access = self.access()?;
        Ok(CallerContext::internal(
            &access,
            self.invocation
                .clone()
                .unwrap_or_else(|| self.authority.clone()),
        ))
    }
    fn host(&self) -> Result<Arc<Host>, Fault> {
        self.access()?.host_owned()
    }
    pub(crate) fn collaboration(&self) -> Result<Arc<CollaborationRegistry>, Fault> {
        Ok(self.host()?.collaboration.clone())
    }
    pub fn check_active(&self) -> Result<(), Fault> {
        self.access()?.read(&self.caller()?, || Ok(()))
    }
    pub(crate) fn history_snapshot(
        &self,
    ) -> Result<crate::session::history_projection::HistorySnapshot, Fault> {
        self.access()?.read(&self.caller()?, || {
            if !self.authority.active.load(Ordering::Acquire) {
                return Err(inactive());
            }
            self.owner()?
                .active_history_snapshot(
                    &self.source().turn.turn_id,
                    self.authority.binding_revision,
                )
                .ok_or_else(inactive)
        })
    }
    pub fn max_active_delegations(&self) -> Result<NonZeroUsize, Fault> {
        let host = self.host()?;
        self.access()?.read(&self.caller()?, || {
            Ok(host.configuration.snapshot().config.max_active_delegations)
        })
    }
    pub fn max_delegation_depth(&self) -> Result<NonZeroUsize, Fault> {
        self.check_active()?;
        Ok(self
            .host()?
            .configuration
            .snapshot()
            .config
            .max_delegation_depth)
    }
    pub fn active_delegation_context(&self) -> Option<DelegationContext> {
        self.check_active().ok()?;
        self.owner()
            .ok()?
            .active_delegation_context(&self.source().turn.turn_id)
    }
    pub fn agent_snapshot(&self, target: &AgentRef) -> Result<AgentInfo, Fault> {
        self.host()?.agent_info(&self.caller()?, target)
    }
    pub fn agent_infos(&self) -> Result<Vec<AgentInfo>, Fault> {
        self.host()?.agent_infos(&self.caller()?)
    }
    pub fn model_supports_web_search(&self, model: &ModelRef) -> Result<bool, Fault> {
        Ok(self
            .host()?
            .model_list(&self.caller()?)?
            .iter()
            .any(|item| &item.model == model && item.supports_web_search))
    }
    pub fn available_models(&self) -> Result<Vec<String>, Fault> {
        let mut models: Vec<String> = self
            .host()?
            .model_list(&self.caller()?)?
            .into_iter()
            .map(|i| i.model.as_str().to_owned())
            .collect();
        models.sort();
        Ok(models)
    }
    pub fn agent_summary(&self, target: &AgentRef) -> Result<crate::AgentSummary, Fault> {
        self.host()?.agent_summary(&self.caller()?, target)
    }
    pub fn session_summary(&self, t: &SessionRef) -> Result<Option<crate::SessionSummary>, Fault> {
        self.host()?.session_summary(&self.caller()?, t)
    }
    pub fn session_state(&self, target: &SessionRef) -> Result<SessionSnapshot, Fault> {
        self.host()?.session_state(&self.caller()?, &target.into())
    }
    pub async fn turn_result_snapshot(
        &self,
        t: &SessionRef,
        id: &TurnId,
    ) -> Result<TurnResultSnapshot, Fault> {
        self.host()?
            .turn_result_snapshot(&self.caller()?, &t.into(), id)
            .await
    }
    pub async fn create_agent(&self, req: AgentCreate) -> Result<AgentCreateReceipt, Fault> {
        self.host()?.create_agent_async(&self.caller()?, req).await
    }
    pub(crate) fn retain_tool_output(
        &self,
        invocation: &minicore_host_runtime::tools::ToolInvocation,
    ) -> Result<ToolOutputLease, Fault> {
        let owner = self.owner()?;
        self.access()?.read(&self.caller()?, || {
            owner.retain_tool_output_for_invocation(&self.source().turn.turn_id, invocation)
        })
    }
    pub async fn wait_input(&self) -> Result<(), Fault> {
        self.owner()?.wait_input_owned(self).await
    }
    pub async fn create_session_for_collaboration(
        &self,
        req: SessionCreate,
        alias: Option<String>,
        text: Option<String>,
        allow_delegation: Option<bool>,
        origin: ToolCallRef,
    ) -> Result<(SessionCreateReceipt, Option<DelegationSnapshot>), Fault> {
        self.host()?
            .create_session_for_collaboration(self, req, alias, text, allow_delegation, origin)
            .await
    }
    pub(crate) fn resolve_target(&self, id: &SessionId) -> Result<ResolvedTarget, Fault> {
        let (session, binding_revision) = self
            .host()?
            .authorize_internal_target(self, id, InternalCollabOp::Inspect)?
            .published_binding();
        Ok(ResolvedTarget {
            session,
            binding_revision,
        })
    }
    pub fn delegate_to_session(
        &self,
        target: SessionId,
        text: String,
        alias: Option<String>,
        turn_override: Option<TurnModelOverride>,
        allow_delegation: Option<bool>,
        origin: ToolCallRef,
    ) -> Result<(MessageAccepted, DelegationSnapshot), Fault> {
        self.delegate_resolved(
            self.resolve_target(&target)?,
            text,
            alias,
            turn_override,
            allow_delegation,
            origin,
        )
    }
    pub(crate) fn delegate_resolved(
        &self,
        target: ResolvedTarget,
        text: String,
        alias: Option<String>,
        turn_override: Option<TurnModelOverride>,
        allow_delegation: Option<bool>,
        origin: ToolCallRef,
    ) -> Result<(MessageAccepted, DelegationSnapshot), Fault> {
        self.host()?.delegate_from_turn(
            self,
            target,
            text,
            alias,
            turn_override,
            allow_delegation,
            origin,
        )
    }
    pub fn send(&self, request: SendMessage) -> Result<MessageAccepted, Fault> {
        self.host()?.send_from_turn(self, request)
    }
    pub fn send_cross_session(
        &self,
        target: SessionId,
        input: MessageInput,
    ) -> Result<MessageAccepted, Fault> {
        self.send_resolved(&self.resolve_target(&target)?, input)
    }
    pub(crate) fn send_resolved(
        &self,
        target: &ResolvedTarget,
        input: MessageInput,
    ) -> Result<MessageAccepted, Fault> {
        self.send(SendMessage {
            binding: BindingExpectation::Revision {
                binding_revision: target.binding_revision,
            },
            ..SendMessage::new(input, &target.session)
        })
    }
    pub fn cancel_delegations(
        &self,
        target: SessionId,
        task_message_id: Option<MessageId>,
    ) -> Result<serde_json::Value, Fault> {
        self.host()?
            .cancel_delegation_from_turn(self, target, task_message_id)
    }
    pub fn close_session_for_collaboration(
        &self,
        target: SessionId,
    ) -> Result<SessionCloseReceipt, Fault> {
        self.host()?.close_from_turn(self, target)
    }
    pub fn session_state_by_id(&self, id: &SessionId) -> Result<SessionSnapshot, Fault> {
        self.host()?
            .authorize_internal_target(self, id, InternalCollabOp::Inspect)?
            .snapshot(&self.caller()?)
    }
    pub fn session_info_by_id(&self, id: &SessionId) -> Result<SessionInfo, Fault> {
        self.host()?
            .authorize_internal_target(self, id, InternalCollabOp::Inspect)?
            .info(&self.caller()?)
    }
    pub async fn history_read_by_id(
        &self,
        id: &SessionId,
        req: &HistoryReadRequest,
    ) -> Result<(SessionHistorySnapshot, HistoryPageCursor), Fault> {
        let host = self.host()?;
        host.authorize_internal_target(self, id, InternalCollabOp::Inspect)?;
        host.history_read_with_cursor(
            &self.caller()?,
            &SessionTarget {
                session_id: id.clone(),
            },
            req,
        )
        .await
    }
    pub fn subscribe_session_for_wait(&self, id: &SessionId) -> Result<SessionSubscription, Fault> {
        self.host()?.subscribe_session_for_wait(self, id)
    }
    pub fn toolcall_get(
        &self,
        t: &SessionRef,
        tool: &ToolCallRef,
    ) -> Result<ToolCallSnapshot, Fault> {
        self.host()?.toolcall_get(&self.caller()?, &t.into(), tool)
    }
    pub fn toolcall_output_read(
        &self,
        t: &SessionRef,
        tool: &ToolCallRef,
        req: &TextReadRequest,
    ) -> Result<ToolTextSnapshot, Fault> {
        self.host()?
            .toolcall_output_read(&self.caller()?, &t.into(), tool, req)
    }
    pub fn turn_output_read(
        &self,
        t: &SessionRef,
        turn: &TurnId,
        idx: u64,
        req: &TextReadRequest,
    ) -> Result<ModelTextSnapshot, Fault> {
        self.host()?
            .turn_output_read(&self.caller()?, &t.into(), turn, idx, req)
    }
    pub async fn history_read_with_cursor(
        &self,
        t: &SessionRef,
        req: &HistoryReadRequest,
    ) -> Result<(SessionHistorySnapshot, HistoryPageCursor), Fault> {
        self.host()?
            .history_read_with_cursor(&self.caller()?, &t.into(), req)
            .await
    }
}

fn inactive() -> Fault {
    Fault::new(
        FaultKind::HostAccessInvalid,
        "the original bound Turn capability is not active",
    )
}
