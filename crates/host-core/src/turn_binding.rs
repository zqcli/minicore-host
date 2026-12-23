//! Trusted capabilities bound to one active public Turn.
//! No capability is decoded from model arguments or persisted history.
use crate::{
    collaboration::{
        ChildDelegationSpec, ChildSettleHook, CreationCleanupPermit, RootCloseHook, TeamHostHandle,
    },
    control::{CallerContext, ConnectionRegistry, InternalAuthority},
    session::SessionController,
    *,
};
use minicore_host_protocol::*;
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
    delegated: bool,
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
        });
        Self {
            snapshot: None,
            generation_lease: None,
            observers: None,
            hooks: None,
            close_routes: None,
            remote_generation: owner.remote_generation(),
            cleanup: Arc::new(Mutex::new(Some(Vec::new()))),
            delegated: owner.is_delegated_owned(),
            capability: TurnCapability {
                access: Arc::downgrade(access),
                authority,
            },
        }
    }
    pub fn source(&self) -> &TurnSource {
        self.capability.source()
    }
    pub fn is_delegated(&self) -> bool {
        self.delegated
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
}
impl Drop for ActivationLease {
    fn drop(&mut self) {
        self.expire();
    }
}

struct TurnAuthority {
    source: TurnSource,
    binding_revision: BindingRevision,
    owner: Weak<SessionController>,
    active: AtomicBool,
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
}

impl TurnCapability {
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
            Arc::clone(&self.authority) as Arc<dyn InternalAuthority>,
        ))
    }
    fn host(&self) -> Result<Arc<Host>, Fault> {
        self.access()?.host_owned()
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
    pub fn max_active_team_members(&self) -> Result<NonZeroUsize, Fault> {
        let host = self.host()?;
        self.access()?.read(&self.caller()?, || {
            Ok(host.configuration.snapshot().config.max_active_team_members)
        })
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
    pub fn session_snapshot(&self, target: &SessionRef) -> Result<SessionInfo, Fault> {
        self.host()?.session_info(&self.caller()?, &target.into())
    }
    pub fn session_state(&self, target: &SessionRef) -> Result<SessionSnapshot, Fault> {
        self.host()?.session_state(&self.caller()?, &target.into())
    }
    pub fn sessions(&self, target: &AgentRef) -> Result<Vec<crate::SessionSummary>, Fault> {
        self.host()?.sessions(&self.caller()?, target)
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
    pub async fn create_session(&self, req: SessionCreate) -> Result<SessionCreateReceipt, Fault> {
        self.host()?
            .create_session_async(&self.caller()?, req)
            .await
    }
    pub fn send(&self, request: SendMessage) -> Result<MessageAccepted, Fault> {
        self.host()?.send(&self.caller()?, request)
    }
    pub fn cancel_turn(&self, request: TurnCancelRequest) -> Result<TurnCancelReceipt, Fault> {
        self.host()?.turn_cancel(&self.caller()?, request)
    }
    pub fn cancel_session(&self, req: SessionCancelRequest) -> Result<SessionCancelReceipt, Fault> {
        self.host()?.session_cancel(&self.caller()?, req)
    }
    pub fn close_session(&self, req: SessionCloseRequest) -> Result<SessionCloseReceipt, Fault> {
        self.host()?.session_close(&self.caller()?, req)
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
    pub(crate) fn team_host_handle(&self) -> Result<TeamHostHandle, Fault> {
        let _ = self.access()?;
        let s = self.source();
        Ok(TeamHostHandle::new(
            Weak::clone(&self.access),
            s.host_id.clone(),
            s.host_incarnation.clone(),
        ))
    }
    pub(crate) fn bind_root_scope(
        &self,
        seal_token: tokio_util::sync::CancellationToken,
        on_root_close: RootCloseHook,
    ) -> Result<(), Fault> {
        let owner = self.owner()?;
        self.access()?.accept_business(&self.caller()?, || {
            owner.bind_root_scope_with_seal_owned(Some(seal_token), on_root_close)
        })
    }
    pub(crate) fn seal_root_scope(&self, root: &SessionRef) -> Result<(), Fault> {
        self.host()?.seal_root_scope_owned(&self.caller()?, root)
    }
    pub(crate) fn dispatch_delegated_child(
        &self,
        spec: ChildDelegationSpec,
        input: MessageInput,
        on_settled: ChildSettleHook,
    ) -> Result<MessageAccepted, Fault> {
        self.host()?
            .dispatch_delegated_child_owned(self, spec, input, on_settled)
    }
    pub(crate) fn send_delegated_reply(
        &self,
        spec: &ChildDelegationSpec,
        input: MessageInput,
    ) -> Result<MessageAccepted, Fault> {
        self.host()?.send_delegated_reply_owned(self, spec, input)
    }
    pub async fn create_session_for_delegation(
        &self,
        request: SessionCreate,
    ) -> Result<(SessionCreateReceipt, Option<CreationCleanupPermit>), Fault> {
        if request.initial_message.is_some() {
            return Err(Fault::new(
                FaultKind::SessionInputInvalid,
                "delegation preparation must create an empty target first",
            ));
        }
        let host = self.host()?;
        let agent_id = request.target.agent_id.clone();
        let mode = request
            .mode
            .unwrap_or(self.agent_snapshot(&request.target)?.mode);
        let receipt = host.create_session_async(&self.caller()?, request).await?;
        let cleanup = if mode == StorageMode::Memory && receipt.result.steps.session.succeeded() {
            receipt
                .session_id
                .clone()
                .map(|session_id| CreationCleanupPermit {
                    host: Arc::downgrade(&host),
                    target: SessionRef {
                        agent_id,
                        session_id,
                    },
                })
        } else {
            None
        };
        Ok((receipt, cleanup))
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
