//! Single-track collaboration bridge types and host handles that may outlive a Turn.
use crate::{control::ConnectionRegistry, *};
pub use minicore_host_protocol::DelegationAssociation;
use minicore_host_protocol::*;
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Weak},
};

pub type OwnerFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, Fault>> + Send + 'a>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildDelegationSpec {
    pub host_id: HostId,
    pub host_incarnation: HostIncarnation,
    pub root: SessionRef,
    pub parent: SessionRef,
    pub child: SessionRef,
    pub member: String,
    pub task_message_id: MessageId,
    pub origin: ToolCallRef,
    pub temporary: bool,
}

#[derive(Clone, Debug)]
pub struct ChildSettlement {
    pub outcome: Option<TurnOutcome>,
    pub terminal_turn_id: Option<TurnId>,
    pub response_text: Option<String>,
    pub partial_text: Option<String>,
    pub fault: Option<Fault>,
    pub closed: bool,
}

pub type ChildSettleHook = Arc<dyn Fn(ChildSettlement) + Send + Sync>;
pub type RootCloseHook = Arc<dyn Fn() + Send + Sync>;
pub(crate) type SessionIdleHook = Arc<dyn Fn() + Send + Sync>;

/// Cleanup authority for one memory Session created before delegation dispatch is accepted.
#[derive(Clone)]
pub struct CreationCleanupPermit {
    pub(crate) host: Weak<Host>,
    pub(crate) target: SessionRef,
}

impl CreationCleanupPermit {
    pub async fn cleanup(self) -> Result<(), Fault> {
        let host = self.host.upgrade().ok_or_else(scope_closed)?;
        host.reclaim_created_owned(&self.target).await
    }
}

/// Weak host handle for async child settlement, scope close, and LRU eviction.
#[derive(Clone)]
pub struct TeamHostHandle {
    access: Weak<ConnectionRegistry>,
    pub(crate) host_id: HostId,
    pub(crate) host_incarnation: HostIncarnation,
}

impl TeamHostHandle {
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
        self.access.upgrade().ok_or_else(scope_closed)?.host_owned()
    }

    pub(crate) fn deliver_handoff(
        &self,
        spec: &ChildDelegationSpec,
        outcome: Option<TurnOutcome>,
        terminal_turn_id: Option<TurnId>,
        handoff_input: Option<MessageInput>,
    ) -> Result<Option<MessageAccepted>, Fault> {
        self.host()?.deliver_delegation_handoff_owned(
            spec,
            outcome,
            terminal_turn_id,
            handoff_input,
        )
    }

    pub(crate) async fn close_session_internal(
        &self,
        target: &SessionRef,
        operation_id: OperationId,
    ) -> Result<(), Fault> {
        self.host()?
            .close_internal_owned(target, operation_id)
            .await
    }

    pub(crate) async fn reclaim_temporary(&self, target: &SessionRef) -> Result<(), Fault> {
        self.host()?.reclaim_ephemeral_owned(target).await
    }

    pub(crate) async fn reclaim_temporary_if_idle(
        &self,
        target: &SessionRef,
    ) -> Result<bool, Fault> {
        self.host()?.reclaim_ephemeral_if_idle_owned(target).await
    }

    pub(crate) fn detach_root_scope(
        &self,
        target: &SessionRef,
        token: &Arc<tokio_util::sync::CancellationToken>,
    ) {
        if let Ok(host) = self.host()
            && let Some(session) = host.session_owned(target)
        {
            session.detach_root_scope(token);
        }
    }

    pub(crate) fn bind_idle_hook(&self, target: &SessionRef, hook: SessionIdleHook) {
        if let Ok(host) = self.host()
            && let Some(session) = host.session_owned(target)
        {
            session.bind_idle_hook_owned(hook);
        }
    }
}

fn scope_closed() -> Fault {
    Fault::new(
        FaultKind::SessionLifecycleClosing,
        "the original delegation scope is closing or unavailable",
    )
}
