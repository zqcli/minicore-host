use super::*;
use crate::TurnCapability;
use crate::collaboration::{ChildDelegationSpec, ChildSettleHook, DelegationAssociation};

fn err(kind: FaultKind, msg: &str) -> Fault {
    Fault::new(kind, msg)
}

impl Host {
    fn collaboration_session(
        &self,
        caller: &CallerContext,
        target: &SessionRef,
    ) -> Result<Arc<SessionController>, Fault> {
        let session = self.session(caller, &target.into())?;
        if session.published_agent_id() != target.agent_id {
            return Err(err(
                FaultKind::SessionBindingConflict,
                "Delegation references an old Session binding",
            ));
        }
        Ok(session)
    }
    pub(crate) fn seal_root_scope_owned(
        &self,
        c: &CallerContext,
        root: &SessionRef,
    ) -> Result<(), Fault> {
        let s = self.collaboration_session(c, root)?;
        self.access
            .accept_internal_owned(|| s.seal_root_scope_local())
    }

    pub(crate) fn dispatch_delegated_child_owned(
        &self,
        turn: &TurnCapability,
        spec: ChildDelegationSpec,
        input: MessageInput,
        on_settled: ChildSettleHook,
    ) -> Result<MessageAccepted, Fault> {
        let src = turn.source();
        let result = (|| -> Result<MessageAccepted, Fault> {
            if spec.host_id != src.host_id
                || spec.host_incarnation != src.host_incarnation
                || spec.parent != src.session
                || spec.origin.turn_id != src.turn.turn_id
                || spec.child == spec.root
                || spec.child == spec.parent
            {
                return Err(err(
                    FaultKind::SessionOwnershipMismatch,
                    "delegation does not match bound source",
                ));
            }
            let caller = turn.caller()?;
            let (root, parent, child) = (
                self.collaboration_session(&caller, &spec.root)?,
                self.collaboration_session(&caller, &spec.parent)?,
                self.collaboration_session(&caller, &spec.child)?,
            );
            child.ensure_input_driver()?;
            let msg = self.enrich_agent_source_with(
                &spec.parent,
                &spec.child,
                AgentMessageKind::Message,
                Some(AgentMessageRelation::Parent),
                None,
            );
            let assoc = DelegationAssociation {
                root: Some(spec.root.clone()),
                parent: spec.parent.clone(),
                origin: spec.origin.clone(),
                child: spec.child.clone(),
                name: Some(spec.member.clone()),
                task_message_id: spec.task_message_id.clone(),
                outcome: None,
                terminal_turn_id: None,
            };
            let (accepted, record) = self.access.accept_business(&caller, || {
                root.ensure_root_scope_open_local()?;
                if parent.is_paused_for_delegation() {
                    child.set_parent_paused(true);
                }
                child.dispatch_delegated_local(&spec, msg, input, on_settled)
            })?;
            parent.record_delegation_owned(&spec.origin, &assoc);
            record.emit();
            child.wake_owned();
            Ok(accepted)
        })();
        if let Err(fault) = &result {
            let ctx = minicore_host_runtime::diagnostics::Context {
                host_id: Some(src.host_id.clone()),
                host_incarnation: Some(src.host_incarnation.clone()),
                agent_id: Some(src.session.agent_id.clone()),
                session_id: Some(src.session.session_id.clone()),
                turn_id: Some(src.turn.turn_id.clone()),
                ..Default::default()
            };
            crate::diagnostics::message_error(
                ctx,
                &spec.child,
                &spec.task_message_id,
                Some(&spec.origin),
                "delegated_send",
                fault,
            )
            .emit();
        }
        result
    }

    pub(crate) fn send_delegated_reply_owned(
        &self,
        capability: &TurnCapability,
        spec: &ChildDelegationSpec,
        input: MessageInput,
    ) -> Result<MessageAccepted, Fault> {
        let src = capability.source();
        if src.host_id != spec.host_id
            || src.host_incarnation != spec.host_incarnation
            || (src.session != spec.parent && src.session != spec.child)
        {
            return Err(err(
                FaultKind::SessionOwnershipMismatch,
                "reply does not match bound source",
            ));
        }
        let caller = capability.caller()?;
        let to_child = src.session == spec.parent;
        let target = if to_child { &spec.child } else { &spec.parent };
        let recipient = self.collaboration_session(&caller, target)?;
        let sender_child = (!to_child)
            .then(|| self.collaboration_session(&caller, &spec.child))
            .transpose()?;
        let source = self.enrich_agent_source(&src.session, target, AgentMessageKind::Message);
        let (accepted, record) = self.access.accept_execution(&caller, || {
            if let Some(child) = sender_child {
                child.ensure_active_delegation_local(spec)?;
            }
            recipient.accept_delegated_reply_local(spec, to_child, source, input)
        })?;
        record.emit();
        recipient.wake_owned();
        Ok(accepted)
    }

    pub(crate) fn deliver_delegation_handoff_owned(
        &self,
        spec: &ChildDelegationSpec,
        outcome: Option<TurnOutcome>,
        terminal_turn_id: Option<TurnId>,
        handoff_input: Option<MessageInput>,
    ) -> Result<Option<MessageAccepted>, Fault> {
        let parent = self.session_owned(&spec.parent);
        if let Some(p) = &parent {
            p.update_delegation_outcome_owned(&spec.origin, outcome, terminal_turn_id.clone());
        }
        let Some(input) = handoff_input else {
            return Ok(None);
        };
        let result = (|| -> Result<Option<MessageAccepted>, Fault> {
            let parent = parent.ok_or_else(|| {
                err(
                    FaultKind::AgentSessionNotFound,
                    "delegation parent unavailable",
                )
            })?;
            if input.message_id == spec.task_message_id {
                return Err(err(
                    FaultKind::SessionInputInvalid,
                    "a final notification requires a new MessageId",
                ));
            }
            let msg = self.enrich_agent_source_with(
                &spec.child,
                &spec.parent,
                AgentMessageKind::Result,
                Some(AgentMessageRelation::Child),
                Some(&spec.member),
            );
            let assoc = DelegationAssociation {
                root: Some(spec.root.clone()),
                parent: spec.parent.clone(),
                origin: spec.origin.clone(),
                child: spec.child.clone(),
                name: Some(spec.member.clone()),
                task_message_id: spec.task_message_id.clone(),
                outcome,
                terminal_turn_id,
            };
            let (accepted, record) = self.access.accept_internal_owned(|| {
                parent.deliver_handoff_local(msg, input, &spec.task_message_id, vec![assoc])
            })?;
            record.emit();
            parent.wake_owned();
            Ok(Some(accepted))
        })();
        if let Err(fault) = &result {
            let mut ctx = self.diagnostic_context();
            ctx.agent_id = Some(spec.child.agent_id.clone());
            ctx.session_id = Some(spec.child.session_id.clone());
            crate::diagnostics::message_error(
                ctx,
                &spec.parent,
                &spec.task_message_id,
                Some(&spec.origin),
                "delegation_notify",
                fault,
            )
            .emit();
        }
        result
    }

    /// Narrow cleanup entry for the exact target already registered with a scope.
    pub(crate) async fn close_internal_owned(
        &self,
        target: &SessionRef,
        op: OperationId,
    ) -> Result<(), Fault> {
        let agent = self
            .lock_state()
            .agents
            .get(&target.agent_id)
            .cloned()
            .ok_or_else(|| {
                err(
                    FaultKind::HostAgentNotFound,
                    "delegated Agent is no longer available",
                )
            })?;
        agent.close_internal_owned(&target.session_id, op).await?;
        self.ensure_retirement_watch();
        self.remove_retired_agents_owned();
        Ok(())
    }

    pub(crate) async fn reclaim_ephemeral_owned(
        self: &Arc<Self>,
        target: &SessionRef,
    ) -> Result<(), Fault> {
        let Some(agent) = self.lock_state().agents.get(&target.agent_id).cloned() else {
            return Ok(());
        };
        match agent.session(&target.session_id) {
            Ok(c) if c.storage_mode() == StorageMode::Memory => {}
            Ok(_) => {
                return Err(err(
                    FaultKind::SessionOwnershipMismatch,
                    "only memory Sessions can be reclaimed as ephemeral",
                ));
            }
            Err(f) if f.kind() == Some(FaultKind::AgentSessionNotFound) => return Ok(()),
            Err(f) => return Err(f),
        }
        match self
            .close_internal_owned(target, Self::operation_id()?)
            .await
        {
            Ok(()) => Ok(()),
            Err(f)
                if matches!(
                    f.kind(),
                    Some(FaultKind::HostAgentNotFound | FaultKind::AgentSessionNotFound)
                ) =>
            {
                Ok(())
            }
            Err(f) => Err(f),
        }
    }

    pub(crate) async fn reclaim_ephemeral_if_idle_owned(
        self: &Arc<Self>,
        target: &SessionRef,
    ) -> Result<bool, Fault> {
        let Some(agent) = self.lock_state().agents.get(&target.agent_id).cloned() else {
            return Ok(true);
        };
        match agent.session(&target.session_id) {
            Ok(c) if c.storage_mode() == StorageMode::Memory => {}
            Ok(_) => {
                return Err(err(
                    FaultKind::SessionOwnershipMismatch,
                    "only memory Sessions can be reclaimed as ephemeral",
                ));
            }
            Err(f) if f.kind() == Some(FaultKind::AgentSessionNotFound) => return Ok(true),
            Err(f) => return Err(f),
        }
        match agent
            .close_internal_if_idle_owned(&target.session_id, Self::operation_id()?)
            .await
        {
            Ok(true) => {
                self.ensure_retirement_watch();
                self.remove_retired_agents_owned();
                Ok(true)
            }
            Ok(false) => Ok(false),
            Err(f)
                if matches!(
                    f.kind(),
                    Some(FaultKind::HostAgentNotFound | FaultKind::AgentSessionNotFound)
                ) =>
            {
                Ok(true)
            }
            Err(f) => Err(f),
        }
    }

    pub(crate) async fn reclaim_created_owned(
        self: &Arc<Self>,
        target: &SessionRef,
    ) -> Result<(), Fault> {
        self.reclaim_ephemeral_owned(target).await
    }
}
