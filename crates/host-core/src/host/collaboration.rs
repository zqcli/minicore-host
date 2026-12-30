//! Host admission, capability checks and result handoff. The collaboration
//! registry is a leaf: no registry call occurs inside admission or owner locks.
use super::*;
use crate::{TurnCapability, collaboration::*, control::forbidden};

fn invalid(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::SessionInputInvalid, message)
}
fn task_input(id: Option<MessageId>, text: String) -> Result<MessageInput, Fault> {
    if text.trim().is_empty() {
        return Err(invalid("delegation text must be nonblank"));
    }
    let message_id = match id {
        Some(id) => id,
        None => MessageId::new()
            .map_err(|e| Fault::new(FaultKind::HostInternalUnexpected, e.to_string()))?,
    };
    Ok(MessageInput {
        message_id,
        text,
        mode: MessageMode::FollowUp,
        in_reply_to: None,
    })
}
fn association(snapshot: &DelegationSnapshot) -> Option<DelegationAssociation> {
    let outcome = snapshot.execution.outcome();
    let terminal_turn_id = outcome.and_then(|_| snapshot.execution.turn_id().cloned());
    let terminal = if let (Some(turn_id), Some(outcome)) = (&terminal_turn_id, outcome) {
        Some(DelegationTerminal::Executed {
            turn_id: turn_id.clone(),
            outcome,
        })
    } else if matches!(
        snapshot.execution,
        DelegationExecutionStatus::NotExecuted {}
    ) {
        Some(DelegationTerminal::NotExecuted {
            fault: snapshot.fault.clone()?,
        })
    } else {
        None
    };
    Some(DelegationAssociation {
        root: None,
        parent: snapshot.caller.clone()?,
        origin: snapshot.origin.clone()?,
        child: snapshot.target.clone(),
        name: snapshot.label.clone(),
        task_message_id: snapshot.task_message_id.clone(),
        outcome,
        terminal_turn_id,
        terminal,
    })
}

impl Host {
    pub fn session_delegate(
        &self,
        caller: &CallerContext,
        request: SessionDelegateRequest,
    ) -> Result<SessionDelegateReceipt, Fault> {
        if !caller.source().is_user() {
            return Err(forbidden("session.delegate requires an Operator"));
        }
        self.access.accept_business(caller, || Ok(()))?;
        request.validate().map_err(|e| invalid(e.to_string()))?;
        let target = self.session(caller, &request.target)?;
        let input = task_input(request.message_id, request.text)?;
        let selection = TurnModelOverride {
            model: request.model,
            reasoning: request.reasoning,
        };
        let reservation = self.reserve_delegation(
            None,
            None,
            &input,
            Some(request.operation_id.clone()),
            Some(target.id.clone()),
            None,
            None,
        )?;
        let (accepted, snapshot) = self.enqueue_delegation(
            caller,
            target,
            request.binding,
            InitialDelegation {
                input,
                source: MessageSource::User {},
                delegation: QueuedDelegation {
                    context: reservation.context().clone(),
                    turn_override: (!selection.is_empty()).then_some(selection),
                },
                reservation,
            },
        )?;
        Ok(SessionDelegateReceipt {
            host_id: self.id.clone(),
            host_incarnation: self.incarnation.clone(),
            operation_id: request.operation_id,
            agent_id: accepted.agent_id,
            session_id: accepted.session_id,
            result: SessionDelegateResult {
                task_message_id: accepted.message_id,
                accepted: accepted.result,
                snapshot,
            },
        })
    }
    pub fn session_delegations(
        &self,
        caller: &CallerContext,
        request: SessionDelegationsRequest,
    ) -> Result<SessionDelegationsResult, Fault> {
        let method = AutomationMethod::SessionDelegations;
        self.access.read_allowed(caller, method, || Ok(()))?;
        request.validate().map_err(|e| invalid(e.to_string()))?;
        let policy = caller.automation_policy().map(AsRef::as_ref);
        if policy.is_some()
            && let Some(target) = &request.target
        {
            self.session_allowed(caller, method, target)?;
        }
        Ok(self.collaboration.query_delegations_for(&request, policy))
    }

    #[allow(clippy::too_many_arguments)]
    fn reserve_delegation(
        &self,
        turn: Option<&TurnCapability>,
        origin: Option<ToolCallRef>,
        input: &MessageInput,
        operation_id: Option<OperationId>,
        target_session_id: Option<SessionId>,
        alias: Option<String>,
        allow_delegation: Option<bool>,
    ) -> Result<DelegationReservation, Fault> {
        if let Some(turn) = turn
            && origin
                .as_ref()
                .is_none_or(|o| o.turn_id != turn.source().turn.turn_id)
        {
            return Err(forbidden(
                "delegation origin does not match the active Turn",
            ));
        }
        let config = self.configuration.snapshot();
        self.collaboration.reserve(ReserveParams {
            task_message_id: input.message_id.clone(),
            operation_id,
            caller: turn.map(|t| t.source().session.clone()),
            caller_context: turn.and_then(TurnCapability::active_delegation_context),
            target_session_id,
            origin,
            label: alias.clone(),
            alias,
            allow_delegation,
            max_active: config.config.max_active_delegations.get(),
            max_depth: config.config.max_delegation_depth.get(),
        })
    }
    fn enqueue_delegation(
        &self,
        caller: &CallerContext,
        session: Arc<SessionController>,
        binding: BindingExpectation,
        task: InitialDelegation,
    ) -> Result<(MessageAccepted, DelegationSnapshot), Fault> {
        let binding_revision = session.check_binding_owned(binding)?;
        session.ensure_input_driver()?;
        let InitialDelegation {
            input,
            source,
            delegation,
            reservation,
        } = task;
        let (accepted, at, record) = self.access.accept_business(caller, || {
            session.enqueue_delegation_owned(
                BindingExpectation::Revision { binding_revision },
                input,
                source,
                delegation,
                false,
            )
        })?;
        let snapshot = self.confirm_delegation(reservation, accepted.receiver(), at);
        record.emit();
        session.touch_memory_owned();
        session.wake_owned();
        Ok((accepted, snapshot))
    }
    pub(crate) fn confirm_delegation(
        &self,
        reservation: DelegationReservation,
        target: SessionRef,
        accepted_at: Timestamp,
    ) -> DelegationSnapshot {
        let snapshot = self
            .collaboration
            .confirm_queued(reservation, target, accepted_at);
        if let Some(assoc) = association(&snapshot)
            && let Some(parent) = self.session_owned(&assoc.parent)
        {
            parent.record_delegation_owned(&assoc.origin, &assoc);
        }
        snapshot
    }
    pub(crate) fn authorize_internal_target(
        &self,
        turn: &TurnCapability,
        target: &SessionId,
        op: InternalCollabOp,
    ) -> Result<Arc<SessionController>, Fault> {
        turn.check_active()?;
        let caller = &turn.source().session;
        if &caller.session_id == target && !matches!(op, InternalCollabOp::Inspect) {
            return Err(forbidden("cannot target the calling Session"));
        }
        if matches!(
            op,
            InternalCollabOp::Delegate
                | InternalCollabOp::Cancel
                | InternalCollabOp::Close
                | InternalCollabOp::Wait
        ) && let Some(context) = turn.active_delegation_context()
            && (context
                .caller
                .as_ref()
                .is_some_and(|s| &s.session_id == target)
                || self
                    .collaboration
                    .is_active_ancestor(&context.ancestor_tasks, target))
        {
            return Err(forbidden(
                "cannot control or delegate to an active ancestor",
            ));
        }
        let session = self.lookup_session(target)?;
        if op == InternalCollabOp::Close
            && session.storage_mode() == StorageMode::Persistent
            && session
                .info(&turn.caller()?)?
                .created_by_session_id
                .as_ref()
                != Some(&caller.session_id)
        {
            return Err(forbidden(
                "only the creating Session may close a persistent Session",
            ));
        }
        Ok(session)
    }
    pub(crate) async fn create_session_for_collaboration(
        &self,
        turn: &TurnCapability,
        request: SessionCreate,
        alias: Option<String>,
        text: Option<String>,
        allow_delegation: Option<bool>,
        origin: ToolCallRef,
    ) -> Result<(SessionCreateReceipt, Option<DelegationSnapshot>), Fault> {
        turn.check_active()?;
        self.collaboration.check_create_authority(
            turn.active_delegation_context().as_ref(),
            self.configuration
                .snapshot()
                .config
                .max_delegation_depth
                .get(),
        )?;
        self.check_host(&request.target.host_id)?;
        if request.initial_message.is_some() {
            return Err(invalid("use text for the initial delegated task"));
        }
        let caller = turn.caller()?;
        let agent = self.agent(&caller, &request.target.agent_id)?;
        let parent = &turn.source().session;
        if text.is_none() && allow_delegation.is_some() {
            return Err(invalid("allow_delegation requires task text"));
        }
        let idle_alias = if text.is_none() {
            alias
                .as_ref()
                .map(|a| {
                    self.collaboration
                        .reserve_create_alias(&parent.session_id, a.clone())
                })
                .transpose()?
        } else {
            None
        };
        let initial = if let Some(text) = text {
            let input = task_input(None, text)?;
            let reservation = self.reserve_delegation(
                Some(turn),
                Some(origin),
                &input,
                Some(request.operation_id.clone()),
                None,
                alias.clone(),
                allow_delegation,
            )?;
            let source = self.enrich_agent_source_with(
                parent,
                parent,
                AgentMessageKind::Task,
                Some(AgentMessageRelation::Parent),
            );
            Some(InitialDelegation {
                input,
                source,
                delegation: QueuedDelegation {
                    context: reservation.context().clone(),
                    turn_override: None,
                },
                reservation,
            })
        } else {
            None
        };
        let task = initial.as_ref().map(|d| d.input.message_id.clone());
        let receipt = agent
            .create_session_with_delegation(&caller, request, initial, idle_alias)
            .await?;
        let snapshot = task.and_then(|id| self.collaboration.task_snapshot(&id));
        Ok((receipt, snapshot))
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn delegate_from_turn(
        &self,
        turn: &TurnCapability,
        target: crate::turn_binding::ResolvedTarget,
        text: String,
        alias: Option<String>,
        turn_override: Option<TurnModelOverride>,
        allow_delegation: Option<bool>,
        origin: ToolCallRef,
    ) -> Result<(MessageAccepted, DelegationSnapshot), Fault> {
        let session = self.authorize_internal_target(
            turn,
            &target.session.session_id,
            InternalCollabOp::Delegate,
        )?;
        if let Some(selection) = &turn_override {
            selection.validate().map_err(|e| invalid(e.to_string()))?;
        }
        let input = task_input(None, text)?;
        let reservation = self.reserve_delegation(
            Some(turn),
            Some(origin),
            &input,
            None,
            Some(target.session.session_id.clone()),
            alias,
            allow_delegation,
        )?;
        let source = self.enrich_agent_source_with(
            &turn.source().session,
            &target.session,
            AgentMessageKind::Task,
            Some(AgentMessageRelation::Parent),
        );
        self.enqueue_delegation(
            &turn.caller()?,
            session,
            BindingExpectation::Revision {
                binding_revision: target.binding_revision,
            },
            InitialDelegation {
                input,
                source,
                delegation: QueuedDelegation {
                    context: reservation.context().clone(),
                    turn_override,
                },
                reservation,
            },
        )
    }
    pub(crate) fn send_from_turn(
        &self,
        turn: &TurnCapability,
        request: SendMessage,
    ) -> Result<MessageAccepted, Fault> {
        let session = self.authorize_internal_target(
            turn,
            &request.target.session_id,
            InternalCollabOp::Send,
        )?;
        let binding_revision = session.check_binding_owned(request.binding)?;
        let source = self.enrich_agent_source(
            &turn.source().session,
            &session.session_ref(),
            AgentMessageKind::Message,
        );
        session.send_with_source(
            &turn.caller()?,
            request.input(),
            source,
            BindingExpectation::Revision { binding_revision },
            None,
        )
    }
    /// A reply can drain accepted work only while the two authenticated
    /// endpoints share a live task. Message text and reply IDs grant no rights.
    pub(crate) fn accept_turn_message<T>(
        &self,
        caller: &CallerContext,
        sender: &SessionId,
        target: &SessionId,
        mut accept: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        use std::ops::ControlFlow::{Break, Continue};
        loop {
            let epoch = self.collaboration.handoff_epoch();
            let active = |from, to| {
                !self
                    .collaboration
                    .active_outgoing_for_target(from, to)
                    .is_empty()
            };
            if !active(sender, target) && !active(target, sender) {
                return self.access.accept_business(caller, accept);
            }
            // Settlement advances the epoch before retiring the edge. Recheck
            // only the atomic epoch inside admission, never the registry lock.
            let admitted = self.access.accept_execution(caller, || {
                if self.collaboration.handoff_epoch() != epoch {
                    return Ok(Continue(accept));
                }
                let result = accept()?;
                self.collaboration.bump_handoff_epoch();
                Ok(Break(result))
            })?;
            match admitted {
                Break(result) => return Ok(result),
                Continue(unused) => accept = unused,
            }
        }
    }

    pub(crate) fn cancel_delegation_from_turn(
        &self,
        turn: &TurnCapability,
        target: SessionId,
        task: Option<MessageId>,
    ) -> Result<serde_json::Value, Fault> {
        let session = self.authorize_internal_target(turn, &target, InternalCollabOp::Cancel)?;
        let mut ids = self
            .collaboration
            .active_outgoing_for_target(&turn.source().session.session_id, &target);
        if let Some(task) = task {
            ids.retain(|id| *id == task);
        }
        if ids.is_empty() {
            return Err(forbidden(
                "no active delegation from this caller matches the target",
            ));
        }
        let cancelled = session.cancel_delegations_owned(&turn.caller()?, &ids)?;
        Ok(serde_json::json!({"session_id":target,"cancelled_task_message_ids":cancelled}))
    }
    pub(crate) fn close_from_turn(
        &self,
        turn: &TurnCapability,
        target: SessionId,
    ) -> Result<SessionCloseReceipt, Fault> {
        let session = self.authorize_internal_target(turn, &target, InternalCollabOp::Close)?;
        self.session_close(
            &turn.caller()?,
            SessionCloseRequest {
                target: SessionTarget { session_id: target },
                binding: BindingExpectation::Revision {
                    binding_revision: session.binding_revision(),
                },
                operation_id: Self::operation_id()?,
            },
        )
    }
    pub(crate) fn subscribe_session_for_wait(
        &self,
        turn: &TurnCapability,
        id: &SessionId,
    ) -> Result<SessionSubscription, Fault> {
        self.authorize_internal_target(turn, id, InternalCollabOp::Wait)?
            .subscribe_state(&turn.caller()?)
    }
    pub(crate) fn deliver_delegation_handoff_owned(
        &self,
        snapshot: &DelegationSnapshot,
        input: MessageInput,
    ) -> Result<MessageAccepted, Fault> {
        let assoc = association(snapshot)
            .ok_or_else(|| invalid("delegation has no caller or terminal facts"))?;
        let parent = self.session_owned(&assoc.parent).ok_or_else(|| {
            Fault::new(
                FaultKind::AgentSessionNotFound,
                "delegation caller no longer available",
            )
        })?;
        parent.record_delegation_owned(&assoc.origin, &assoc);
        parent.ensure_input_driver()?;
        let source = self.enrich_agent_source_with(
            &snapshot.target,
            &assoc.parent,
            AgentMessageKind::Result,
            Some(AgentMessageRelation::Child),
        );
        let (accepted, record) = self.access.accept_internal_owned(|| {
            self.access.ensure_execution_owned()?;
            let accepted = parent.deliver_handoff_local(
                source,
                input,
                &snapshot.task_message_id,
                vec![assoc],
            )?;
            self.collaboration.bump_handoff_epoch();
            Ok(accepted)
        })?;
        record.emit();
        parent.touch_memory_owned();
        parent.wake_owned();
        Ok(accepted)
    }
    pub(crate) async fn reclaim_memory_if_idle_owned(
        self: &Arc<Self>,
        id: &SessionId,
    ) -> Result<bool, Fault> {
        let session = match self.lookup_session(id) {
            Ok(s) => s,
            Err(f) if f.kind() == Some(FaultKind::AgentSessionNotFound) => return Ok(true),
            Err(f) => return Err(f),
        };
        if session.storage_mode() != StorageMode::Memory {
            return Err(forbidden("only memory Sessions may be reclaimed"));
        }
        let revision = session.binding_revision();
        let agent = self.binding_agent(&session.agent_id())?;
        let reclaimed = agent
            .close_internal_if_idle_owned(id, Self::operation_id()?, revision)
            .await?;
        if reclaimed {
            self.ensure_retirement_watch();
            self.remove_retired_agents_owned();
        }
        Ok(reclaimed)
    }
}
