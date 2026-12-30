//! Exact waiting points and user approval answers owned by this Session.
use super::*;
use crate::{ActivityEvent, InteractionResolution};

pub(in crate::session) struct PendingAnswer {
    request: minicore_host_runtime::PendingInteraction,
    reply: tokio::sync::oneshot::Sender<ApprovalDecision>,
    pub(in crate::session) data: crate::PendingInteractionData,
}

pub(in crate::session) struct SessionToolHost {
    pub(in crate::session) session: Arc<SessionController>,
    pub(in crate::session) turn_id: TurnId,
}

impl minicore_host_runtime::tools::ToolBatchHost for SessionToolHost {
    fn interaction_queue(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        let state = self.session.lock();
        state
            .runner
            .active
            .as_ref()
            .filter(|a| {
                a.info.id == self.turn_id && a.binding_revision == state.binding.binding_revision
            })
            .map(|a| a._activation.approvals.clone())
    }

    fn tool_gate<'a>(
        &'a self,
        call: &'a minicore_host_runtime::tools::ToolInvocation,
        cancel: &'a tokio_util::sync::CancellationToken,
    ) -> Option<minicore_host_runtime::tools::ToolGateFuture<'a>> {
        use crate::ToolcallGateDecision::*;
        use minicore_host_runtime::tools::{ApprovalRequest, ToolDecision};
        let state = self.session.lock();
        let Some(active) = state.runner.active.as_ref().filter(|a| {
            a.info.id == self.turn_id && a.binding_revision == state.binding.binding_revision
        }) else {
            return Some(Box::pin(async {
                Err(minicore_host_runtime::tools::ToolPolicyError::Cancelled)
            }));
        };
        let hooks = active._activation.hooks.clone()?;
        drop(state);
        if !hooks.has_gates() {
            return None;
        }
        Some(Box::pin(async move {
            match hooks.gate(call, cancel).await {
                Allow => Ok(ToolDecision::Allow),
                Deny { reason } => ToolDecision::deny(reason),
                RequireApproval { prompt, risk } => {
                    ToolDecision::require_approval(ApprovalRequest::new(prompt, risk)?)
                }
            }
        }))
    }
    fn observe(&self, event: minicore_host_runtime::tools::ToolBatchEvent) {
        use minicore_host_runtime::tools::ToolBatchEvent;
        match event {
            ToolBatchEvent::Started { .. } => self.session.observe_tool_event(&self.turn_id, event),
            ToolBatchEvent::Finished { call_id, .. } => {
                // Dispatch normally consumes the frozen target. Rejected calls skip it.
                let state = self.session.lock();
                if let Some(active) = state.runner.active.as_ref()
                    && active.info.id == self.turn_id
                    && active.binding_revision == state.binding.binding_revision
                {
                    active._activation.discard_agent_target(&call_id);
                }
            }
        }
    }
    fn on_tool_decided(
        &self,
        call_id: &minicore_host_runtime::ToolCallId,
        decision: &minicore_host_runtime::tools::ToolDecision,
        decision_source: crate::ToolDecisionSource,
    ) {
        let turn = {
            let state = self.session.lock();
            state
                .runner
                .active
                .as_ref()
                .filter(|a| {
                    a.info.id == self.turn_id
                        && a.binding_revision == state.binding.binding_revision
                })
                .and_then(|a| {
                    Some((
                        a._activation.observers.clone()?,
                        self.session.turn_identity(&a.info),
                    ))
                })
        };
        let Some((dispatcher, turn)) = turn else {
            return;
        };
        let gate_decision = match decision {
            minicore_host_runtime::tools::ToolDecision::Allow => crate::ToolcallGateDecision::Allow,
            minicore_host_runtime::tools::ToolDecision::Deny { reason }
            | minicore_host_runtime::tools::ToolDecision::InvalidInvocation { reason } => {
                crate::ToolcallGateDecision::Deny {
                    reason: reason.as_str().to_owned(),
                }
            }
            minicore_host_runtime::tools::ToolDecision::RequireApproval { request } => {
                crate::ToolcallGateDecision::RequireApproval {
                    prompt: request.prompt.as_str().to_owned(),
                    risk: request.risk,
                }
            }
        };
        dispatcher.publish(crate::ObserveEvent::ToolcallDecided {
            source: ToolCallIdentity {
                turn,
                tool_call_id: call_id.clone(),
            },
            decision: gate_decision,
            decision_source,
        });
    }

    fn request_interaction(
        &self,
        pending: minicore_host_runtime::PendingInteraction,
        reply: tokio::sync::oneshot::Sender<ApprovalDecision>,
    ) -> Result<(), minicore_host_runtime::tools::ToolBatchStop> {
        use minicore_host_runtime::tools::ToolBatchStop;
        let mut state = self.session.lock();
        if state.lifecycle.host_stopping || !self.session.access.execution_allowed_owned() {
            return Err(ToolBatchStop::Cancelled);
        }
        let active = state
            .runner
            .active
            .as_ref()
            .filter(|a| {
                a.info.id == self.turn_id
                    && a.binding_revision == state.binding.binding_revision
                    && a.info.state == TurnState::Running
                    && !a.cancellation.is_cancelled()
            })
            .ok_or(ToolBatchStop::Cancelled)?;
        let source = self.session.turn_identity(&active.info);
        // Queued callers already own the Turn's permit. Never overwrite a
        // waiting point registered by a direct, synchronous caller.
        if active.pending_interaction.is_some() {
            return Err(ToolBatchStop::Interaction(
                minicore_host_runtime::error::DiagnosticSummary::static_text(
                    "Turn approval slot already occupied",
                    false,
                ),
            ));
        }
        let rec = state
            .live_output
            .turns
            .entry(self.turn_id.clone())
            .or_default()
            .interaction(&pending);
        let data = rec.data.clone();
        let tool_source = ToolCallIdentity {
            turn: source,
            tool_call_id: data.tool_call_id.clone(),
        };
        let requested_record = diagnostics::interaction_requested(&tool_source, &data);
        let active = state.runner.active.as_mut().expect("checked Turn");
        active.pending_interaction = Some(PendingAnswer {
            request: pending,
            reply,
            data: data.clone(),
        });
        if let Some(tx) = &active.approval_active {
            tx.send_replace(true);
        }
        active.info.phase = Some(TurnPhase::WaitingForInput);
        self.session.pub_act(
            SessionController::is_automation_visible_locked(&state),
            ActivityEvent::InteractionRequested {
                source: tool_source,
                interaction_id: data.interaction_id,
                data: data.request,
            },
        );
        self.session.publish(&mut state);
        drop(state);
        requested_record.emit();
        Ok(())
    }

    fn finish_interaction(&self, id: minicore_host_runtime::InteractionId) {
        let mut state = self.session.lock();
        let binding_revision = state.binding.binding_revision;
        let Some(active) = state
            .runner
            .active
            .as_mut()
            .filter(|a| a.info.id == self.turn_id && a.binding_revision == binding_revision)
        else {
            return;
        };
        if active
            .pending_interaction
            .as_ref()
            .is_none_or(|p| p.request.interaction_id != id)
        {
            return;
        }
        active.pending_interaction = None;
        if let Some(tx) = &active.approval_active {
            tx.send_replace(false);
        }
        if active.info.state == TurnState::Running {
            active.info.phase = Some(TurnPhase::Tools);
        }
        let cancelled = active
            .info
            .config
            .source
            .is_external()
            .then(|| self.session.turn_identity(&active.info));
        let record = cancelled.and_then(|turn| {
            let visible = SessionController::is_automation_visible_locked(&state);
            let rec = state
                .live_output
                .turns
                .get_mut(&self.turn_id)?
                .interactions
                .get_mut(&id)?;
            (!rec.resolved).then(|| {
                self.session.resolve_interaction_locked(
                    visible,
                    turn,
                    rec,
                    InteractionResolution::Cancelled,
                    None,
                    None,
                )
            })
        });
        self.session.publish(&mut state);
        drop(state);
        if let Some(record) = record {
            record.emit();
        }
    }
}

impl SessionController {
    /// Serialized Turn-level approval wait shared by external peer builtin tools.
    pub(in crate::session) async fn wait_serialized_approval(
        self: &Arc<Self>,
        turn_id: &TurnId,
        call_id: minicore_host_runtime::ToolCallId,
        tool_name: minicore_host_runtime::tools::ToolName,
        prompt: String,
        risk: minicore_host_runtime::tools::ApprovalRisk,
    ) -> Result<bool, Fault> {
        use minicore_host_runtime::tools::{ApprovalRequest, PendingInteraction, ToolBatchHost};
        let queue = {
            let state = self.lock();
            state
                .runner
                .active
                .as_ref()
                .filter(|a| {
                    a.info.id == *turn_id && a.binding_revision == state.binding.binding_revision
                })
                .map(|a| a._activation.approvals.clone())
        }
        .ok_or_else(|| err(FaultKind::SessionTurnNotFound, "Turn is no longer active"))?;
        let _permit = queue.lock_owned().await;
        let request = ApprovalRequest::new(prompt, risk)
            .map_err(|e| err(FaultKind::SessionInternalUnexpected, e.to_string()))?;
        let interaction_id = InteractionId::new()
            .map_err(|e| err(FaultKind::SessionInternalUnexpected, e.to_string()))?;
        let pending = PendingInteraction {
            interaction_id: interaction_id.clone(),
            tool_call_id: call_id,
            tool_name,
            approval: request,
        };
        let host = SessionToolHost {
            session: Arc::clone(self),
            turn_id: turn_id.clone(),
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        struct FinishGuard(SessionToolHost, InteractionId);
        impl Drop for FinishGuard {
            fn drop(&mut self) {
                self.0.finish_interaction(self.1.clone());
            }
        }
        if host.request_interaction(pending, tx).is_err() {
            return Ok(false);
        }
        let _guard = FinishGuard(host, interaction_id);
        Ok(matches!(rx.await, Ok(ApprovalDecision::AllowOnce)))
    }
    pub(crate) fn answer_interaction(
        &self,
        caller: &CallerContext,
        request: InteractionAnswerRequest,
    ) -> Result<InteractionAnswerReceipt, Fault> {
        let (receipt, resolved_record) = self.access.accept(caller, || {
            let mut state = self.lock();
            let revision = Self::check_binding(&state, request.binding)?;
            Self::available(&state)?;
            let active = state.runner.active.as_ref().ok_or_else(|| {
                err(
                    FaultKind::SessionTurnNotFound,
                    "the original Turn is not active",
                )
            })?;
            let (turn_id, load_id) = (active.info.id.clone(), active.info.load_id.clone());
            if active.binding_revision != revision
                || active.info.state != TurnState::Running
                || active.cancellation.is_cancelled()
                || state.lifecycle.host_stopping
                || !self.access.execution_allowed_owned()
            {
                return Err(not_pending());
            }
            let source = self.turn_identity(&active.info);
            if !active
                .pending_interaction
                .as_ref()
                .is_some_and(|p| p.data.interaction_id == request.interaction_id)
            {
                return Err(not_pending());
            }
            let decision = match request.decision {
                ApprovalDecision::AllowOnce => "allow_once",
                ApprovalDecision::Deny => "deny",
            };
            let answer = request.decision;
            let active = state.runner.active.as_mut().expect("checked Turn");
            let pending = active.pending_interaction.take().expect("checked slot");
            if let Some(tx) = &active.approval_active {
                tx.send_replace(false);
            }
            pending.reply.send(answer).map_err(|_| not_pending())?;
            active.info.phase = Some(TurnPhase::Tools);
            let visible = Self::is_automation_visible_locked(&state);
            let rec = state
                .live_output
                .turns
                .get_mut(&turn_id)
                .and_then(|o| o.interactions.get_mut(&pending.request.interaction_id))
                .expect("display record");
            let resolved_record = self.resolve_interaction_locked(
                visible,
                source.clone(),
                rec,
                InteractionResolution::Answered,
                Some(decision),
                Some(&request.operation_id),
            );
            let receipt = InteractionAnswerReceipt {
                host_id: source.session.host_id,
                host_incarnation: source.session.host_incarnation,
                agent_id: source.session.agent_id,
                session_id: source.session.session_id,
                turn_id,
                load_id,
                interaction_id: request.interaction_id,
                operation_id: request.operation_id,
                result: InteractionAnswerResult {
                    status: InteractionAnswerStatus::Answered,
                },
            };
            self.publish(&mut state);
            Ok((receipt, resolved_record))
        })?;
        resolved_record.emit();
        Ok(receipt)
    }
}

fn not_pending() -> Fault {
    err(
        FaultKind::SessionInteractionNotPending,
        "the original interaction is no longer pending",
    )
}
