//! Exact waiting points and user approval answers owned by this Session.
use super::*;
use crate::{ActivityEvent, InteractionResolution, InteractionResolvedData};

pub(in crate::session) struct PendingAnswer {
    request: minicore_host_runtime::interaction::PendingInteraction,
    reply: tokio::sync::oneshot::Sender<minicore_host_runtime::interaction::InteractionAnswer>,
    pub(in crate::session) data: crate::PendingInteractionData,
    started_at: Instant,
}

pub(in crate::session) struct SessionToolHost {
    pub(in crate::session) session: Arc<SessionController>,
    pub(in crate::session) turn_id: TurnId,
}

impl minicore_host_runtime::tools::ToolBatchHost for SessionToolHost {
    fn observe(&self, event: minicore_host_runtime::tools::ToolBatchEvent) {
        self.session.observe_tool_event(&self.turn_id, event);
    }

    fn request_interaction(
        &self,
        pending: minicore_host_runtime::interaction::PendingInteraction,
        reply: tokio::sync::oneshot::Sender<minicore_host_runtime::interaction::InteractionAnswer>,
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
                    && a.info.state == TurnState::Running
                    && !a.cancellation.is_cancelled()
            })
            .ok_or(ToolBatchStop::Cancelled)?;
        let source = self.session.turn_identity(&active.info);
        if active.pending_interaction.is_some() {
            return Err(ToolBatchStop::Internal(
                minicore_host_runtime::error::DiagnosticSummary::new(
                    Text::new("Turn already has a pending interaction"),
                    false,
                )
                .expect("static"),
            ));
        }
        let rec = state
            .live_output
            .turns
            .entry(self.turn_id.clone())
            .or_default()
            .interaction(&pending);
        let (data, started_at) = (rec.data.clone(), rec.started_at);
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
            started_at,
        });
        active.info.phase = Some(TurnPhase::WaitingForInput);
        self.session.pub_act(ActivityEvent::InteractionRequested {
            source: tool_source,
            interaction_id: data.interaction_id,
            data: data.request,
        });
        self.session.publish(&mut state);
        drop(state);
        requested_record.emit();
        Ok(())
    }

    fn finish_interaction(&self, id: minicore_host_runtime::InteractionId) {
        let mut state = self.session.lock();
        let Some(active) = state
            .runner
            .active
            .as_mut()
            .filter(|a| a.info.id == self.turn_id)
        else {
            return;
        };
        if active
            .pending_interaction
            .as_ref()
            .is_some_and(|p| p.request.interaction_id == id)
        {
            active.pending_interaction = None;
        }
        if active.info.state == TurnState::Running {
            active.info.phase = Some(TurnPhase::Tools);
        }
        self.session.publish(&mut state);
    }
}

impl SessionController {
    pub(crate) fn answer_interaction(
        &self,
        caller: &CallerContext,
        request: InteractionAnswerRequest,
    ) -> Result<InteractionAnswerReceipt, Fault> {
        let (receipt, resolved_record) = self.access.accept(caller, || {
            let mut state = self.lock();
            Self::available(&state)?;
            let active = state.runner.active.as_ref().ok_or_else(|| {
                err(
                    FaultKind::SessionTurnNotFound,
                    "the original Turn is not active",
                )
            })?;
            let (turn_id, load_id) = (active.info.id.clone(), active.info.load_id.clone());
            if active.info.state != TurnState::Running
                || active.cancellation.is_cancelled()
                || state.lifecycle.host_stopping
                || !self.access.execution_allowed_owned()
            {
                return Err(not_pending());
            }
            let source = self.turn_identity(&active.info);
            let pending = active
                .pending_interaction
                .as_ref()
                .filter(|p| p.data.interaction_id == request.interaction_id)
                .ok_or_else(not_pending)?;
            let decision = match request.decision {
                ApprovalDecision::AllowOnce => "allow_once",
                ApprovalDecision::Deny => "deny",
            };
            let answer =
                minicore_host_runtime::interaction::InteractionAnswer::Approval(request.decision);
            pending.request.validate_answer(&answer).map_err(|_| {
                err(
                    FaultKind::SessionInteractionAnswerInvalid,
                    "answer does not match the original pending request",
                )
            })?;
            let pending = state
                .runner
                .active
                .as_mut()
                .expect("checked Turn")
                .pending_interaction
                .take()
                .expect("checked slot");
            let dur = u64::try_from(pending.started_at.elapsed().as_millis()).ok();
            pending.reply.send(answer).map_err(|_| not_pending())?;
            let rec = state
                .live_output
                .turns
                .get_mut(&turn_id)
                .and_then(|o| o.interactions.get_mut(&pending.request.interaction_id))
                .expect("display record");
            rec.resolved = true;
            let tool_source = ToolCallIdentity {
                turn: source.clone(),
                tool_call_id: rec.data.tool_call_id.clone(),
            };
            let resolved_record = diagnostics::interaction_resolved(
                &tool_source,
                &rec.data,
                InteractionResolution::Answered,
                Some(decision),
                dur,
                Some(&request.operation_id),
            );
            self.pub_act(ActivityEvent::InteractionResolved {
                source: tool_source,
                interaction_id: request.interaction_id.clone(),
                data: InteractionResolvedData {
                    resolution: InteractionResolution::Answered,
                },
            });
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
