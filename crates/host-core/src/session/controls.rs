//! Session input removal, turn/session cancellation, and pause/resume controls.
use super::*;
use crate::diagnostics::{self as diagnostic};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CancelStatus {
    Claimed,
    AlreadyEnding,
    NotActive,
}
pub(crate) struct CancelResult {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) status: CancelStatus,
    #[allow(dead_code)]
    pub(crate) cleared: Vec<MessageId>,
}
pub(crate) enum SessionCancelReceiptKind {
    Session(SessionCancelReceipt),
    Turn(TurnCancelReceipt),
}

impl SessionController {
    pub(crate) fn remove_control(
        &self,
        caller: &CallerContext,
        request: InputRemoveRequest,
    ) -> Result<InputRemoveReceipt, Fault> {
        let message_id = &request.message_id;
        let receipt = self.access.accept(caller, || {
            let mut state = self.lock();
            Self::check_binding(&state, request.binding)?;
            Self::available(&state)?;
            let position = state
                .inbox
                .user
                .find(message_id)
                .map(|(q, i)| (InputChannel::User, q, i))
                .or_else(|| {
                    state
                        .inbox
                        .agent
                        .find(message_id)
                        .map(|(q, i)| (InputChannel::Agent, q, i))
                });
            let Some((channel, queue, index)) = position else {
                return Err(err(
                    if state.inbox.bound_ids.contains(message_id) {
                        FaultKind::SessionInputAlreadyBound
                    } else {
                        FaultKind::SessionInputNotFound
                    },
                    "input is not an unbound queue entry",
                ));
            };
            if request
                .expected_controller_revision
                .is_some_and(|expected| expected != state.controller_revision)
            {
                return Err(err(
                    FaultKind::SessionInputInvalid,
                    "input removal Controller revision changed",
                ));
            }
            let removed = state
                .inbox
                .lanes_mut(channel)
                .remove_at(queue, index)
                .expect("located input");
            self.publish(&mut state);
            Ok(InputRemoveReceipt {
                host_id: self.host_id.clone(),
                host_incarnation: self.incarnation.clone(),
                operation_id: request.operation_id,
                agent_id: state.binding.agent_id.clone(),
                session_id: self.id.clone(),
                message_id: request.message_id.clone(),
                result: InputRemoveResult {
                    channel: Some(channel),
                    queue,
                    order: removed.order,
                    controller_revision: state.controller_revision,
                },
            })
        })?;
        self.handoff_delegation_owned();
        Ok(receipt)
    }

    pub(super) fn control_facts(state: &SessionState) -> SessionControlFacts {
        let pause_reasons: Vec<_> = [
            state.lifecycle.paused.then_some(PauseReason::Explicit),
            state
                .lifecycle
                .parent_paused
                .then_some(PauseReason::ParentPaused),
            state
                .lifecycle
                .unloaded_with_input
                .then_some(PauseReason::UnloadedWithInput),
        ]
        .into_iter()
        .flatten()
        .collect();
        SessionControlFacts {
            scheduling: if pause_reasons.is_empty() {
                Scheduling::Auto
            } else {
                Scheduling::Paused
            },
            pause_reasons,
            block_reason: state
                .lifecycle
                .block_reason
                .as_ref()
                .map(|fault| BlockReason {
                    message: fault.message().to_owned(),
                    resolution: match fault.kind() {
                        Some(FaultKind::SessionHistoryWriteFailed) => {
                            "Restore storage and explicitly resume to flush unsaved history or load validated history"
                        }
                        Some(FaultKind::SessionHistoryLoadFailed) => {
                            "Restore valid history, then explicitly load or resume to validate it"
                        }
                        Some(FaultKind::SessionResourceMissing) => {
                            "Correct the Session resource configuration before resuming"
                        }
                        _ => "Resolve the reported dependency or execution fault before resuming",
                    }
                    .into(),
                    fault: Some(fault.clone()),
                }),
            residency: state.lifecycle.residency,
            load_id: state.lifecycle.load_id.clone(),
            controller_revision: state.controller_revision,
        }
    }

    pub(super) fn session_status(
        state: &SessionState,
        control: &SessionControlFacts,
    ) -> SessionStatus {
        SessionStatus::derive(
            state.lifecycle.lifecycle,
            control.block_reason.is_some(),
            state
                .runner
                .active
                .as_ref()
                .is_some_and(|a| a.pending_interaction.is_some()),
            control.scheduling,
            state
                .compactor
                .active
                .as_ref()
                .is_some_and(|w| !w.activity.state.finished()),
            state.runner.active.is_some() || state.runner.preparing,
        )
    }

    pub(crate) fn cancel(
        &self,
        caller: &CallerContext,
        target: Option<&TurnId>,
        keep_inbox: bool,
        operation: Option<OperationId>,
        binding: BindingExpectation,
    ) -> Result<(CancelResult, Option<SessionCancelReceiptKind>), Fault> {
        let policy = caller.automation_policy();
        if policy.is_some()
            && (target.is_none()
                || !keep_inbox
                || !matches!(binding, BindingExpectation::Revision { .. }))
        {
            return Err(forbidden(
                "automation requires a revision-bound turn cancellation with keep_inbox",
            ));
        }
        let accept = || {
            let mut state = self.lock();
            if let Some(policy) = policy {
                Self::check_automation_control_locked(&state, policy)?;
            }
            Self::check_binding(&state, binding)?;
            Self::available(&state)?;
            if let Some(id) = target
                && state
                    .runner
                    .active
                    .as_ref()
                    .is_none_or(|a| &a.info.id != id)
                && !state.runner.completed.contains_key(id)
            {
                return Err(err(
                    FaultKind::SessionTurnNotFound,
                    "Turn is not held by this Session",
                ));
            }
            let mut handle = None;
            let status = match state.runner.active.as_mut() {
                Some(active) if target.is_none_or(|id| id == &active.info.id) => {
                    handle = active.claim_cancel();
                    if handle.is_some() {
                        CancelStatus::Claimed
                    } else {
                        CancelStatus::AlreadyEnding
                    }
                }
                _ => CancelStatus::NotActive,
            };
            if status == CancelStatus::Claimed {
                Self::cancel_compaction_locked(&mut state);
            }
            let clear = !keep_inbox
                && (status == CancelStatus::Claimed
                    || (target.is_none() && status == CancelStatus::NotActive));
            let cleared = if clear {
                clear_inbox(&mut state)
            } else {
                Vec::new()
            };
            self.publish(&mut state);
            let turn = match target {
                Some(id) => state
                    .runner
                    .active
                    .as_ref()
                    .filter(|a| &a.info.id == id)
                    .map(|a| &a.info)
                    .or_else(|| state.runner.completed.get(id).map(|r| &r.info)),
                None => state.runner.active.as_ref().map(|a| &a.info),
            }
            .map(|t| (t.id.clone(), t.state));
            let record = self.cancel_claim_record(
                &state,
                status == CancelStatus::Claimed,
                "cancel",
                operation.clone(),
                true,
            );
            let receipt = operation.map(|operation_id| {
                if let Some(id) = target {
                    SessionCancelReceiptKind::Turn(TurnCancelReceipt {
                        host_id: self.host_id.clone(),
                        host_incarnation: self.incarnation.clone(),
                        operation_id,
                        agent_id: state.binding.agent_id.clone(),
                        session_id: self.id.clone(),
                        turn_id: id.clone(),
                        result: TurnCancelResult {
                            cancel_claimed: status == CancelStatus::Claimed,
                            turn_state: turn.as_ref().expect("validated Turn").1,
                            controller_revision: state.controller_revision,
                        },
                    })
                } else {
                    SessionCancelReceiptKind::Session(SessionCancelReceipt {
                        host_id: self.host_id.clone(),
                        host_incarnation: self.incarnation.clone(),
                        operation_id,
                        agent_id: state.binding.agent_id.clone(),
                        session_id: self.id.clone(),
                        turn_id: turn.as_ref().map(|t| t.0.clone()),
                        result: SessionCancelResult {
                            cancel_claimed: status == CancelStatus::Claimed,
                            turn_state: turn.as_ref().map(|t| t.1),
                            controller_revision: state.controller_revision,
                        },
                    })
                }
            });
            Ok((CancelResult { status, cleared }, receipt, handle, record))
        };
        let (result, receipt, handle, record) = if policy.is_some() {
            self.access
                .accept_execution_allowed(caller, AutomationMethod::TurnCancel, accept)?
        } else {
            self.access.accept(caller, accept)?
        };
        diagnostic::emit(record);
        if let Some(handle) = handle {
            handle.cancel();
        }
        self.handoff_delegation_owned();
        Ok((result, receipt))
    }

    pub(crate) fn on_agent_enabled_changed(
        self: &Arc<Self>,
        agent_id: &AgentId,
        binding_revision: BindingRevision,
        lifecycle_epoch: u64,
        enabled: bool,
        operation: Option<&OperationId>,
    ) {
        let (handle, record) = {
            let mut state = self.lock();
            if &state.binding.agent_id != agent_id
                || state.binding.binding_revision != binding_revision
                || lifecycle_epoch <= state.binding.last_applied_agent_lifecycle_epoch
            {
                return;
            }
            state.binding.last_applied_agent_lifecycle_epoch = lifecycle_epoch;
            if state.lifecycle.releasing || state.lifecycle.released || state.lifecycle.reclaimed {
                return;
            }
            let handle = if !enabled {
                Self::cancel_compaction_locked(&mut state);
                state
                    .runner
                    .active
                    .as_mut()
                    .and_then(runner::ActiveTurn::claim_cancel)
            } else {
                None
            };
            let newly = handle.is_some();
            self.publish(&mut state);
            let record =
                self.cancel_claim_record(&state, newly, "agent_disabled", operation.cloned(), true);
            (handle, record)
        };
        diagnostic::emit(record);
        if let Some(handle) = handle {
            handle.cancel();
        }
        if enabled {
            self.wake();
        }
    }

    pub(crate) fn is_paused_for_delegation(&self) -> bool {
        self.state
            .lock()
            .expect("Session mutex poisoned")
            .lifecycle
            .is_step_paused()
    }

    pub(crate) fn delegation_pause_link(&self) -> (SessionRef, Option<SessionRef>, bool) {
        let parent = self.live_parent();
        let s = self.lock();
        let self_ref = SessionRef {
            agent_id: s.binding.agent_id.clone(),
            session_id: self.id.clone(),
        };
        (self_ref, parent, s.lifecycle.paused)
    }

    pub(crate) fn set_parent_paused(self: &Arc<Self>, paused: bool) -> bool {
        if !paused {
            let _ = self.ensure_executor();
        }
        let (changed, record) = {
            let mut state = self.lock();
            if state.lifecycle.lifecycle != SessionLifecycle::Open
                || state.lifecycle.releasing
                || state.lifecycle.released
                || state.lifecycle.reclaimed
                || state.lifecycle.parent_paused == paused
            {
                return false;
            }
            let prev = diagnostics::Schedule::capture(&state);
            state.lifecycle.parent_paused = paused;
            if paused {
                state.lifecycle.pause_generation =
                    state.lifecycle.pause_generation.saturating_add(1);
            }
            self.publish(&mut state);
            let reason = if paused {
                "parent_pause"
            } else {
                "parent_resume"
            };
            let mut recs = Vec::new();
            recs.extend(self.scheduling_record(&state, prev, reason, None));
            recs.extend(self.pause_transition_record(&state, prev, reason, None));
            (true, recs)
        };
        diagnostic::emit(record);
        if changed && !paused {
            self.wake();
        }
        changed
    }
}
