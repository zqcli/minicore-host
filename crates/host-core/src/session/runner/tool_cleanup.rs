//! Ordinary tool workers remain owned beyond Runtime's ToolFuture until cleanup completes.
use super::*;
use crate::diagnostics::{self as diagnostic};

pub trait TurnToolCleanup: Send + Sync + 'static {
    fn finish(&self) -> crate::OwnerFuture<'_, Vec<Fault>>;
}

struct UnconfirmedCleanup(Fault);
impl TurnToolCleanup for UnconfirmedCleanup {
    fn finish(&self) -> crate::OwnerFuture<'_, Vec<Fault>> {
        Box::pin(async { Err(self.0.clone()) })
    }
}

pub(in crate::session) struct ToolCleanupWork {
    handles: Vec<Arc<dyn TurnToolCleanup>>,
    output_leases: Vec<Arc<AtomicBool>>,
    started: bool,
    pub(in crate::session) complete: bool,
    pub(in crate::session) fault: Option<Fault>,
}
impl ToolCleanupWork {
    pub(in crate::session) fn extend(&mut self, handles: Vec<Arc<dyn TurnToolCleanup>>) {
        assert!(!self.started, "remote rebind must precede Turn cleanup");
        self.handles.extend(handles);
    }
    pub(in crate::session) fn new(handles: Vec<Arc<dyn TurnToolCleanup>>) -> Self {
        Self {
            handles,
            output_leases: Vec::new(),
            started: false,
            complete: false,
            fault: None,
        }
    }
    pub(in crate::session) fn pending(&self) -> bool {
        !self.complete && (!self.handles.is_empty() || self.fault.is_some())
    }
    pub(in crate::session) fn record_unconfirmed(&mut self, fault: Fault) {
        let fault = crate::resources::normalize_unconfirmed_cleanup_fault(fault);
        if self.started {
            self.complete = false;
            self.fault.get_or_insert(fault);
        } else {
            self.handles.push(Arc::new(UnconfirmedCleanup(fault)));
        }
    }
    pub(in crate::session) fn retain_output(&mut self, live: Arc<AtomicBool>) -> bool {
        if self.started || self.handles.is_empty() {
            return false;
        }
        self.output_leases.push(live);
        true
    }
}

impl SessionController {
    pub(in crate::session) async fn finish_tool_cleanup(&self, turn_id: &TurnId) -> bool {
        let handles = {
            let mut state = self.lock();
            let Some(active) = state
                .runner
                .active
                .as_mut()
                .filter(|a| &a.info.id == turn_id)
            else {
                return false;
            };
            if active.tool_cleanup.started {
                return active.tool_cleanup.complete;
            }
            debug_assert_eq!(active.info.state, TurnState::Finalizing);
            active.tool_cleanup.started = true;
            active.tool_cleanup.handles.clone()
        };
        let (mut issues, mut unconfirmed) = (Vec::new(), None);
        for handle in handles {
            let res = AssertUnwindSafe(handle.finish())
                .catch_unwind()
                .await
                .unwrap_or_else(|_| {
                    Err(err(
                        FaultKind::TurnInternalUnexpected,
                        "tool cleanup owner panicked before confirming actual completion",
                    ))
                });
            match res {
                Ok(faults) => issues.extend(faults.into_iter().map(Fault::ensure_diagnostic_id)),
                Err(fault) => {
                    let f = fault.ensure_diagnostic_id();
                    unconfirmed.get_or_insert_with(|| f.clone());
                    issues.push(f);
                }
            }
        }
        let mut state = self.lock();
        let previous = diagnostics::Schedule::capture(&state);
        let Some(active) = state
            .runner
            .active
            .as_mut()
            .filter(|a| &a.info.id == turn_id)
        else {
            return false;
        };
        if let Some(fault) = active.tool_cleanup.fault.take() {
            unconfirmed.get_or_insert_with(|| fault.clone());
            issues.push(fault);
        }
        let complete = unconfirmed.is_none();
        let source = self.turn_identity(&active.info);
        let records: Vec<_> = issues
            .iter()
            .map(|f| diagnostics::cleanup_failed(&source, &active.info, f, complete))
            .collect();
        active.info.cleanup_faults.extend(issues);
        active.tool_cleanup.fault = unconfirmed;
        active.tool_cleanup.complete = complete;
        let released = if complete {
            for lease in active.tool_cleanup.output_leases.drain(..) {
                lease.store(false, Ordering::SeqCst);
            }
            std::mem::take(&mut active.tool_cleanup.handles)
        } else {
            Vec::new()
        };
        if let Some(fault) = active.tool_cleanup.fault.clone() {
            state.lifecycle.set_lifecycle_block(fault);
        }
        let diags = if complete {
            self.publish_cleaned_tool_results(&mut state, turn_id)
        } else {
            Vec::new()
        };
        self.publish(&mut state);
        let records: Vec<_> = records
            .into_iter()
            .map(|r| r.published(state.controller_revision, state.runner_revision))
            .collect();
        let scheduling = self.scheduling_record(&state, previous, "cleanup_finished", None);
        drop(state);
        drop(released);
        diagnostic::emit(diags);
        diagnostic::emit(records);
        diagnostic::emit(scheduling);
        complete
    }

    pub(in crate::session) fn claim_turn(
        &self,
        turn_id: &TurnId,
        outcome: TurnOutcome,
        fault: Option<Fault>,
    ) {
        let mut s = self.lock();
        let prev = diagnostics::Schedule::capture(&s);
        let Some(active) = s.runner.active.as_mut().filter(|a| &a.info.id == turn_id) else {
            return;
        };
        let newly = active.claim_terminal(outcome, fault);
        self.publish(&mut s);
        let (record, sched) = (
            self.terminal_claim_record(&s, newly),
            self.scheduling_record(&s, prev, "finalizing", None),
        );
        drop(s);
        diagnostic::emit(record);
        diagnostic::emit(sched);
    }

    pub(in crate::session) async fn finish_turn(
        self: &Arc<Self>,
        turn_id: &TurnId,
        outcome: TurnOutcome,
        fault: Option<Fault>,
    ) {
        self.claim_turn(turn_id, outcome, fault);
        let _ = self.save_history(turn_id, &[]).await;
        let _ = self.save_partial(turn_id).await;
        if !self.finish_tool_cleanup(turn_id).await {
            self.settle_external_turn(turn_id).await;
            return;
        }
        let _ = self.save_terminal(turn_id).await;
        self.settle_external_turn(turn_id).await;
        let mut s = self.lock();
        if s.runner
            .active
            .as_ref()
            .is_none_or(|a| &a.info.id != turn_id || !a.tool_cleanup.complete)
        {
            return;
        }
        let mut active = s.runner.active.take().expect("checked Turn");
        active.info.state = TurnState::Finished;
        let result = TurnResult { info: active.info };
        let interaction_records = self.observe_finished(
            &mut s,
            &result.info,
            active.deadline_expired,
            active._activation.observers.as_deref(),
        );
        let record = diagnostics::turn_finished(
            &self.turn_identity(&result.info),
            &result.info,
            active.started_at,
        );
        s.runner.last_visible_result = Some(turn_id.clone());
        if let Some(o) = result.info.outcome {
            s.runner.last_outcome = Some(o);
        }
        let settlement = active.delegation.map(|task| {
            let records = s
                .transcript
                .records
                .as_deref()
                .and_then(|r| r.get(active.start_record..))
                .unwrap_or_default();
            let (response_text, partial_text) = delegation::extract_turn_texts(records, turn_id);
            s.pending_settlements += 1;
            crate::ExecutedSettlement {
                task_message_id: task.task_message_id,
                target: SessionRef {
                    agent_id: s.binding.agent_id.clone(),
                    session_id: self.id.clone(),
                },
                turn_id: turn_id.clone(),
                outcome: result.info.outcome.expect("terminal outcome was claimed"),
                response_text,
                partial_text,
                fault: result.info.fault.clone(),
                cleanup_faults: result.info.cleanup_faults.clone(),
                closed: s.lifecycle.lifecycle != SessionLifecycle::Open
                    || s.lifecycle.host_stopping,
            }
        });
        if let Some(obs) = s.live_output.turns.get_mut(turn_id) {
            obs.evict_finished();
        }
        let records = active.start_record..s.transcript.position as usize;
        s.runner
            .completed
            .insert(turn_id.clone(), RetainedTurnResult { result, records });
        self.checkpoint_activity_locked(&mut s);
        let prev = s.lifecycle.lifecycle;
        Self::finish_memory_close(&mut s);
        self.publish(&mut s);
        let record = record.published(s.controller_revision, s.runner_revision);
        let closed = self.closed_record(&s, prev);
        drop(s);
        diagnostic::emit(interaction_records);
        record.emit();
        diagnostic::emit(closed);
        if let Some(payload) = settlement {
            if let Ok(host) = self.access.host_owned() {
                host.collaboration.settle_executed(payload);
            }
            self.complete_settlements(1);
        } else {
            self.notify_idle_owned();
        }
    }
}
