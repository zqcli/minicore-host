//! Ordinary tool workers remain owned beyond Runtime's ToolFuture until cleanup completes.
use super::*;
use crate::diagnostics::{self as diagnostic};

pub trait TurnToolCleanup: Send + Sync + 'static {
    fn finish(&self) -> crate::OwnerFuture<'_, Vec<Fault>>;
}

pub(in crate::session) struct ToolCleanupWork {
    handles: Vec<Arc<dyn TurnToolCleanup>>,
    output_leases: Vec<Arc<AtomicBool>>,
    started: bool,
    pub(in crate::session) complete: bool,
    pub(in crate::session) fault: Option<Fault>,
}
impl ToolCleanupWork {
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
        !self.complete && !self.handles.is_empty()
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
        let diags = if complete {
            self.publish_cleaned_tool_results(&mut state, turn_id)
        } else {
            Vec::new()
        };
        if !complete && state.lifecycle.block_reason.is_none() {
            state.lifecycle.block_reason = state
                .runner
                .active
                .as_ref()
                .unwrap()
                .tool_cleanup
                .fault
                .clone();
        }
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
            return;
        }
        let _ = self.save_terminal(turn_id).await;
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
        s.runner.completion_order.push(turn_id.clone());
        s.runner.last_visible_result = Some(turn_id.clone());
        if let Some(o) = result.info.outcome {
            s.runner.last_outcome = Some(o);
        }
        {
            let s = &mut *s;
            if s.team.active_child.is_some() || s.team.retained_spec.is_some() {
                s.team.record_turn_result(
                    &result,
                    s.transcript.records.as_deref().unwrap_or_default(),
                );
            }
        }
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
        self.handoff_delegation_owned();
    }
}
