//! Serialized transcript append and immediate usage-ledger push.
use super::*;
use crate::usage::SessionUsageLabels;
use minicore_host_runtime::diagnostics::Context;

pub(in crate::session) struct FlushBatch {
    pub(in crate::session) records: Vec<HistoryRecord>,
    pub(in crate::session) target_pos: u64,
    pub(in crate::session) inherited: u64,
    pub(in crate::session) labels: Option<SessionUsageLabels>,
    pub(in crate::session) ctx: Context,
}

impl SessionController {
    pub(in crate::session) fn prepare_flush(
        &self,
        state: &mut SessionState,
        turn_id: Option<&TurnId>,
        load_id: Option<LoadId>,
    ) -> FlushBatch {
        let (records, target_pos, inherited) = (
            state.transcript.unflush_tail(),
            state.transcript.position,
            state.transcript.inherited_len,
        );
        let labels = Self::labels_from_state(state, None);
        self.publish(state);
        let ctx = Context {
            turn_id: turn_id.cloned(),
            load_id,
            ..diagnostic::session_context(&self.identity())
        };
        FlushBatch {
            records,
            target_pos,
            inherited,
            labels,
            ctx,
        }
    }

    pub(in crate::session) async fn save_history(
        self: &Arc<Self>,
        turn_id: &TurnId,
        items: &[HistoryItem],
    ) -> Result<(), Fault> {
        self.wait_compaction_boundary().await?;
        let _guard = self.append_lock.lock().await;
        let (batch, diags) = {
            let mut state = self.lock();
            let active = state
                .runner
                .active
                .as_ref()
                .filter(|a| &a.info.id == turn_id)
                .ok_or_else(stale_history)?;
            let (loop_id, usage_source, load_id) = (
                active.loop_id,
                active.usage_source.clone(),
                active.info.load_id.clone(),
            );
            if !state.transcript.loaded {
                return Err(err(
                    FaultKind::SessionHistoryWriteFailed,
                    "history is not loaded",
                ));
            }
            let (mut new_records, accepted_at) =
                (Vec::with_capacity(items.len()), Timestamp::now());
            for item in items {
                let index = match item {
                    HistoryItem::Assistant(v) if v.loop_id == loop_id => v.request_index,
                    HistoryItem::ToolResult(v) if v.loop_id == loop_id => v.request_index,
                    _ => return Err(stale_history()),
                };
                let mut record = HistoryRecord::at(
                    self.id.clone(),
                    state.transcript.position,
                    accepted_at,
                    HistoryEntry::Runtime {
                        turn_id: turn_id.clone(),
                        response_index: index,
                        item: item.clone(),
                    },
                );
                match item {
                    HistoryItem::ToolResult(res) => {
                        record.delegations = state
                            .live_output
                            .turns
                            .get(turn_id)
                            .and_then(|t| t.tools.get(&res.call_id))
                            .map(|t| t.data.state.delegations.clone())
                            .unwrap_or_default();
                    }
                    _ => record.usage_source = usage_source.clone(),
                }
                state
                    .transcript
                    .push_runtime_item(item.clone(), record.clone())?;
                state.info.last_activity_at = state.info.last_activity_at.max(accepted_at);
                new_records.push(record);
            }
            let cursor = state.transcript.runtime_items.len();
            if let Some(a) = state.runner.active.as_mut() {
                a.save_cursor = cursor;
            }
            let diags = if new_records.is_empty() {
                Vec::new()
            } else {
                self.checkpoint_activity_locked(&mut state);
                self.observe_history(&mut state, &new_records)
            };
            (
                self.prepare_flush(&mut state, Some(turn_id), Some(load_id)),
                diags,
            )
        };
        diagnostic::emit(diags);
        self.flush_backend_records(batch, "append").await
    }

    pub(in crate::session) async fn save_partial(
        self: &Arc<Self>,
        turn_id: &TurnId,
    ) -> Result<(), Fault> {
        let _guard = self.append_lock.lock().await;
        let batch = {
            let mut state = self.lock();
            let active = state
                .runner
                .active
                .as_ref()
                .filter(|a| &a.info.id == turn_id)
                .ok_or_else(stale_history)?;
            let (loop_id, load_id, recorded_at) = (
                active.loop_id,
                active.info.load_id.clone(),
                Timestamp::now(),
            );
            let Some(partial) = active
                .pending_partial
                .as_ref()
                .filter(|_| !active.partial_accepted)
                .cloned()
            else {
                return Ok(());
            };
            let mut record = HistoryRecord::at(
                self.id.clone(),
                state.transcript.position,
                recorded_at,
                HistoryEntry::Partial {
                    turn_id: turn_id.clone(),
                    loop_id,
                    response_index: partial.request_index,
                    partial,
                },
            );
            record.usage_source = active.usage_source.clone();
            record.usage_model = Some(active.context_binding.model.model.clone());
            state.transcript.push_record(record)?;
            let a = state.runner.active.as_mut().expect("checked Turn");
            a.partial_accepted = true;
            a.pending_partial = None;
            state.info.last_activity_at = state.info.last_activity_at.max(recorded_at);
            self.checkpoint_activity_locked(&mut state);
            self.prepare_flush(&mut state, Some(turn_id), Some(load_id))
        };
        self.flush_backend_records(batch, "partial").await
    }

    pub(in crate::session) async fn save_terminal(
        self: &Arc<Self>,
        turn_id: &TurnId,
    ) -> Result<(), Fault> {
        let _guard = self.append_lock.lock().await;
        let batch = {
            let mut state = self.lock();
            let stopping = state.lifecycle.host_stopping;
            let active = state
                .runner
                .active
                .as_ref()
                .filter(|a| &a.info.id == turn_id)
                .ok_or_else(stale_history)?;
            let (outcome, load_id) = (
                active.info.outcome.expect("terminal claim"),
                active.info.load_id.clone(),
            );
            if !active.terminal_accepted {
                let recorded_at = Timestamp::now();
                let reason = active
                    .info
                    .fault
                    .as_ref()
                    .map(|f| f.message().to_owned())
                    .or_else(|| {
                        (outcome == TurnOutcome::Cancelled).then(|| {
                            if active.deadline_expired {
                                "Turn deadline expired"
                            } else if stopping {
                                "Host Shutdown"
                            } else {
                                "user cancellation"
                            }
                            .into()
                        })
                    });
                let record = HistoryRecord::at(
                    self.id.clone(),
                    state.transcript.position,
                    recorded_at,
                    HistoryEntry::TurnFinished {
                        finished_at: recorded_at,
                        requests: active.info.requests,
                        tool_rounds: active.info.tool_rounds,
                        model_attempts: active.info.model_attempts.clone(),
                        turn_id: turn_id.clone(),
                        outcome,
                        reason,
                    },
                );
                state.transcript.push_record(record)?;
                state
                    .runner
                    .active
                    .as_mut()
                    .expect("checked Turn")
                    .terminal_accepted = true;
                state.info.last_activity_at = state.info.last_activity_at.max(recorded_at);
            }
            self.prepare_flush(&mut state, Some(turn_id), Some(load_id))
        };
        let res = self.flush_backend_records(batch, "terminal").await;
        if res.is_ok() {
            self.checkpoint_tree().await;
        }
        res
    }

    pub(in crate::session) async fn flush_backend_records(
        self: &Arc<Self>,
        batch: FlushBatch,
        phase: &'static str,
    ) -> Result<(), Fault> {
        if batch.records.is_empty() {
            return Ok(());
        }
        let usage_records =
            self.prepare_usage_records(&batch.labels, batch.inherited, &batch.records);
        let result = checked_save(async { self.backend.append(batch.records).await }).await;
        if result.is_ok() {
            self.push_filtered_usage_records(batch.labels, &usage_records);
        }
        let failed = {
            let mut state = self.lock();
            match &result {
                Ok(()) => {
                    state.transcript.flushed_position =
                        state.transcript.flushed_position.max(batch.target_pos);
                    if state
                        .lifecycle
                        .block_reason
                        .as_ref()
                        .is_some_and(|f| f.kind() == Some(FaultKind::SessionHistoryWriteFailed))
                    {
                        state.lifecycle.block_reason = state
                            .runner
                            .active
                            .as_ref()
                            .and_then(|a| a.tool_cleanup.fault.clone());
                    }
                    self.publish(&mut state);
                    None
                }
                Err(fault) => {
                    state.lifecycle.block_reason = Some(fault.clone());
                    self.publish(&mut state);
                    Some(
                        diagnostics::history_failed(
                            batch.ctx,
                            fault,
                            phase,
                            state.controller_revision,
                        )
                        .published(state.controller_revision, state.runner_revision),
                    )
                }
            }
        };
        diagnostic::emit(failed);
        result
    }
}

pub(in crate::session) async fn checked_save(
    future: impl Future<Output = Result<(), Fault>>,
) -> Result<(), Fault> {
    AssertUnwindSafe(future)
        .catch_unwind()
        .await
        .unwrap_or_else(|_| {
            Err(err(
                FaultKind::SessionHistoryWriteFailed,
                "history backend panicked before confirming its save",
            ))
        })
        .map_err(|f| {
            (if f.kind() == Some(FaultKind::SessionHistoryWriteFailed) {
                f
            } else {
                err(FaultKind::SessionHistoryWriteFailed, f.message())
            })
            .ensure_diagnostic_id()
        })
}

fn stale_history() -> Fault {
    err(
        FaultKind::SessionInternalUnexpected,
        "history work does not match its original Turn, Load, and execution range",
    )
}
