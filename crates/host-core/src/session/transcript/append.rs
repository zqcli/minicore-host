//! Serialized transcript append and immediate usage-ledger push.
use super::*;
use crate::usage::SessionUsageLabels;
use minicore_host_runtime::diagnostics::Context;
use minicore_host_runtime::model::AssistantPart;
use std::collections::HashSet;

impl TranscriptState {
    fn validate_batch(
        &self,
        start: usize,
        loop_id: LoopId,
        items: &[HistoryItem],
    ) -> Result<(), Fault> {
        if !self.loaded || self.records.is_none() {
            return Err(err(
                FaultKind::SessionHistoryWriteFailed,
                "history is not loaded",
            ));
        }
        let history = self.runtime_items.get(start..).ok_or_else(stale_history)?;
        // ACP may finish parallel tools from an earlier wave. Replay only the
        // suffix needed by this batch, borrowing identities, never payloads.
        let earliest = items
            .iter()
            .filter_map(|item| match item {
                HistoryItem::ToolResult(r) => Some(r.request_index),
                _ => None,
            })
            .min()
            .unwrap_or(u32::MAX);
        let mut next = 0_u64;
        let mut pending = HashSet::new();
        let from = history
            .iter()
            .rposition(
                |item| matches!(item, HistoryItem::Assistant(a) if a.request_index <= earliest),
            )
            .unwrap_or(0);
        for item in &history[from..] {
            match item {
                HistoryItem::Assistant(a) => {
                    next = u64::from(a.request_index) + 1;
                    pending.extend(tool_keys(a));
                }
                HistoryItem::ToolResult(r) => {
                    pending.remove(&(r.request_index, &r.call_id, &r.tool_name));
                }
                _ => {}
            }
        }
        for item in items {
            match item {
                HistoryItem::Assistant(a)
                    if a.loop_id == loop_id && u64::from(a.request_index) == next =>
                {
                    next += 1;
                    for key in tool_keys(a) {
                        if !pending.insert(key) {
                            return Err(stale_history());
                        }
                    }
                }
                HistoryItem::ToolResult(r)
                    if r.loop_id == loop_id
                        && pending.remove(&(r.request_index, &r.call_id, &r.tool_name)) => {}
                _ => return Err(stale_history()),
            }
        }
        Ok(())
    }

    fn append_batch(
        &mut self,
        start: usize,
        loop_id: LoopId,
        items: &[HistoryItem],
        build: impl FnMut(&HistoryItem, u32, u64) -> HistoryRecord,
    ) -> Result<Vec<HistoryRecord>, Fault> {
        self.validate_batch(start, loop_id, items)?;
        Ok(self.apply_validated_batch(items, build))
    }

    fn apply_validated_batch(
        &mut self,
        items: &[HistoryItem],
        mut build: impl FnMut(&HistoryItem, u32, u64) -> HistoryRecord,
    ) -> Vec<HistoryRecord> {
        let mut records = Vec::with_capacity(items.len());
        for item in items {
            let index = match item {
                HistoryItem::Assistant(a) => a.request_index,
                HistoryItem::ToolResult(r) => r.request_index,
                _ => unreachable!("validated runtime item"),
            };
            let record = build(item, index, self.position);
            // Only tree selection can fail for a loaded transcript. Runtime
            // entries always extend the current route.
            self.push_record(record.clone())
                .expect("loaded runtime append");
            Arc::make_mut(&mut self.runtime_items).push(item.clone());
            records.push(record);
        }
        records
    }
}

fn tool_keys(
    a: &minicore_host_runtime::AssistantHistory,
) -> impl Iterator<
    Item = (
        u32,
        &minicore_host_runtime::ToolCallId,
        &minicore_host_runtime::tools::ToolName,
    ),
> {
    a.content.iter().filter_map(move |part| match part {
        AssistantPart::ToolCall(call) => Some((a.request_index, call.tool_call_id(), call.name())),
        _ => None,
    })
}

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
            let (loop_id, start, usage_source, load_id) = (
                active.loop_id,
                active.start_history,
                active.usage_source.clone(),
                active.info.load_id.clone(),
            );
            let execution = execution_origin(&state);
            let replay_origin = active.replay_origin.clone();
            let accepted_at = Timestamp::now();
            let SessionState {
                transcript,
                live_output,
                ..
            } = &mut *state;
            let new_records =
                transcript.append_batch(start, loop_id, items, |item, index, position| {
                    let mut record = HistoryRecord::at(
                        self.id.clone(),
                        position,
                        accepted_at,
                        HistoryEntry::Runtime {
                            turn_id: turn_id.clone(),
                            response_index: index,
                            item: item.clone(),
                        },
                    );
                    record.execution = Some(execution.clone());
                    if matches!(item, HistoryItem::Assistant(_)) {
                        record.replay_origin = replay_origin.clone();
                    }
                    match item {
                        HistoryItem::ToolResult(res) => {
                            record.delegations = live_output
                                .turns
                                .get(turn_id)
                                .and_then(|t| t.tools.get(&res.call_id))
                                .map(|t| t.data.state.delegations.clone())
                                .unwrap_or_default();
                        }
                        _ => record.usage_source = usage_source.clone(),
                    }
                    record
                })?;
            let cursor = state.transcript.runtime_items.len();
            if let Some(a) = state.runner.active.as_mut() {
                a.save_cursor = cursor;
            }
            let diags = if new_records.is_empty() {
                Vec::new()
            } else {
                state.info.last_activity_at = state.info.last_activity_at.max(accepted_at);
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
            record.execution = Some(execution_origin(&state));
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
                let mut record = HistoryRecord::at(
                    self.id.clone(),
                    state.transcript.position,
                    recorded_at,
                    HistoryEntry::TurnFinished {
                        remote_delivery: active
                            .info
                            .config
                            .source
                            .is_external()
                            .then(|| active.external_turn.remote_delivery()),
                        finished_at: recorded_at,
                        requests: active.info.requests,
                        tool_rounds: active.info.tool_rounds,
                        model_attempts: active.info.model_attempts.clone(),
                        turn_id: turn_id.clone(),
                        outcome,
                        reason,
                    },
                );
                record.execution = Some(execution_origin(&state));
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
            self.push_filtered_usage_records(batch.labels, usage_records);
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
                    state.lifecycle.set_block_reason(fault.clone());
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

#[cfg(test)]
mod tests {
    use super::*;
    use minicore_host_runtime::{
        AssistantHistory, ToolResultHistory,
        model::{ModelFinishReason, ReasoningPreference, ToolCall, Usage},
        tools::{ToolOutput, ToolResultOutcome},
    };

    #[test]
    fn invalid_second_item_leaves_transcript_unchanged() {
        let id = SessionId::new().unwrap();
        let turn_id = TurnId::new().unwrap();
        let loop_id = LoopId::new().unwrap();
        let now = Timestamp::now();
        let (mut transcript, _) = TranscriptState::new(&id, now, StorageMode::Memory, vec![]);
        let build = |item: &HistoryItem, response_index, position| {
            HistoryRecord::at(
                id.clone(),
                position,
                now,
                HistoryEntry::Runtime {
                    turn_id: turn_id.clone(),
                    response_index,
                    item: item.clone(),
                },
            )
        };
        let call = ToolCall::new(
            "call".parse().unwrap(),
            "read".parse().unwrap(),
            serde_json::json!({}),
            0,
        )
        .unwrap();
        let result = ToolResultHistory {
            loop_id,
            request_index: 0,
            call_id: call.tool_call_id().clone(),
            tool_name: call.name().clone(),
            outcome: ToolResultOutcome::Success,
            output: ToolOutput::new("ok").unwrap(),
        };
        let assistant = HistoryItem::Assistant(AssistantHistory {
            loop_id,
            request_index: 0,
            model: "fixture/model".parse().unwrap(),
            reasoning: ReasoningPreference::Auto,
            content: vec![AssistantPart::ToolCall(call)],
            provider_replay: None,
            finish_reason: ModelFinishReason::ToolCalls,
            usage: Usage::default(),
            timing: None,
        });
        for invalid in [
            ToolResultHistory {
                loop_id: LoopId::new().unwrap(),
                ..result.clone()
            },
            ToolResultHistory {
                request_index: 1,
                ..result.clone()
            },
        ] {
            assert!(
                transcript
                    .append_batch(
                        0,
                        loop_id,
                        &[assistant.clone(), HistoryItem::ToolResult(invalid)],
                        build
                    )
                    .is_err()
            );
            assert_eq!(transcript.position, 0);
            assert!(transcript.tree.route().is_empty());
            assert!(transcript.tree.nodes().is_empty());
            assert!(transcript.records.as_ref().unwrap().is_empty());
            assert!(transcript.runtime_items.is_empty());
        }
        let result = HistoryItem::ToolResult(result);
        assert!(
            transcript
                .append_batch(0, loop_id, std::slice::from_ref(&result), build)
                .is_err()
        );
        transcript
            .append_batch(0, loop_id, std::slice::from_ref(&assistant), build)
            .unwrap();
        assert!(
            transcript
                .append_batch(0, loop_id, &[result.clone(), result.clone()], build)
                .is_err()
        );
        assert_eq!(transcript.position, 1);
        assert_eq!(transcript.tree.route(), &[0]);
        assert_eq!(transcript.runtime_items.as_slice(), &[assistant]);
        transcript
            .append_batch(0, loop_id, std::slice::from_ref(&result), build)
            .unwrap();
        assert!(
            transcript
                .append_batch(0, loop_id, &[result], build)
                .is_err()
        );
        assert_eq!(transcript.position, 2);
    }
}
