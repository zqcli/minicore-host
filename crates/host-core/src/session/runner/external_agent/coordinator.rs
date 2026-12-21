//! Merge independent ACP observations and Host executions in request order.
use super::*;
use minicore_host_runtime::{
    AssistantHistory, ToolResultHistory,
    model::{AssistantPart, ModelFinishReason, ToolCall},
    tools::{ToolBatchContext, ToolBatchStop, run_tool_call},
};
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
};

#[derive(Default)]
pub(super) struct ExternalTurnCoordinator {
    calls: AtomicU64,
    in_flight_tools: AtomicUsize,
    permissions: AtomicU64,
    history: tokio::sync::Mutex<HistoryQueue>,
}

struct InFlightTool<'a>(&'a AtomicUsize);
impl Drop for InFlightTool<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

#[derive(Default)]
struct HistoryQueue {
    next: u32,
    pending: BTreeMap<u32, Vec<HistoryItem>>,
    failure: Option<Fault>,
}

impl ExternalTurnCoordinator {
    pub(super) fn permission_id(&self) -> ToolCallId {
        format!(
            "permission_{}",
            self.permissions.fetch_add(1, Ordering::Relaxed)
        )
        .parse()
        .expect("local permission ID")
    }
}

impl SessionExternalAgentSink {
    // ACP can still be streaming wave N when a direct MCP request opens N+1.
    // Return the tool response without waiting for the peer to close wave N.
    pub(super) async fn commit(&self, items: Vec<HistoryItem>) -> Result<(), Fault> {
        let mut queue = self.coordinator.history.lock().await;
        if let Some(fault) = &queue.failure {
            return Err(fault.clone());
        }
        let mut ready = Vec::new();
        for item in items {
            match &item {
                HistoryItem::Assistant(a) => {
                    queue.pending.entry(a.request_index).or_default().push(item)
                }
                HistoryItem::ToolResult(r) if r.request_index >= queue.next => {
                    queue.pending.entry(r.request_index).or_default().push(item)
                }
                _ => ready.push(item),
            }
        }
        while let Some((&idx, _)) = queue.pending.first_key_value() {
            if idx != queue.next {
                break;
            }
            ready.extend(queue.pending.pop_first().expect("queued wave").1);
            queue.next += 1;
        }
        if !ready.is_empty()
            && let Err(fault) = self.session.save_history(&self.turn_id, &ready).await
        {
            queue.failure = Some(fault.clone());
            return Err(fault);
        }
        Ok(())
    }

    pub(super) async fn execute(
        &self,
        name: &str,
        arguments: serde_json::Value,
        cancel: CancellationToken,
    ) -> Result<ToolResultHistory, Fault> {
        self.coordinator
            .in_flight_tools
            .fetch_add(1, Ordering::AcqRel);
        let _tool = InFlightTool(&self.coordinator.in_flight_tools);
        let invalid = || {
            err(
                FaultKind::TurnModelRequestFailed,
                "invalid or disabled Host tool",
            )
        };
        let (tools, policy, reasoning) = self.resources.tools.as_ref().ok_or_else(invalid)?;
        let name = name.parse::<ToolName>().map_err(|_| invalid())?;
        if tools.get(&name).is_none() || !arguments.is_object() {
            return Err(invalid());
        }
        let seq = self.coordinator.calls.fetch_add(1, Ordering::Relaxed);
        let id: ToolCallId = format!("hc_{seq}").parse().expect("local execution ID");
        let call = ToolCall::new(id.clone(), name, arguments, 0).map_err(|_| invalid())?;
        let options = &self.resources.options;
        let (loop_id, request_index, started) = loop {
            tokio::select! {
                _ = cancel.cancelled() => return Err(invalid()),
                ready = self.session.wait_while_paused(&self.turn_id, options.deadline, &self.cancellation) => {
                    if !ready { return Err(invalid()); }
                }
            }
            let mut state = self.session.lock();
            if cancel.is_cancelled()
                || self
                    .session
                    .stop_turn_locked(&mut state, &self.turn_id, options.deadline)
            {
                return Err(invalid());
            }
            if state.lifecycle.is_step_paused() {
                continue;
            }
            let active = state.runner.active.as_ref().expect("owned Turn");
            let loop_id = active.loop_id;
            let index = active.info.requests;
            let started =
                self.session
                    .enter_model_step_locked(&mut state, &self.turn_id, index, false, 1);
            let active = state.runner.active.as_mut().expect("owned Turn");
            active.info.phase = Some(TurnPhase::Tools);
            active.info.tool_rounds += 1;
            let rec = ToolRecord::new(
                state.next_runner_rev(),
                index,
                call.name().as_str().to_owned(),
                call.shared_arguments(),
                ToolCallState::Pending,
                None,
            );
            state
                .live_output
                .turns
                .entry(self.turn_id.clone())
                .or_default()
                .tools
                .insert(id, rec);
            self.session.publish(&mut state);
            break (
                loop_id,
                u32::try_from(index).expect("Turn request index"),
                started,
            );
        };
        if let Some((source, loop_id, model)) = started {
            SessionController::emit_model_started(
                &source,
                loop_id,
                u64::from(request_index),
                &model,
            );
        }
        self.commit(vec![HistoryItem::Assistant(AssistantHistory {
            loop_id,
            request_index,
            model: self.resources.runner.descriptor().model_ref.clone(),
            reasoning: *reasoning,
            content: vec![AssistantPart::ToolCall(call.clone())],
            provider_replay: None,
            finish_reason: ModelFinishReason::ToolCalls,
            usage: Default::default(),
            timing: None,
        })])
        .await?;
        let host = SessionToolHost {
            session: self.session.clone(),
            turn_id: self.turn_id.clone(),
        };
        let session = self.session.clone();
        let turn_id = self.turn_id.clone();
        let ctx = ToolBatchContext {
            loop_id,
            request_index,
            cancellation: cancel,
            deadline: options.deadline.map(tokio::time::Instant::into_std),
            tool_timeout: options.tool_timeout,
            output_emitter: Some(Arc::new(move |id, ch, text| {
                session.emit_tool_batch_output(&turn_id, id, ch, text)
            })),
        };
        let report = run_tool_call(tools, Some(policy.as_ref()), &call, &ctx, &host).await;
        self.commit(vec![HistoryItem::ToolResult(report.result.clone())])
            .await?;
        if let Some(stop) = report.stop
            && !matches!(stop, ToolBatchStop::Cancelled)
        {
            let fault = err(
                FaultKind::TurnModelRequestFailed,
                "Host tool execution stopped",
            );
            self.coordinator.history.lock().await.failure = Some(fault.clone());
            return Err(fault);
        }
        Ok(report.result)
    }

    pub(super) async fn complete(&self) -> Result<Option<String>, Fault> {
        let deadline = self.resources.options.deadline;
        let scope = self.resources.runner.recovery_scope();
        let interrupted = || {
            err(
                FaultKind::TurnModelRequestFailed,
                "external Turn interrupted or has unfinished tools",
            )
        };
        loop {
            if !self
                .session
                .wait_while_paused(&self.turn_id, deadline, &self.cancellation)
                .await
            {
                return Err(interrupted());
            }
            let queue = self.coordinator.history.lock().await;
            if let Some(fault) = &queue.failure {
                return Err(fault.clone());
            }
            let mut state = self.session.lock();
            if self
                .session
                .stop_turn_locked(&mut state, &self.turn_id, deadline)
            {
                return Err(interrupted());
            }
            if state.lifecycle.is_step_paused() {
                continue;
            }
            let active = state.runner.active.as_ref().expect("owned Turn");
            if let Some(scope) = scope
                && (active.external_turn.identity_conflict
                    || state.external.recovery.as_ref().is_none_or(|saved| {
                        saved.scope != scope
                            || active.external_turn.provisional.as_ref() != Some(&saved.reference)
                    })
                    || state.metadata.recovery_needs_sync)
            {
                return Err(source_mismatch());
            }
            if self.coordinator.in_flight_tools.load(Ordering::Acquire) != 0
                || !queue.pending.is_empty()
                || active.pending_interaction.is_some()
                || state
                    .live_output
                    .turns
                    .get(&self.turn_id)
                    .is_some_and(|out| out.tools.values().any(|tool| tool.data.result.is_none()))
            {
                return Err(interrupted());
            }
            if self.session.schedulable(&state) && state.inbox.user.has_next_step() {
                let batch = take_batch(&mut state, false, &self.turn_id);
                let text = format_external_agent_input_batch(&batch);
                let records = self.session.accept_bound_inputs(&mut state, batch);
                self.session.publish(&mut state);
                drop(state);
                drop(queue);
                diagnostic::emit(records);
                return Ok(Some(text));
            }
            state
                .runner
                .active
                .as_mut()
                .expect("owned Turn")
                .claim_terminal(TurnOutcome::Completed, None);
            self.session.publish(&mut state);
            return Ok(None);
        }
    }
}
