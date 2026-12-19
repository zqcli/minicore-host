//! External agent Turn adapter bridging `ExternalAgentRunner`/`ExternalAgentTurnSink` onto `SessionController`.
mod coordinator;
use super::interaction::SessionToolHost;
use super::*;
use crate::diagnostics::{self as diagnostic};
use crate::session::live_output::ToolRecord;
use crate::{
    ApprovalRisk, BoundExternalAgentResources, ExternalAgentTurnRequest, ExternalAgentTurnSink,
    OwnerFuture, ToolCallState,
};
use coordinator::ExternalTurnCoordinator;
use minicore_host_runtime::{model::ModelCallEvent, tools::ToolName};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

struct SessionExternalAgentSink {
    session: Arc<SessionController>,
    turn_id: TurnId,
    resources: BoundExternalAgentResources,
    cancellation: CancellationToken,
    coordinator: ExternalTurnCoordinator,
    steer_tx: mpsc::Sender<()>,
}

impl ExternalAgentTurnSink for SessionExternalAgentSink {
    fn record_unconfirmed_cleanup(&self, fault: Fault) {
        let mut state = self.session.lock();
        if let Some(active) = state.runner.active.as_mut()
            && active.info.id == self.turn_id
        {
            active.tool_cleanup.record_unconfirmed(fault);
        }
    }

    fn begin_model_step(&self) -> u32 {
        let mut state = self.session.lock();
        let active = state.runner.active.as_ref().expect("owned Turn");
        let response_index = active.info.requests;
        let started = {
            self.session.enter_model_step_locked(
                &mut state,
                &self.turn_id,
                response_index,
                false,
                1,
            )
        };
        drop(state);
        if let Some((source, loop_id, model)) = started {
            SessionController::emit_model_started(&source, loop_id, response_index, &model);
        }
        u32::try_from(response_index).expect("Turn request index")
    }

    fn execute_host_tool<'a>(
        &'a self,
        name: &'a str,
        arguments: serde_json::Value,
        cancel: CancellationToken,
    ) -> OwnerFuture<'a, minicore_host_runtime::ToolResultHistory> {
        Box::pin(self.execute(name, arguments, cancel))
    }
    fn try_complete_turn(&self) -> OwnerFuture<'_, Option<String>> {
        Box::pin(self.complete())
    }

    fn emit_model_delta(&self, response_index: u64, channel: &str, delta: &str) {
        let Ok(request_index) = u32::try_from(response_index) else {
            return;
        };
        let event = match channel {
            "reasoning" => ModelCallEvent::ReasoningDelta(Text::new(delta)),
            _ => ModelCallEvent::TextDelta(Text::new(delta)),
        };
        self.session
            .observe_model_call(&self.turn_id, request_index, event);
    }

    fn start_tool_call(
        &self,
        response_index: u64,
        call_id: &str,
        name: &str,
        arguments: serde_json::Value,
    ) {
        if !call_id.starts_with("po_") {
            return;
        }
        let Ok(id) = ToolCallId::new(call_id) else {
            return;
        };
        let mut state = self.session.lock();
        let Some(active) = state
            .runner
            .active
            .as_mut()
            .filter(|a| a.info.id == self.turn_id)
        else {
            return;
        };
        if active.info.phase != Some(TurnPhase::Tools) {
            active.info.tool_rounds += 1;
        }
        active.info.phase = Some(TurnPhase::Tools);
        let source = self.session.turn_identity(&active.info);
        let revision = state.next_runner_rev();
        let tool_source = ToolCallIdentity {
            turn: source,
            tool_call_id: id.clone(),
        };
        let mut record = ToolRecord::new(
            revision,
            response_index,
            name.to_owned(),
            arguments.into(),
            ToolCallState::Running,
            Some(Instant::now()),
        );
        let started_record = SessionController::publish_tool_started_locked(
            &self.session.access,
            &tool_source,
            &mut record,
            revision,
            false,
        );
        state
            .live_output
            .turns
            .entry(self.turn_id.clone())
            .or_default()
            .tools
            .insert(id, record);
        self.session.publish(&mut state);
        drop(state);
        diagnostic::emit(started_record);
    }

    fn emit_tool_output(&self, call_id: &str, channel: &str, text: &str) {
        if channel.is_empty() || text.is_empty() {
            return;
        }
        if !call_id.starts_with("po_") {
            return;
        }
        let Ok(id) = ToolCallId::new(call_id) else {
            return;
        };
        let mut state = self.session.lock();
        let Some(active) = state
            .runner
            .active
            .as_ref()
            .filter(|a| a.info.id == self.turn_id)
        else {
            return;
        };
        let source = self.session.turn_identity(&active.info);
        let Some(tool) = state.live_output.tool_mut(&self.turn_id, &id) else {
            return;
        };
        SessionController::push_tool_output_locked(
            &self.session.access,
            source,
            id,
            tool,
            channel,
            text,
        );
    }

    fn commit_history_items<'a>(&'a self, items: Vec<HistoryItem>) -> OwnerFuture<'a, ()> {
        Box::pin(async move {
            if items.iter().any(|item| match item {
                HistoryItem::Assistant(a) => a.content.iter().any(|part| {
                    matches!(part,
                    minicore_host_runtime::model::AssistantPart::ToolCall(call)
                    if call.tool_call_id().as_str().starts_with("hc_"))
                }),
                HistoryItem::ToolResult(r) => r.call_id.as_str().starts_with("hc_"),
                _ => false,
            }) {
                return Err(err(
                    FaultKind::TurnModelRequestFailed,
                    "external history used a reserved Host tool ID",
                ));
            }
            self.commit(items).await?;
            if self.has_pending_steering() {
                let _ = self.steer_tx.try_send(());
            }
            Ok(())
        })
    }

    fn request_approval<'a>(
        &'a self,
        tool_name: &'a str,
        prompt: String,
        risk: ApprovalRisk,
        cancel: CancellationToken,
    ) -> OwnerFuture<'a, bool> {
        Box::pin(async move {
            let name = tool_name.parse::<ToolName>().map_err(|_| {
                err(
                    FaultKind::TurnModelRequestFailed,
                    "external approval requested an invalid tool name",
                )
            })?;
            tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => Ok(false),
                _ = cancel.cancelled() => Ok(false),
                result = self.session.wait_serialized_approval(
                    &self.turn_id,
                    self.coordinator.permission_id(),
                    name,
                    prompt,
                    risk,
                ) => result,
            }
        })
    }

    fn record_external_session<'a>(&'a self, reference: ExternalSessionRef) -> OwnerFuture<'a, ()> {
        Box::pin(async move {
            {
                let mut state = self.session.lock();
                let epoch = state.binding_epoch;
                let changed = state.external.session.as_ref() != Some(&reference);
                let active = state
                    .runner
                    .active
                    .as_mut()
                    .filter(|a| a.info.id == self.turn_id)
                    .ok_or_else(|| {
                        err(
                            FaultKind::SessionTurnNotFound,
                            "external session has no owning Turn",
                        )
                    })?;
                if active.binding_epoch != epoch {
                    return Err(err(
                        FaultKind::SessionConfigConflict,
                        "external binding changed during Turn",
                    ));
                }
                if reference.external_agent != active.info.config.source
                    || !self
                        .resources
                        .resume_domain
                        .accepts(reference.resume_domain.as_deref())
                {
                    return Err(source_mismatch());
                }
                if changed {
                    // A new reference advances the epoch for its own Turn too.
                    active.binding_epoch += 1;
                    active.info.context_used_tokens = None;
                    active.info.context_window_tokens = None;
                    state.binding_epoch += 1;
                    state.external.session = Some(reference);
                    state.external.context = None;
                    self.session.publish(&mut state);
                }
            }
            // Keep the reference in memory on failure so the next explicit
            // attempt saves/resumes the same upstream session.
            self.session.save_external_session_reference().await
        })
    }

    fn has_pending_steering(&self) -> bool {
        self.session
            .has_pending_external_agent_steering(&self.turn_id)
    }
    fn claim_steering(&self) -> Option<String> {
        self.session.consume_external_agent_steering(&self.turn_id)
    }

    fn report_context_usage(&self, used_tokens: u64, window_tokens: Option<u64>) {
        let mut state = self.session.lock();
        let state = &mut *state;
        let Some(active) = state
            .runner
            .active
            .as_mut()
            .filter(|a| a.info.id == self.turn_id)
        else {
            return;
        };
        if active.binding_epoch != state.binding_epoch {
            return;
        }
        let window = window_tokens
            .filter(|&w| w > 0)
            .or(active.info.context_window_tokens);
        let live_changed = active.info.context_used_tokens != Some(used_tokens)
            || active.info.context_window_tokens != window;
        active.info.context_used_tokens = Some(used_tokens);
        active.info.context_window_tokens = window;
        let mut snapshot_changed = false;
        if let Some(reference) = &state.external.session {
            let snap = ExternalContextSnapshot {
                model: active.context_binding.model.model.clone(),
                external_session_id: reference.session_id.clone(),
                used_tokens,
                window_tokens: window,
            };
            if state.external.context.as_ref() != Some(&snap) {
                state.external.context = Some(snap);
                snapshot_changed = true;
                self.session.checkpoint_activity_locked(state);
            }
        }
        if live_changed || snapshot_changed {
            self.session.publish(state);
        }
    }

    fn report_external_compaction(&self) {
        let mut state = self.session.lock();
        let epoch = state.binding_epoch;
        if let Some(active) = state
            .runner
            .active
            .as_mut()
            .filter(|active| active.info.id == self.turn_id && active.binding_epoch == epoch)
        {
            // Only a subsequent usage_update can describe the new checkpoint.
            active.info.context_used_tokens = None;
            active.info.context_window_tokens = None;
            if state.external.context.take().is_some() {
                self.session.checkpoint_activity_locked(&mut state);
            }
            self.session
                .refresh_prompts_after_compaction_locked(&mut state);
            self.session.publish(&mut state);
        }
    }

    fn report_external_title(&self, title: String) {
        let cleaned = title
            .replace('\0', "")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if cleaned.is_empty() {
            return;
        }
        let clamped: String = cleaned.chars().take(120).collect();
        let mut state = self.session.lock();
        if state.info.title.is_some()
            || state
                .runner
                .active
                .as_ref()
                .is_none_or(|a| a.info.id != self.turn_id)
        {
            return;
        }
        state.info.title = Some(clamped);
        self.session.checkpoint_activity_locked(&mut state);
        self.session.publish(&mut state);
    }
}

pub(super) fn format_external_agent_input_batch(batch: &[QueuedInput]) -> String {
    batch
        .iter()
        .filter_map(|entry| {
            let text = entry.message.text.trim();
            if text.is_empty() {
                return None;
            }
            Some(match &entry.source {
                MessageSource::User {} => text.to_owned(),
                MessageSource::Agent {
                    source,
                    member,
                    agent_name,
                    ..
                } => {
                    let label = member
                        .as_deref()
                        .or(agent_name.as_deref())
                        .unwrap_or_else(|| source.agent_id.as_str());
                    format!("[Message from agent `{label}`]:\n{text}")
                }
            })
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn source_mismatch() -> Fault {
    err(
        FaultKind::SessionConfigInvalid,
        "external session does not match the effective Agent source or resume domain",
    )
}

impl SessionController {
    pub(super) async fn run_external_agent_steps(
        self: &Arc<Self>,
        turn_id: &TurnId,
        resources: BoundExternalAgentResources,
        initial_prompt: String,
    ) -> (TurnOutcome, Option<Fault>) {
        let (loop_id, cancellation, resume_session_id, hooks) = {
            let state = self.lock();
            let active = state.runner.active.as_ref().expect("owned Turn");
            if active.binding_epoch != state.binding_epoch {
                return (
                    TurnOutcome::Failed,
                    Some(err(
                        FaultKind::SessionConfigConflict,
                        "external binding changed before dispatch",
                    )),
                );
            }
            let resume_id = match &state.external.session {
                Some(reference)
                    if reference.external_agent != active.info.config.source
                        || !resources
                            .resume_domain
                            .accepts(reference.resume_domain.as_deref()) =>
                {
                    return (TurnOutcome::Failed, Some(source_mismatch()));
                }
                reference => reference.as_ref().map(|r| r.session_id.clone()),
            };
            (
                active.loop_id,
                active.cancellation.clone(),
                resume_id,
                active._activation.hooks.clone(),
            )
        };
        if !self
            .wait_while_paused(turn_id, resources.options.deadline, &cancellation)
            .await
        {
            return (TurnOutcome::Cancelled, None);
        }
        let prompt_fragments = if let Some(hooks) = hooks.filter(|hooks| hooks.has_prompts()) {
            let fragments = hooks
                .external_prompt(resources.dynamic_prompt_fragments, &cancellation)
                .await;
            if !self
                .wait_while_paused(turn_id, resources.options.deadline, &cancellation)
                .await
            {
                return (TurnOutcome::Cancelled, None);
            }
            match fragments {
                Ok(fragments) => fragments,
                Err(fault) => return (TurnOutcome::Failed, Some(fault)),
            }
        } else {
            Vec::new()
        };
        let (approval_tx, approval_active) = watch::channel(false);
        if let Some(active) = self
            .lock()
            .runner
            .active
            .as_mut()
            .filter(|a| &a.info.id == turn_id)
        {
            active.approval_active = Some(approval_tx);
        }
        let (steer_tx, steer_rx) = mpsc::channel(1);
        let wake = steer_tx.clone();
        let watcher_cancel = CancellationToken::new();
        let (ws, wt, wstop, wtc) = (
            Arc::clone(self),
            turn_id.clone(),
            watcher_cancel.clone(),
            cancellation.clone(),
        );
        let steer_task = tokio::spawn(async move {
            loop {
                let notified = ws.changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if ws.has_pending_external_agent_steering(&wt) {
                    let _ = wake.try_send(());
                }
                tokio::select! { _ = wstop.cancelled() => break, _ = wtc.cancelled() => break, _ = notified => {} }
            }
        });
        struct AbortOnDrop(tokio::task::JoinHandle<()>);
        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let mut steer_task = AbortOnDrop(steer_task);
        let sink: Arc<dyn ExternalAgentTurnSink> = Arc::new(SessionExternalAgentSink {
            session: Arc::clone(self),
            turn_id: turn_id.clone(),
            cancellation: cancellation.clone(),
            resources: resources.clone(),
            coordinator: ExternalTurnCoordinator::default(),
            steer_tx,
        });
        let run_result = resources
            .runner
            .run_turn(ExternalAgentTurnRequest {
                session_id: self.id.clone(),
                turn_id: turn_id.clone(),
                loop_id,
                prompt_text: initial_prompt,
                prompt_fragments,
                approval_active,
                resume_session_id,
                cancellation: cancellation.clone(),
                steer_rx,
                sink,
            })
            .await;
        watcher_cancel.cancel();
        let _ = (&mut steer_task.0).await;
        let claimed = {
            let mut state = self.lock();
            state
                .runner
                .active
                .as_mut()
                .filter(|a| &a.info.id == turn_id)
                .and_then(|active| {
                    if let Some(tx) = active.approval_active.take() {
                        tx.send_replace(false);
                    }
                    active
                        .info
                        .outcome
                        .map(|outcome| (outcome, active.info.fault.clone()))
                })
        };
        if let Some(claimed) = claimed {
            return claimed;
        }
        let stopped = self.turn_stopped(turn_id, resources.options.deadline);
        match run_result {
            Ok(()) if stopped => (TurnOutcome::Cancelled, None),
            Ok(()) => (
                TurnOutcome::Failed,
                Some(Fault::new(
                    FaultKind::TurnModelUpstreamUnclassified,
                    "external agent runner exited without completing the turn through the coordinator",
                )),
            ),
            Err(_) if stopped => (TurnOutcome::Cancelled, None),
            Err(fault) => (TurnOutcome::Failed, Some(fault)),
        }
    }

    fn has_pending_external_agent_steering(&self, turn_id: &TurnId) -> bool {
        self.external_agent_steering_ready(&self.lock(), turn_id)
    }

    fn external_agent_steering_ready(&self, state: &SessionState, turn_id: &TurnId) -> bool {
        let has_running_tools = state.live_output.turns.get(turn_id).is_some_and(|out| {
            out.tools
                .values()
                .any(|t| t.data.state.state != ToolCallState::Finished && t.data.result.is_none())
        });
        self.schedulable(state)
            && !has_running_tools
            && state
                .runner
                .active
                .as_ref()
                .is_some_and(|a| &a.info.id == turn_id && a.info.state == TurnState::Running)
            && state.inbox.has_any_next_step()
    }

    fn consume_external_agent_steering(&self, turn_id: &TurnId) -> Option<String> {
        let (text, records) = {
            let mut state = self.lock();
            if !self.external_agent_steering_ready(&state, turn_id) {
                return None;
            }
            let batch = take_batch(&mut state, false, turn_id);
            let text = format_external_agent_input_batch(&batch);
            let records = self.accept_bound_inputs(&mut state, batch);
            self.publish(&mut state);
            (text, records)
        };
        diagnostic::emit(records);
        (!text.trim().is_empty()).then_some(text)
    }
}
