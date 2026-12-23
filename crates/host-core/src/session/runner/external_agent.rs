//! External agent Turn adapter bridging `ExternalAgentRunner`/`ExternalAgentTurnSink` onto `SessionController`.
mod continuity;
mod coordinator;
mod dispatch;
mod recovery;
use super::interaction::SessionToolHost;
use super::*;
use crate::diagnostics::{self as diagnostic};
use crate::resources::{ExternalPrepareOutcome, ExternalTurnHistoryMode};
use crate::session::live_output::ToolRecord;
use crate::storage::ExternalRecovery;
use crate::{
    ApprovalRisk, BoundExternalAgentResources, ExternalAgentTurnRequest, ExternalAgentTurnSink,
    OwnerFuture, ToolCallState,
};
pub(in crate::session) use continuity::{ExternalCheckpoint, ExternalTurnState};
use continuity::{HostObservedDelivery, source_mismatch};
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
    callbacks: tokio::sync::RwLock<bool>,
    steer_tx: mpsc::Sender<()>,
}

impl SessionExternalAgentSink {
    fn active_mut<'a>(&self, state: &'a mut SessionState) -> Option<&'a mut ActiveTurn> {
        state
            .runner
            .active
            .as_mut()
            .filter(|a| a.info.id == self.turn_id)
    }

    fn callback(&self) -> Result<tokio::sync::RwLockReadGuard<'_, bool>, Fault> {
        self.callbacks
            .try_read()
            .ok()
            .filter(|open| **open)
            .ok_or_else(|| {
                err(
                    FaultKind::SessionTurnNotFound,
                    "external Turn callback has expired",
                )
            })
    }
}

impl ExternalAgentTurnSink for SessionExternalAgentSink {
    fn record_unconfirmed_cleanup(&self, fault: Fault) {
        let Ok(_callback) = self.callback() else {
            return;
        };
        let mut state = self.session.lock();
        if let Some(active) = self.active_mut(&mut state) {
            active.tool_cleanup.record_unconfirmed(fault);
        }
    }

    fn begin_model_step(&self) -> u32 {
        let Ok(_callback) = self.callback() else {
            return 0;
        };
        let mut state = self.session.lock();
        let active = state.runner.active.as_ref().expect("owned Turn");
        let response_index = active.info.requests;
        let started = self.session.enter_model_step_locked(
            &mut state,
            &self.turn_id,
            response_index,
            false,
            1,
        );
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
        Box::pin(async move {
            let _callback = self.callback()?;
            self.observe(HostObservedDelivery::Acknowledged);
            self.execute(name, arguments, cancel).await
        })
    }
    fn try_complete_turn(&self) -> OwnerFuture<'_, Option<String>> {
        Box::pin(async move {
            let _callback = self.callback()?;
            self.observe(HostObservedDelivery::Acknowledged);
            self.complete().await
        })
    }

    fn emit_model_delta(&self, response_index: u64, channel: &str, delta: &str) {
        let Ok(_callback) = self.callback() else {
            return;
        };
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
        let Ok(_callback) = self.callback() else {
            return;
        };
        if !call_id.starts_with("po_") {
            return;
        }
        let Ok(id) = ToolCallId::new(call_id) else {
            return;
        };
        let mut state = self.session.lock();
        let Some(active) = self.active_mut(&mut state) else {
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
        let started_record = self.session.publish_tool_started_locked(
            SessionController::is_automation_visible_locked(&state),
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
        let Ok(_callback) = self.callback() else {
            return;
        };
        if channel.is_empty() || text.is_empty() || !call_id.starts_with("po_") {
            return;
        }
        let Ok(id) = ToolCallId::new(call_id) else {
            return;
        };
        let mut state = self.session.lock();
        let Some(active) = self.active_mut(&mut state) else {
            return;
        };
        let source = self.session.turn_identity(&active.info);
        let visible = SessionController::is_automation_visible_locked(&state);
        let Some(tool) = state.live_output.tool_mut(&self.turn_id, &id) else {
            return;
        };
        self.session
            .push_tool_output_locked(visible, source, id, tool, channel, text);
    }

    fn commit_history_items<'a>(&'a self, items: Vec<HistoryItem>) -> OwnerFuture<'a, ()> {
        Box::pin(async move {
            let _callback = self.callback()?;
            self.observe(HostObservedDelivery::Acknowledged);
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
            let _callback = self.callback()?;
            self.observe(HostObservedDelivery::Acknowledged);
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

    fn register_provisional_remote(&self, reference: ExternalSessionRef) {
        let Ok(_callback) = self.callback() else {
            return;
        };
        // The registry installs the generation-specific close route before setup/write.
        if let Some(active) = self.active_mut(&mut self.session.lock()) {
            active.external_turn.register_remote(reference);
        }
    }
    fn begin_remote_creation(&self) -> OwnerFuture<'_, ()> {
        Box::pin(self.update_creation(recovery::Creation::Begin))
    }
    fn abort_remote_creation(&self) -> OwnerFuture<'_, ()> {
        Box::pin(self.update_creation(recovery::Creation::Abort))
    }
    fn persist_recovery(&self, reference: ExternalSessionRef) -> OwnerFuture<'_, ()> {
        Box::pin(self.update_creation(recovery::Creation::Bind(reference)))
    }
    fn mark_business_input_dispatched(&self) {
        let Ok(_callback) = self.callback() else {
            return;
        };
        self.observe(HostObservedDelivery::MayHaveBeenDispatched);
    }
    fn authorize_business_input(&self) -> Result<(), Fault> {
        let _callback = self.callback()?;
        let Some(scope) = self.resources.runner.recovery_scope() else {
            return Err(source_mismatch());
        };
        let mut state = self.session.lock();
        let Some(active) = &state.runner.active else {
            return Err(dispatch::interrupted());
        };
        if active.info.id != self.turn_id
            || !active.external_current(&state)
            || active.info.state != TurnState::Running
            || self.cancellation.is_cancelled()
        {
            return Err(dispatch::interrupted());
        }
        let source = &active.info.config.source;
        let Some(reference) = state.external.recovery_for(source, Some(scope))? else {
            return Err(creation_unknown());
        };
        if state.metadata.recovery_needs_sync {
            return Err(creation_unknown());
        }
        if self.resources.capabilities.resume_capability != ExternalResumeCapability::Durable
            || active.external_turn.identity_conflict
            || active.external_turn.provisional.as_ref() != Some(reference)
            || !continuity::valid_reference(&self.resources, source, reference)
        {
            return Err(source_mismatch());
        }
        let active = state.runner.active.as_mut().expect("owned Turn");
        let observed = &mut active.external_turn.observed;
        *observed = (*observed).max(HostObservedDelivery::MayHaveBeenDispatched);
        Ok(())
    }

    fn has_pending_steering(&self) -> bool {
        let Ok(_callback) = self.callback() else {
            return false;
        };
        self.session
            .has_pending_external_agent_steering(&self.turn_id)
    }
    fn claim_steering(&self) -> Option<String> {
        let _callback = self.callback().ok()?;
        self.session.consume_external_agent_steering(&self.turn_id)
    }

    fn report_context_usage(&self, used_tokens: u64, window_tokens: Option<u64>) {
        let Ok(_callback) = self.callback() else {
            return;
        };
        let mut state = self.session.lock();
        let epoch = state.binding_epoch;
        let Some(active) = self.active_mut(&mut state) else {
            return;
        };
        if active.binding_epoch != epoch {
            return;
        }
        let window = window_tokens
            .filter(|&w| w > 0)
            .or(active.info.context_window_tokens);
        let live_changed = active.info.context_used_tokens != Some(used_tokens)
            || active.info.context_window_tokens != window;
        active.info.context_used_tokens = Some(used_tokens);
        active.info.context_window_tokens = window;
        active.external_turn.pending_external_context = Some((used_tokens, window));
        if live_changed {
            self.session.publish(&mut state);
        }
    }

    fn report_external_compaction(&self) {
        let Ok(_callback) = self.callback() else {
            return;
        };
        let mut state = self.session.lock();
        let epoch = state.binding_epoch;
        if let Some(active) = self.active_mut(&mut state)
            && active.binding_epoch == epoch
        {
            // Only a subsequent usage_update can describe the new checkpoint.
            active.info.context_used_tokens = None;
            active.info.context_window_tokens = None;
            active.external_turn.pending_external_context = None;
            active.external_turn.resume = None;
            active.external_turn.coverage = Some(ExternalHistoryCoverage::ExternalCompacted {});
            let invalidate = self
                .session
                .refresh_prompts_after_compaction_locked(&mut state);
            self.session.publish(&mut state);
            drop(state);
            if invalidate {
                self.session.invalidate_prefix();
            }
        }
    }

    fn report_external_title(&self, title: String) {
        let Ok(_callback) = self.callback() else {
            return;
        };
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
        if state.info.title.is_some() || self.active_mut(&mut state).is_none() {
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
                MessageSource::Automation { automation_id } => {
                    format!("[automation:{automation_id}]\n{text}")
                }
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

fn creation_unknown() -> Fault {
    err(
        FaultKind::SessionConfigConflict,
        "remote session creation is unresolved; use /new or /fork",
    )
}

impl SessionController {
    pub(super) async fn run_external_agent_steps(
        self: &Arc<Self>,
        turn_id: &TurnId,
        mut resources: BoundExternalAgentResources,
        initial_prompt: String,
        binding: crate::PreparedTurnBinding,
    ) -> (TurnOutcome, Option<Fault>) {
        let (loop_id, cancellation, hooks) = {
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
            (
                active.loop_id,
                active.cancellation.clone(),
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
                .external_prompt(
                    resources.capabilities.dynamic_prompt_fragments,
                    &cancellation,
                )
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
        let mut sink = self.external_sink(turn_id, &resources, &cancellation, steer_tx);
        let run_result = AssertUnwindSafe(self.dispatch_external(
            &mut resources,
            binding,
            ExternalAgentTurnRequest {
                session_id: self.id.clone(),
                turn_id: turn_id.clone(),
                loop_id,
                prompt_text: initial_prompt,
                prompt_fragments,
                approval_active,
                cancellation: cancellation.clone(),
                steer_rx,
                remote_generation: self.remote_generation(),
                history_mode: ExternalTurnHistoryMode::Fresh,
                sink: sink.clone(),
            },
            &mut sink,
        ))
        .catch_unwind()
        .await
        .unwrap_or_else(|_| {
            Err(err(
                FaultKind::TurnInternalUnexpected,
                "external Turn execution panicked",
            ))
        });
        if run_result.is_err() {
            *sink.callbacks.write().await = false;
        }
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
}
