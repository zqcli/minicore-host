//! External harness Turn adapter bridging `HarnessRunner` / `HarnessTurnSink`
//! onto `SessionController`'s existing observation, history, steering, and
//! approval machinery.

use super::{
    interaction::SessionToolHost,
    observation::{Body, ToolRecord},
    *,
};
use crate::{
    ActivityEvent, ApprovalRiskData, BoundHarnessResources, HarnessTurnRequest, HarnessTurnSink,
    ObservationEvent, StateEvent, ToolCallData, ToolCallState, ToolCallStateData,
    ToolInvocationData, ToolProgressData,
};
use minicore_host_runtime::{
    interaction::{InteractionAnswer, InteractionKind, PendingInteraction},
    model::ModelCallEvent,
    tools::{ApprovalDecision, ApprovalRequest, ApprovalRisk, ToolBatchHost, ToolName},
};
use std::{future::Future, pin::Pin};
use tokio::sync::{mpsc, oneshot};

struct SessionHarnessSink {
    session: Arc<SessionController>,
    turn_id: TurnId,
}

impl HarnessTurnSink for SessionHarnessSink {
    fn begin_model_step(&self, response_index: u64) {
        let mut state = self.session.state.lock().expect("Session mutex poisoned");
        let Some(active) = state.active.as_mut().filter(|a| a.info.id == self.turn_id) else {
            return;
        };
        let needed = response_index.saturating_add(1);
        if active.info.requests < needed {
            active.info.requests = needed;
        }
        let idx = response_index as usize;
        if active.info.model_attempts.len() <= idx {
            active.info.model_attempts.resize(idx + 1, 1);
        }
        active.info.phase = Some(TurnPhase::Model);
        let channels = state
            .output
            .entry(self.turn_id.clone())
            .or_default()
            .models
            .entry(response_index)
            .or_default();
        channels.entry("text".into()).or_default();
        channels.entry("reasoning".into()).or_default();
        self.session.publish(&mut state);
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
        let mut state = self.session.state.lock().expect("Session mutex poisoned");
        let Some(active) = state.active.as_mut().filter(|a| a.info.id == self.turn_id) else {
            return;
        };
        if active.info.phase != Some(TurnPhase::Tools) {
            active.info.tool_rounds += 1;
        }
        active.info.phase = Some(TurnPhase::Tools);
        let source = self.session.turn_identity(&active.info);
        state.runner_revision = state
            .runner_revision
            .checked_add(1)
            .expect("runner revision exhausted");
        let revision = state.runner_revision;

        let id = ToolCallId(call_id.to_owned());
        let tool_source = ToolCallIdentity {
            turn: source,
            tool_call_id: id.clone(),
        };
        let record = ToolRecord {
            history_record: None,
            started_at: Some(Instant::now()),
            data: ToolCallData {
                state: ToolCallStateData {
                    runner_revision: revision,
                    response_index,
                    name: name.to_owned(),
                    state: ToolCallState::Running,
                    progress: None,
                    delegations: Vec::new(),
                    outcome: None,
                },
                arguments: arguments.clone(),
                result: None,
            },
            output: BTreeMap::new(),
            owned_output: None,
        };
        let state_data = record.data.state.clone();
        state
            .output
            .entry(self.turn_id.clone())
            .or_default()
            .tools
            .insert(id, record);

        self.session
            .access
            .observation
            .publish(ObservationEvent::Activity(ActivityEvent::ToolStarted {
                source: tool_source.clone(),
                data: ToolInvocationData {
                    name: name.to_owned(),
                    arguments,
                },
            }));
        self.session
            .access
            .observation
            .publish(ObservationEvent::State(StateEvent::Toolcall {
                source: tool_source,
                data: state_data,
            }));
        self.session.publish(&mut state);
    }

    fn emit_tool_output(&self, call_id: &str, channel: &str, text: &str) {
        if text.is_empty() {
            return;
        }
        let mut state = self.session.state.lock().expect("Session mutex poisoned");
        let Some(active) = state.active.as_ref().filter(|a| a.info.id == self.turn_id) else {
            return;
        };
        let source = self.session.turn_identity(&active.info);
        let id = ToolCallId(call_id.to_owned());
        let Some(tool) = state
            .output
            .get_mut(&self.turn_id)
            .and_then(|o| o.tools.get_mut(&id))
        else {
            return;
        };
        let body: &mut Body = tool.output.entry(channel.to_owned()).or_default();
        let start = body.text.len() as u64;
        body.text.push_str(text);
        let end = body.text.len() as u64;
        self.session
            .access
            .observation
            .publish(ObservationEvent::Activity(ActivityEvent::ToolOutput {
                source: ToolCallIdentity {
                    turn: source,
                    tool_call_id: id,
                },
                data: OutputDelta {
                    channel: channel.to_owned(),
                    start,
                    end,
                    text: text.to_owned(),
                },
            }));
    }

    fn emit_tool_progress(&self, call_id: &str, message: Option<String>) {
        let mut state = self.session.state.lock().expect("Session mutex poisoned");
        let Some(active) = state.active.as_ref().filter(|a| a.info.id == self.turn_id) else {
            return;
        };
        let source = self.session.turn_identity(&active.info);
        state.runner_revision = state
            .runner_revision
            .checked_add(1)
            .expect("runner revision exhausted");
        let revision = state.runner_revision;
        let id = ToolCallId(call_id.to_owned());
        if let Some(tool) = state
            .output
            .get_mut(&self.turn_id)
            .and_then(|o| o.tools.get_mut(&id))
            && tool.data.state.state != ToolCallState::Finished
        {
            tool.data.state.progress = Some(ToolProgressData {
                message,
                completed: None,
                total: None,
            });
            tool.data.state.runner_revision = revision;
            let data = tool.data.state.clone();
            self.session
                .access
                .observation
                .publish(ObservationEvent::State(StateEvent::Toolcall {
                    source: ToolCallIdentity {
                        turn: source,
                        tool_call_id: id,
                    },
                    data,
                }));
        }
    }

    fn commit_history_items<'a>(
        &'a self,
        items: Vec<HistoryItem>,
    ) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send + 'a>> {
        Box::pin(async move { self.session.save_history(&self.turn_id, &items).await })
    }

    fn request_approval<'a>(
        &'a self,
        call_id: &'a str,
        tool_name: &'a str,
        prompt: String,
        risk: ApprovalRiskData,
    ) -> Pin<Box<dyn Future<Output = Result<bool, Fault>> + Send + 'a>> {
        Box::pin(async move {
            let Ok(interaction_id) = minicore_host_runtime::InteractionId::new() else {
                return Ok(false);
            };
            let runtime_call_id = call_id
                .parse::<minicore_host_runtime::ToolCallId>()
                .unwrap_or_else(|_| "acp_call".parse().expect("valid fallback call id"));
            let runtime_tool_name = tool_name
                .parse::<ToolName>()
                .unwrap_or_else(|_| "acp_tool".parse().expect("valid fallback tool name"));
            let runtime_risk = match risk {
                ApprovalRiskData::Low => ApprovalRisk::Low,
                ApprovalRiskData::Medium => ApprovalRisk::Medium,
                ApprovalRiskData::High => ApprovalRisk::High,
            };
            let Ok(request) = ApprovalRequest::new(prompt, runtime_risk) else {
                return Ok(false);
            };
            let pending = PendingInteraction {
                interaction_id,
                tool_call_id: runtime_call_id,
                tool_name: runtime_tool_name,
                kind: InteractionKind::Approval(request),
            };
            let (tx, rx) = oneshot::channel();
            let host = SessionToolHost {
                session: Arc::clone(&self.session),
                turn_id: self.turn_id.clone(),
            };
            if host.request_interaction(pending, tx).is_err() {
                return Ok(false);
            }
            let cancellation = {
                let state = self.session.state.lock().expect("Session mutex poisoned");
                state
                    .active
                    .as_ref()
                    .filter(|a| a.info.id == self.turn_id)
                    .map(|a| a.cancellation.clone())
            };
            let answer = if let Some(token) = cancellation {
                tokio::select! {
                    ans = rx => ans.ok(),
                    _ = token.cancelled() => None,
                }
            } else {
                rx.await.ok()
            };
            host.finish_interaction(interaction_id);
            Ok(matches!(
                answer,
                Some(InteractionAnswer::Approval(ApprovalDecision::AllowOnce))
            ))
        })
    }

    fn record_external_session(&self, reference: ExternalSessionRef) {
        let mut state = self.session.state.lock().expect("Session mutex poisoned");
        if state.external_session.as_ref() == Some(&reference) {
            return;
        }
        let Some(active) = state.active.as_mut().filter(|a| a.info.id == self.turn_id) else {
            return;
        };
        active.info.context_used_tokens = None;
        active.info.context_window_tokens = None;
        state.external_session = Some(reference);
        state.external_context = None;
        self.session.checkpoint_activity_locked(&mut state);
        self.session.publish(&mut state);
    }

    fn has_pending_steering(&self) -> bool {
        self.session.has_pending_harness_steering(&self.turn_id)
    }

    fn claim_steering(&self) -> Option<String> {
        self.session.consume_harness_steering(&self.turn_id)
    }

    fn report_context_usage(&self, used_tokens: u64, window_tokens: Option<u64>) {
        let mut state = self.session.state.lock().expect("Session mutex poisoned");
        let state = &mut *state;
        let prev_used = state
            .external_context
            .as_ref()
            .map(|snap| snap.used_tokens)
            .or_else(|| {
                state
                    .active
                    .as_ref()
                    .filter(|a| a.info.id == self.turn_id)
                    .and_then(|a| a.info.context_used_tokens)
            });
        let Some(active) = state.active.as_mut().filter(|a| a.info.id == self.turn_id) else {
            return;
        };
        let same_model = active.info.config.model == state.info.config.model;
        let window = window_tokens
            .filter(|&w| w > 0)
            .or(active.info.context_window_tokens);
        let live_changed = active.info.context_used_tokens != Some(used_tokens)
            || active.info.context_window_tokens != window;
        active.info.context_used_tokens = Some(used_tokens);
        active.info.context_window_tokens = window;
        let mut snapshot_changed = false;
        let upstream_compacted = same_model
            && state.external_session.is_some()
            && prev_used.is_some_and(|prev| {
                prev >= 40_000 && used_tokens > 0 && used_tokens <= prev * 65 / 100
            });
        // An older active Turn must not restore a snapshot invalidated by a model change.
        if same_model && let Some(reference) = &state.external_session {
            let snapshot = ExternalContextSnapshot {
                model: active
                    .context_binding
                    .model
                    .model
                    .as_str()
                    .parse()
                    .expect("bound model uses the protocol model reference grammar"),
                external_session_id: reference.session_id.clone(),
                used_tokens,
                window_tokens: window,
            };
            if state.external_context.as_ref() != Some(&snapshot) {
                state.external_context = Some(snapshot);
                snapshot_changed = true;
                self.session.checkpoint_activity_locked(state);
            }
        }
        if upstream_compacted {
            self.session.refresh_prompts_after_compaction_locked(state);
        }
        if live_changed || snapshot_changed || upstream_compacted {
            self.session.publish(state);
        }
    }

    fn report_external_title(&self, title: String) {
        let cleaned: String = title
            .replace('\0', "")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if cleaned.is_empty() {
            return;
        }
        let clamped: String = cleaned.chars().take(120).collect();
        let mut state = self.session.state.lock().expect("Session mutex poisoned");
        if state.info.title.is_some()
            || state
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

    fn tool_output_binding(&self) -> Option<ToolOutputBinding> {
        Some(ToolOutputBinding::new(&self.session, self.turn_id.clone()))
    }
}

/// Formats a batch of bound MiniCore user/agent messages into the plain prompt
/// string delivered to an external harness Turn or mid-turn steer.
pub(super) fn format_harness_input_batch(batch: &[QueuedInput]) -> String {
    let mut parts = Vec::with_capacity(batch.len());
    for entry in batch {
        let text = entry.message.text.trim();
        if text.is_empty() {
            continue;
        }
        match &entry.source {
            MessageSource::User => parts.push(text.to_owned()),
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
                parts.push(format!("[Message from agent `{label}`]:\n{text}"));
            }
        }
    }
    parts.join("\n\n")
}

impl SessionController {
    pub(super) async fn run_harness_steps(
        self: &Arc<Self>,
        turn_id: &TurnId,
        resources: BoundHarnessResources,
        initial_prompt: String,
    ) -> (TurnOutcome, Option<Fault>) {
        resources
            .runner
            .attach_tool_output(ToolOutputBinding::new(self, turn_id.clone()));

        let (loop_id, cancellation, resume_session_id) = {
            let state = self.state.lock().expect("Session mutex poisoned");
            let active = state.active.as_ref().expect("owned Turn");
            let resume_id = state
                .external_session
                .as_ref()
                .filter(|ext| ext.harness == active.info.config.source)
                .map(|ext| ext.session_id.clone());
            (active.loop_id, active.cancellation.clone(), resume_id)
        };

        if !self
            .wait_while_paused(turn_id, resources.options.deadline, &cancellation)
            .await
        {
            return (TurnOutcome::Cancelled, None);
        }

        let (steer_tx, steer_rx) = mpsc::unbounded_channel();
        let watcher_cancel = CancellationToken::new();
        let watcher_session = Arc::clone(self);
        let watcher_turn = turn_id.clone();
        let watcher_stop = watcher_cancel.clone();
        let watcher_turn_cancel = cancellation.clone();
        let steer_task = tokio::spawn(async move {
            loop {
                let notified = watcher_session.changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if watcher_session.has_pending_harness_steering(&watcher_turn)
                    && steer_tx.send(()).is_err()
                {
                    break;
                }
                tokio::select! {
                    _ = watcher_stop.cancelled() => break,
                    _ = watcher_turn_cancel.cancelled() => break,
                    _ = notified => {}
                }
            }
        });

        let sink: Arc<dyn HarnessTurnSink> = Arc::new(SessionHarnessSink {
            session: Arc::clone(self),
            turn_id: turn_id.clone(),
        });
        let run_result = resources
            .runner
            .run_turn(HarnessTurnRequest {
                session_id: self.id.clone(),
                turn_id: turn_id.clone(),
                loop_id,
                prompt_text: initial_prompt,
                resume_session_id,
                cancellation: cancellation.clone(),
                steer_rx,
                sink,
            })
            .await;

        watcher_cancel.cancel();
        let _ = steer_task.await;

        let stopped = self.turn_stopped(turn_id, resources.options.deadline);
        match run_result {
            Ok(()) if stopped => (TurnOutcome::Cancelled, None),
            Ok(()) => (TurnOutcome::Completed, None),
            Err(_) if stopped => (TurnOutcome::Cancelled, None),
            Err(fault) => (TurnOutcome::Failed, Some(fault)),
        }
    }

    fn has_pending_harness_steering(&self, turn_id: &TurnId) -> bool {
        let state = self.state.lock().expect("Session mutex poisoned");
        let has_running_tools = state.output.get(turn_id).is_some_and(|out| {
            out.tools.values().any(|tool| {
                tool.data.state.state != ToolCallState::Finished && tool.data.result.is_none()
            })
        });
        self.schedulable(&state)
            && !has_running_tools
            && state
                .active
                .as_ref()
                .is_some_and(|a| &a.info.id == turn_id && a.info.state == TurnState::Running)
            && state.has_any_next_step()
    }

    fn consume_harness_steering(&self, turn_id: &TurnId) -> Option<String> {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        let has_running_tools = state.output.get(turn_id).is_some_and(|out| {
            out.tools.values().any(|tool| {
                tool.data.state.state != ToolCallState::Finished && tool.data.result.is_none()
            })
        });
        if !self.schedulable(&state)
            || has_running_tools
            || state
                .active
                .as_ref()
                .is_none_or(|a| &a.info.id != turn_id || a.info.state != TurnState::Running)
            || !state.has_any_next_step()
        {
            return None;
        }
        let batch = take_batch(&mut state, false, turn_id);
        let text = format_harness_input_batch(&batch);
        let records = self.accept_bound_inputs(&mut state, batch);
        self.publish(&mut state);
        drop(state);
        diagnostic::emit(records);
        (!text.trim().is_empty()).then_some(text)
    }
}
