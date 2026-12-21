//! Live runtime model/tool/interaction observation and step notifications.
use super::*;
use crate::diagnostics::{self as diagnostic, Record};
use crate::observation::*;
use minicore_host_runtime::diagnostics::{EventData, Scope};
use minicore_host_runtime::{
    model::{AssistantPart, ModelCallEvent, WebSearchPhase},
    tools::ToolBatchEvent,
};
use tracing::Level;

impl SessionController {
    pub(in crate::session) fn observe_history(
        &self,
        state: &mut SessionState,
        records: &[HistoryRecord],
    ) -> Vec<Record> {
        let mut diags = Vec::new();
        let visible = Self::is_automation_visible_locked(state);
        let active = state.runner.active.as_ref().expect("accepted active Turn");
        let (source, loop_id, rev, turn_id) = (
            self.turn_identity(&active.info),
            active.loop_id,
            state.runner_revision,
            active.info.id.clone(),
        );
        for native in records {
            let HistoryEntry::Runtime { item, .. } = &native.entry else {
                continue;
            };
            let pos = state.transcript.tree.position(native.position as usize) as u64;
            let obs = state.live_output.turns.entry(turn_id.clone()).or_default();
            match item {
                HistoryItem::Assistant(result) => diags.extend(
                    self.observe_assistant_item(
                        visible,
                        obs,
                        &source,
                        loop_id,
                        rev,
                        &native
                            .execution
                            .as_ref()
                            .expect("new runtime execution")
                            .source,
                        pos,
                        native.recorded_at,
                        result,
                    ),
                ),
                HistoryItem::ToolResult(result) => {
                    let Some(rec) = obs.tools.get_mut(&result.call_id) else {
                        continue;
                    };
                    rec.data.result = Some(result.into());
                    rec.history_record = Some((pos, native.recorded_at));
                    diags.extend(self.publish_tool_finished(
                        visible,
                        tool_id(source.clone(), result.call_id.clone()),
                        rec,
                        rev,
                        active._activation.observers.as_deref(),
                    ));
                }
                _ => {}
            }
        }
        diags
    }

    #[allow(clippy::too_many_arguments)]
    fn observe_assistant_item(
        &self,
        visible: bool,
        obs: &mut TurnObservation,
        source: &TurnIdentity,
        loop_id: LoopId,
        rev: u64,
        cfg_source: &AgentSource,
        history_position: u64,
        recorded_at: Timestamp,
        result: &minicore_host_runtime::AssistantHistory,
    ) -> Vec<Record> {
        let mut diags = Vec::new();
        let idx = u64::from(result.request_index);
        for part in &result.content {
            match part {
                AssistantPart::ToolCall(call) if !obs.tools.contains_key(call.tool_call_id()) => {
                    let id = call.tool_call_id().clone();
                    let rec = ToolRecord::new(
                        rev,
                        idx,
                        call.name().as_str().into(),
                        call.shared_arguments(),
                        ToolCallState::Pending,
                        None,
                    );
                    self.pub_state(
                        visible,
                        StateEvent::Toolcall {
                            source: tool_id(source.clone(), id.clone()),
                            data: rec.data.state.clone(),
                        },
                    );
                    obs.tools.insert(id, rec);
                }
                AssistantPart::WebSearch(call) => {
                    let e = obs.web_searches.entry((idx, call.id().into())).or_default();
                    let t = e.finished_at.unwrap_or_else(Instant::now);
                    diags.extend(e.finish_diag(source, loop_id, result.request_index, call, t));
                }
                _ => {}
            }
        }
        let (text, reasoning) = split_content_text(&result.content);
        let ch = obs.models.entry(idx).or_default();
        ch.entry("text".into()).or_default().complete(text);
        ch.entry("reasoning".into())
            .or_default()
            .complete(reasoning);
        let mut response: crate::ModelResponseData = result.into();
        response.apply_recorded_usage(cfg_source);
        self.pub_act(
            visible,
            ActivityEvent::ModelFinished {
                source: model_id(source.clone(), idx),
                data: Box::new(ModelFinishedData {
                    history_position,
                    recorded_at,
                    result: response,
                    output_positions: positions(ch),
                }),
            },
        );
        diags
    }

    pub(in crate::session) fn publish_tool_finished(
        &self,
        visible: bool,
        source: ToolCallIdentity,
        rec: &mut ToolRecord,
        rev: u64,
        observers: Option<&crate::ObserveDispatcher>,
    ) -> Option<Record> {
        if rec.data.state.state == ToolCallState::Finished
            || rec
                .owned_output
                .as_ref()
                .is_some_and(|l| l.load(Ordering::SeqCst))
        {
            return None;
        }
        let result = rec.data.result.clone()?;
        let (history_position, recorded_at) = rec.history_record?;
        rec.data.state.state = ToolCallState::Finished;
        rec.data.state.outcome = Some(result.outcome);
        rec.data.state.runner_revision = rev;
        let dur = rec
            .started_at
            .and_then(|s| u64::try_from(s.elapsed().as_millis()).ok());
        let diag = diagnostics::tool_finished(&source, &rec.data.state, result.outcome, dur);
        self.pub_state(
            visible,
            StateEvent::Toolcall {
                source: source.clone(),
                data: rec.data.state.clone(),
            },
        );
        let event = ActivityEvent::ToolFinished {
            source,
            data: Box::new(ToolFinishedData {
                history_position,
                recorded_at,
                result,
                output_positions: positions(&rec.output),
            }),
        };
        if let Some(dispatcher) = observers {
            dispatcher.activity(&event);
        }
        self.pub_act(visible, event);
        Some(diag)
    }

    pub(in crate::session) fn publish_cleaned_tool_results(
        &self,
        state: &mut SessionState,
        turn_id: &TurnId,
    ) -> Vec<Record> {
        let active = state.runner.active.as_ref().expect("owned active Turn");
        let observers = active._activation.observers.clone();
        let source = self.turn_identity(&active.info);
        let rev = state.next_runner_rev();
        let visible = Self::is_automation_visible_locked(state);
        state
            .live_output
            .turns
            .get_mut(turn_id)
            .map(|t| {
                t.tools
                    .iter_mut()
                    .filter_map(|(id, r)| {
                        self.publish_tool_finished(
                            visible,
                            tool_id(source.clone(), id.clone()),
                            r,
                            rev,
                            observers.as_deref(),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(in crate::session) fn enter_model_step_locked(
        &self,
        state: &mut SessionState,
        turn_id: &TurnId,
        idx: u64,
        inc: bool,
        default_attempt: u8,
    ) -> Option<(TurnIdentity, LoopId, String)> {
        let active = state
            .runner
            .active
            .as_mut()
            .filter(|a| &a.info.id == turn_id)?;
        if inc {
            active.info.requests += 1;
            active.info.model_retry = None;
        } else {
            active.info.requests = active.info.requests.max(idx + 1);
        }
        active
            .info
            .model_attempts
            .resize(idx as usize + 1, default_attempt);
        active.info.phase = Some(TurnPhase::Model);
        let (loop_id, model, source) = (
            active.loop_id,
            active.info.config.model.as_str().to_owned(),
            self.turn_identity(&active.info),
        );
        let ch = state
            .live_output
            .turns
            .entry(turn_id.clone())
            .or_default()
            .models
            .entry(idx)
            .or_default();
        ch.entry("text".into()).or_default();
        ch.entry("reasoning".into()).or_default();
        self.publish(state);
        Some((source, loop_id, model))
    }

    pub(in crate::session) fn emit_model_started(
        source: &TurnIdentity,
        loop_id: LoopId,
        idx: u64,
        model: &str,
    ) {
        Record::new(
            diagnostic::event(
                Level::DEBUG,
                Scope::Runtime,
                "session.runtime",
                "model.started",
                "Session issued a model request",
                &["response_index", "loop_id", "request_index", "model"],
            ),
            EventData::default()
                .context(diagnostic::turn_context(source))
                .attribute("response_index", idx)
                .attribute("loop_id", loop_id.to_string())
                .attribute("request_index", idx)
                .attribute("model", model),
        )
        .emit();
    }

    pub(in crate::session) fn publish_tool_started_locked(
        &self,
        visible: bool,
        tool_source: &ToolCallIdentity,
        tool: &mut ToolRecord,
        revision: u64,
        transition: bool,
    ) -> Option<Record> {
        self.pub_act(
            visible,
            ActivityEvent::ToolStarted {
                source: tool_source.clone(),
                data: ToolInvocationData {
                    name: tool.data.state.name.clone(),
                    arguments: tool.data.arguments.as_ref().clone(),
                },
            },
        );
        if transition {
            if tool.data.state.state == ToolCallState::Finished {
                return None;
            }
            tool.started_at.get_or_insert_with(Instant::now);
            tool.data.state.state = ToolCallState::Running;
            tool.data.state.runner_revision = revision;
        }
        let rec = diagnostics::tool_started(tool_source, &tool.data.state);
        self.pub_state(
            visible,
            StateEvent::Toolcall {
                source: tool_source.clone(),
                data: tool.data.state.clone(),
            },
        );
        Some(rec)
    }

    pub(in crate::session) fn begin_model_request(
        &self,
        turn_id: &TurnId,
        request_index: u32,
        deadline: Option<tokio::time::Instant>,
    ) -> bool {
        let (source, loop_id, model) = {
            let mut s = self.lock();
            if self.stop_turn_locked(&mut s, turn_id, deadline) {
                self.publish(&mut s);
                return false;
            }
            if s.lifecycle.is_step_paused() || (self.schedulable(&s) && s.inbox.has_any_next_step())
            {
                return false;
            }
            let Some(started) =
                self.enter_model_step_locked(&mut s, turn_id, u64::from(request_index), true, 0)
            else {
                return false;
            };
            started
        };
        Self::emit_model_started(&source, loop_id, u64::from(request_index), &model);
        true
    }

    pub(in crate::session) fn observe_model_call(
        &self,
        turn_id: &TurnId,
        request_index: u32,
        event: ModelCallEvent,
    ) {
        let mut s = self.lock();
        let Some(active) = s.runner.active.as_mut().filter(|a| &a.info.id == turn_id) else {
            return;
        };
        let (source, loop_id, idx) = (
            self.turn_identity(&active.info),
            active.loop_id,
            u64::from(request_index),
        );
        let mut diagnostic = None;
        match event {
            ModelCallEvent::AttemptStarted(attempt) => {
                active
                    .info
                    .model_attempts
                    .resize(request_index as usize + 1, 0);
                active.info.model_attempts[request_index as usize] = attempt;
                if let Some(r) = active.info.model_retry.take() {
                    active.info.model_retry = Some(r.into_requesting());
                }
                if attempt > 1
                    && let Some(o) = s.live_output.turns.get_mut(turn_id)
                {
                    o.models.remove(&idx);
                    o.web_searches.retain(|(i, _), _| *i != idx);
                }
                self.publish(&mut s);
            }
            ModelCallEvent::RetryWaiting(retry) => {
                diagnostic = Some(diagnostics::model_retry(
                    &source,
                    loop_id,
                    request_index,
                    &retry,
                ));
                active.info.model_retry = Some(ModelRetryProgress::waiting(
                    idx,
                    retry.attempt,
                    retry.max_attempts,
                    runtime_model_fault(&retry.error),
                    retry.retry_at.into(),
                ));
                self.publish(&mut s);
            }
            ModelCallEvent::TextDelta(ref d) | ModelCallEvent::ReasoningDelta(ref d) => {
                let ch = if matches!(event, ModelCallEvent::TextDelta(_)) {
                    "text"
                } else {
                    "reasoning"
                };
                let (start, end) = s.live_output.push_turn_delta(turn_id, idx, ch, d.as_str());
                self.pub_act(
                    Self::is_automation_visible_locked(&s),
                    ActivityEvent::ModelOutput {
                        source: model_id(source, idx),
                        data: OutputDelta {
                            channel: ch.into(),
                            start,
                            end,
                            text: d.as_str().into(),
                        },
                    },
                );
            }
            ModelCallEvent::WebSearchUpdate(call) => {
                let e = s
                    .live_output
                    .turns
                    .entry(turn_id.clone())
                    .or_default()
                    .web_searches
                    .entry((idx, call.id().into()))
                    .or_default();
                if call.phase().is_terminal() {
                    let t = *e.finished_at.get_or_insert_with(Instant::now);
                    if call.action().is_some() || call.phase() != WebSearchPhase::Completed {
                        diagnostic = e.finish_diag(&source, loop_id, request_index, &call, t);
                    }
                }
                self.pub_act(
                    Self::is_automation_visible_locked(&s),
                    ActivityEvent::WebSearch {
                        source: model_id(source, idx),
                        data: WebSearchEventData {
                            id: call.id().into(),
                            phase: call.phase(),
                            action: call.action().cloned(),
                            recorded_at: Timestamp::now(),
                        },
                    },
                );
            }
        }
        drop(s);
        diagnostic::emit(diagnostic);
    }

    pub(in crate::session) fn observe_tool_event(&self, turn_id: &TurnId, event: ToolBatchEvent) {
        let mut s = self.lock();
        let Some(active) = s.runner.active.as_ref().filter(|a| &a.info.id == turn_id) else {
            return;
        };
        let source = self.turn_identity(&active.info);
        let rev = s.next_runner_rev();
        let visible = Self::is_automation_visible_locked(&s);
        let mut rec = None;
        if let ToolBatchEvent::Started { call_id, .. } = event
            && let Some(tool) = s.live_output.tool_mut(turn_id, &call_id)
        {
            rec = self.publish_tool_started_locked(
                visible,
                &tool_id(source, call_id),
                tool,
                rev,
                true,
            );
            if rec.is_some() {
                self.publish(&mut s);
            }
        }
        drop(s);
        diagnostic::emit(rec);
    }

    pub(in crate::session) fn resolve_interaction_locked(
        &self,
        visible: bool,
        turn: TurnIdentity,
        rec: &mut InteractionRecord,
        resolution: InteractionResolution,
        decision: Option<&'static str>,
        operation: Option<&OperationId>,
    ) -> Record {
        rec.resolved = true;
        let source = tool_id(turn, rec.data.tool_call_id.clone());
        let duration = u64::try_from(rec.started_at.elapsed().as_millis()).ok();
        let record = diagnostics::interaction_resolved(
            &source, &rec.data, resolution, decision, duration, operation,
        );
        self.pub_act(
            visible,
            ActivityEvent::InteractionResolved {
                source,
                interaction_id: rec.data.interaction_id.clone(),
                data: InteractionResolvedData { resolution },
            },
        );
        record
    }

    pub(in crate::session) fn observe_finished(
        &self,
        state: &mut SessionState,
        info: &TurnInfo,
        deadline_expired: bool,
        observers: Option<&crate::ObserveDispatcher>,
    ) -> Vec<Record> {
        let mut records = Vec::new();
        let visible = Self::is_automation_visible_locked(state);
        let rev = state.next_runner_rev();
        let res = match info.outcome {
            Some(TurnOutcome::Cancelled) if deadline_expired => {
                Some(InteractionResolution::Expired)
            }
            Some(TurnOutcome::Cancelled) => Some(InteractionResolution::Cancelled),
            Some(TurnOutcome::Failed) => Some(InteractionResolution::Failed),
            // A peer can finish a Turn before a cancelled MCP request drops its approval guard.
            Some(TurnOutcome::Completed) if info.config.source.is_external() => {
                Some(InteractionResolution::Cancelled)
            }
            _ => None,
        };
        if let Some(res) = res
            && let Some(out) = state.live_output.turns.get_mut(&info.id)
        {
            for r in out.interactions.values_mut().filter(|r| !r.resolved) {
                records.push(self.resolve_interaction_locked(
                    visible,
                    self.turn_identity(info),
                    r,
                    res,
                    None,
                    None,
                ));
            }
        }
        let source = self.turn_identity(info);
        let mut data = Self::turn_state(info, rev);
        if let Some(row) = state
            .transcript
            .records
            .as_ref()
            .and_then(|rows| rows.last())
            && row.entry.turn_id() == Some(&info.id)
            && let HistoryEntry::TurnFinished { finished_at, .. } = &row.entry
        {
            data.history_position =
                Some(state.transcript.tree.position(row.position as usize) as u64);
            data.recorded_at = Some(row.recorded_at);
            data.finished_at = Some(*finished_at);
        }
        state
            .live_output
            .turns
            .entry(info.id.clone())
            .or_default()
            .terminal_state = Some(data.clone());
        self.pub_state(
            visible,
            StateEvent::Turn {
                source: source.clone(),
                data: Box::new(data.clone()),
            },
        );
        let event = ActivityEvent::TurnFinished {
            source,
            data: Box::new(data),
        };
        if let Some(dispatcher) = observers {
            dispatcher.activity(&event);
        }
        self.pub_act(visible, event);
        records
    }
}
