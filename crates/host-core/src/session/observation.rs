use super::*;
use crate::diagnostics::{self as diagnostic, Record};
use crate::observation::*;
use minicore_host_diagnostics::{EventData, Scope};
use minicore_host_runtime::{
    model::{AssistantPart, ModelCallEvent},
    tools::ToolBatchEvent,
};
use tracing::Level;

#[derive(Default)]
pub(super) struct TurnObservation {
    // Retained with the original Turn, never projected from a later Runner.
    terminal_state: Option<TurnStateData>,
    pub(super) interactions: BTreeMap<minicore_host_runtime::InteractionId, InteractionRecord>,
    pub(super) models: BTreeMap<u64, BTreeMap<String, Body>>,
    pub(super) web_searches: BTreeMap<(u64, String), WebSearchObservation>,
    pub(super) tools: BTreeMap<ToolCallId, ToolRecord>,
}
pub(super) struct WebSearchObservation {
    started_at: Instant,
    finished_at: Option<Instant>,
    finished_logged: bool,
}
pub(super) struct InteractionRecord {
    pub(super) data: PendingInteractionData,
    pub(super) started_at: Instant,
    pub(super) resolved: bool,
}
impl TurnObservation {
    pub(super) fn interaction(
        &mut self,
        pending: &minicore_host_runtime::interaction::PendingInteraction,
    ) -> &mut InteractionRecord {
        self.interactions
            .entry(pending.interaction_id)
            .or_insert_with(|| InteractionRecord {
                data: PendingInteractionData::from_runtime(
                    pending,
                    InteractionId::new().expect("Host interaction identity generation"),
                ),
                started_at: Instant::now(),
                resolved: false,
            })
    }
}
#[derive(Default)]
pub(super) struct Body {
    pub(super) text: String,
    // A binary channel has only a real contiguous UTF-8 prefix. Never imply
    // that a request crossing its end returned the complete process stream.
    pub(super) non_utf8: bool,
    // Completion is an independent fact: even an empty/tool-only response is
    // complete, while readable streaming text may belong to a partial result.
    pub(super) completed: bool,
}
impl Body {
    pub(super) fn text(&self) -> &str {
        &self.text
    }
    fn complete(&mut self, text: String) {
        // Replace and drop the streaming allocation, including its capacity.
        // The returned model response is the authoritative final projection.
        self.text = text;
        self.completed = true;
    }
}
pub(super) struct ToolRecord {
    pub(super) history_record: Option<(u64, Timestamp)>,
    pub(super) started_at: Option<Instant>,
    pub(super) data: ToolCallData,
    pub(super) output: BTreeMap<String, Body>,
    // The same cleanup-scoped admission held by the actual worker. Native
    // history may arrive earlier, but public finished requires this to close.
    pub(super) owned_output: Option<Arc<AtomicBool>>,
}

impl SessionController {
    pub(super) fn identity(&self) -> SessionIdentity {
        SessionIdentity {
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            agent_id: self.agent_id.clone(),
            session_id: self.id.clone(),
        }
    }
    pub(super) fn turn_identity(&self, info: &TurnInfo) -> TurnIdentity {
        TurnIdentity {
            session: self.identity(),
            turn_id: info.id.clone(),
            load_id: Some(info.load_id.clone()),
        }
    }
    pub(super) fn turn_state(info: &TurnInfo, revision: u64) -> TurnStateData {
        TurnStateData {
            history_position: None,
            recorded_at: None,
            finished_at: None,
            state: info.state,
            runner_revision: revision,
            config_revision: info.config_revision,
            outcome: info.outcome,
            persistence: info.persistence,
            requests: info.requests,
            tool_rounds: info.tool_rounds,
            phase: info.phase,
            model_retry: info.model_retry.clone(),
            model_attempts: info.model_attempts.clone(),
            fault: info.fault.clone(),
            persistence_fault: info.persistence_fault.clone(),
            cleanup_faults: info.cleanup_faults.clone(),
            context_used_tokens: info.context_used_tokens,
            context_window_tokens: info.context_window_tokens,
        }
    }
    pub(super) fn retained_turn_state(state: &SessionState, info: &TurnInfo) -> TurnStateData {
        if info.state == TurnState::Finished {
            state
                .output
                .get(&info.id)
                .and_then(|turn| turn.terminal_state.as_ref())
                .expect("finished Turn retains its terminal observation")
                .clone()
        } else {
            Self::turn_state(info, state.runner_revision)
        }
    }
    pub(super) fn publish_observation(&self, state: &mut SessionState, snapshot: &SessionSnapshot) {
        if !state.published {
            return;
        }
        self.access
            .observation
            .publish(ObservationEvent::State(StateEvent::Session {
                source: self.identity(),
                data: snapshot.data.clone(),
            }));
        if let Some(active) = &state.active {
            self.access
                .observation
                .publish(ObservationEvent::State(StateEvent::Turn {
                    source: self.turn_identity(&active.info),
                    data: Self::turn_state(&active.info, state.runner_revision),
                }));
        }
        if state.lifecycle == SessionLifecycle::Closed && !state.closed_published {
            state.closed_published = true;
            self.access.observation.publish(ObservationEvent::Activity(
                ActivityEvent::SessionClosed {
                    source: self.identity(),
                    data: snapshot.data.clone(),
                },
            ));
        }
    }
    pub(crate) fn publish_initial(&self) {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        state.published = true;
        self.publish(&mut state);
    }
    pub(super) fn observe_message(
        &self,
        state: &SessionState,
        record: &MessageRecord,
        turn: Option<&TurnInfo>,
    ) -> Record {
        let data = MessageEventData {
            delegations: record.delegations.clone(),
            received_at: record.received_at,
            history_position: record
                .history_position
                .map(|position| state.tree.position(position as usize) as u64),
            recorded_at: record.history_position.and_then(|position| {
                state
                    .readable_history
                    .as_ref()?
                    .get(position as usize)
                    .map(|row| row.recorded_at)
            }),
            text: record.input.text.clone(),
            mode: record.input.mode,
            source: record.source.clone(),
            queue: record.queue,
            order: record.order,
            in_reply_to: record.input.in_reply_to.clone(),
            controller_revision: state.controller_revision,
        };
        let message_id = record.input.message_id.clone();
        let event = match turn {
            Some(info) => ActivityEvent::MessageBound {
                source: self.turn_identity(info),
                message_id,
                data,
            },
            None => ActivityEvent::MessageAccepted {
                source: self.identity(),
                message_id,
                data,
            },
        };
        self.access
            .observation
            .publish(ObservationEvent::Activity(event));
        let context = turn.map_or_else(
            || diagnostic::session_context(&self.identity()),
            |info| diagnostic::turn_context(&self.turn_identity(info)),
        );
        diagnostics::input(
            context,
            record,
            state.controller_revision,
            state.total_next_step_len(),
            state.total_next_turn_len(),
            turn.is_some(),
        )
    }
    pub(super) fn observe_history(
        &self,
        state: &mut SessionState,
        records: &[HistoryRecord],
    ) -> Vec<Record> {
        let mut diagnostics = Vec::new();
        let active = state.active.as_ref().expect("accepted active Turn");
        let source = self.turn_identity(&active.info);
        let revision = state.runner_revision;
        let observation = state.output.entry(active.info.id.clone()).or_default();
        for native in records {
            let HistoryEntry::Runtime { item, .. } = &native.entry else {
                continue;
            };
            match item {
                HistoryItem::Assistant(result) => {
                    let response_index = u64::from(result.request_index);
                    let channels = observation.models.entry(response_index).or_default();
                    let mut text = String::new();
                    let mut reasoning = String::new();
                    for part in &result.content {
                        match part {
                            AssistantPart::Text(value) => text.push_str(value),
                            AssistantPart::Reasoning(value) => {
                                if let Some(value) = value.text() {
                                    reasoning.push_str(value);
                                }
                            }
                            AssistantPart::ToolCall(call) => {
                                let id = ToolCallId(call.tool_call_id().as_str().to_owned());
                                if let std::collections::btree_map::Entry::Vacant(slot) =
                                    observation.tools.entry(id.clone())
                                {
                                    let record = ToolRecord {
                                        history_record: None,
                                        started_at: None,
                                        data: ToolCallData {
                                            state: ToolCallStateData {
                                                runner_revision: revision,
                                                response_index,
                                                name: call.name().as_str().to_owned(),
                                                state: ToolCallState::Pending,
                                                progress: None,
                                                delegations: Vec::new(),
                                                outcome: None,
                                            },
                                            arguments: call.arguments().clone(),
                                            result: None,
                                        },
                                        output: BTreeMap::new(),
                                        owned_output: None,
                                    };
                                    self.access.observation.publish(ObservationEvent::State(
                                        StateEvent::Toolcall {
                                            source: ToolCallIdentity {
                                                turn: source.clone(),
                                                tool_call_id: id,
                                            },
                                            data: record.data.state.clone(),
                                        },
                                    ));
                                    slot.insert(record);
                                }
                            }
                            AssistantPart::WebSearch(call) => {
                                let entry = observation
                                    .web_searches
                                    .entry((response_index, call.id().to_owned()))
                                    .or_insert_with(|| WebSearchObservation {
                                        started_at: Instant::now(),
                                        finished_at: None,
                                        finished_logged: false,
                                    });
                                if !entry.finished_logged {
                                    entry.finished_logged = true;
                                    let finished_at =
                                        entry.finished_at.unwrap_or_else(Instant::now);
                                    let duration_ms = u64::try_from(
                                        finished_at
                                            .saturating_duration_since(entry.started_at)
                                            .as_millis(),
                                    )
                                    .ok();
                                    diagnostics.push(diagnostics::web_search_finished(
                                        &source,
                                        active.loop_id,
                                        result.request_index,
                                        call,
                                        duration_ms,
                                    ));
                                }
                            }
                        }
                    }
                    channels.entry("text".into()).or_default().complete(text);
                    channels
                        .entry("reasoning".into())
                        .or_default()
                        .complete(reasoning);
                    let mut response: crate::ModelResponseData = result.into();
                    response.apply_recorded_usage(native.provider_tokens, state.info.config.source);
                    self.access.observation.publish(ObservationEvent::Activity(
                        ActivityEvent::ModelFinished {
                            source: ModelOutputIdentity {
                                turn: source.clone(),
                                response_index,
                            },
                            data: ModelFinishedData {
                                history_position: state.tree.position(native.position as usize)
                                    as u64,
                                recorded_at: native.recorded_at,
                                result: response,
                                output_positions: positions(channels),
                            },
                        },
                    ));
                }
                HistoryItem::ToolResult(result) => {
                    let id = ToolCallId(result.call_id.as_str().to_owned());
                    if let Some(record) = observation.tools.get_mut(&id) {
                        // Retain the complete native result immediately. Its
                        // history/save handoff never waits for observer timing
                        // or for a cancelled tool's actual cleanup tail.
                        record.data.result = Some(result.into());
                        record.history_record = Some((
                            state.tree.position(native.position as usize) as u64,
                            native.recorded_at,
                        ));
                        diagnostics.extend(self.publish_tool_finished(
                            ToolCallIdentity {
                                turn: source.clone(),
                                tool_call_id: id,
                            },
                            record,
                            revision,
                        ));
                    }
                }
                _ => {}
            }
        }
        diagnostics
    }
    pub(super) fn publish_tool_finished(
        &self,
        source: ToolCallIdentity,
        record: &mut ToolRecord,
        revision: u64,
    ) -> Option<Record> {
        if record.data.state.state == ToolCallState::Finished
            || record
                .owned_output
                .as_ref()
                .is_some_and(|live| live.load(Ordering::SeqCst))
        {
            return None;
        }
        let result = record.data.result.clone()?;
        let (history_position, recorded_at) = record.history_record?;
        record.data.state.state = ToolCallState::Finished;
        record.data.state.outcome = Some(result.outcome);
        record.data.state.runner_revision = revision;
        let duration_ms = record
            .started_at
            .and_then(|started| u64::try_from(started.elapsed().as_millis()).ok());
        let diagnostic =
            diagnostics::tool_finished(&source, &record.data.state, result.outcome, duration_ms);
        self.access
            .observation
            .publish(ObservationEvent::State(StateEvent::Toolcall {
                source: source.clone(),
                data: record.data.state.clone(),
            }));
        self.access
            .observation
            .publish(ObservationEvent::Activity(ActivityEvent::ToolFinished {
                source,
                data: ToolFinishedData {
                    history_position,
                    recorded_at,
                    result,
                    output_positions: positions(&record.output),
                },
            }));
        Some(diagnostic)
    }

    pub(super) fn publish_cleaned_tool_results(
        &self,
        state: &mut SessionState,
        turn_id: &TurnId,
    ) -> Vec<Record> {
        let mut diagnostics = Vec::new();
        let source = self.turn_identity(&state.active.as_ref().expect("owned active Turn").info);
        state.runner_revision = state
            .runner_revision
            .checked_add(1)
            .expect("runner revision exhausted");
        let revision = state.runner_revision;
        if let Some(turn) = state.output.get_mut(turn_id) {
            for (tool_call_id, record) in &mut turn.tools {
                diagnostics.extend(self.publish_tool_finished(
                    ToolCallIdentity {
                        turn: source.clone(),
                        tool_call_id: tool_call_id.clone(),
                    },
                    record,
                    revision,
                ));
            }
        }
        diagnostics
    }

    pub(super) fn begin_model_request(
        &self,
        turn_id: &TurnId,
        request_index: u32,
        deadline: Option<tokio::time::Instant>,
    ) -> bool {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        if self.stop_turn_locked(&mut state, turn_id, deadline) {
            self.publish(&mut state);
            return false;
        }
        // An explicit or parent-cascaded pause stops the Turn before issuing the next model request.
        if state.is_step_paused() {
            return false;
        }
        // The final input check and request admission are one atomic boundary.
        if self.schedulable(&state) && state.has_any_next_step() {
            return false;
        }
        let active = state.active.as_mut().expect("owned Turn");
        active.info.requests += 1;
        // Admission owns the request even when the driver fails before its first
        // attempt. Preserve that actual zero until an attempt/report updates it.
        active
            .info
            .model_attempts
            .resize(request_index as usize + 1, 0);
        active.info.phase = Some(TurnPhase::Model);
        active.info.model_retry = None;
        let loop_id = active.loop_id;
        let model = active.info.config.model.as_str().to_owned();
        let source = self.turn_identity(&active.info);
        let channels = state
            .output
            .entry(turn_id.clone())
            .or_default()
            .models
            .entry(u64::from(request_index))
            .or_default();
        channels.entry("text".into()).or_default();
        channels.entry("reasoning".into()).or_default();
        self.publish(&mut state);
        drop(state);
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
                .context(diagnostic::turn_context(&source))
                .attribute("response_index", u64::from(request_index))
                .attribute("loop_id", loop_id.to_string())
                .attribute("request_index", u64::from(request_index))
                .attribute("model", model.as_str()),
        )
        .emit();
        true
    }
    pub(super) fn observe_model_call(
        &self,
        turn_id: &TurnId,
        request_index: u32,
        event: ModelCallEvent,
    ) {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        let Some(active) = state
            .active
            .as_mut()
            .filter(|active| &active.info.id == turn_id)
        else {
            return;
        };
        let source = self.turn_identity(&active.info);
        let loop_id = active.loop_id;
        let response_index = u64::from(request_index);
        let mut diagnostic = None;
        match event {
            ModelCallEvent::AttemptStarted(attempt) => {
                active
                    .info
                    .model_attempts
                    .resize(request_index as usize + 1, 0);
                active.info.model_attempts[request_index as usize] = attempt;
                if let Some(retry) = &mut active.info.model_retry {
                    retry.phase = ModelRetryPhase::Requesting;
                }
                if attempt > 1
                    && let Some(turn_output) = state.output.get_mut(turn_id)
                {
                    turn_output.models.remove(&response_index);
                    turn_output
                        .web_searches
                        .retain(|(index, _), _| *index != response_index);
                }
                self.publish(&mut state);
            }
            ModelCallEvent::RetryWaiting(retry) => {
                diagnostic = Some(diagnostics::model_retry(
                    &source,
                    loop_id,
                    request_index,
                    &retry,
                ));
                active.info.model_retry = Some(ModelRetryProgress {
                    response_index,
                    attempt: retry.attempt,
                    max_attempts: retry.max_attempts,
                    fault: runtime_model_fault(&retry.error),
                    phase: ModelRetryPhase::Waiting {
                        retry_at: retry.retry_at.into(),
                    },
                });
                self.publish(&mut state);
            }
            ModelCallEvent::TextDelta(_) | ModelCallEvent::ReasoningDelta(_) => {
                let (channel, delta) = match event {
                    ModelCallEvent::TextDelta(delta) => ("text", delta),
                    ModelCallEvent::ReasoningDelta(delta) => ("reasoning", delta),
                    _ => unreachable!(),
                };
                let body = state
                    .output
                    .entry(turn_id.clone())
                    .or_default()
                    .models
                    .entry(response_index)
                    .or_default()
                    .entry(channel.into())
                    .or_default();
                let start = body.text.len() as u64;
                body.text.push_str(delta.as_str());
                self.access.observation.publish(ObservationEvent::Activity(
                    ActivityEvent::ModelOutput {
                        source: ModelOutputIdentity {
                            turn: source,
                            response_index,
                        },
                        data: OutputDelta {
                            channel: channel.into(),
                            start,
                            end: body.text.len() as u64,
                            text: delta.as_str().to_owned(),
                        },
                    },
                ));
            }
            ModelCallEvent::WebSearchUpdate(call) => {
                use minicore_host_runtime::model::WebSearchPhase;
                let entry = state
                    .output
                    .entry(turn_id.clone())
                    .or_default()
                    .web_searches
                    .entry((response_index, call.id().to_owned()))
                    .or_insert_with(|| WebSearchObservation {
                        started_at: Instant::now(),
                        finished_at: None,
                        finished_logged: false,
                    });
                if call.phase().is_terminal() {
                    let finished_at = *entry.finished_at.get_or_insert_with(Instant::now);
                    if !entry.finished_logged
                        && (call.action().is_some() || call.phase() != WebSearchPhase::Completed)
                    {
                        entry.finished_logged = true;
                        let duration_ms = u64::try_from(
                            finished_at
                                .saturating_duration_since(entry.started_at)
                                .as_millis(),
                        )
                        .ok();
                        diagnostic = Some(diagnostics::web_search_finished(
                            &source,
                            loop_id,
                            request_index,
                            &call,
                            duration_ms,
                        ));
                    }
                }
                self.access.observation.publish(ObservationEvent::Activity(
                    ActivityEvent::WebSearch {
                        source: ModelOutputIdentity {
                            turn: source,
                            response_index,
                        },
                        data: WebSearchEventData {
                            id: call.id().to_owned(),
                            phase: call.phase(),
                            action: call.action().cloned(),
                            recorded_at: Timestamp::now(),
                        },
                    },
                ));
            }
        }
        drop(state);
        diagnostic::emit(diagnostic);
    }
    pub(super) fn observe_tool_event(&self, turn_id: &TurnId, event: ToolBatchEvent) {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        let Some(active) = state
            .active
            .as_ref()
            .filter(|active| &active.info.id == turn_id)
        else {
            return;
        };
        let source = self.turn_identity(&active.info);
        state.runner_revision = state
            .runner_revision
            .checked_add(1)
            .expect("runner revision exhausted");
        let revision = state.runner_revision;
        let output = state.output.entry(turn_id.clone()).or_default();
        let mut started_record = None;
        match event {
            ToolBatchEvent::Started { call_id, .. } => {
                let id = ToolCallId(call_id.as_str().to_owned());
                if let Some(tool) = output.tools.get_mut(&id) {
                    let tool_source = ToolCallIdentity {
                        turn: source.clone(),
                        tool_call_id: id.clone(),
                    };
                    self.access.observation.publish(ObservationEvent::Activity(
                        ActivityEvent::ToolStarted {
                            source: tool_source.clone(),
                            data: ToolInvocationData {
                                name: tool.data.state.name.clone(),
                                arguments: tool.data.arguments.clone(),
                            },
                        },
                    ));
                    if tool.data.state.state == ToolCallState::Finished {
                        return;
                    }
                    tool.started_at.get_or_insert_with(Instant::now);
                    tool.data.state.state = ToolCallState::Running;
                    tool.data.state.runner_revision = revision;
                    started_record =
                        Some(diagnostics::tool_started(&tool_source, &tool.data.state));
                    self.access.observation.publish(ObservationEvent::State(
                        StateEvent::Toolcall {
                            source: tool_source,
                            data: tool.data.state.clone(),
                        },
                    ));
                    self.publish(&mut state);
                }
            }
            ToolBatchEvent::Progress { call_id, progress } => {
                let id = ToolCallId(call_id.as_str().to_owned());
                if let Some(tool) = output.tools.get_mut(&id)
                    && tool.data.state.state != ToolCallState::Finished
                {
                    tool.data.state.progress = Some(ToolProgressData {
                        message: progress.message.map(|v| v.as_str().to_owned()),
                        completed: progress.completed,
                        total: progress.total,
                    });
                    tool.data.state.runner_revision = revision;
                    self.access.observation.publish(ObservationEvent::State(
                        StateEvent::Toolcall {
                            source: ToolCallIdentity {
                                turn: source,
                                tool_call_id: id,
                            },
                            data: tool.data.state.clone(),
                        },
                    ));
                }
            }
            // The returned ToolResult, plus actual worker cleanup, determines
            // public finished. A progress event never settles the invocation.
            ToolBatchEvent::Finished { .. } => {}
        }
        drop(state);
        diagnostic::emit(started_record);
    }
    pub(super) fn observe_finished(
        &self,
        state: &mut SessionState,
        info: &TurnInfo,
        deadline_expired: bool,
    ) -> Vec<Record> {
        let mut records = Vec::new();
        // Finished is a new state transition, not another view of Finalizing.
        state.runner_revision = state
            .runner_revision
            .checked_add(1)
            .expect("runner revision exhausted");
        let revision = state.runner_revision;
        if let Some(resolution) = match info.outcome {
            Some(TurnOutcome::Cancelled) if deadline_expired => {
                Some(InteractionResolution::Expired)
            }
            Some(TurnOutcome::Cancelled) => Some(InteractionResolution::Cancelled),
            Some(TurnOutcome::Failed) => Some(InteractionResolution::Failed),
            _ => None,
        } && let Some(output) = state.output.get_mut(&info.id)
        {
            for record in output
                .interactions
                .values_mut()
                .filter(|record| !record.resolved)
            {
                record.resolved = true;
                let tool_source = ToolCallIdentity {
                    turn: self.turn_identity(info),
                    tool_call_id: record.data.tool_call_id.clone(),
                };
                let duration_ms = u64::try_from(record.started_at.elapsed().as_millis()).ok();
                records.push(diagnostics::interaction_resolved(
                    &tool_source,
                    &record.data.interaction_id,
                    &record.data.name,
                    diagnostics::interaction_kind_name(&record.data.request),
                    resolution,
                    None,
                    duration_ms,
                    None,
                ));
                self.access.observation.publish(ObservationEvent::Activity(
                    ActivityEvent::InteractionResolved {
                        source: tool_source,
                        interaction_id: record.data.interaction_id.clone(),
                        data: InteractionResolvedData { resolution },
                    },
                ));
            }
        }
        let source = self.turn_identity(info);
        let mut data = Self::turn_state(info, revision);
        if let Some(row) = state.readable_history.as_ref().and_then(|rows| rows.last())
            && row.entry.turn_id() == Some(&info.id)
            && let HistoryEntry::TurnFinished { finished_at, .. } = &row.entry
        {
            data.history_position = Some(state.tree.position(row.position as usize) as u64);
            data.recorded_at = Some(row.recorded_at);
            data.finished_at = Some(*finished_at);
        }

        state
            .output
            .entry(info.id.clone())
            .or_default()
            .terminal_state = Some(data.clone());
        self.access
            .observation
            .publish(ObservationEvent::State(StateEvent::Turn {
                source: source.clone(),
                data: data.clone(),
            }));
        self.access
            .observation
            .publish(ObservationEvent::Activity(ActivityEvent::TurnFinished {
                source,
                data,
            }));
        records
    }
    pub(crate) fn observation_baseline(
        &self,
        turn: Option<&TurnId>,
        states: bool,
        outputs: bool,
    ) -> Result<(Vec<StateEvent>, Vec<OutputPosition>), Fault> {
        let state = self.state.lock().expect("Session mutex poisoned");
        if state.reclaimed {
            return Err(Fault::new(
                FaultKind::AgentSessionNotFound,
                "Session source was reclaimed",
            ));
        }
        let mut initial = Vec::new();
        let mut watermarks = Vec::new();
        if states && turn.is_none() {
            initial.push(StateEvent::Session {
                source: self.identity(),
                data: Self::make_snapshot(
                    &state,
                    &self.host_id,
                    &self.incarnation,
                    &self.agent_id,
                    &self.id,
                )
                .data,
            });
        }
        // Broad subscriptions rehydrate the current conversation, not every
        // previously visited branch. An explicit Turn subscription remains an
        // audit view. Build membership once, including failed/cancelled Turns.
        let visible = (turn.is_none() && state.tree.generation() != 0).then(|| {
            let records = state.readable_history.as_deref().expect("indexed history");
            state
                .tree
                .route()
                .iter()
                .filter_map(|&position| match &records[position].entry {
                    HistoryEntry::TurnFinished { turn_id, .. } => Some(turn_id),
                    _ => None,
                })
                .chain(state.active.iter().map(|active| &active.info.id))
                .collect::<std::collections::HashSet<_>>()
        });
        let turns = state
            .completed
            .values()
            .map(|result| &result.info)
            .chain(state.active.iter().map(|active| &active.info));
        let mut found = turn.is_none();
        for info in turns.filter(|info| {
            turn.is_none_or(|id| id == &info.id)
                && visible
                    .as_ref()
                    .is_none_or(|visible| visible.contains(&info.id))
        }) {
            found = true;
            let source = self.turn_identity(info);
            if states {
                initial.push(StateEvent::Turn {
                    source: source.clone(),
                    data: Self::retained_turn_state(&state, info),
                });
            }
            if let Some(observation) = state.output.get(&info.id) {
                for (id, record) in &observation.tools {
                    let tool = ToolCallIdentity {
                        turn: source.clone(),
                        tool_call_id: id.clone(),
                    };
                    if states {
                        initial.push(StateEvent::Toolcall {
                            source: tool.clone(),
                            data: record.data.state.clone(),
                        });
                    }
                    if outputs {
                        for (channel, body) in &record.output {
                            watermarks.push(OutputPosition {
                                source: OutputSource::Toolcall {
                                    source: tool.clone(),
                                },
                                channel: channel.clone(),
                                end: body.text().len() as u64,
                            });
                        }
                    }
                }
                if outputs {
                    for (response_index, channels) in &observation.models {
                        for (channel, body) in channels {
                            watermarks.push(OutputPosition {
                                source: OutputSource::Model {
                                    source: ModelOutputIdentity {
                                        turn: source.clone(),
                                        response_index: *response_index,
                                    },
                                },
                                channel: channel.clone(),
                                end: body.text().len() as u64,
                            });
                        }
                    }
                }
            }
        }
        if !found {
            return Err(Fault::new(
                FaultKind::SessionTurnNotFound,
                "Turn is not held by this Session",
            ));
        }
        Ok((initial, watermarks))
    }
}
fn positions(channels: &BTreeMap<String, Body>) -> Vec<ChannelPosition> {
    channels
        .iter()
        .map(|(channel, body)| ChannelPosition {
            channel: channel.clone(),
            end: body.text().len() as u64,
        })
        .collect()
}

/// A connection-scoped state subscription. It never exposes a raw watch handle
/// that could keep receiving private state after that connection is revoked.
pub struct SessionSubscription {
    owner: Weak<SessionController>,
    snapshots: watch::Receiver<SessionSnapshot>,
    revocation: watch::Receiver<bool>,
    access: Arc<ConnectionRegistry>,
    caller: CallerContext,
}
impl SessionSubscription {
    pub fn snapshot(&self) -> Result<SessionSnapshot, Fault> {
        self.access.read(&self.caller, || {
            self.owner
                .upgrade()
                .ok_or_else(|| {
                    Fault::new(FaultKind::AgentSessionNotFound, "Session was reclaimed")
                })?
                .ensure_visible()?;
            Ok(self.snapshots.borrow().clone())
        })
    }
    pub async fn changed(&mut self) -> Result<(), Fault> {
        self.snapshot()?;
        tokio::select! {
            _ = self.revocation.changed() => Err(Fault::new(FaultKind::HostAccessInvalid, "subscription connection is no longer valid")),
            changed = self.snapshots.changed() => {
                changed.map_err(|_| Fault::new(FaultKind::SessionLifecycleClosed, "state subscription owner has ended"))?;
                self.snapshot().map(|_| ())
            }
        }
    }
}

impl SessionController {
    pub(super) fn make_snapshot(
        state: &SessionState,
        host_id: &HostId,
        incarnation: &HostIncarnation,
        agent_id: &AgentId,
        id: &SessionId,
    ) -> SessionSnapshot {
        let control = Self::control_facts(state);
        let status = Self::session_status(state, &control);
        SessionSnapshot {
            host_id: host_id.clone(),
            host_incarnation: incarnation.clone(),
            agent_id: agent_id.clone(),
            session_id: id.clone(),
            data: SessionStateData {
                delegation: state
                    .delegation
                    .as_ref()
                    .filter(|slot| slot.has_accepted())
                    .map(|slot| Box::new(slot.association(state))),
                owned_work: Self::owned_work(state),
                end_reason: state.end_reason.clone(),
                mode: state.info.mode,
                controller_revision: state.controller_revision,
                lifecycle: state.lifecycle,
                status,
                last_outcome: state.last_outcome,
                scheduling: control.scheduling,
                pause_reasons: control.pause_reasons,
                residency: state.residency,
                load_id: state.load_id.clone(),
                runner_revision: state.runner_revision,
                active_turn_id: state.active.as_ref().map(|active| active.info.id.clone()),
                pending_interactions: state
                    .active
                    .as_ref()
                    .and_then(|active| {
                        active
                            .pending_interaction
                            .as_ref()
                            .map(|pending| pending.data.clone())
                    })
                    .into_iter()
                    .collect(),
                next_step: state.user_inputs.next_step_summaries(),
                next_turn: state.user_inputs.next_turn_summaries(),
                agent_next_step: state.agent_inputs.next_step_summaries(),
                agent_next_turn: state.agent_inputs.next_turn_summaries(),
                preparing: state.preparing,
                compaction: state
                    .compaction
                    .as_ref()
                    .map(|work| work.activity.clone())
                    .or_else(|| state.last_compaction.clone())
                    .map(Box::new),
                saving: state.history_work.as_ref().is_some_and(|work| work.running),
                deletion: state.deletion.clone(),
                metadata_saving: state.record_work.as_ref().is_some_and(|work| work.running),
                metadata_fault: state
                    .record_work
                    .as_ref()
                    .and_then(|work| work.fault.clone())
                    .or_else(|| state.close_fault.clone()),
                block_reason: control.block_reason,
                last_result: state.last_visible_result.as_ref().map(|id| TurnRef {
                    session_id: state.info.id.clone(),
                    turn_id: id.clone(),
                }),
            },
        }
    }
    pub(super) fn publish(&self, state: &mut SessionState) {
        state.controller_revision = state
            .controller_revision
            .checked_add(1)
            .expect("controller revision exhausted");
        state.runner_revision = state
            .runner_revision
            .checked_add(1)
            .expect("runner revision exhausted");
        let snapshot = Self::make_snapshot(
            state,
            &self.host_id,
            &self.incarnation,
            &self.agent_id,
            &self.id,
        );
        self.publish_observation(state, &snapshot);
        self.snapshots.send_replace(snapshot);
        self.changed.notify_waiters();
        if let Some(parent_changed) = &self.parent_changed {
            parent_changed.notify_waiters();
        }
    }
    pub(crate) fn subscribe_state(
        self: &Arc<Self>,
        caller: &CallerContext,
    ) -> Result<SessionSubscription, Fault> {
        self.access.read(caller, || {
            self.ensure_visible()?;
            Ok(SessionSubscription {
                owner: Arc::downgrade(self),
                snapshots: self.snapshots.subscribe(),
                revocation: caller.revocation(),
                access: Arc::clone(&self.access),
                caller: caller.clone(),
            })
        })
    }
}
