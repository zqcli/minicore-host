//! Live output state, turn/tool observation types, and observation publishing helpers.
pub(super) mod baseline;
pub(super) mod events;
pub(super) mod tool_stream;

use super::*;
use crate::diagnostics::{self as diagnostic, Record};
use crate::observation::*;
use minicore_host_runtime::model::AssistantPart;

pub(in crate::session) struct LiveOutputState {
    pub(in crate::session) turns: BTreeMap<TurnId, TurnObservation>,
    pub(in crate::session) edits: crate::workspace::EditJournal,
    pub(in crate::session) edits_complete: bool,
    pub(in crate::session) published: bool,
    pub(in crate::session) initial_acceptance: Option<Box<ActivityEvent>>,
    pub(in crate::session) closed_published: bool,
}
impl LiveOutputState {
    pub(in crate::session) fn new(id: SessionId, edits_complete: bool) -> Self {
        Self {
            turns: BTreeMap::new(),
            edits: crate::workspace::EditJournal::new(id),
            edits_complete,
            published: false,
            initial_acceptance: None,
            closed_published: false,
        }
    }
    pub(in crate::session) fn tool_mut(
        &mut self,
        turn_id: &TurnId,
        call_id: &ToolCallId,
    ) -> Option<&mut ToolRecord> {
        self.turns
            .get_mut(turn_id)
            .and_then(|t| t.tools.get_mut(call_id))
    }
    pub(super) fn push_turn_delta(
        &mut self,
        turn_id: &TurnId,
        idx: u64,
        ch: &str,
        delta: &str,
    ) -> (u64, u64) {
        let body = self
            .turns
            .entry(turn_id.clone())
            .or_default()
            .models
            .entry(idx)
            .or_default()
            .entry(ch.into())
            .or_default();
        let start = body.text.len() as u64;
        body.text.push_str(delta);
        (start, body.text.len() as u64)
    }
}

#[derive(Default)]
pub(in crate::session) struct TurnObservation {
    pub(super) terminal_state: Option<TurnStateData>,
    pub(in crate::session) interactions:
        BTreeMap<minicore_host_runtime::InteractionId, InteractionRecord>,
    pub(in crate::session) models: BTreeMap<u64, BTreeMap<String, Body>>,
    pub(in crate::session) web_searches: BTreeMap<(u64, String), WebSearchObservation>,
    pub(in crate::session) tools: BTreeMap<ToolCallId, ToolRecord>,
    pub(in crate::session) finished_tool_outputs: BTreeMap<ToolCallId, BTreeMap<String, Body>>,
}
pub(in crate::session) struct WebSearchObservation {
    pub(super) started_at: Instant,
    pub(super) finished_at: Option<Instant>,
    pub(super) finished_logged: bool,
}
impl Default for WebSearchObservation {
    fn default() -> Self {
        Self {
            started_at: Instant::now(),
            finished_at: None,
            finished_logged: false,
        }
    }
}
impl WebSearchObservation {
    pub(super) fn finish_diag(
        &mut self,
        source: &TurnIdentity,
        loop_id: LoopId,
        idx: u32,
        call: &minicore_host_runtime::model::WebSearchCall,
        finished_at: Instant,
    ) -> Option<Record> {
        if self.finished_logged {
            return None;
        }
        self.finished_logged = true;
        let dur = u64::try_from(
            finished_at
                .saturating_duration_since(self.started_at)
                .as_millis(),
        )
        .ok();
        Some(diagnostics::web_search_finished(
            source, loop_id, idx, call, dur,
        ))
    }
}
pub(in crate::session) struct InteractionRecord {
    pub(in crate::session) data: PendingInteractionData,
    pub(in crate::session) started_at: Instant,
    pub(in crate::session) resolved: bool,
}
impl TurnObservation {
    pub(in crate::session) fn evict_finished(&mut self) {
        self.models.clear();
        self.interactions.clear();
        self.web_searches.clear();
        for (id, mut rec) in std::mem::take(&mut self.tools) {
            if !rec.output.is_empty() {
                for b in rec.output.values_mut() {
                    b.text.shrink_to_fit();
                }
                self.finished_tool_outputs.insert(id, rec.output);
            }
        }
    }
    pub(in crate::session) fn interaction(
        &mut self,
        pending: &minicore_host_runtime::PendingInteraction,
    ) -> &mut InteractionRecord {
        self.interactions
            .entry(pending.interaction_id.clone())
            .or_insert_with(|| InteractionRecord {
                data: PendingInteractionData::from_runtime(pending, pending.interaction_id.clone()),
                started_at: Instant::now(),
                resolved: false,
            })
    }
}

#[derive(Clone, Default)]
pub(in crate::session) struct Body {
    pub(in crate::session) text: String,
    pub(in crate::session) non_utf8: bool,
    pub(in crate::session) completed: bool,
}
impl Body {
    pub(in crate::session) fn text(&self) -> &str {
        &self.text
    }
    pub(super) fn complete(&mut self, text: String) {
        self.text = text;
        self.completed = true;
    }
}

pub(super) fn tool_id(turn: TurnIdentity, tool_call_id: ToolCallId) -> ToolCallIdentity {
    ToolCallIdentity { turn, tool_call_id }
}
pub(super) fn model_id(turn: TurnIdentity, response_index: u64) -> ModelOutputIdentity {
    ModelOutputIdentity {
        turn,
        response_index,
    }
}

pub(in crate::session) struct ToolRecord {
    pub(in crate::session) history_record: Option<(u64, Timestamp)>,
    pub(in crate::session) started_at: Option<Instant>,
    pub(in crate::session) data: ToolCallData<Arc<serde_json::Value>>,
    pub(in crate::session) output: BTreeMap<String, Body>,
    pub(in crate::session) owned_output: Option<Arc<AtomicBool>>,
}
impl ToolRecord {
    pub(super) fn new(
        revision: u64,
        response_index: u64,
        name: String,
        arguments: Arc<serde_json::Value>,
        state: ToolCallState,
        started_at: Option<Instant>,
    ) -> Self {
        Self {
            history_record: None,
            started_at,
            output: BTreeMap::new(),
            owned_output: None,
            data: ToolCallData {
                state: ToolCallStateData {
                    runner_revision: revision,
                    response_index,
                    name,
                    state,
                    delegations: Vec::new(),
                    outcome: None,
                },
                arguments,
                result: None,
            },
        }
    }
}

impl SessionController {
    pub(in crate::session) fn pub_state(&self, visible: bool, ev: StateEvent) {
        self.access
            .observation
            .publish_scoped(ObservationEvent::State(ev), visible);
    }
    pub(in crate::session) fn pub_act(&self, visible: bool, ev: ActivityEvent) {
        if matches!(&ev, ActivityEvent::SessionClosed { .. })
            && let Some(dispatcher) = self.access.current_observers()
        {
            dispatcher.activity(&ev);
        }
        self.access
            .observation
            .publish_scoped(ObservationEvent::Activity(ev), visible);
    }
    pub(in crate::session) fn identity(&self) -> SessionIdentity {
        SessionIdentity {
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            agent_id: self.snapshots.borrow().agent_id.clone(),
            session_id: self.id.clone(),
        }
    }
    pub(in crate::session) fn turn_identity(&self, info: &TurnInfo) -> TurnIdentity {
        TurnIdentity {
            session: self.identity(),
            turn_id: info.id.clone(),
            load_id: Some(info.load_id.clone()),
        }
    }
    pub(in crate::session) fn retained_identity(
        &self,
        state: &SessionState,
        info: &TurnInfo,
    ) -> Result<TurnIdentity, Fault> {
        let mut identity = self.turn_identity(info);
        if let Some(result) = state.runner.completed.get(&info.id) {
            let execution = state
                .transcript
                .records
                .as_ref()
                .and_then(|rows| rows.get(result.records.clone()))
                .and_then(|rows| {
                    rows.iter()
                        .filter(|r| r.entry.turn_id() == Some(&info.id))
                        .find_map(|r| r.execution.as_ref())
                })
                .ok_or_else(|| {
                    err(
                        FaultKind::SessionHistoryLoadFailed,
                        "retained Turn has no execution identity",
                    )
                })?;
            identity.session.agent_id = execution.agent_id.clone();
        }
        Ok(identity)
    }
    pub(in crate::session) fn turn_state(info: &TurnInfo, runner_revision: u64) -> TurnStateData {
        TurnStateData {
            history_position: None,
            recorded_at: None,
            finished_at: None,
            state: info.state,
            runner_revision,
            config_revision: info.config_revision,
            outcome: info.outcome,
            requests: info.requests,
            tool_rounds: info.tool_rounds,
            phase: info.phase,
            model_retry: info.model_retry.clone(),
            model_attempts: info.model_attempts.clone(),
            fault: info.fault.clone(),
            cleanup_faults: info.cleanup_faults.clone(),
            context_used_tokens: info.context_used_tokens,
            context_window_tokens: info.context_window_tokens,
        }
    }
    pub(in crate::session) fn retained_turn_state(
        state: &SessionState,
        info: &TurnInfo,
    ) -> TurnStateData {
        if info.state == TurnState::Finished {
            state
                .live_output
                .turns
                .get(&info.id)
                .and_then(|t| t.terminal_state.as_ref())
                .expect("finished Turn retains terminal observation")
                .clone()
        } else {
            Self::turn_state(info, state.runner_revision)
        }
    }
    pub(in crate::session) fn publish_observation(
        &self,
        state: &mut SessionState,
        snapshot: &SessionSnapshot,
    ) {
        if !state.live_output.published {
            return;
        }
        let visible = Self::is_automation_visible_locked(state);
        self.pub_state(
            visible,
            StateEvent::Session {
                source: SessionIdentity {
                    agent_id: snapshot.agent_id.clone(),
                    ..self.identity()
                },
                data: Box::new(snapshot.data.clone()),
            },
        );
        if let Some(a) = &state.runner.active {
            self.pub_state(
                visible,
                StateEvent::Turn {
                    source: self.turn_identity(&a.info),
                    data: Box::new(Self::turn_state(&a.info, state.runner_revision)),
                },
            );
        }
        if state.lifecycle.lifecycle == SessionLifecycle::Closed
            && !state.live_output.closed_published
        {
            state.live_output.closed_published = true;
            self.pub_act(
                visible,
                ActivityEvent::SessionClosed {
                    source: self.identity(),
                    data: Box::new(snapshot.data.clone()),
                },
            );
        }
    }
    pub(crate) fn publish_created(&self, reason: crate::SessionCreateReason) {
        self.publish_initial_state(Some(reason));
    }
    pub(crate) fn publish_initial(&self) {
        self.publish_initial_state(None);
    }
    fn publish_initial_state(&self, creation: Option<crate::SessionCreateReason>) {
        let mut s = self.lock();
        if let Some(event) = s.live_output.initial_acceptance.take() {
            self.pub_act(Self::is_automation_visible_locked(&s), *event);
        }
        s.live_output.published = true;
        if let Some(reason) = creation
            && let Some(dispatcher) = self.access.current_observers()
        {
            dispatcher.publish(crate::ObserveEvent::SessionCreated {
                source: self.identity(),
                reason,
                mode: s.info.mode,
                agent_source: s.info.config.source.clone(),
                recorded_at: Timestamp::now(),
            });
        }
        self.publish(&mut s);
    }
    pub(in crate::session) fn message_observation(
        &self,
        state: &SessionState,
        record: &QueuedInput,
        bound: Option<(&TurnInfo, u64)>,
    ) -> (ActivityEvent, Record) {
        let turn = bound.map(|(info, _)| info);
        let position = bound.map(|(_, p)| p as usize);
        let data = MessageEventData {
            delegations: record.delegations.clone(),
            received_at: record.received_at,
            history_position: position.map(|p| state.transcript.tree.position(p) as u64),
            recorded_at: position.and_then(|p| {
                state
                    .transcript
                    .records
                    .as_ref()?
                    .get(p)
                    .map(|r| r.recorded_at)
            }),
            text: record.message.text.clone(),
            mode: record.message.mode,
            source: record.source.clone(),
            queue: record.queue,
            order: record.order,
            in_reply_to: record.message.in_reply_to.clone(),
            controller_revision: state.controller_revision,
        };
        let message_id = record.message.message_id.clone();
        let event = match turn {
            Some(i) => ActivityEvent::MessageBound {
                source: self.turn_identity(i),
                message_id,
                data: Box::new(data),
            },
            None => ActivityEvent::MessageAccepted {
                source: self.identity(),
                message_id,
                data: Box::new(data),
            },
        };
        let ctx = turn.map_or_else(
            || diagnostic::session_context(&self.identity()),
            |i| diagnostic::turn_context(&self.turn_identity(i)),
        );
        let diagnostic = diagnostics::input(
            ctx,
            record,
            state.controller_revision,
            state.inbox.total_next_step_len(),
            state.inbox.total_next_turn_len(),
            turn.is_some(),
        );
        (event, diagnostic)
    }
}

pub(super) fn split_content_text(content: &[AssistantPart]) -> (String, String) {
    let (mut text, mut reasoning) = (String::new(), String::new());
    for part in content {
        match part {
            AssistantPart::Text(v) => text.push_str(v),
            AssistantPart::Reasoning(v) => {
                if let Some(t) = v.text() {
                    reasoning.push_str(t);
                }
            }
            _ => {}
        }
    }
    (text, reasoning)
}
pub(super) fn positions(channels: &BTreeMap<String, Body>) -> Vec<ChannelPosition> {
    channels
        .iter()
        .map(|(c, b)| ChannelPosition {
            channel: c.clone(),
            end: b.text().len() as u64,
        })
        .collect()
}
