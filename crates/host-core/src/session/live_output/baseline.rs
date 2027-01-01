//! Observation baselines, history channel reconstruction, and state subscriptions.
use super::*;
use crate::observation::*;
use minicore_host_runtime::model::{AssistantPart, ToolCall};
use std::collections::HashMap;

impl SessionController {
    pub(crate) fn observation_baseline(
        &self,
        turn: Option<&TurnId>,
        states: bool,
        outputs: bool,
        policy: Option<&AutomationPolicy>,
        broad: bool,
    ) -> Result<(Vec<StateEvent>, Vec<OutputPosition>), Fault> {
        let state = self.lock();
        if let Some(policy) = policy {
            Self::check_automation_visible_locked(&state, policy)?;
        }
        if state.lifecycle.reclaimed {
            return Err(err(
                FaultKind::AgentSessionNotFound,
                "Session source was reclaimed",
            ));
        }
        let (mut initial, mut watermarks) = (Vec::new(), Vec::new());
        let missing_turn = || {
            err(
                FaultKind::SessionTurnNotFound,
                "Turn is not held by this Session",
            )
        };
        if !states && !outputs {
            if let Some(id) = turn
                && !state.runner.completed.contains_key(id)
                && state
                    .runner
                    .active
                    .as_ref()
                    .is_none_or(|a| &a.info.id != id)
            {
                return Err(missing_turn());
            }
            return Ok((initial, watermarks));
        }
        if states && turn.is_none() {
            let data = Self::make_snapshot(
                &state,
                &self.host_id,
                &self.incarnation,
                &state.binding.agent_id,
                &self.id,
            )
            .data;
            // Broad observations describe current work. An idle-looking
            // Session with queued input or unsettled results still matters.
            if !broad
                || !matches!(data.status, SessionStatus::Idle | SessionStatus::Closed)
                || data.active_turn_id.is_some()
                || !data.next_step.is_empty()
                || !data.next_turn.is_empty()
                || !data.agent_next_step.is_empty()
                || !data.agent_next_turn.is_empty()
                || !data.pending_interactions.is_empty()
                || data.owned_work.result_handoff
            {
                initial.push(StateEvent::Session {
                    source: self.identity(),
                    data: Box::new(data),
                });
            }
        }
        if broad {
            // Active Turn output and tool positions retain their usual
            // meaning. Completed Turns belong to precise history reads.
            if let Some(active) = &state.runner.active {
                self.collect_turn_baseline(
                    &state,
                    &active.info,
                    None,
                    (states, outputs, true),
                    &mut initial,
                    &mut watermarks,
                )?;
            }
            if let Some(policy) = policy {
                for state in &mut initial {
                    state.project_associations(policy);
                }
            }
            return Ok((initial, watermarks));
        }
        let visible = (turn.is_none() && state.transcript.tree.generation() != 0).then(|| {
            let records = state
                .transcript
                .records
                .as_deref()
                .expect("indexed history");
            state
                .transcript
                .tree
                .route()
                .iter()
                .filter_map(|&p| match &records[p].entry {
                    HistoryEntry::TurnFinished { turn_id, .. } => Some(turn_id),
                    _ => None,
                })
                .chain(state.runner.active.iter().map(|a| &a.info.id))
                .collect::<std::collections::HashSet<_>>()
        });
        let turns = state
            .runner
            .completed
            .values()
            .map(|r| &r.info)
            .chain(state.runner.active.iter().map(|a| &a.info))
            .filter(|i| {
                turn.is_none_or(|id| id == &i.id)
                    && visible.as_ref().is_none_or(|v| v.contains(&i.id))
            });
        // Only Turns whose live streams were evicted need a transcript projection.
        // Borrow their entries in append order for this subscription, never the bodies.
        let mut retained = HashMap::new();
        if let Some(records) = state.transcript.records.as_deref() {
            for info in turns.clone() {
                if let Some(obs) = state.live_output.turns.get(&info.id)
                    && obs.tools.is_empty()
                    && obs.models.is_empty()
                {
                    retained.insert(&info.id, Vec::new());
                }
            }
            if !retained.is_empty() {
                for record in records {
                    if let HistoryEntry::Runtime { turn_id, .. }
                    | HistoryEntry::Partial { turn_id, .. } = &record.entry
                        && let Some(rows) = retained.get_mut(turn_id)
                    {
                        rows.push(record);
                    }
                }
            }
        }
        let mut found = turn.is_none();
        for info in turns {
            found = true;
            self.collect_turn_baseline(
                &state,
                info,
                retained.get(&info.id).map(Vec::as_slice),
                (states, outputs, false),
                &mut initial,
                &mut watermarks,
            )?;
        }
        if !found {
            return Err(missing_turn());
        }
        if let Some(policy) = policy {
            for state in &mut initial {
                state.project_associations(policy);
            }
        }
        Ok((initial, watermarks))
    }

    fn collect_turn_baseline(
        &self,
        state: &SessionState,
        info: &TurnInfo,
        records: Option<&[&HistoryRecord]>,
        (states, outputs, broad): (bool, bool, bool),
        initial: &mut Vec<StateEvent>,
        watermarks: &mut Vec<OutputPosition>,
    ) -> Result<(), Fault> {
        let source = self.retained_identity(state, info)?;
        if states {
            initial.push(StateEvent::Turn {
                source: source.clone(),
                data: Box::new(Self::retained_turn_state(state, info)),
            });
        }
        let Some(obs) = state.live_output.turns.get(&info.id) else {
            return Ok(());
        };
        if let Some(records) = records {
            if states {
                let rev = obs
                    .terminal_state
                    .as_ref()
                    .map_or(state.runner_revision, |s| s.runner_revision);
                for (id, data) in turn_tool_states(records.iter().copied(), &info.id, rev, None) {
                    initial.push(StateEvent::Toolcall {
                        source: tool_id(source.clone(), id),
                        data,
                    });
                }
            }
            if outputs {
                for (id, ch) in &obs.finished_tool_outputs {
                    push_watermarks(
                        watermarks,
                        OutputSource::Toolcall {
                            source: tool_id(source.clone(), id.clone()),
                        },
                        ch,
                    );
                }
                // Later complete/partial records replace earlier output at the same index.
                let models: BTreeMap<_, _> =
                    turn_model_parts(records.iter().copied(), &info.id).collect();
                for (index, parts) in models {
                    for channel in ["reasoning", "text"] {
                        let end = model_channel_parts(parts, channel)
                            .expect("model channel")
                            .map(str::len)
                            .sum::<usize>() as u64;
                        watermarks.push(OutputPosition {
                            source: OutputSource::Model {
                                source: model_id(source.clone(), index),
                            },
                            channel: channel.into(),
                            end,
                        });
                    }
                }
            }
        } else {
            for (id, rec) in &obs.tools {
                if broad && rec.data.state.state == ToolCallState::Finished {
                    continue;
                }
                let t = tool_id(source.clone(), id.clone());
                if states {
                    initial.push(StateEvent::Toolcall {
                        source: t.clone(),
                        data: rec.data.state.clone(),
                    });
                }
                if outputs {
                    push_watermarks(
                        watermarks,
                        OutputSource::Toolcall { source: t },
                        &rec.output,
                    );
                }
            }
            if outputs {
                push_model_watermarks(watermarks, &source, obs.models.iter().map(|(&i, c)| (i, c)));
            }
        }
        Ok(())
    }

    pub(in crate::session) fn make_snapshot(
        state: &SessionState,
        host_id: &HostId,
        incarnation: &HostIncarnation,
        agent_id: &AgentId,
        id: &SessionId,
    ) -> SessionSnapshot {
        let control = Self::control_facts(state);
        SessionSnapshot {
            binding_revision: state.binding.binding_revision,
            host_id: host_id.clone(),
            host_incarnation: incarnation.clone(),
            agent_id: agent_id.clone(),
            session_id: id.clone(),
            data: SessionStateData {
                pending_reconcile_operation_id: state.pending_reconcile_op.clone(),
                binding_revision: state.binding.binding_revision,
                external_continuity: state.external.current().clone(),
                delegation: Self::projected_delegation(state),
                owned_work: Self::owned_work(state),
                end_reason: state.lifecycle.end_reason.clone(),
                mode: state.info.mode,
                controller_revision: state.controller_revision,
                lifecycle: state.lifecycle.lifecycle,
                status: Self::session_status(state, &control),
                last_outcome: state.runner.last_outcome,
                scheduling: control.scheduling,
                pause_reasons: control.pause_reasons,
                residency: state.lifecycle.residency,
                load_id: state.lifecycle.load_id.clone(),
                runner_revision: state.runner_revision,
                active_turn_id: state.runner.active.as_ref().map(|a| a.info.id.clone()),
                pending_interactions: state
                    .runner
                    .active
                    .as_ref()
                    .and_then(|a| a.pending_interaction.as_ref().map(|p| p.data.clone()))
                    .into_iter()
                    .collect(),
                next_step: state.inbox.user.next_step_summaries(),
                next_turn: state.inbox.user.next_turn_summaries(),
                agent_next_step: state.inbox.agent.next_step_summaries(),
                agent_next_turn: state.inbox.agent.next_turn_summaries(),
                deletion: state.lifecycle.deletion.clone(),
                block_reason: control.block_reason,
                last_result: state
                    .runner
                    .last_visible_result
                    .as_ref()
                    .map(|tid| TurnRef {
                        session_id: state.info.id.clone(),
                        turn_id: tid.clone(),
                    }),
            },
        }
    }

    pub(in crate::session) fn publish(&self, state: &mut SessionState) {
        state.metadata_revision += 1;
        state.info.external_continuity = state.external.current().clone();
        state.controller_revision = state
            .controller_revision
            .checked_add(1)
            .expect("controller revision exhausted");
        state.runner_revision = state
            .runner_revision
            .checked_add(1)
            .expect("runner revision exhausted");
        let snap = Self::make_snapshot(
            state,
            &self.host_id,
            &self.incarnation,
            &state.binding.agent_id,
            &self.id,
        );
        self.publish_observation(state, &snap);
        self.snapshots.send_replace(snap);
        self.changed.notify_waiters();
        if let Some(p) = &self.parent_changed {
            p.notify_waiters();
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
                access: Arc::clone(&self.access),
                caller: caller.clone(),
            })
        })
    }
}

fn push_model_watermarks<'a>(
    out: &mut Vec<OutputPosition>,
    turn: &TurnIdentity,
    models: impl Iterator<Item = (u64, &'a BTreeMap<String, Body>)>,
) {
    for (idx, ch) in models {
        push_watermarks(
            out,
            OutputSource::Model {
                source: model_id(turn.clone(), idx),
            },
            ch,
        );
    }
}

fn push_watermarks(
    out: &mut Vec<OutputPosition>,
    source: OutputSource,
    channels: &BTreeMap<String, Body>,
) {
    for (channel, body) in channels {
        out.push(OutputPosition {
            source: source.clone(),
            channel: channel.clone(),
            end: body.text().len() as u64,
        });
    }
}

pub(in crate::session) fn turn_model_parts<'a>(
    records: impl IntoIterator<Item = &'a HistoryRecord, IntoIter: DoubleEndedIterator>,
    turn_id: &'a TurnId,
) -> impl DoubleEndedIterator<Item = (u64, &'a [AssistantPart])> {
    records.into_iter().filter_map(move |r| match &r.entry {
        HistoryEntry::Runtime {
            turn_id: tid,
            response_index,
            item: HistoryItem::Assistant(a),
        } if tid == turn_id => Some((u64::from(*response_index), a.content.as_slice())),
        HistoryEntry::Partial {
            turn_id: tid,
            response_index,
            partial,
            ..
        } if tid == turn_id => Some((u64::from(*response_index), partial.content.as_slice())),
        _ => None,
    })
}

pub(in crate::session) fn model_channel_parts<'a>(
    content: &'a [AssistantPart],
    channel: &'a str,
) -> Option<impl Iterator<Item = &'a str>> {
    matches!(channel, "text" | "reasoning").then(|| {
        content
            .iter()
            .filter_map(move |part| match (channel, part) {
                ("text", AssistantPart::Text(text)) => Some(text.as_ref()),
                ("reasoning", AssistantPart::Reasoning(reasoning)) => reasoning.text(),
                _ => None,
            })
    })
}

fn tool_state(call: &ToolCall, response_index: u32, revision: u64) -> ToolCallStateData {
    ToolCallStateData {
        runner_revision: revision,
        response_index: u64::from(response_index),
        name: call.name().as_str().into(),
        state: ToolCallState::Pending,
        delegations: Vec::new(),
        outcome: None,
    }
}

pub(in crate::session) fn turn_tool_states<'a>(
    records: impl IntoIterator<Item = &'a HistoryRecord>,
    turn_id: &TurnId,
    revision: u64,
    only: Option<&ToolCallId>,
) -> BTreeMap<ToolCallId, ToolCallStateData> {
    let mut tools = BTreeMap::new();
    for record in records {
        let HistoryEntry::Runtime {
            turn_id: tid,
            response_index,
            item,
        } = &record.entry
        else {
            continue;
        };
        if tid != turn_id {
            continue;
        }
        match item {
            HistoryItem::Assistant(a) => {
                for part in &a.content {
                    if let AssistantPart::ToolCall(c) = part
                        && only.is_none_or(|id| id == c.tool_call_id())
                    {
                        tools
                            .entry(c.tool_call_id().clone())
                            .or_insert_with(|| tool_state(c, *response_index, revision));
                    }
                }
            }
            HistoryItem::ToolResult(r) => {
                if let Some(e) = tools.get_mut(&r.call_id) {
                    e.state = ToolCallState::Finished;
                    e.outcome = Some(r.outcome);
                    e.delegations = record.delegations.clone();
                }
            }
            _ => {}
        }
    }
    tools
}

pub(in crate::session) fn turn_tool(
    records: &[HistoryRecord],
    turn_id: &TurnId,
    call_id: &ToolCallId,
    revision: u64,
) -> Option<ToolCallData> {
    let mut tool: Option<ToolCallData> = None;
    for record in records {
        let HistoryEntry::Runtime {
            turn_id: tid,
            response_index,
            item,
        } = &record.entry
        else {
            continue;
        };
        if tid != turn_id {
            continue;
        }
        match item {
            HistoryItem::Assistant(a) if tool.is_none() => {
                tool = a.content.iter().find_map(|part| match part {
                    AssistantPart::ToolCall(c) if c.tool_call_id() == call_id => {
                        Some(ToolCallData {
                            state: tool_state(c, *response_index, revision),
                            arguments: c.arguments().clone(),
                            result: None,
                        })
                    }
                    _ => None,
                });
            }
            HistoryItem::ToolResult(r) if &r.call_id == call_id => {
                if let Some(tool) = &mut tool {
                    tool.state.state = ToolCallState::Finished;
                    tool.state.outcome = Some(r.outcome);
                    tool.state.delegations = record.delegations.clone();
                    tool.result = Some(r.into());
                }
            }
            _ => {}
        }
    }
    tool
}

pub struct SessionSubscription {
    owner: Weak<SessionController>,
    snapshots: watch::Receiver<SessionSnapshot>,
    access: Arc<ConnectionRegistry>,
    caller: CallerContext,
}
impl SessionSubscription {
    pub fn snapshot(&self) -> Result<SessionSnapshot, Fault> {
        self.access.read(&self.caller, || {
            self.owner
                .upgrade()
                .ok_or_else(|| err(FaultKind::AgentSessionNotFound, "Session was reclaimed"))?
                .ensure_visible()?;
            Ok(self.snapshots.borrow().clone())
        })
    }
    pub async fn changed(&mut self) -> Result<(), Fault> {
        self.snapshot()?;
        tokio::select! {
            _ = transcript::read::read_revoked(&self.caller) => Err(err(FaultKind::HostAccessInvalid, "subscription connection is no longer valid")),
            changed = self.snapshots.changed() => { changed.map_err(|_| err(FaultKind::SessionLifecycleClosed, "state subscription owner has ended"))?; self.snapshot().map(|_| ()) }
        }
    }
}
