//! Observation baselines, history channel reconstruction, and state subscriptions.
use super::*;
use crate::observation::*;
use minicore_host_runtime::model::AssistantPart;

impl SessionController {
    pub(crate) fn observation_baseline(
        &self,
        turn: Option<&TurnId>,
        states: bool,
        outputs: bool,
    ) -> Result<(Vec<StateEvent>, Vec<OutputPosition>), Fault> {
        let state = self.lock();
        if state.lifecycle.reclaimed {
            return Err(err(
                FaultKind::AgentSessionNotFound,
                "Session source was reclaimed",
            ));
        }
        let (mut initial, mut watermarks) = (Vec::new(), Vec::new());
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
            .chain(state.runner.active.iter().map(|a| &a.info));
        let mut found = turn.is_none();
        for info in turns.filter(|i| {
            turn.is_none_or(|id| id == &i.id) && visible.as_ref().is_none_or(|v| v.contains(&i.id))
        }) {
            found = true;
            self.collect_turn_baseline(
                &state,
                info,
                states,
                outputs,
                &mut initial,
                &mut watermarks,
            );
        }
        if !found {
            return Err(err(
                FaultKind::SessionTurnNotFound,
                "Turn is not held by this Session",
            ));
        }
        Ok((initial, watermarks))
    }

    fn collect_turn_baseline(
        &self,
        state: &SessionState,
        info: &TurnInfo,
        states: bool,
        outputs: bool,
        initial: &mut Vec<StateEvent>,
        watermarks: &mut Vec<OutputPosition>,
    ) {
        let source = self.turn_identity(info);
        if states {
            initial.push(StateEvent::Turn {
                source: source.clone(),
                data: Self::retained_turn_state(state, info),
            });
        }
        let Some(obs) = state.live_output.turns.get(&info.id) else {
            return;
        };
        if !obs.tools.is_empty() || !obs.models.is_empty() {
            for (id, rec) in &obs.tools {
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
        } else if let Some(records) = state.transcript.records.as_deref() {
            if states {
                let rev = obs
                    .terminal_state
                    .as_ref()
                    .map_or(state.runner_revision, |s| s.runner_revision);
                for (id, data) in reconstruct_turn_tools(records, &info.id, rev) {
                    initial.push(StateEvent::Toolcall {
                        source: tool_id(source.clone(), id),
                        data: data.state,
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
                let models = reconstruct_turn_models(records, &info.id);
                push_model_watermarks(watermarks, &source, models.iter().map(|(&i, c)| (i, c)));
            }
        }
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
            host_id: host_id.clone(),
            host_incarnation: incarnation.clone(),
            agent_id: agent_id.clone(),
            session_id: id.clone(),
            data: SessionStateData {
                delegation: state.team.projected_delegation(),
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
            &self.agent_id,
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
                revocation: caller.revocation(),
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

pub(in crate::session) fn assistant_model_channels(
    content: &[AssistantPart],
    completed: bool,
) -> BTreeMap<String, Body> {
    let (text, reasoning) = super::split_content_text(content);
    BTreeMap::from([
        ("text".into(), Body::from_text(text, completed)),
        ("reasoning".into(), Body::from_text(reasoning, completed)),
    ])
}

pub(in crate::session) fn reconstruct_turn_models(
    records: &[HistoryRecord],
    turn_id: &TurnId,
) -> BTreeMap<u64, BTreeMap<String, Body>> {
    records
        .iter()
        .filter_map(|r| match &r.entry {
            HistoryEntry::Runtime {
                turn_id: tid,
                response_index,
                item: HistoryItem::Assistant(a),
            } if tid == turn_id => Some((
                u64::from(*response_index),
                assistant_model_channels(&a.content, true),
            )),
            HistoryEntry::Partial {
                turn_id: tid,
                response_index,
                partial,
                ..
            } if tid == turn_id => Some((
                u64::from(*response_index),
                assistant_model_channels(&partial.content, false),
            )),
            _ => None,
        })
        .collect()
}

pub(in crate::session) fn reconstruct_turn_tools(
    records: &[HistoryRecord],
    turn_id: &TurnId,
    revision: u64,
) -> BTreeMap<ToolCallId, ToolCallData> {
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
                    if let AssistantPart::ToolCall(c) = part {
                        tools
                            .entry(c.tool_call_id().clone())
                            .or_insert_with(|| ToolCallData {
                                state: ToolCallStateData {
                                    runner_revision: revision,
                                    response_index: u64::from(*response_index),
                                    name: c.name().as_str().into(),
                                    state: ToolCallState::Pending,
                                    delegations: Vec::new(),
                                    outcome: None,
                                },
                                arguments: c.arguments().clone(),
                                result: None,
                            });
                    }
                }
            }
            HistoryItem::ToolResult(r) => {
                if let Some(e) = tools.get_mut(&r.call_id) {
                    let data: ToolResultData = r.into();
                    e.state.state = ToolCallState::Finished;
                    e.state.outcome = Some(data.outcome);
                    e.state.delegations = record.delegations.clone();
                    e.result = Some(data);
                }
            }
            _ => {}
        }
    }
    tools
}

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
                .ok_or_else(|| err(FaultKind::AgentSessionNotFound, "Session was reclaimed"))?
                .ensure_visible()?;
            Ok(self.snapshots.borrow().clone())
        })
    }
    pub async fn changed(&mut self) -> Result<(), Fault> {
        self.snapshot()?;
        tokio::select! {
            _ = self.revocation.changed() => Err(err(FaultKind::HostAccessInvalid, "subscription connection is no longer valid")),
            changed = self.snapshots.changed() => { changed.map_err(|_| err(FaultKind::SessionLifecycleClosed, "state subscription owner has ended"))?; self.snapshot().map(|_| ()) }
        }
    }
}
