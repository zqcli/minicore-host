//! Session input acceptance and Runtime queue consumption share the owner state.
use super::*;

#[derive(Clone)]
pub(super) struct QueuedInput {
    pub(super) message_index: usize,
    pub(super) received_at: Timestamp,
    pub(super) message: MessageInput,
    pub(super) source: MessageSource,
    pub(super) runtime: UserInput,
    pub(super) queue: InputQueue,
    pub(super) order: u64,
    pub(super) delegations: Vec<DelegationAssociation>,
}
impl QueuedInput {
    pub(super) fn summary(&self) -> InputSummary {
        InputSummary {
            message_id: self.message.message_id.clone(),
            mode: self.message.mode,
            queue: self.queue,
            order: self.order,
        }
    }
    pub(super) fn record(&self) -> QueuedInputRecord {
        QueuedInputRecord {
            input: self.message.clone(),
            source: self.source.clone(),
            queue: self.queue,
            order: self.order,
            received_at: Some(self.received_at),
        }
    }
}

#[derive(Default)]
pub(super) struct InputLanes {
    next_step: VecDeque<QueuedInput>,
    next_turn: VecDeque<QueuedInput>,
    next_step_order: u64,
    next_turn_order: u64,
}
impl InputLanes {
    pub(super) fn alloc_order(&mut self, queue: InputQueue) -> Result<u64, Fault> {
        let next = match queue {
            InputQueue::NextStep => &mut self.next_step_order,
            InputQueue::NextTurn => &mut self.next_turn_order,
        };
        let order = *next;
        *next = order.checked_add(1).ok_or_else(|| {
            err(
                FaultKind::SessionInternalUnexpected,
                "queue order exhausted",
            )
        })?;
        Ok(order)
    }
    pub(super) fn push(&mut self, entry: QueuedInput) {
        match entry.queue {
            InputQueue::NextStep => self.next_step.push_back(entry),
            InputQueue::NextTurn => self.next_turn.push_back(entry),
        }
    }
    pub(super) fn find(&self, message_id: &MessageId) -> Option<(InputQueue, usize)> {
        self.next_step
            .iter()
            .position(|i| &i.message.message_id == message_id)
            .map(|i| (InputQueue::NextStep, i))
            .or_else(|| {
                self.next_turn
                    .iter()
                    .position(|i| &i.message.message_id == message_id)
                    .map(|i| (InputQueue::NextTurn, i))
            })
    }
    pub(super) fn remove_at(&mut self, queue: InputQueue, index: usize) -> Option<QueuedInput> {
        match queue {
            InputQueue::NextStep => self.next_step.remove(index),
            InputQueue::NextTurn => self.next_turn.remove(index),
        }
    }
    pub(super) fn drain_next_step(&mut self) -> Vec<QueuedInput> {
        self.next_step.drain(..).collect()
    }
    pub(super) fn pop_next_turn(&mut self) -> Option<QueuedInput> {
        self.next_turn.pop_front()
    }
    pub(super) fn drain_next_turn_all(&mut self) -> Vec<QueuedInput> {
        self.next_turn.drain(..).collect()
    }
    pub(super) fn drain_all(&mut self) -> Vec<QueuedInput> {
        let mut all: Vec<_> = self.next_step.drain(..).collect();
        all.extend(self.next_turn.drain(..));
        all
    }
    pub(super) fn lane(&self, queue: InputQueue) -> &VecDeque<QueuedInput> {
        match queue {
            InputQueue::NextStep => &self.next_step,
            InputQueue::NextTurn => &self.next_turn,
        }
    }
    pub(super) fn len(&self, q: InputQueue) -> usize {
        self.lane(q).len()
    }
    pub(super) fn summaries(&self, q: InputQueue) -> Vec<InputSummary> {
        self.lane(q).iter().map(QueuedInput::summary).collect()
    }
    pub(super) fn records(&self, q: InputQueue) -> Vec<QueuedInputRecord> {
        self.lane(q).iter().map(QueuedInput::record).collect()
    }
    pub(super) fn is_empty(&self) -> bool {
        self.next_step.is_empty() && self.next_turn.is_empty()
    }
    pub(super) fn has_next_step(&self) -> bool {
        !self.next_step.is_empty()
    }
    pub(super) fn next_step_len(&self) -> usize {
        self.len(InputQueue::NextStep)
    }
    pub(super) fn next_turn_len(&self) -> usize {
        self.len(InputQueue::NextTurn)
    }
    pub(super) fn next_step_summaries(&self) -> Vec<InputSummary> {
        self.summaries(InputQueue::NextStep)
    }
    pub(super) fn next_turn_summaries(&self) -> Vec<InputSummary> {
        self.summaries(InputQueue::NextTurn)
    }
    pub(super) fn next_step_records(&self) -> Vec<QueuedInputRecord> {
        self.records(InputQueue::NextStep)
    }
    pub(super) fn next_turn_records(&self) -> Vec<QueuedInputRecord> {
        self.records(InputQueue::NextTurn)
    }
    #[cfg(test)]
    pub(super) fn next_step(&self) -> &VecDeque<QueuedInput> {
        &self.next_step
    }
    #[cfg(test)]
    pub(super) fn next_turn(&self) -> &VecDeque<QueuedInput> {
        &self.next_turn
    }
}

impl SessionController {
    #[cfg(test)]
    pub(crate) fn send(
        self: &Arc<Self>,
        caller: &CallerContext,
        message: MessageInput,
    ) -> Result<MessageAccepted, Fault> {
        self.send_with_source(caller, message, caller.source())
    }
    pub(crate) fn send_with_source(
        self: &Arc<Self>,
        caller: &CallerContext,
        message: MessageInput,
        source: MessageSource,
    ) -> Result<MessageAccepted, Fault> {
        self.send_checked(Some(caller), message, source)
    }
    pub(crate) fn send_owned(
        self: &Arc<Self>,
        message: MessageInput,
    ) -> Result<MessageAccepted, Fault> {
        self.send_checked(None, message, MessageSource::User)
    }
    pub(crate) fn ensure_input_driver(&self) -> Result<(), Fault> {
        let source = self.lock().info.config.source.clone();
        if source.is_external() {
            self.resources_owned()?.ensure_driver(&source)?;
        }
        Ok(())
    }

    fn send_checked(
        self: &Arc<Self>,
        caller: Option<&CallerContext>,
        message: MessageInput,
        source: MessageSource,
    ) -> Result<MessageAccepted, Fault> {
        self.ensure_executor()?;
        self.access.ensure_execution_owned()?;
        let runtime = UserInput::text(&message.text)
            .map_err(|_| err(FaultKind::SessionInputInvalid, "input must not be empty"))?;
        self.ensure_input_driver()?;
        let (receipt, record) = match caller {
            Some(c) => self
                .access
                .accept_business(c, || self.accept_message(message, runtime, source))?,
            None => self.accept_message(message, runtime, source)?,
        };
        record.emit();
        self.wake();
        Ok(receipt)
    }
    pub(super) fn accept_message(
        self: &Arc<Self>,
        message: MessageInput,
        runtime: UserInput,
        source: MessageSource,
    ) -> Result<(MessageAccepted, Record), Fault> {
        let mut state = self.lock();
        let res = self.accept_message_locked(&mut state, message, runtime, source)?;
        let labels = Self::labels_from_state(&state, None);
        drop(state);
        self.push_usage_labels(labels);
        Ok(res)
    }
    pub(super) fn accept_message_locked(
        self: &Arc<Self>,
        state: &mut SessionState,
        message: MessageInput,
        runtime: UserInput,
        source: MessageSource,
    ) -> Result<(MessageAccepted, Record), Fault> {
        let entry = self.prepare_input_locked(state, message, runtime, source, Vec::new())?;
        Ok(self.enqueue_input_locked(state, entry))
    }
    pub(super) fn prepare_input_locked(
        &self,
        state: &mut SessionState,
        message: MessageInput,
        runtime: UserInput,
        source: MessageSource,
        delegations: Vec<DelegationAssociation>,
    ) -> Result<QueuedInput, Fault> {
        Self::open(state)?;
        self.access.ensure_execution_owned()?;
        if state.lifecycle.host_stopping {
            return Err(err(
                FaultKind::HostLifecycleUnavailable,
                "Session is stopping",
            ));
        }
        if !state.agent_enabled.load(Ordering::SeqCst) {
            return Err(err(
                FaultKind::AgentLifecycleUnavailable,
                "owning Agent is stopped",
            ));
        }
        let queue = if state
            .runner
            .active
            .as_ref()
            .is_some_and(|a| a.info.state == TurnState::Cancelling)
        {
            InputQueue::NextTurn
        } else {
            message.mode.requested_queue()
        };
        let channel = source.channel();
        let order = state.inbox.lanes_mut(channel).alloc_order(queue)?;
        Ok(QueuedInput {
            message_index: state.inbox.messages.len(),
            delegations,
            received_at: Timestamp::now(),
            message,
            source,
            runtime,
            queue,
            order,
        })
    }

    pub(super) fn enqueue_input_locked(
        self: &Arc<Self>,
        state: &mut SessionState,
        entry: QueuedInput,
    ) -> (MessageAccepted, Record) {
        let queue = entry.queue;
        let message_id = entry.message.message_id.clone();
        state.info.last_activity_at = state.info.last_activity_at.max(entry.received_at);
        if !state.transcript.preview_needs_history
            && state.info.first_user_preview.is_none()
            && entry.source == MessageSource::User
        {
            state.info.first_user_preview = Some(first_user_preview(&entry.message.text));
        }
        state.inbox.messages.push(MessageRecord {
            delegations: entry.delegations.clone(),
            received_at: entry.received_at,
            history_position: None,
            input: entry.message.clone(),
            source: entry.source.clone(),
            queue,
            order: entry.order,
            binding: MessageBinding::Queued,
        });
        state.inbox.lanes_mut(entry.source.channel()).push(entry);
        self.checkpoint_activity_locked(state);
        self.publish(state);
        let record = self.observe_message(
            state,
            state.inbox.messages.last().expect("accepted message"),
            None,
        );
        let mut facts = MessageAcceptedFacts::new(queue, state.controller_revision);
        facts.load_id = state.lifecycle.load_id.clone();
        facts.start_error = if state.runner.active.is_none() {
            state.lifecycle.block_reason.clone()
        } else {
            None
        };
        (
            MessageAccepted::new(
                self.host_id.clone(),
                self.incarnation.clone(),
                SessionRef {
                    agent_id: self.agent_id.clone(),
                    session_id: self.id.clone(),
                },
                message_id,
                facts,
            ),
            record,
        )
    }

    pub(crate) async fn wait_input_owned(
        &self,
        capability: &crate::TurnCapability,
    ) -> Result<(), Fault> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            capability.check_active()?;
            {
                let state = self.lock();
                Self::open(&state)?;
                if self.schedulable(&state)
                    && state.inbox.has_any_next_step()
                    && state.runner.active.as_ref().is_some_and(|a| {
                        a.info.id == capability.source().turn.turn_id
                            && a.info.state != TurnState::Cancelling
                    })
                {
                    return Ok(());
                }
            }
            changed.await;
        }
    }
}

fn message_slot_mut<'a>(
    messages: &'a mut [MessageRecord],
    input: &QueuedInput,
) -> Option<&'a mut MessageRecord> {
    let channel = input.source.channel();
    messages.get_mut(input.message_index).filter(|r| {
        r.source.channel() == channel
            && r.input.message_id == input.message.message_id
            && r.queue == input.queue
            && r.order == input.order
    })
}

pub(super) fn mark_message(state: &mut SessionState, input: &QueuedInput, binding: MessageBinding) {
    if let Some(record) = message_slot_mut(&mut state.inbox.messages, input) {
        record.binding = binding;
    }
}

pub(super) fn clear_inbox(state: &mut SessionState) -> Vec<MessageId> {
    let mut entries = state.inbox.user.drain_all();
    entries.extend(state.inbox.agent.drain_all());
    let ids = entries
        .iter()
        .map(|i| i.message.message_id.clone())
        .collect();
    for input in entries {
        mark_message(state, &input, MessageBinding::Removed);
    }
    ids
}

pub(super) fn take_batch(
    state: &mut SessionState,
    new_turn: bool,
    turn_id: &TurnId,
) -> Vec<QueuedInput> {
    let mut batch = state.inbox.user.drain_next_step();
    batch.extend(state.inbox.agent.drain_next_step());
    if new_turn {
        if let Some(input) = state.inbox.user.pop_next_turn() {
            batch.push(input);
        } else if batch.is_empty() {
            batch.extend(state.inbox.agent.drain_next_turn_all());
        }
    }
    for input in &batch {
        mark_message(
            state,
            input,
            MessageBinding::Bound {
                turn_id: turn_id.clone(),
            },
        );
    }
    if let Some(active) = state
        .runner
        .active
        .as_mut()
        .filter(|a| &a.info.id == turn_id)
    {
        active
            .bound_inputs
            .extend(batch.iter().map(|i| i.message.message_id.clone()));
    }
    batch
}

impl SessionController {
    pub(super) fn accept_bound_inputs(
        &self,
        state: &mut SessionState,
        batch: Vec<QueuedInput>,
    ) -> Vec<Record> {
        let mut bound_slots = Vec::with_capacity(batch.len());
        let active = state.runner.active.as_ref().expect("owned Turn");
        let (turn_id, loop_id) = (active.info.id.clone(), active.loop_id);
        let first = state.transcript.runtime_items.len() == active.start_history;
        for (index, input) in batch.into_iter().enumerate() {
            let (slot_index, channel, queue, order) = (
                input.message_index,
                input.source.channel(),
                input.queue,
                input.order,
            );
            let user = minicore_host_runtime::UserHistory {
                loop_id,
                kind: if first && index == 0 {
                    minicore_host_runtime::UserMessageKind::Prompt
                } else {
                    minicore_host_runtime::UserMessageKind::Steering
                },
                input: input.runtime,
            };
            let entry = HistoryEntry::Input {
                received_at: input.received_at,
                turn_id: turn_id.clone(),
                message_id: input.message.message_id,
                source: input.source,
                mode: input.message.mode,
                in_reply_to: input.message.in_reply_to,
                user: user.clone(),
            };
            let position = state.transcript.position;
            let recorded_at = Timestamp::now();
            let mut record = HistoryRecord::at(self.id.clone(), position, recorded_at, entry);
            record.delegations = input.delegations;
            state.info.last_activity_at = state.info.last_activity_at.max(recorded_at);
            let _ = state.transcript.push_input(user, record);
            if let Some(msg) =
                state.inbox.messages.get_mut(slot_index).filter(|m| {
                    m.source.channel() == channel && m.queue == queue && m.order == order
                })
            {
                msg.history_position = Some(position);
                bound_slots.push(slot_index);
            }
        }
        let active = state.runner.active.as_ref().expect("owned Turn");
        bound_slots
            .into_iter()
            .filter_map(|i| state.inbox.messages.get(i))
            .map(|m| self.observe_message(state, m, Some(&active.info)))
            .collect()
    }
}

pub(super) fn first_user_preview(text: &str) -> String {
    const MAX_CHARS: usize = 160;
    let mut chars = text
        .split(|c: char| c.is_whitespace() || c.is_control())
        .filter(|p| !p.is_empty())
        .flat_map(|p| std::iter::once(' ').chain(p.chars()))
        .skip(1);
    let mut preview: String = chars.by_ref().take(MAX_CHARS).collect();
    if chars.next().is_some() {
        preview.pop();
        preview.push('…');
    }
    preview
}
