//! Session input acceptance and Runtime queue consumption share the owner state.
use super::*;

#[derive(Clone)]
pub(super) struct QueuedInput {
    /// Stable slot in `SessionState::messages` while the Session is active
    /// (`messages` is append-only until `reclaim_bodies()` on closed retirement).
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

/// Reusable two-lane FIFO queue (next-step steer + next-turn follow-up).
/// `SessionState` instantiates two independent instances: `user_inputs` for
/// user-origin messages and `agent_inputs` for agent-origin messages.
#[derive(Default)]
pub(super) struct InputLanes {
    next_step: VecDeque<QueuedInput>,
    next_turn: VecDeque<QueuedInput>,
    next_step_order: u64,
    next_turn_order: u64,
}
impl InputLanes {
    pub(super) fn alloc_order(&mut self, queue: InputQueue) -> Result<u64, Fault> {
        let next_order = match queue {
            InputQueue::NextStep => &mut self.next_step_order,
            InputQueue::NextTurn => &mut self.next_turn_order,
        };
        let order = *next_order;
        *next_order = order.checked_add(1).ok_or_else(|| {
            Fault::new(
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
            .position(|input| &input.message.message_id == message_id)
            .map(|index| (InputQueue::NextStep, index))
            .or_else(|| {
                self.next_turn
                    .iter()
                    .position(|input| &input.message.message_id == message_id)
                    .map(|index| (InputQueue::NextTurn, index))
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
        let mut entries = self.next_step.drain(..).collect::<Vec<_>>();
        entries.extend(self.next_turn.drain(..));
        entries
    }
    pub(super) fn is_empty(&self) -> bool {
        self.next_step.is_empty() && self.next_turn.is_empty()
    }
    pub(super) fn has_next_step(&self) -> bool {
        !self.next_step.is_empty()
    }
    pub(super) fn next_step_len(&self) -> usize {
        self.next_step.len()
    }
    pub(super) fn next_turn_len(&self) -> usize {
        self.next_turn.len()
    }
    pub(super) fn next_step_summaries(&self) -> Vec<InputSummary> {
        self.next_step.iter().map(QueuedInput::summary).collect()
    }
    pub(super) fn next_turn_summaries(&self) -> Vec<InputSummary> {
        self.next_turn.iter().map(QueuedInput::summary).collect()
    }
    pub(super) fn next_step_records(&self) -> Vec<QueuedInputRecord> {
        self.next_step.iter().map(QueuedInput::record).collect()
    }
    pub(super) fn next_turn_records(&self) -> Vec<QueuedInputRecord> {
        self.next_turn.iter().map(QueuedInput::record).collect()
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
        self.ensure_executor()?;
        self.access.ensure_execution_owned()?;
        let runtime = UserInput::text(&message.text)
            .map_err(|_| Fault::new(FaultKind::SessionInputInvalid, "input must not be empty"))?;
        let (receipt, record) = self
            .access
            .accept_business(caller, || self.accept_message(message, runtime, source))?;
        record.emit();
        self.wake();
        Ok(receipt)
    }
    /// Used only by an already-accepted direct-owner creation workflow.
    pub(crate) fn send_owned(
        self: &Arc<Self>,
        message: MessageInput,
    ) -> Result<MessageAccepted, Fault> {
        self.ensure_executor()?;
        self.access.ensure_execution_owned()?;
        let runtime = UserInput::text(&message.text)
            .map_err(|_| Fault::new(FaultKind::SessionInputInvalid, "input must not be empty"))?;
        let (receipt, record) = self.accept_message(message, runtime, MessageSource::User)?;
        // Creation callers have already left their owner/admission scopes.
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
        let mut state = self.state.lock().expect("Session mutex poisoned");
        self.accept_message_locked(&mut state, message, runtime, source)
    }
    pub(super) fn accept_message_locked(
        self: &Arc<Self>,
        state: &mut SessionState,
        message: MessageInput,
        runtime: UserInput,
        source: MessageSource,
    ) -> Result<(MessageAccepted, Record), Fault> {
        self.accept_message_with_delegations_locked(
            state,
            message,
            runtime,
            source,
            Vec::new(),
            None,
        )
    }
    pub(super) fn accept_message_with_delegations_locked(
        self: &Arc<Self>,
        state: &mut SessionState,
        message: MessageInput,
        runtime: UserInput,
        source: MessageSource,
        delegations: Vec<DelegationAssociation>,
        initial_delegation: Option<&crate::DelegationRegistration>,
    ) -> Result<(MessageAccepted, Record), Fault> {
        Self::open(state)?;
        self.access.ensure_execution_owned()?;
        if state.host_stopping {
            return Err(Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "Session is stopping",
            ));
        }
        if !state.agent_enabled.load(Ordering::SeqCst) {
            return Err(Fault::new(
                FaultKind::AgentLifecycleUnavailable,
                "owning Agent is stopped",
            ));
        }
        let queue = if state
            .active
            .as_ref()
            .is_some_and(|active| active.info.state == TurnState::Cancelling)
        {
            InputQueue::NextTurn
        } else {
            message.mode.requested_queue()
        };
        let channel = source.channel();
        let order = state.lanes_mut(channel).alloc_order(queue)?;
        // A prepared slot is only a routing reservation. Keep the first
        // historical association at the actual input acceptance boundary.
        if let Some(registration) = initial_delegation.filter(|_| state.info.delegated_by.is_none())
        {
            state.info.delegated_by = Some(registration.parent.clone());
            state.info.delegation_root = Some(registration.root.clone());
        }
        let received_at = Timestamp::now();
        state.info.last_activity_at = state.info.last_activity_at.max(received_at);
        if !state.preview_needs_history
            && state.info.first_user_preview.is_none()
            && source == MessageSource::User
        {
            state.info.first_user_preview = Some(first_user_preview(&message.text));
        }
        let message_index = state.messages.len();
        let entry = QueuedInput {
            message_index,
            delegations: delegations.clone(),
            received_at,
            message: message.clone(),
            source: source.clone(),
            runtime,
            queue,
            order,
        };
        state.messages.push(MessageRecord {
            delegations,
            received_at,
            history_position: None,
            input: message.clone(),
            source,
            queue,
            order,
            binding: MessageBinding::Queued,
        });
        state.lanes_mut(channel).push(entry);
        // Register the metadata owner before an accepted input can be cleared
        // by shutdown; acceptance and its timestamp leave no quiescent gap.
        self.checkpoint_activity_locked(state);
        self.publish(state);
        let record = self.observe_message(
            state,
            state.messages.last().expect("accepted message"),
            None,
        );
        let mut facts = MessageAcceptedFacts::new(queue, state.controller_revision);
        facts.load_id = state.load_id.clone();
        facts.start_error = if state.active.is_none() {
            state.block_reason.clone()
        } else {
            None
        };
        Ok((
            MessageAccepted::new(
                self.host_id.clone(),
                self.incarnation.clone(),
                SessionRef {
                    agent_id: self.agent_id.clone(),
                    session_id: self.id.clone(),
                },
                message.message_id,
                facts,
            ),
            record,
        ))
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
                let state = self.state.lock().expect("Session mutex poisoned");
                Self::open(&state)?;
                if self.schedulable(&state)
                    && state.has_any_next_step()
                    && state.active.as_ref().is_some_and(|active| {
                        active.info.id == capability.source().turn.turn_id
                            && active.info.state != TurnState::Cancelling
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
    messages.get_mut(input.message_index).filter(|record| {
        record.source.channel() == channel
            && record.input.message_id == input.message.message_id
            && record.queue == input.queue
            && record.order == input.order
    })
}

pub(super) fn mark_message(state: &mut SessionState, input: &QueuedInput, binding: MessageBinding) {
    if let Some(record) = message_slot_mut(&mut state.messages, input) {
        if matches!(binding, MessageBinding::Removed)
            && let Some(slot) = state.delegation.as_mut()
        {
            slot.record_discarded(&input.message.message_id);
        }
        if let MessageBinding::Bound { turn_id } = &binding
            && let Some(slot) = state.delegation.as_mut()
        {
            slot.record_bound(&input.message.message_id, turn_id);
        }
        record.binding = binding;
    }
}
pub(super) fn clear_inbox(state: &mut SessionState) -> Vec<MessageId> {
    let mut entries = state.user_inputs.drain_all();
    entries.extend(state.agent_inputs.drain_all());
    let ids = entries
        .iter()
        .map(|input| input.message.message_id.clone())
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
    let mut batch = state.user_inputs.drain_next_step();
    batch.extend(state.agent_inputs.drain_next_step());
    if new_turn {
        if let Some(input) = state.user_inputs.pop_next_turn() {
            batch.push(input);
        } else if batch.is_empty() {
            batch.extend(state.agent_inputs.drain_next_turn_all());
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
        .active
        .as_mut()
        .filter(|active| &active.info.id == turn_id)
    {
        active
            .bound_inputs
            .extend(batch.iter().map(|input| input.message.message_id.clone()));
    }
    batch
}

impl SessionController {
    /// The Session authors the native input and provenance together. There is
    /// no later payload matching or second delivery from an execution report.
    pub(super) fn accept_bound_inputs(
        &self,
        state: &mut SessionState,
        batch: Vec<QueuedInput>,
    ) -> Vec<Record> {
        let mut bound_slots = Vec::with_capacity(batch.len());
        let active = state.active.as_ref().expect("owned Turn");
        let turn_id = active.info.id.clone();
        let loop_id = active.loop_id;
        let first = state.history.len() == active.start_history;
        if !batch.is_empty() && state.info.mode == StorageMode::Persistent {
            state.active.as_mut().expect("owned Turn").info.persistence = PersistenceState::Pending;
        }
        for (index, input) in batch.into_iter().enumerate() {
            let slot_index = input.message_index;
            let channel = input.source.channel();
            let queue = input.queue;
            let order = input.order;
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
            state.input_provenance.record(state.history.len(), &entry);
            Arc::make_mut(&mut state.history).push(HistoryItem::User(user));
            let position = state
                .readable_history
                .as_ref()
                .expect("loaded history")
                .len() as u64;
            let recorded_at = Timestamp::now();
            let mut record = HistoryRecord::at(self.id.clone(), position, recorded_at, entry);
            record.delegations = input.delegations;
            state.info.last_activity_at = state.info.last_activity_at.max(recorded_at);
            state
                .readable_history
                .as_mut()
                .expect("loaded history")
                .push(record.clone());
            state.tree.push(&record.entry).expect("accepted input");
            if let Some(message) = state.messages.get_mut(slot_index).filter(|message| {
                message.source.channel() == channel
                    && message.queue == queue
                    && message.order == order
            }) {
                message.history_position = Some(position);
                bound_slots.push(slot_index);
            }
        }
        let active = state.active.as_ref().expect("owned Turn");
        bound_slots
            .into_iter()
            .filter_map(|index| state.messages.get(index))
            .map(|message| self.observe_message(state, message, Some(&active.info)))
            .collect()
    }
}

/// Keep catalog data small without copying a potentially large prompt first.
pub(super) fn first_user_preview(text: &str) -> String {
    const MAX_CHARS: usize = 160;
    let mut chars = text
        .split(|ch: char| ch.is_whitespace() || ch.is_control())
        .filter(|part| !part.is_empty())
        .flat_map(|part| std::iter::once(' ').chain(part.chars()))
        .skip(1);
    let mut preview: String = chars.by_ref().take(MAX_CHARS).collect();
    if chars.next().is_some() {
        preview.pop();
        preview.push('…');
    }
    preview
}

#[cfg(test)]
mod preview_tests {
    use super::first_user_preview;

    #[test]
    fn preview_is_one_line_and_bounded_without_splitting_unicode() {
        assert_eq!(
            first_user_preview("  First\n\tuser\r\x07prompt  "),
            "First user prompt"
        );
        let preview = first_user_preview(&"问".repeat(10_000));
        assert_eq!(preview.chars().count(), 160);
        assert_eq!(preview, format!("{}…", "问".repeat(159)));
        assert_eq!(first_user_preview(&"x".repeat(160)), "x".repeat(160));
        assert_eq!(first_user_preview("\n  \t"), "");
    }
}
