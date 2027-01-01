//! Session input acceptance and Runtime queue consumption share the owner state.
use super::*;
use crate::collaboration::{DroppedDelegation, QueuedDelegation};

const MAX_AUTOMATION_QUEUED_INPUTS: usize = 32;
const MAX_AUTOMATION_QUEUED_BYTES: usize = 256 * 1024;

#[derive(Clone)]
pub(super) struct QueuedInput {
    pub(super) history_scope: Option<HistoryScope>,
    pub(super) received_at: Timestamp,
    pub(super) message: MessageInput,
    pub(super) source: MessageSource,
    pub(super) runtime: UserInput,
    pub(super) queue: InputQueue,
    pub(super) order: u64,
    pub(super) delegation: Option<QueuedDelegation>,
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
            delegation_task_id: self
                .delegation
                .as_ref()
                .map(|d| d.context.task_message_id.clone()),
            source: self.source.clone(),
            queue: self.queue,
            order: self.order,
            received_at: Some(self.received_at),
            delegations: self.delegations.clone(),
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
        self.send_with_source(
            caller,
            message,
            caller.source(),
            BindingExpectation::Current {},
            None,
        )
    }
    pub(crate) fn send_with_source(
        self: &Arc<Self>,
        caller: &CallerContext,
        message: MessageInput,
        source: MessageSource,
        binding: BindingExpectation,
        history_scope: Option<HistoryScope>,
    ) -> Result<MessageAccepted, Fault> {
        self.send_checked(Some(caller), message, source, binding, history_scope)
    }
    pub(crate) fn send_owned(
        self: &Arc<Self>,
        message: MessageInput,
    ) -> Result<MessageAccepted, Fault> {
        self.send_checked(
            None,
            message,
            MessageSource::User {},
            BindingExpectation::Current {},
            None,
        )
    }
    pub(crate) fn ensure_input_driver(&self) -> Result<(), Fault> {
        let source = self.lock().info.config.source.clone();
        self.check_input_driver(&source)
    }
    fn check_input_driver(&self, source: &AgentSource) -> Result<(), Fault> {
        if source.is_external() {
            self.resources_owned()?.current()?.ensure_driver(source)?;
        }
        Ok(())
    }

    pub(super) fn check_automation_queue(
        state: &SessionState,
        message: &MessageInput,
    ) -> Result<(), Fault> {
        let (mut count, mut bytes) = (1, message.text.len());
        for lanes in [&state.inbox.user, &state.inbox.agent] {
            for queued in lanes.next_step.iter().chain(&lanes.next_turn) {
                if queued.message.message_id == message.message_id {
                    return Err(err(
                        FaultKind::SessionInputInvalid,
                        "duplicate queued message_id",
                    ));
                }
                if queued.source.is_automation() {
                    count += 1;
                    bytes = bytes.saturating_add(queued.message.text.len());
                }
            }
        }
        if count > MAX_AUTOMATION_QUEUED_INPUTS || bytes > MAX_AUTOMATION_QUEUED_BYTES {
            return Err(err(
                FaultKind::SessionBusy,
                "automation queued input capacity exceeded",
            ));
        }
        Ok(())
    }

    fn send_checked(
        self: &Arc<Self>,
        caller: Option<&CallerContext>,
        message: MessageInput,
        source: MessageSource,
        binding: BindingExpectation,
        history_scope: Option<HistoryScope>,
    ) -> Result<MessageAccepted, Fault> {
        let policy = caller.and_then(CallerContext::automation_policy);
        if let Some(policy) = policy
            && (history_scope.is_some()
                || (message.mode == MessageMode::Steer && !policy.allow_steer)
                || !matches!(binding, BindingExpectation::Revision { .. })
                || source.automation_id() != Some(&policy.id))
        {
            return Err(forbidden("automation cannot send this message"));
        }
        let (binding_revision, driver) = {
            let state = self.lock();
            if let Some(policy) = policy {
                Self::check_automation_visible_locked(&state, policy)?;
            }
            (
                Self::check_binding(&state, binding)?,
                state.info.config.source.clone(),
            )
        };
        self.ensure_executor()?;
        self.access.ensure_execution_owned()?;
        let runtime = UserInput::text(&message.text)
            .map_err(|_| err(FaultKind::SessionInputInvalid, "input must not be empty"))?;
        self.check_input_driver(&driver)?;
        let accept = || {
            let mut state = self.lock();
            if let Some(policy) = policy {
                Self::check_automation_control_locked(&state, policy)?;
            }
            Self::check_binding(&state, BindingExpectation::Revision { binding_revision })?;
            if policy.is_some() {
                Self::check_automation_queue(&state, &message)?;
            }
            if caller.is_some() {
                Self::check_initial_delivery(&state)?;
            }
            let initiator =
                matches!(source, MessageSource::User {}) && message.mode == MessageMode::FollowUp;
            if initiator && let Some(scope) = history_scope {
                state
                    .external
                    .check_replay(&state.info.config.source, scope)?;
            }
            let mut entry =
                self.prepare_bound_input_locked(&mut state, message, runtime, source, Vec::new())?;
            if initiator {
                entry.history_scope = history_scope;
            }
            let accepted = self.enqueue_input_locked(&mut state, entry);
            Ok((accepted, Self::labels_from_state(&state)))
        };
        let ((receipt, record), labels) = match caller.map(|c| (c, c.source())) {
            Some((c, MessageSource::Agent { source: sender, .. })) => self
                .access
                .host_owned()?
                .accept_turn_message(c, &sender.session_id, &self.id, accept)?,
            Some((c, _)) => {
                self.access
                    .accept_business_allowed(c, AutomationMethod::MessageSend, accept)?
            }
            None => accept()?,
        };
        self.touch_memory_owned();
        self.push_usage_labels(labels);
        record.emit();
        self.wake();
        Ok(receipt)
    }
    pub(super) fn check_initial_delivery(s: &SessionState) -> Result<(), Fault> {
        if s.initial_delivery_pending {
            return Err(err(
                FaultKind::SessionBusy,
                "initial message delivery is pending",
            ));
        }
        Ok(())
    }
    #[cfg(test)]
    pub(super) fn accept_message_locked(
        self: &Arc<Self>,
        state: &mut SessionState,
        message: MessageInput,
        runtime: UserInput,
        source: MessageSource,
    ) -> Result<(MessageAccepted, Record), Fault> {
        Self::check_binding(state, BindingExpectation::Current {})?;
        let entry = self.prepare_bound_input_locked(state, message, runtime, source, Vec::new())?;
        Ok(self.enqueue_input_locked(state, entry))
    }
    pub(super) fn prepare_bound_input_locked(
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
            history_scope: None,
            delegation: None,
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
        if entry.source == (MessageSource::User {}) && state.inbox.first_preview.is_none() {
            let preview = first_user_preview(&entry.message.text);
            if !state.transcript.preview_needs_history && state.info.first_user_preview.is_none() {
                state.info.first_user_preview = Some(preview.clone());
            }
            state.inbox.first_preview = Some(preview);
        }
        let channel = entry.source.channel();
        state.inbox.lanes_mut(channel).push(entry);
        self.checkpoint_activity_locked(state);
        self.publish(state);
        let lanes = match channel {
            InputChannel::User => &state.inbox.user,
            InputChannel::Agent => &state.inbox.agent,
        };
        let (event, record) = self.message_observation(
            state,
            lanes.lane(queue).back().expect("accepted message"),
            None,
        );
        if state.initial_task_id.as_ref() == Some(&message_id) && !state.live_output.published {
            // Keep the acceptance revision even if shutdown changes the inbox before publication.
            state.live_output.initial_acceptance = Some(Box::new(event));
        } else {
            self.pub_act(Self::is_automation_visible_locked(state), event);
        }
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
                    agent_id: state.binding.agent_id.clone(),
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

#[derive(Default)]
pub(super) struct ClearedInbox {
    pub message_ids: Vec<MessageId>,
    pub dropped: Vec<DroppedDelegation>,
}

pub(super) fn clear_entries(
    state: &mut SessionState,
    entries: impl IntoIterator<Item = QueuedInput>,
    fault: Fault,
) -> ClearedInbox {
    let mut cleared = ClearedInbox::default();
    for entry in entries {
        if let Some(task) = entry.delegation {
            if state.initial_task_id.as_ref() == Some(&task.context.task_message_id) {
                state.initial_task_id = None;
            }
            cleared.dropped.push(DroppedDelegation {
                task_message_id: task.context.task_message_id,
                target: SessionRef {
                    agent_id: state.binding.agent_id.clone(),
                    session_id: state.info.id.clone(),
                },
                accepted_at: entry.received_at,
                fault: fault.clone().ensure_diagnostic_id(),
                closed: state.lifecycle.lifecycle != SessionLifecycle::Open
                    || state.lifecycle.host_stopping,
            });
        }
        cleared.message_ids.push(entry.message.message_id);
    }
    state.pending_settlements += cleared.dropped.len();
    cleared
}

pub(super) fn clear_inbox(state: &mut SessionState) -> ClearedInbox {
    let mut entries = state.inbox.user.drain_all();
    entries.extend(state.inbox.agent.drain_all());
    state.initial_task_id = None;
    let fault = if state.lifecycle.host_stopping {
        err(
            FaultKind::HostLifecycleUnavailable,
            "Host stopped before delegated execution",
        )
    } else if state.lifecycle.lifecycle != SessionLifecycle::Open {
        err(
            FaultKind::SessionLifecycleClosing,
            "Session closed before delegated execution",
        )
    } else {
        err(
            FaultKind::SessionInputNotFound,
            "Queued task was cancelled before execution",
        )
    };
    clear_entries(state, entries, fault)
}

pub(super) fn take_task(state: &mut SessionState, id: &MessageId) -> Option<QueuedInput> {
    take_matching_task(state, |d| &d.task_message_id == id)
}
pub(super) fn take_matching_task(
    state: &mut SessionState,
    matches: impl Fn(&crate::DelegationContext) -> bool,
) -> Option<QueuedInput> {
    for lane in [&mut state.inbox.user, &mut state.inbox.agent] {
        if let Some(index) = lane
            .next_turn
            .iter()
            .position(|q| q.delegation.as_ref().is_some_and(|d| matches(&d.context)))
        {
            return lane.next_turn.remove(index);
        }
    }
    None
}

// A delegated task always occupies a whole Turn. The preview and claim share
// one selector so an intervening higher-priority input invalidates preparation.
pub(super) fn peek_next_turn_candidate(state: &SessionState) -> Option<&QueuedDelegation> {
    let inbox = &state.inbox;
    if let Some(id) = &state.initial_task_id
        && let Some(task) = inbox
            .agent
            .next_turn
            .iter()
            .filter_map(|entry| entry.delegation.as_ref())
            .find(|d| &d.context.task_message_id == id)
    {
        return Some(task);
    }
    if inbox.has_any_next_step() {
        return None;
    }
    inbox
        .user
        .next_turn
        .front()
        .or_else(|| inbox.agent.next_turn.front())
        .and_then(|q| q.delegation.as_ref())
}

pub(super) fn take_batch(
    state: &mut SessionState,
    new_turn: bool,
    turn_id: &TurnId,
) -> Vec<QueuedInput> {
    let task = new_turn
        .then(|| peek_next_turn_candidate(state).map(|d| d.context.task_message_id.clone()))
        .flatten();
    let batch = if let Some(id) = task {
        let entry = take_task(state, &id).expect("selected task remains queued");
        if state.initial_task_id.as_ref() == Some(&id) {
            state.initial_task_id = None;
        }
        vec![entry]
    } else {
        let mut batch = state.inbox.user.drain_next_step();
        batch.extend(state.inbox.agent.drain_next_step());
        if new_turn {
            if state
                .inbox
                .user
                .next_turn
                .front()
                .is_some_and(|entry| entry.delegation.is_none())
            {
                batch.push(state.inbox.user.pop_next_turn().expect("checked front"));
            } else if batch.is_empty() {
                let lane = &mut state.inbox.agent.next_turn;
                let n = lane
                    .iter()
                    .take_while(|entry| entry.delegation.is_none())
                    .count();
                batch.extend(lane.drain(..n));
            }
        }
        batch
    };
    state
        .inbox
        .bound_ids
        .extend(batch.iter().map(|i| i.message.message_id.clone()));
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
        let start = state.transcript.position;
        let active = state.runner.active.as_ref().expect("owned Turn");
        let (turn_id, loop_id) = (active.info.id.clone(), active.loop_id);
        let first = state.transcript.runtime_items.len() == active.start_history;
        for (index, input) in batch.iter().enumerate() {
            let user = minicore_host_runtime::UserHistory {
                loop_id,
                kind: if first && index == 0 {
                    minicore_host_runtime::UserMessageKind::Prompt
                } else {
                    minicore_host_runtime::UserMessageKind::Steering
                },
                input: input.runtime.clone(),
            };
            let entry = HistoryEntry::Input {
                received_at: input.received_at,
                turn_id: turn_id.clone(),
                message_id: input.message.message_id.clone(),
                source: input.source.clone(),
                mode: input.message.mode,
                in_reply_to: input.message.in_reply_to.clone(),
                user: user.clone(),
            };
            let position = state.transcript.position;
            let recorded_at = Timestamp::now();
            let mut record = HistoryRecord::at(self.id.clone(), position, recorded_at, entry);
            record.execution = Some(transcript::execution_origin(state));
            record.delegations = input.delegations.clone();
            state.info.last_activity_at = state.info.last_activity_at.max(recorded_at);
            let _ = state.transcript.push_input(user, record);
        }
        batch
            .iter()
            .enumerate()
            .map(|(i, input)| {
                let (event, record) =
                    self.message_observation(state, input, Some((&active.info, start + i as u64)));
                self.pub_act(Self::is_automation_visible_locked(state), event);
                record
            })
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
