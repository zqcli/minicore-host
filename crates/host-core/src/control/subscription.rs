//! Connection-bound subscription admission and delivery. Lock order is
//! registry -> hub -> queue; the receiver releases its queue lock before waiting.
use super::{AutomationPolicy, CallerContext, forbidden};
use crate::diagnostics::Record;
use crate::observation::pending;
use crate::observation::{
    ActivityEvent, MAX_AUTOMATION_FRAME_BYTES, MAX_AUTOMATION_SUB_BYTES, MAX_AUTOMATION_SUB_EVENTS,
    ObservationEvent, ObservationNotification, StateEvent,
};
use crate::session::history_projection::measure_json_bounded;
use minicore_host_protocol::{
    DelegationAssociation, DelegationSnapshot, EventCategory, Fault, FaultKind,
    ObservationEventKind, ResyncRequired, SubscribeRequest, SubscriptionId, SubscriptionPush,
    SubscriptionScope,
};
use std::borrow::Cow;
use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, mpsc};

/// Match the same endpoints for baseline and live events. Each Turn belongs
/// only to its own Session; a queued task has no target Turn yet.
pub(crate) fn matches_delegation(snapshot: &DelegationSnapshot, scope: &SubscriptionScope) -> bool {
    let caller = snapshot.caller.as_ref();
    match scope {
        SubscriptionScope::Host { host_id } => snapshot.host_id == *host_id,
        SubscriptionScope::Agent { host_id, agent_id } => {
            snapshot.host_id == *host_id
                && (snapshot.target.agent_id == *agent_id
                    || caller.is_some_and(|c| c.agent_id == *agent_id))
        }
        SubscriptionScope::Session { session_id } => {
            snapshot.target.session_id == *session_id
                || caller.is_some_and(|c| c.session_id == *session_id)
        }
        SubscriptionScope::Turn {
            session_id,
            turn_id,
        } => {
            (snapshot.target.session_id == *session_id
                && snapshot.execution.turn_id() == Some(turn_id))
                || (caller.is_some_and(|c| c.session_id == *session_id)
                    && snapshot
                        .origin
                        .as_ref()
                        .is_some_and(|o| o.turn_id == *turn_id))
        }
    }
}

impl StateEvent {
    pub(crate) fn project_associations(&mut self, policy: &AutomationPolicy) {
        match self {
            Self::Session { data, .. } => policy.project_session_state(data),
            Self::Toolcall { data, .. } => policy.project_associations(&mut data.delegations),
            _ => {}
        }
    }
}

// Share the original frame unless a nested association needs removal. Size
// accounting and delivery must see exactly the same projected payload.
fn automation_event<'a>(
    event: &'a ObservationEvent,
    policy: &AutomationPolicy,
) -> Cow<'a, ObservationEvent> {
    use ActivityEvent::{MessageAccepted, MessageBound, SessionClosed};
    let hidden = |a: &DelegationAssociation| !policy.allows_association(a);
    let needs_projection = match event {
        ObservationEvent::State(StateEvent::Session { data, .. })
        | ObservationEvent::Activity(SessionClosed { data, .. }) => {
            data.delegation.as_deref().is_some_and(hidden)
        }
        ObservationEvent::State(StateEvent::Toolcall { data, .. }) => {
            data.delegations.iter().any(hidden)
        }
        ObservationEvent::Activity(MessageAccepted { data, .. } | MessageBound { data, .. }) => {
            data.delegations.iter().any(hidden)
        }
        _ => false,
    };
    if !needs_projection {
        return Cow::Borrowed(event);
    }
    let mut projected = event.clone();
    match &mut projected {
        ObservationEvent::State(state) => state.project_associations(policy),
        ObservationEvent::Activity(SessionClosed { data, .. }) => {
            policy.project_session_state(data)
        }
        ObservationEvent::Activity(MessageAccepted { data, .. } | MessageBound { data, .. }) => {
            policy.project_associations(&mut data.delegations)
        }
        _ => {}
    }
    Cow::Owned(projected)
}

pub(crate) struct Registration {
    pub connection: u64,
    pub scope: SubscriptionScope,
    pub automation_policy: Option<Arc<AutomationPolicy>>,
    categories: BTreeSet<EventCategory>,
    push_kinds: Option<BTreeSet<ObservationEventKind>>,
    sender: Sender,
}

enum Sender {
    Unbounded(mpsc::UnboundedSender<ObservationNotification>),
    Bounded(Arc<BoundedSubChannel>),
}
pub(crate) enum Receiver {
    Unbounded(mpsc::UnboundedReceiver<ObservationNotification>),
    Bounded(Arc<BoundedSubChannel>),
}

impl Registration {
    pub(crate) fn new(
        caller: &CallerContext,
        request: SubscribeRequest,
    ) -> Result<(Self, Receiver), Fault> {
        let policy = caller.automation_policy();
        let (sender, receiver) = if let Some(policy) = policy {
            let allowed = match &request.scope {
                SubscriptionScope::Host { .. } => true,
                SubscriptionScope::Agent { agent_id, .. } => policy.allows_agent(agent_id),
                _ => false,
            };
            if !allowed
                || !request
                    .categories
                    .iter()
                    .all(|&cat| policy.allows_category(cat))
            {
                return Err(forbidden("automation subscription is outside its grant"));
            }
            let channel = Arc::new(BoundedSubChannel::default());
            (Sender::Bounded(channel.clone()), Receiver::Bounded(channel))
        } else {
            let (tx, rx) = mpsc::unbounded_channel();
            (Sender::Unbounded(tx), Receiver::Unbounded(rx))
        };
        let reg = Self {
            connection: caller.connection_number(),
            scope: request.scope,
            automation_policy: policy.cloned(),
            categories: request.categories,
            push_kinds: request.push_kinds,
            sender,
        };
        Ok((reg, receiver))
    }

    pub(crate) fn publish(
        &self,
        id: &SubscriptionId,
        event: &ObservationEvent,
        automation_visible: bool,
        original_bytes: &mut Option<Result<usize, Fault>>,
        resync_record: impl FnOnce(&Fault) -> Record,
    ) -> bool {
        let kind = event.kind();
        let category = kind.category();
        if !self.categories.contains(&category)
            || self
                .push_kinds
                .as_ref()
                .is_some_and(|kinds| !kinds.contains(&kind))
            || !event.matches(&self.scope)
        {
            return true;
        }
        let notification = |event| {
            ObservationNotification::Event(Box::new(SubscriptionPush {
                subscription_id: id.clone(),
                event,
            }))
        };
        match &self.sender {
            Sender::Unbounded(tx) => tx.send(notification(event.clone())).is_ok(),
            Sender::Bounded(channel) => {
                let Some(policy) = &self.automation_policy else {
                    return true;
                };
                if !automation_visible || !policy.allows_category(category) {
                    return true;
                }
                let allowed = match event {
                    ObservationEvent::State(StateEvent::Delegation(s)) => {
                        policy.allows_delegation(s)
                    }
                    _ => event
                        .session_source()
                        .is_some_and(|(source, _)| policy.allows_agent(&source.agent_id)),
                };
                if !allowed {
                    return true;
                }
                // IDs have fixed JSON width; only unmodified payloads share a charge.
                let projected = automation_event(event, policy);
                let size = match &projected {
                    Cow::Borrowed(_) => original_bytes
                        .get_or_insert_with(|| event_bytes(id, event))
                        .clone(),
                    Cow::Owned(value) => event_bytes(id, value),
                };
                channel.try_push_event(id, size, projected, resync_record)
            }
        }
    }
    pub(crate) fn terminate_resync(&self, id: &SubscriptionId, fault: Fault) {
        let note = ResyncRequired {
            subscription_id: id.clone(),
            fault,
        };
        match &self.sender {
            Sender::Unbounded(tx) => {
                let _ = tx.send(ObservationNotification::ResyncRequired(note));
            }
            Sender::Bounded(channel) => channel.terminate(Some(note)),
        }
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        if let Sender::Bounded(channel) = &self.sender {
            channel.terminate(None);
        }
    }
}

impl Receiver {
    pub(crate) async fn recv(&mut self) -> (Option<ObservationNotification>, Option<Box<Record>>) {
        match self {
            Self::Unbounded(rx) => (rx.recv().await, None),
            Self::Bounded(channel) => channel.recv().await,
        }
    }
    pub(crate) fn try_pop_terminated(&mut self) -> Option<ResyncRequired> {
        match self {
            Self::Unbounded(_) => None,
            Self::Bounded(channel) => channel.state.lock().unwrap().terminal.take(),
        }
    }
}

/// Count the JSON push without allocating or copying oversized event bodies.
fn event_bytes(id: &SubscriptionId, event: &ObservationEvent) -> Result<usize, Fault> {
    let push = SubscriptionPush {
        subscription_id: id.clone(),
        event,
    };
    match measure_json_bounded(&push, MAX_AUTOMATION_FRAME_BYTES) {
        Ok(Some(bytes)) => Ok(bytes),
        Ok(None) | Err(_) => Err(Fault::new(
            FaultKind::HostObservationResyncRequired,
            "automation event cannot be encoded within its frame limit",
        )),
    }
}

#[derive(Default)]
pub(crate) struct BoundedSubChannel {
    state: Mutex<BoundedQueue>,
    notify: Notify,
}
#[derive(Default)]
struct BoundedQueue {
    queue: VecDeque<(Box<SubscriptionPush<ObservationEvent>>, usize)>,
    queued_bytes: usize,
    terminal: Option<ResyncRequired>,
    // An overflow is detected under owner locks. Only recv may emit its record.
    pending_log: Option<Box<Record>>,
    closed: bool,
}
impl BoundedSubChannel {
    fn try_push_event(
        &self,
        id: &SubscriptionId,
        size: Result<usize, Fault>,
        event: Cow<'_, ObservationEvent>,
        resync_record: impl FnOnce(&Fault) -> Record,
    ) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return false;
        }
        let replaced = pending::superseded(
            size.as_ref().ok().and_then(|_| pending::running(&event)),
            state
                .queue
                .iter()
                .map(|(push, _)| pending::running(&push.event)),
        );
        let old_bytes = replaced.map_or(0, |i| state.queue[i].1);
        let result = match size {
            Ok(bytes)
                if (replaced.is_some() || state.queue.len() < MAX_AUTOMATION_SUB_EVENTS)
                    && state.queued_bytes - old_bytes + bytes <= MAX_AUTOMATION_SUB_BYTES =>
            {
                if let Some(index) = replaced {
                    state.queue.remove(index);
                    state.queued_bytes -= old_bytes;
                }
                state.queue.push_back((
                    Box::new(SubscriptionPush {
                        subscription_id: id.clone(),
                        event: event.into_owned(),
                    }),
                    bytes,
                ));
                state.queued_bytes += bytes;
                true
            }
            other => {
                let fault = other.err().unwrap_or_else(|| {
                    let limit = if replaced.is_none() && state.queue.len() >= MAX_AUTOMATION_SUB_EVENTS {
                        "event count"
                    } else {
                        "byte"
                    };
                    Fault::new(
                        FaultKind::HostObservationResyncRequired,
                        format!(
                            "automation subscription {limit} limit exceeded (queued events={}, queued bytes={})",
                            state.queue.len(), state.queued_bytes
                        ),
                    )
                });
                state.pending_log = Some(Box::new(resync_record(&fault)));
                state.terminate(Some(ResyncRequired {
                    subscription_id: id.clone(),
                    fault,
                }));
                false
            }
        };
        drop(state);
        self.notify.notify_one();
        result
    }
    fn terminate(&self, terminal: Option<ResyncRequired>) {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return;
        }
        state.terminate(terminal);
        drop(state);
        self.notify.notify_one();
    }
    async fn recv(&self) -> (Option<ObservationNotification>, Option<Box<Record>>) {
        loop {
            {
                let mut state = self.state.lock().unwrap();
                if let Some(note) = state.terminal.take() {
                    return (
                        Some(ObservationNotification::ResyncRequired(note)),
                        state.pending_log.take(),
                    );
                }
                if let Some((message, size)) = state.queue.pop_front() {
                    state.queued_bytes -= size;
                    return (Some(ObservationNotification::Event(message)), None);
                }
                if state.closed {
                    return (None, None);
                }
            }
            self.notify.notified().await;
        }
    }
}
impl BoundedQueue {
    fn terminate(&mut self, terminal: Option<ResyncRequired>) {
        self.queue.clear();
        self.queued_bytes = 0;
        self.terminal = terminal;
        self.closed = true;
    }
}
