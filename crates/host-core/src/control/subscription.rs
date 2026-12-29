//! Connection-bound subscription admission and delivery. Lock order is
//! registry -> hub -> queue; the receiver releases its queue lock before waiting.
use super::{AutomationPolicy, CallerContext, forbidden};
use crate::diagnostics::Record;
use crate::observation::{
    ActivityEvent, MAX_AUTOMATION_FRAME_BYTES, MAX_AUTOMATION_SUB_BYTES, MAX_AUTOMATION_SUB_EVENTS,
    ObservationEvent, ObservationNotification, StateEvent,
};
use minicore_host_protocol::{
    DelegationSnapshot, EventCategory, Fault, FaultKind, ResyncRequired, SubscribeRequest,
    SubscriptionId, SubscriptionPush, SubscriptionScope,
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
    pub(crate) fn strip_automation_delegations(&mut self) {
        match self {
            Self::Session { data, .. } => data.delegation = None,
            Self::Toolcall { data, .. } => data.delegations.clear(),
            _ => {}
        }
    }
}

// Share the original frame unless a nested association needs removal. Size
// accounting and delivery must see exactly the same projected payload.
fn automation_event(event: &ObservationEvent) -> Cow<'_, ObservationEvent> {
    use ActivityEvent::{MessageAccepted, MessageBound, SessionClosed};
    let has_associations = match event {
        ObservationEvent::State(StateEvent::Session { data, .. })
        | ObservationEvent::Activity(SessionClosed { data, .. }) => data.delegation.is_some(),
        ObservationEvent::State(StateEvent::Toolcall { data, .. }) => !data.delegations.is_empty(),
        ObservationEvent::Activity(MessageAccepted { data, .. } | MessageBound { data, .. }) => {
            !data.delegations.is_empty()
        }
        _ => false,
    };
    if !has_associations {
        return Cow::Borrowed(event);
    }
    let mut projected = event.clone();
    match &mut projected {
        ObservationEvent::State(state) => state.strip_automation_delegations(),
        ObservationEvent::Activity(SessionClosed { data, .. }) => data.delegation = None,
        ObservationEvent::Activity(MessageAccepted { data, .. } | MessageBound { data, .. }) => {
            data.delegations.clear()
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
            if !matches!(&request.scope, SubscriptionScope::Agent { agent_id, .. } if policy.allows_agent(agent_id))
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
            sender,
        };
        Ok((reg, receiver))
    }

    pub(crate) fn publish(
        &self,
        id: &SubscriptionId,
        event: &ObservationEvent,
        automation_visible: bool,
        encoded_bytes: &mut Option<Result<usize, Fault>>,
        resync_record: impl FnOnce(&Fault) -> Record,
    ) -> bool {
        let category = event.category();
        if !self.categories.contains(&category) || !event.matches(&self.scope) {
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
                if !automation_visible
                    || matches!(
                        event,
                        ObservationEvent::State(
                            StateEvent::Membership(_) | StateEvent::Delegation(_)
                        )
                    )
                    || !self
                        .automation_policy
                        .as_ref()
                        .is_some_and(|p| p.allows_category(category))
                {
                    return true;
                }
                // Subscription IDs have a fixed JSON width. Count once per publish,
                // only when an automation consumer actually matches this event.
                let projected = automation_event(event);
                let size = encoded_bytes.get_or_insert_with(|| event_bytes(id, &projected));
                channel.try_push_event(
                    id,
                    size.clone(),
                    || notification(projected.into_owned()),
                    resync_record,
                )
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
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > MAX_AUTOMATION_FRAME_BYTES - self.0 {
                return Err(std::io::ErrorKind::FileTooLarge.into());
            }
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut size = Counter(0);
    let push = SubscriptionPush {
        subscription_id: id.clone(),
        event,
    };
    serde_json::to_writer(&mut size, &push).map_err(|_| {
        Fault::new(
            FaultKind::HostObservationResyncRequired,
            "automation event cannot be encoded within its frame limit",
        )
    })?;
    Ok(size.0)
}

#[derive(Default)]
pub(crate) struct BoundedSubChannel {
    state: Mutex<BoundedQueue>,
    notify: Notify,
}
#[derive(Default)]
struct BoundedQueue {
    queue: VecDeque<(ObservationNotification, usize)>,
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
        notification: impl FnOnce() -> ObservationNotification,
        resync_record: impl FnOnce(&Fault) -> Record,
    ) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return false;
        }
        let result = match size {
            Ok(bytes)
                if state.queue.len() < MAX_AUTOMATION_SUB_EVENTS
                    && state.queued_bytes + bytes <= MAX_AUTOMATION_SUB_BYTES =>
            {
                state.queue.push_back((notification(), bytes));
                state.queued_bytes += bytes;
                true
            }
            other => {
                let fault = other.err().unwrap_or_else(|| {
                    Fault::new(
                        FaultKind::HostObservationResyncRequired,
                        "automation subscription queue limit exceeded",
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
                    return (Some(message), None);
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
