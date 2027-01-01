//! Connection-bound dispatch. Source owners retain bodies; this facility never does.
pub(crate) mod pending;
use crate::context::{UsageScope, usage_generated_tokens, usage_prompt_tokens};
use crate::control::subscription::{Receiver, Registration, matches_delegation};
use crate::control::{CallerContext, ConnectionRegistry};
use crate::diagnostics::Record;
use crate::types::*;
use minicore_host_protocol::*;
use minicore_host_runtime::model::{
    AssistantPart, ModelFinishReason, ModelRef, ModelTiming, Usage, WebSearchAction, WebSearchPhase,
};
use minicore_host_runtime::{AssistantHistory, ToolResultHistory, diagnostics::*, tools::*};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};

pub const MAX_AUTOMATION_SUB_EVENTS: usize = 128;
pub const MAX_AUTOMATION_SUB_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_AUTOMATION_FRAME_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HostStateData {
    pub lifecycle: HostLifecycle,
    pub shutdown_strategy: Option<HostShutdownStrategy>,
    pub shutdown_fault: Option<Fault>,
    pub control: ControlStateData,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TurnStateData {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub history_position: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recorded_at: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
    pub state: TurnState,
    pub runner_revision: u64,
    pub config_revision: ConfigRevision,
    pub outcome: Option<TurnOutcome>,
    pub requests: u64,
    pub tool_rounds: u64,
    pub phase: Option<TurnPhase>,
    pub model_retry: Option<ModelRetryProgress>,
    pub model_attempts: Vec<u8>,
    pub fault: Option<Fault>,
    #[serde(default)]
    pub cleanup_faults: Vec<Fault>,
    /// Live context occupancy reported mid-Turn by an external agent (e.g. ACP `usage_update`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_used_tokens: Option<u64>,
    /// Context window size reported mid-Turn by an external agent alongside `context_used_tokens`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window_tokens: Option<u64>,
}
/// The same atomic Turn identity and state used by subscription baselines.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TurnSnapshot {
    #[serde(flatten)]
    pub source: TurnIdentity,
    pub data: TurnStateData,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolCallState {
    Pending,
    Running,
    Finished,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolCallStateData {
    pub runner_revision: u64,
    pub response_index: u64,
    pub name: String,
    pub state: ToolCallState,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegations: Vec<crate::DelegationAssociation>,
    pub outcome: Option<ToolResultOutcome>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolCallData<A = serde_json::Value> {
    #[serde(flatten)]
    pub state: ToolCallStateData,
    pub arguments: A,
    pub result: Option<ToolResultData>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelResponseData {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelRef>,
    pub content: Vec<AssistantPart>,
    pub finish_reason: ModelFinishReason,
    pub usage: Usage,
    #[serde(default)]
    pub usage_scope: UsageScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing: Option<ModelTiming>,
}
impl From<&AssistantHistory> for ModelResponseData {
    fn from(v: &AssistantHistory) -> Self {
        Self {
            model: Some(v.model.clone()),
            content: v.content.clone(),
            finish_reason: v.finish_reason,
            usage: v.usage,
            usage_scope: UsageScope::SingleRequest,
            prompt_tokens: usage_prompt_tokens(&v.usage),
            generated_tokens: usage_generated_tokens(&v.usage),
            timing: v.timing,
        }
    }
}
impl ModelResponseData {
    pub(crate) fn apply_recorded_usage(&mut self, source: &AgentSource) {
        self.usage_scope = UsageScope::for_source(source);
        self.prompt_tokens = usage_prompt_tokens(&self.usage);
        self.generated_tokens = usage_generated_tokens(&self.usage);
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolResultData {
    pub outcome: ToolResultOutcome,
    pub output: ToolOutput,
}
impl From<&ToolResultHistory> for ToolResultData {
    fn from(v: &ToolResultHistory) -> Self {
        Self {
            outcome: v.outcome,
            output: v.output.clone(),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolInvocationData {
    pub name: String,
    pub arguments: serde_json::Value,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WebSearchEventData {
    pub id: String,
    pub phase: WebSearchPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<WebSearchAction>,
    pub recorded_at: Timestamp,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelFinishedData {
    pub history_position: u64,
    pub recorded_at: Timestamp,
    pub result: ModelResponseData,
    pub output_positions: Vec<ChannelPosition>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolFinishedData {
    pub history_position: u64,
    pub recorded_at: Timestamp,
    pub result: ToolResultData,
    pub output_positions: Vec<ChannelPosition>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum StateEvent {
    #[serde(rename = "session.membership_changed")]
    Membership(SessionMembershipChanged),
    #[serde(rename = "delegation.state")]
    Delegation(Box<DelegationSnapshot>),
    #[serde(rename = "host.state")]
    Host {
        host_id: HostId,
        host_incarnation: HostIncarnation,
        data: HostStateData,
    },
    #[serde(rename = "session.state")]
    Session {
        #[serde(flatten)]
        source: SessionIdentity,
        data: Box<SessionStateData>,
    },
    #[serde(rename = "turn.state")]
    Turn {
        #[serde(flatten)]
        source: TurnIdentity,
        data: Box<TurnStateData>,
    },
    #[serde(rename = "toolcall.state")]
    Toolcall {
        #[serde(flatten)]
        source: ToolCallIdentity,
        data: ToolCallStateData,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ObservationEvent {
    State(StateEvent),
    Activity(ActivityEvent),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InteractionRequestData {
    Approval { prompt: String, risk: ApprovalRisk },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PendingInteractionData {
    pub interaction_id: InteractionId,
    pub tool_call_id: ToolCallId,
    pub name: String,
    pub request: InteractionRequestData,
}
impl PendingInteractionData {
    pub(crate) fn from_runtime(v: &PendingInteraction, interaction_id: InteractionId) -> Self {
        let request = InteractionRequestData::Approval {
            prompt: v.approval.prompt.as_str().to_owned(),
            risk: v.approval.risk,
        };
        Self {
            interaction_id,
            tool_call_id: v.tool_call_id.clone(),
            name: v.tool_name.as_str().to_owned(),
            request,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InteractionResolvedData {
    pub resolution: InteractionResolution,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InteractionResolution {
    Answered,
    Cancelled,
    Expired,
    Failed,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MessageEventData {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegations: Vec<DelegationAssociation>,
    pub received_at: Timestamp,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub history_position: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recorded_at: Option<Timestamp>,
    pub text: String,
    pub mode: MessageMode,
    pub source: MessageSource,
    pub queue: InputQueue,
    pub order: u64,
    pub in_reply_to: Option<MessageId>,
    pub controller_revision: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum ActivityEvent {
    #[serde(rename = "interaction.requested")]
    InteractionRequested {
        #[serde(flatten)]
        source: ToolCallIdentity,
        interaction_id: InteractionId,
        data: InteractionRequestData,
    },
    #[serde(rename = "interaction.resolved")]
    InteractionResolved {
        #[serde(flatten)]
        source: ToolCallIdentity,
        interaction_id: InteractionId,
        data: InteractionResolvedData,
    },
    #[serde(rename = "toolcall.started")]
    ToolStarted {
        #[serde(flatten)]
        source: ToolCallIdentity,
        data: ToolInvocationData,
    },
    #[serde(rename = "model.output.delta")]
    ModelOutput {
        #[serde(flatten)]
        source: ModelOutputIdentity,
        data: OutputDelta,
    },
    #[serde(rename = "model.web_search")]
    WebSearch {
        #[serde(flatten)]
        source: ModelOutputIdentity,
        data: WebSearchEventData,
    },
    #[serde(rename = "toolcall.output.delta")]
    ToolOutput {
        #[serde(flatten)]
        source: ToolCallIdentity,
        data: OutputDelta,
    },
    #[serde(rename = "model.response.finished")]
    ModelFinished {
        #[serde(flatten)]
        source: ModelOutputIdentity,
        data: Box<ModelFinishedData>,
    },
    #[serde(rename = "toolcall.finished")]
    ToolFinished {
        #[serde(flatten)]
        source: ToolCallIdentity,
        data: Box<ToolFinishedData>,
    },
    #[serde(rename = "turn.finished")]
    TurnFinished {
        #[serde(flatten)]
        source: TurnIdentity,
        data: Box<TurnStateData>,
    },
    #[serde(rename = "session.closed")]
    SessionClosed {
        #[serde(flatten)]
        source: SessionIdentity,
        data: Box<SessionStateData>,
    },
    #[serde(rename = "message.accepted")]
    MessageAccepted {
        #[serde(flatten)]
        source: SessionIdentity,
        message_id: MessageId,
        data: Box<MessageEventData>,
    },
    #[serde(rename = "message.bound")]
    MessageBound {
        #[serde(flatten)]
        source: TurnIdentity,
        message_id: MessageId,
        data: Box<MessageEventData>,
    },
}
impl ObservationEvent {
    pub fn kind(&self) -> ObservationEventKind {
        use ObservationEventKind as Kind;
        match self {
            Self::State(state) => match state {
                StateEvent::Membership(_) => Kind::SessionMembershipChanged,
                StateEvent::Delegation(_) => Kind::DelegationState,
                StateEvent::Host { .. } => Kind::HostState,
                StateEvent::Session { .. } => Kind::SessionState,
                StateEvent::Turn { .. } => Kind::TurnState,
                StateEvent::Toolcall { .. } => Kind::ToolcallState,
            },
            Self::Activity(activity) => match activity {
                ActivityEvent::InteractionRequested { .. } => Kind::InteractionRequested,
                ActivityEvent::InteractionResolved { .. } => Kind::InteractionResolved,
                ActivityEvent::ToolStarted { .. } => Kind::ToolcallStarted,
                ActivityEvent::ModelOutput { .. } => Kind::ModelOutputDelta,
                ActivityEvent::WebSearch { .. } => Kind::ModelWebSearch,
                ActivityEvent::ToolOutput { .. } => Kind::ToolcallOutputDelta,
                ActivityEvent::ModelFinished { .. } => Kind::ModelResponseFinished,
                ActivityEvent::ToolFinished { .. } => Kind::ToolcallFinished,
                ActivityEvent::TurnFinished { .. } => Kind::TurnFinished,
                ActivityEvent::SessionClosed { .. } => Kind::SessionClosed,
                ActivityEvent::MessageAccepted { .. } => Kind::MessageAccepted,
                ActivityEvent::MessageBound { .. } => Kind::MessageBound,
            },
        }
    }
    pub fn category(&self) -> EventCategory {
        self.kind().category()
    }
    pub(crate) fn session_source(&self) -> Option<(&SessionIdentity, Option<&TurnId>)> {
        use ActivityEvent::*;
        Some(match self {
            Self::State(
                StateEvent::Delegation(_) | StateEvent::Membership(_) | StateEvent::Host { .. },
            ) => {
                return None;
            }
            Self::State(StateEvent::Session { source, .. })
            | Self::Activity(SessionClosed { source, .. } | MessageAccepted { source, .. }) => {
                (source, None)
            }
            Self::State(StateEvent::Turn { source, .. })
            | Self::Activity(TurnFinished { source, .. } | MessageBound { source, .. }) => {
                (&source.session, Some(&source.turn_id))
            }
            Self::Activity(
                ModelOutput { source, .. }
                | WebSearch { source, .. }
                | ModelFinished { source, .. },
            ) => (&source.turn.session, Some(&source.turn.turn_id)),
            Self::State(StateEvent::Toolcall { source, .. })
            | Self::Activity(
                ToolOutput { source, .. }
                | ToolFinished { source, .. }
                | ToolStarted { source, .. }
                | InteractionRequested { source, .. }
                | InteractionResolved { source, .. },
            ) => (&source.turn.session, Some(&source.turn.turn_id)),
        })
    }
    pub(crate) fn matches(&self, scope: &SubscriptionScope) -> bool {
        use SubscriptionScope as S;
        let Some((s, turn)) = self.session_source() else {
            return match self {
                Self::State(StateEvent::Delegation(snapshot)) => {
                    matches_delegation(snapshot, scope)
                }
                Self::State(StateEvent::Membership(change)) => match scope {
                    S::Host { host_id } => host_id == &change.host_id,
                    S::Agent { host_id, agent_id } => {
                        host_id == &change.host_id && agent_id == &change.agent_id
                    }
                    S::Session { session_id } => session_id == &change.session_id,
                    S::Turn { .. } => false,
                },
                Self::State(StateEvent::Host { host_id, .. }) => {
                    matches!(scope, S::Host { host_id: id } if host_id == id)
                }
                _ => false,
            };
        };
        match scope {
            S::Host { host_id: h } => &s.host_id == h,
            S::Agent {
                host_id: h,
                agent_id: a,
            } => &s.host_id == h && &s.agent_id == a,
            S::Session { session_id: id } => &s.session_id == id,
            S::Turn {
                session_id: id,
                turn_id: t,
            } => &s.session_id == id && turn == Some(t),
        }
    }
}
/// Control notifications deliberately sit outside the business-event envelope.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "notification", content = "data", rename_all = "snake_case")]
pub enum ObservationNotification {
    Event(Box<SubscriptionPush<ObservationEvent>>),
    ResyncRequired(ResyncRequired),
}
pub(crate) struct ObservationHub {
    host_id: HostId,
    incarnation: HostIncarnation,
    subscriptions: Mutex<BTreeMap<SubscriptionId, Registration>>,
}
impl ObservationHub {
    pub(crate) fn new(host_id: HostId, incarnation: HostIncarnation) -> Arc<Self> {
        Arc::new(Self {
            host_id,
            incarnation,
            subscriptions: Mutex::default(),
        })
    }
    pub(crate) fn register(
        self: &Arc<Self>,
        caller: &CallerContext,
        access: &Arc<ConnectionRegistry>,
        request: SubscribeRequest,
    ) -> Result<EventSubscription, Fault> {
        request
            .validate()
            .map_err(|e| Fault::new(FaultKind::HostObservationInvalid, e.to_string()))?;
        let id = SubscriptionId::new()
            .map_err(|e| Fault::new(FaultKind::HostInternalUnexpected, e.to_string()))?;
        let (reg, receiver) = Registration::new(caller, request)?;
        self.subscriptions.lock().unwrap().insert(id.clone(), reg);
        let result = SubscribeResult {
            subscription_id: id,
            initial_states: vec![],
            output_positions: vec![],
        };
        Ok(EventSubscription {
            hub: Arc::downgrade(self),
            caller: caller.clone(),
            access: Arc::clone(access),
            receiver,
            result,
        })
    }
    pub(crate) fn publish(&self, event: ObservationEvent) {
        self.publish_scoped(event, false);
    }
    pub(crate) fn publish_delegation(&self, snapshot: DelegationSnapshot) {
        self.publish_scoped(
            ObservationEvent::State(StateEvent::Delegation(Box::new(snapshot))),
            true,
        );
    }
    pub(crate) fn publish_scoped(&self, event: ObservationEvent, automation_visible: bool) {
        let mut original_bytes = None;
        self.subscriptions.lock().unwrap().retain(|id, entry| {
            entry.publish(
                id,
                &event,
                automation_visible,
                &mut original_bytes,
                |fault| self.resync_record(id, entry.connection, fault),
            )
        });
    }
    pub(crate) fn close_connection(&self, connection: u64) {
        let mut subs = self.subscriptions.lock().unwrap();
        subs.retain(|_, e| e.connection != connection);
    }
    pub(crate) fn is_subscription_active(&self, id: &SubscriptionId) -> bool {
        self.subscriptions.lock().unwrap().contains_key(id)
    }
    pub(crate) fn unsubscribe(
        &self,
        caller: &CallerContext,
        id: &SubscriptionId,
    ) -> Result<UnsubscribeResult, Fault> {
        let mut entries = self.subscriptions.lock().unwrap();
        if entries
            .get(id)
            .is_some_and(|e| e.connection != caller.connection_number())
        {
            if caller.is_automation() {
                return Ok(UnsubscribeResult { ended: false });
            }
            return Err(Fault::new(
                FaultKind::HostAccessInvalid,
                "subscription belongs to another connection",
            ));
        }
        let ended = entries.remove(id).is_some();
        Ok(UnsubscribeResult { ended })
    }
    /// The caller emits these records after releasing its owner locks.
    pub(crate) fn resync_automation_agent(&self, agent_id: &AgentId, fault: Fault) -> Vec<Record> {
        let mut records = Vec::new();
        self.subscriptions.lock().unwrap().retain(|id, entry| {
            if entry.automation_policy.as_ref().is_some_and(|policy| {
                policy.allows_agent(agent_id)
                    && match &entry.scope {
                        SubscriptionScope::Host { .. } => true,
                        SubscriptionScope::Agent { agent_id: a, .. } => a == agent_id,
                        _ => false,
                    }
            }) {
                entry.terminate_resync(id, fault.clone());
                records.push(self.resync_record(id, entry.connection, &fault));
                return false;
            }
            true
        });
        records
    }
    /// Transport-reported delivery failure, not a client RPC.
    pub(crate) fn resync(&self, id: &SubscriptionId, fault: Fault) {
        let mut entries = self.subscriptions.lock().unwrap();
        let Some(entry) = entries.remove(id) else {
            return;
        };
        entry.terminate_resync(id, fault.clone());
        drop(entries);
        self.resync_record(id, entry.connection, &fault).emit();
    }
    fn resync_record(&self, id: &SubscriptionId, connection: u64, fault: &Fault) -> Record {
        use crate::diagnostics::event;
        let mut ctx = Context::default();
        (ctx.host_id, ctx.host_incarnation) =
            (Some(self.host_id.clone()), Some(self.incarnation.clone()));
        Record::new(
            event(
                tracing::Level::WARN,
                Scope::Host,
                "host.observation",
                "observation.resync_required",
                "Observation subscription ended and requires resync",
                &["subscription_id", "connection_number", "reason"],
            ),
            EventData::default()
                .context(ctx)
                .fault(fault)
                .attribute("subscription_id", id.as_str())
                .attribute("connection_number", connection)
                .attribute("reason", fault.message()),
        )
    }
}
pub struct EventSubscription {
    hub: Weak<ObservationHub>,
    caller: CallerContext,
    access: Arc<ConnectionRegistry>,
    receiver: Receiver,
    pub(crate) result: SubscribeResult<StateEvent>,
}
impl EventSubscription {
    pub fn result(&self) -> &SubscribeResult<StateEvent> {
        &self.result
    }
    /// Transport adapters call this only after a known dispatch loss. This is
    /// subscription control, not a remotely callable business method.
    pub fn end_after_delivery_failure(&self, fault: Fault) {
        if let Some(hub) = self.hub.upgrade() {
            hub.resync(&self.result.subscription_id, fault);
        }
    }
    /// Consume only the independent terminal notice of a bounded subscription.
    pub fn try_pop_terminated(&mut self) -> Option<ResyncRequired> {
        self.receiver.try_pop_terminated()
    }
    pub async fn recv(&mut self) -> Result<Option<ObservationNotification>, Fault> {
        let mut revoked = self.caller.revocation();
        self.access.ensure_live_connection(&self.caller)?;
        tokio::select! {
            biased;
            _ = revoked.changed() => Err(Fault::new(FaultKind::HostAccessInvalid, "observation connection ended")),
            (value, pending_log) = self.receiver.recv() => {
                if let Some(record) = pending_log {
                    record.emit();
                }
                self.access.ensure_live_connection(&self.caller)?;
                Ok(value)
            },
        }
    }
}
impl Drop for EventSubscription {
    fn drop(&mut self) {
        if let Some(hub) = self.hub.upgrade() {
            let _ = hub.unsubscribe(&self.caller, &self.result.subscription_id);
        }
    }
}

#[cfg(test)]
#[path = "observation_tests.rs"]
mod telemetry_tests;
