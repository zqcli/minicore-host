//! Connection-bound dispatch. Source owners retain bodies; this facility never does.
use crate::context::{UsageScope, usage_generated_tokens, usage_prompt_tokens};
use crate::control::{CallerContext, ConnectionRegistry};
use crate::types::*;
use minicore_host_protocol::*;
use minicore_host_runtime::model::{
    AssistantPart, ModelFinishReason, ModelRef, ModelTiming, Usage, WebSearchAction, WebSearchPhase,
};
use minicore_host_runtime::{AssistantHistory, ToolResultHistory, diagnostics::*, tools::*};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::mpsc;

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
    pub fn category(&self) -> EventCategory {
        use ActivityEvent::*;
        match self {
            Self::State(_) => EventCategory::State,
            Self::Activity(
                ModelOutput { .. } | WebSearch { .. } | ToolOutput { .. } | ToolStarted { .. },
            ) => EventCategory::Output,
            Self::Activity(MessageAccepted { .. } | MessageBound { .. }) => EventCategory::Message,
            Self::Activity(InteractionRequested { .. } | InteractionResolved { .. }) => {
                EventCategory::Interaction
            }
            Self::Activity(_) => EventCategory::Completion,
        }
    }
    fn matches(&self, scope: &SubscriptionScope) -> bool {
        use ActivityEvent::*;
        use SubscriptionScope as S;
        let (s, turn) = match self {
            Self::State(StateEvent::Membership(change)) => {
                return match scope {
                    S::Host { host_id } => host_id == &change.host_id,
                    S::Agent { host_id, agent_id } => {
                        host_id == &change.host_id && agent_id == &change.agent_id
                    }
                    S::Session { session_id } => session_id == &change.session_id,
                    S::Turn { .. } => false,
                };
            }
            Self::State(StateEvent::Host { host_id, .. }) => {
                return matches!(scope, S::Host { host_id: id } if host_id == id);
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
struct Registration(
    u64,
    SubscriptionScope,
    BTreeSet<EventCategory>,
    mpsc::UnboundedSender<ObservationNotification>,
);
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
        let (sender, receiver) = mpsc::unbounded_channel();
        let conn = caller.connection_number();
        let reg = Registration(conn, request.scope, request.categories, sender);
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
        self.subscriptions.lock().unwrap().retain(|id, entry| {
            !entry.2.contains(&event.category()) || !event.matches(&entry.1) || {
                let p = SubscriptionPush {
                    subscription_id: id.clone(),
                    event: event.clone(),
                };
                entry
                    .3
                    .send(ObservationNotification::Event(Box::new(p)))
                    .is_ok()
            }
        });
    }
    pub(crate) fn close_connection(&self, connection: u64) {
        let mut subs = self.subscriptions.lock().unwrap();
        subs.retain(|_, e| e.0 != connection);
    }
    pub(crate) fn unsubscribe(
        &self,
        connection: u64,
        id: &SubscriptionId,
    ) -> Result<UnsubscribeResult, Fault> {
        let mut entries = self.subscriptions.lock().unwrap();
        if entries.get(id).is_some_and(|e| e.0 != connection) {
            return Err(Fault::new(
                FaultKind::HostAccessInvalid,
                "subscription belongs to another connection",
            ));
        }
        let ended = entries.remove(id).is_some();
        Ok(UnsubscribeResult { ended })
    }
    /// Called only when dispatch itself knows that this baseline is invalid.
    /// It is not a client RPC and does not infer loss from ordinary slow consumers.
    pub(crate) fn resync(&self, id: &SubscriptionId, fault: Fault) {
        let Some(entry) = self.subscriptions.lock().unwrap().remove(id) else {
            return;
        };
        use crate::diagnostics::{Record, event};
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
                &["subscription_id", "connection_number"],
            ),
            EventData::default()
                .context(ctx)
                .fault(&fault)
                .attribute("subscription_id", id.as_str())
                .attribute("connection_number", entry.0),
        )
        .emit();
        let note = ResyncRequired {
            subscription_id: id.clone(),
            fault,
        };
        let msg = ObservationNotification::ResyncRequired(note);
        let _ = entry.3.send(msg);
    }
}
pub struct EventSubscription {
    hub: Weak<ObservationHub>,
    caller: CallerContext,
    access: Arc<ConnectionRegistry>,
    receiver: mpsc::UnboundedReceiver<ObservationNotification>,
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
    pub async fn recv(&mut self) -> Result<Option<ObservationNotification>, Fault> {
        self.access.read(&self.caller, || Ok(()))?;
        let mut revoked = self.caller.revocation();
        tokio::select! {
            biased;
            _ = revoked.changed() => Err(Fault::new(FaultKind::HostAccessInvalid, "observation connection ended")),
            value = self.receiver.recv() => self.access.read(&self.caller, || Ok(value)),
        }
    }
}
impl Drop for EventSubscription {
    fn drop(&mut self) {
        if let Some(hub) = self.hub.upgrade() {
            let conn = self.caller.connection_number();
            let _ = hub.unsubscribe(conn, &self.result.subscription_id);
        }
    }
}

#[cfg(test)]
#[path = "observation_tests.rs"]
mod telemetry_tests;
