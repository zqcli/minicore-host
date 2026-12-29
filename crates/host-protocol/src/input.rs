//! The Session owner's user and agent input queues and explicit removal of unconsumed input.
use crate::{
    AgentId, ControllerRevision, DelegationAssociation, HostId, HostIncarnation, InputChannel,
    InputQueue, MessageId, MessageInput, MessageSource, OperationId, SessionId, SessionTarget,
    Timestamp, ValidationError, invalid,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueuedInputRecord {
    pub input: MessageInput,
    pub source: MessageSource,
    pub queue: InputQueue,
    pub order: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub received_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_task_id: Option<MessageId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegations: Vec<DelegationAssociation>,
}
validated_dto!(InputList, InputListWire {
    host_id: HostId,
    host_incarnation: HostIncarnation,
    agent_id: AgentId,
    session_id: SessionId,
    controller_revision: ControllerRevision,
    next_step: Vec<QueuedInputRecord>,
    next_turn: Vec<QueuedInputRecord>,
    #[serde(default)]
    agent_next_step: Vec<QueuedInputRecord>,
    #[serde(default)]
    agent_next_turn: Vec<QueuedInputRecord>,
});
impl InputList {
    pub fn validate(&self) -> Result<(), ValidationError> {
        for (queue, entries) in [
            (InputQueue::NextStep, &self.next_step),
            (InputQueue::NextTurn, &self.next_turn),
            (InputQueue::NextStep, &self.agent_next_step),
            (InputQueue::NextTurn, &self.agent_next_turn),
        ] {
            if entries.iter().any(|entry| entry.queue != queue)
                || entries
                    .windows(2)
                    .any(|pair| pair[0].order >= pair[1].order)
            {
                return Err(invalid(
                    "input entries must retain their queue and increasing queue order",
                ));
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputRemoveRequest {
    pub target: SessionTarget,
    pub binding: crate::BindingExpectation,
    pub operation_id: OperationId,
    pub message_id: MessageId,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::present"
    )]
    pub expected_controller_revision: Option<ControllerRevision>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputRemoveResult {
    pub queue: InputQueue,
    pub order: u64,
    pub controller_revision: ControllerRevision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<InputChannel>,
}

control_receipt!(InputRemoveReceipt, InputRemoveResult, agent_id: AgentId, session_id: SessionId, message_id: MessageId);
