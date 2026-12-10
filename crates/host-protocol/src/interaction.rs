//! Answer an existing Runtime wait, not a message or a new execution.
use crate::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalRisk {
    Low,
    Medium,
    High,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalDecision {
    AllowOnce,
    Deny,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InteractionAnswerRequest {
    pub target: SessionRef,
    pub operation_id: OperationId,
    pub interaction_id: InteractionId,
    pub decision: ApprovalDecision,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InteractionAnswerStatus {
    Answered,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InteractionAnswerResult {
    pub status: InteractionAnswerStatus,
}

control_receipt!(
    InteractionAnswerReceipt,
    InteractionAnswerResult,
    agent_id: AgentId,
    session_id: SessionId,
    turn_id: TurnId,
    load_id: LoadId,
    interaction_id: InteractionId
);
