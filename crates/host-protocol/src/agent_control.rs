//! Agent start/stop control requests with their receipts.
use crate::{AgentId, AgentRef, OperationId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentStartRequest {
    pub target: AgentRef,
    pub operation_id: OperationId,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentStartLifecycle {
    Active,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentStartResult {
    pub lifecycle: AgentStartLifecycle,
}
crate::control_receipt!(AgentStartReceipt, AgentStartResult, agent_id: AgentId);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentStopRequest {
    pub target: AgentRef,
    pub operation_id: OperationId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentStopLifecycle {
    Stopping,
    Stopped,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentStopResult {
    pub lifecycle: AgentStopLifecycle,
}
crate::control_receipt!(AgentStopReceipt, AgentStopResult, agent_id: AgentId);
