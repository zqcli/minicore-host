//! Session scheduling, residency, close, and exact Turn cancellation facts.
use crate::{
    AgentId, Fault, HostId, HostIncarnation, InteractionId, LoadId, OperationId, Residency,
    Revision, Scheduling, SessionId, SessionTarget, TurnId, TurnState, ValidationError, invalid,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnCancelRequest {
    pub target: SessionTarget,
    pub binding: crate::BindingExpectation,
    pub operation_id: OperationId,
    pub turn_id: TurnId,
    #[serde(default)]
    pub keep_inbox: bool,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCancelRequest {
    pub target: SessionTarget,
    pub binding: crate::BindingExpectation,
    pub operation_id: OperationId,
    #[serde(default)]
    pub keep_inbox: bool,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCloseRequest {
    pub target: SessionTarget,
    pub binding: crate::BindingExpectation,
    pub operation_id: OperationId,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionControlRequest {
    pub target: SessionTarget,
    pub binding: crate::BindingExpectation,
    pub operation_id: OperationId,
}

crate::validated_dto!(
    TurnCancelResult,
    TurnCancelResultWire {
        cancel_claimed: bool,
        turn_state: TurnState,
        controller_revision: Revision,
    }
);
impl TurnCancelResult {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self.turn_state {
            TurnState::Cancelling | TurnState::Finalizing | TurnState::Finished => Ok(()),
            TurnState::Starting | TurnState::Running => Err(invalid(
                "a cancel receipt must reflect actual cancellation/terminal progress",
            )),
        }
    }
}
crate::control_receipt!(TurnCancelReceipt, TurnCancelResult, agent_id: AgentId, session_id: SessionId, turn_id: TurnId);
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionCloseLifecycle {
    Closing,
    Closed,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCloseResult {
    pub lifecycle: SessionCloseLifecycle,
    pub controller_revision: Revision,
}
crate::control_receipt!(SessionCloseReceipt, SessionCloseResult, agent_id: AgentId, session_id: SessionId);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PauseReason {
    Explicit,
    ParentPaused,
    UnloadedWithInput,
}
crate::validated_dto!(BlockReason, BlockReasonWire {
    message: String,
    resolution: String,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    fault: Option<Fault>,
});
impl BlockReason {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.message.trim().is_empty() || self.resolution.trim().is_empty() {
            Err(invalid(
                "block_reason requires a meaningful cause and release condition",
            ))
        } else {
            Ok(())
        }
    }
}
crate::validated_dto!(SessionControlFacts, SessionControlFactsWire {
    scheduling: Scheduling,
    pause_reasons: Vec<PauseReason>,
    #[serde(deserialize_with = "crate::nullable")]
    block_reason: Option<BlockReason>,
    residency: Residency,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    load_id: Option<LoadId>,
    controller_revision: Revision,
});
impl SessionControlFacts {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if (self.scheduling == Scheduling::Auto) != self.pause_reasons.is_empty() {
            return Err(invalid("scheduling and pause reasons must agree"));
        }
        if self
            .pause_reasons
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != self.pause_reasons.len()
        {
            return Err(invalid("pause reasons must not repeat"));
        }
        if (self.residency == Residency::Unloaded && self.load_id.is_some())
            || (matches!(self.residency, Residency::Loaded | Residency::Unloading)
                && self.load_id.is_none())
        {
            return Err(invalid("load_id must match actual Runner residency"));
        }
        if let Some(reason) = &self.block_reason {
            reason.validate()?;
        }
        Ok(())
    }
}
crate::validated_dto!(
    SessionControlReceipt,
    SessionControlReceiptWire {
        host_id: HostId,
        host_incarnation: HostIncarnation,
        operation_id: OperationId,
        agent_id: AgentId,
        session_id: SessionId,
        result: SessionControlFacts,
    }
);
impl SessionControlReceipt {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.result.validate()
    }
}

crate::validated_dto!(SessionCancelResult, SessionCancelResultWire {
    cancel_claimed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    turn_state: Option<TurnState>,
    controller_revision: Revision,
});
impl SessionCancelResult {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self.turn_state {
            Some(turn_state) => TurnCancelResult {
                cancel_claimed: self.cancel_claimed,
                turn_state,
                controller_revision: self.controller_revision,
            }
            .validate(),
            None if !self.cancel_claimed => Ok(()),
            None => Err(invalid("an idle Session cannot claim a Turn cancellation")),
        }
    }
}
crate::validated_dto!(SessionCancelReceipt, SessionCancelReceiptWire {
    host_id: HostId,
    host_incarnation: HostIncarnation,
    operation_id: OperationId,
    agent_id: AgentId,
    session_id: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    turn_id: Option<TurnId>,
    result: SessionCancelResult,
});
impl SessionCancelReceipt {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.result.validate()?;
        if self.turn_id.is_some() != self.result.turn_state.is_some() {
            Err(invalid(
                "Session cancellation identifies exactly its observed Turn",
            ))
        } else {
            Ok(())
        }
    }
}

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
    pub target: SessionTarget,
    pub binding: crate::BindingExpectation,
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

crate::control_receipt!(
    InteractionAnswerReceipt,
    InteractionAnswerResult,
    agent_id: AgentId,
    session_id: SessionId,
    turn_id: TurnId,
    load_id: LoadId,
    interaction_id: InteractionId
);
