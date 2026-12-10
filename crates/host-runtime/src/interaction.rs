use std::fmt;

use crate::ids::{InteractionId, ToolCallId};
use crate::tools::{ApprovalDecision, ApprovalRequest, ToolName, ToolValueError};

#[derive(Clone, Eq, PartialEq)]
pub struct PendingInteraction {
    pub interaction_id: InteractionId,
    pub tool_call_id: ToolCallId,
    pub tool_name: ToolName,
    pub kind: InteractionKind,
}

impl PendingInteraction {
    pub fn validate_answer(&self, answer: &InteractionAnswer) -> Result<(), ToolValueError> {
        answer.validate(&self.kind)
    }
}

impl fmt::Debug for PendingInteraction {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PendingInteraction")
            .field("interaction_id", &self.interaction_id)
            .field("tool_call_id", &self.tool_call_id)
            .field("tool_name", &self.tool_name)
            .field("kind", &self.kind)
            .finish()
    }
}

#[derive(Clone, Eq, PartialEq)]
pub enum InteractionKind {
    Approval(ApprovalRequest),
}

impl fmt::Debug for InteractionKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Approval(request) => formatter.debug_tuple("Approval").field(request).finish(),
        }
    }
}

#[derive(Clone, Eq, PartialEq)]
pub enum InteractionAnswer {
    Approval(ApprovalDecision),
}

impl InteractionAnswer {
    pub fn validate(&self, kind: &InteractionKind) -> Result<(), ToolValueError> {
        match (self, kind) {
            (Self::Approval(_), InteractionKind::Approval(_)) => Ok(()),
        }
    }
}

impl fmt::Debug for InteractionAnswer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Approval(decision) => formatter.debug_tuple("Approval").field(decision).finish(),
        }
    }
}
