//! Recorded delegation facts, not scheduling authority or retained child output.
use crate::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DelegationAssociation {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<SessionRef>,
    pub parent: SessionRef,
    pub origin: ToolCallRef,
    pub child: SessionRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub task_message_id: MessageId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<TurnOutcome>,
    /// Last Turn in a settled task, including any follow-ups accepted before settlement.
    /// Absent while active, when no Turn ran, or in records written by older hosts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_turn_id: Option<TurnId>,
}
