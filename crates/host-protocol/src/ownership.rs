use crate::{
    AgentId, DelegationTerminal, HostId, MessageId, SessionId, TextReadRequest, ToolCallId, TurnId,
    ValidationError, invalid,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRef {
    pub host_id: HostId,
    pub agent_id: AgentId,
}
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTarget {
    pub session_id: SessionId,
}
impl From<SessionId> for SessionTarget {
    fn from(session_id: SessionId) -> Self {
        Self { session_id }
    }
}
impl From<&SessionId> for SessionTarget {
    fn from(id: &SessionId) -> Self {
        id.clone().into()
    }
}
impl From<SessionRef> for SessionTarget {
    fn from(value: SessionRef) -> Self {
        value.session_id.into()
    }
}
impl From<&SessionRef> for SessionTarget {
    fn from(value: &SessionRef) -> Self {
        (&value.session_id).into()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum BindingExpectation {
    Revision {
        binding_revision: crate::BindingRevision,
    },
    Current {},
}

/// Immutable creation-origin fact recorded when a Session is admitted.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SessionOrigin {
    User {},
    Agent {},
    Automation { automation_id: crate::ExtensionId },
}
impl SessionOrigin {
    pub const fn is_user(&self) -> bool {
        matches!(self, Self::User {})
    }

    pub const fn is_agent(&self) -> bool {
        matches!(self, Self::Agent {})
    }

    pub const fn is_automation(&self) -> bool {
        matches!(self, Self::Automation { .. })
    }

    pub fn automation_id(&self) -> Option<&crate::ExtensionId> {
        match self {
            Self::Automation { automation_id } => Some(automation_id),
            _ => None,
        }
    }
}

/// Frozen identity at the time a historical fact was recorded.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRef {
    pub agent_id: AgentId,
    pub session_id: SessionId,
}
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnRef {
    pub session_id: SessionId,
    pub turn_id: TurnId,
}
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolCallRef {
    pub turn_id: TurnId,
    pub tool_call_id: ToolCallId,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmptyRequest {}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentTargetRequest {
    pub target: AgentRef,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTargetRequest {
    pub target: SessionTarget,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionScopedRequest<T> {
    pub target: SessionTarget,
    pub request: T,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnTargetRequest {
    pub target: SessionTarget,
    pub turn_id: TurnId,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnOutputReadRequest {
    pub target: SessionTarget,
    pub turn_id: TurnId,
    pub response_index: u64,
    pub request: TextReadRequest,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolcallGetRequest {
    pub target: SessionTarget,
    pub tool: ToolCallRef,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolcallOutputReadRequest {
    pub target: SessionTarget,
    pub tool: ToolCallRef,
    pub request: TextReadRequest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageMode {
    Persistent,
    Memory,
}
impl StorageMode {
    /// Mode omission inherits the direct Agent, never the sender. No promotion.
    pub fn session_mode(self, requested: Option<Self>) -> Result<Self, ValidationError> {
        let resolved = requested.unwrap_or(self);
        if self == Self::Memory && resolved == Self::Persistent {
            Err(invalid("a memory Agent cannot own a persistent Session"))
        } else {
            Ok(resolved)
        }
    }
}

macro_rules! state {
    ($name:ident { $($variant:ident),+ }) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name { $($variant),+ }
    };
}
state!(HostLifecycle {
    Starting,
    Running,
    Draining,
    Stopping,
    Stopped
});
state!(AgentLifecycle {
    Creating,
    Active,
    Stopping,
    Stopped,
    Retiring,
    Retired
});
state!(SessionLifecycle {
    Open,
    Closing,
    Closed
});
/// Authoritative unified runtime lifecycle status for every Session (both main/root
/// Sessions and delegated child Sessions), orthogonally paired with `last_outcome`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    /// Open and ready to accept follow-up messages while retaining full history.
    #[default]
    Idle,
    /// Preparing or executing a Turn.
    Running,
    /// Waiting for user approval or tool input.
    WaitingInput,
    /// Scheduling is paused explicitly or after unloading with queued input.
    Paused,
    /// Context compaction is running.
    Compacting,
    /// Execution is blocked on persistence or resource recovery.
    Blocked,
    /// Session is closing and draining accepted work.
    Closing,
    /// Session is explicitly closed and cannot accept new messages.
    Closed,
}
impl SessionStatus {
    /// Canonical lowercase snake_case wire label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Running => "running",
            Self::WaitingInput => "waiting_input",
            Self::Paused => "paused",
            Self::Compacting => "compacting",
            Self::Blocked => "blocked",
            Self::Closing => "closing",
            Self::Closed => "closed",
        }
    }

    /// True when the Session is still open and can receive follow-up messages.
    pub const fn can_send(self) -> bool {
        !matches!(self, Self::Closing | Self::Closed)
    }

    /// True when the Session currently has active, blocked, paused, or waiting work.
    pub const fn is_active(self) -> bool {
        matches!(
            self,
            Self::Running | Self::WaitingInput | Self::Paused | Self::Compacting | Self::Blocked
        )
    }

    /// Derives the authoritative SessionStatus from the orthogonal Session owner facts.
    pub const fn derive(
        lifecycle: SessionLifecycle,
        blocked: bool,
        waiting_input: bool,
        scheduling: Scheduling,
        compacting: bool,
        active: bool,
    ) -> Self {
        match lifecycle {
            SessionLifecycle::Closed => Self::Closed,
            SessionLifecycle::Closing => Self::Closing,
            SessionLifecycle::Open => {
                if blocked {
                    Self::Blocked
                } else if waiting_input {
                    Self::WaitingInput
                } else if matches!(scheduling, Scheduling::Paused) {
                    Self::Paused
                } else if compacting {
                    Self::Compacting
                } else if active {
                    Self::Running
                } else {
                    Self::Idle
                }
            }
        }
    }
}
state!(Scheduling { Auto, Paused });
state!(Residency {
    Unloaded,
    Loading,
    Loaded,
    Unloading
});
state!(TurnState {
    Starting,
    Running,
    Cancelling,
    Finalizing,
    Finished
});
state!(TurnOutcome {
    Completed,
    Failed,
    Cancelled
});

/// Recorded delegation facts, not scheduling authority or retained child output.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DelegationAssociation {
    pub parent: SessionRef,
    pub origin: ToolCallRef,
    pub child: SessionRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub task_message_id: MessageId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_task_message_id: Option<MessageId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<DelegationTerminal>,
}
impl DelegationAssociation {
    pub fn outcome(&self) -> Option<TurnOutcome> {
        self.terminal.as_ref().and_then(DelegationTerminal::outcome)
    }

    pub fn terminal_turn_id(&self) -> Option<&TurnId> {
        self.terminal.as_ref().and_then(DelegationTerminal::turn_id)
    }

    pub fn fault(&self) -> Option<&crate::Fault> {
        self.terminal.as_ref().and_then(DelegationTerminal::fault)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_status_derivation_and_predicates() {
        assert_eq!(
            SessionStatus::derive(
                SessionLifecycle::Open,
                false,
                false,
                Scheduling::Auto,
                false,
                false
            ),
            SessionStatus::Idle
        );
        assert_eq!(
            SessionStatus::derive(
                SessionLifecycle::Open,
                false,
                false,
                Scheduling::Auto,
                false,
                true
            ),
            SessionStatus::Running
        );
        assert_eq!(
            SessionStatus::derive(
                SessionLifecycle::Open,
                false,
                false,
                Scheduling::Auto,
                true,
                true
            ),
            SessionStatus::Compacting
        );
        assert_eq!(
            SessionStatus::derive(
                SessionLifecycle::Open,
                false,
                false,
                Scheduling::Paused,
                true,
                true
            ),
            SessionStatus::Paused
        );
        assert_eq!(
            SessionStatus::derive(
                SessionLifecycle::Open,
                false,
                true,
                Scheduling::Paused,
                true,
                true
            ),
            SessionStatus::WaitingInput
        );
        assert_eq!(
            SessionStatus::derive(
                SessionLifecycle::Open,
                true,
                true,
                Scheduling::Paused,
                true,
                true
            ),
            SessionStatus::Blocked
        );
        assert_eq!(
            SessionStatus::derive(
                SessionLifecycle::Closing,
                true,
                true,
                Scheduling::Paused,
                true,
                true
            ),
            SessionStatus::Closing
        );
        assert_eq!(
            SessionStatus::derive(
                SessionLifecycle::Closed,
                false,
                false,
                Scheduling::Auto,
                false,
                false
            ),
            SessionStatus::Closed
        );

        assert!(SessionStatus::Idle.can_send());
        assert!(!SessionStatus::Idle.is_active());
        assert!(SessionStatus::Running.can_send());
        assert!(SessionStatus::Running.is_active());
        assert!(!SessionStatus::Closing.can_send());
        assert!(!SessionStatus::Closed.can_send());
        assert!(!SessionStatus::Closed.is_active());

        let json = serde_json::to_string(&SessionStatus::WaitingInput).unwrap();
        assert_eq!(json, "\"waiting_input\"");
        let parsed: SessionStatus = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, SessionStatus::WaitingInput);
    }
}
