//! Session delegation acceptance, execution and result handoff facts.
use crate::*;
use serde::{Deserialize, Serialize};

/// Selections for one Turn only. Omit the override to inherit both settings.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnModelOverride {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::present"
    )]
    pub model: Option<ModelRef>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::present"
    )]
    pub reasoning: Option<ReasoningPreference>,
}
impl TurnModelOverride {
    pub const fn is_empty(&self) -> bool {
        self.model.is_none() && self.reasoning.is_none()
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.is_empty() {
            return Err(invalid("a Turn override requires model or reasoning"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DelegationTerminal {
    Executed {
        turn_id: TurnId,
        outcome: TurnOutcome,
    },
    NotExecuted {
        fault: Fault,
    },
}
impl DelegationTerminal {
    pub const fn outcome(&self) -> Option<TurnOutcome> {
        match self {
            Self::Executed { outcome, .. } => Some(*outcome),
            Self::NotExecuted { .. } => None,
        }
    }

    pub const fn turn_id(&self) -> Option<&TurnId> {
        match self {
            Self::Executed { turn_id, .. } => Some(turn_id),
            Self::NotExecuted { .. } => None,
        }
    }

    pub const fn fault(&self) -> Option<&Fault> {
        match self {
            Self::Executed { .. } => None,
            Self::NotExecuted { fault } => Some(fault),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum DelegationExecutionStatus {
    Queued {},
    Running { turn_id: TurnId },
    Completed { turn_id: TurnId },
    Failed { turn_id: TurnId },
    Cancelled { turn_id: TurnId },
    NotExecuted {},
}
impl DelegationExecutionStatus {
    pub const fn is_terminal(&self) -> bool {
        !matches!(self, Self::Queued {} | Self::Running { .. })
    }

    pub const fn turn_id(&self) -> Option<&TurnId> {
        match self {
            Self::Running { turn_id }
            | Self::Completed { turn_id }
            | Self::Failed { turn_id }
            | Self::Cancelled { turn_id } => Some(turn_id),
            Self::Queued {} | Self::NotExecuted {} => None,
        }
    }

    pub const fn outcome(&self) -> Option<TurnOutcome> {
        match self {
            Self::Completed { .. } => Some(TurnOutcome::Completed),
            Self::Failed { .. } => Some(TurnOutcome::Failed),
            Self::Cancelled { .. } => Some(TurnOutcome::Cancelled),
            Self::Queued {} | Self::Running { .. } | Self::NotExecuted {} => None,
        }
    }
}

/// Delivery of a delegation result to its caller, independent of target execution.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum DelegationDeliveryStatus {
    NotApplicable {},
    Pending {},
    Accepted { message_id: MessageId },
    Failed { fault: Fault },
}
impl DelegationDeliveryStatus {
    pub const fn is_settled(&self) -> bool {
        !matches!(self, Self::Pending {})
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DelegationSnapshot {
    pub host_id: HostId,
    pub host_incarnation: HostIncarnation,
    pub task_message_id: MessageId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_task_message_id: Option<MessageId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
    pub revision: Revision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<SessionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub automation_id: Option<ExtensionId>,
    pub target: SessionRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<ToolCallRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub execution: DelegationExecutionStatus,
    pub delivery: DelegationDeliveryStatus,
    pub accepted_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fault: Option<Fault>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cleanup_faults: Vec<Fault>,
}
impl DelegationSnapshot {
    /// Authoritative conversion to a recorded history/tool `DelegationAssociation`.
    /// Returns `None` for operator-issued delegations (no caller/origin) or an
    /// incomplete `NotExecuted` snapshot without a fault.
    pub fn to_association(&self) -> Option<DelegationAssociation> {
        let terminal = match &self.execution {
            DelegationExecutionStatus::Queued {} | DelegationExecutionStatus::Running { .. } => {
                None
            }
            DelegationExecutionStatus::Completed { turn_id } => {
                Some(DelegationTerminal::Executed {
                    turn_id: turn_id.clone(),
                    outcome: TurnOutcome::Completed,
                })
            }
            DelegationExecutionStatus::Failed { turn_id } => Some(DelegationTerminal::Executed {
                turn_id: turn_id.clone(),
                outcome: TurnOutcome::Failed,
            }),
            DelegationExecutionStatus::Cancelled { turn_id } => {
                Some(DelegationTerminal::Executed {
                    turn_id: turn_id.clone(),
                    outcome: TurnOutcome::Cancelled,
                })
            }
            DelegationExecutionStatus::NotExecuted {} => Some(DelegationTerminal::NotExecuted {
                fault: self.fault.clone()?,
            }),
        };
        Some(DelegationAssociation {
            parent: self.caller.clone()?,
            origin: self.origin.clone()?,
            child: self.target.clone(),
            name: self.label.clone(),
            task_message_id: self.task_message_id.clone(),
            parent_task_message_id: self.parent_task_message_id.clone(),
            terminal,
        })
    }
}

validated_dto!(SessionDelegateRequest, SessionDelegateRequestWire {
    target: SessionTarget,
    binding: BindingExpectation,
    operation_id: OperationId,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    message_id: Option<MessageId>,
    text: String,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    model: Option<ModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    reasoning: Option<ReasoningPreference>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    allow_delegation: Option<bool>,
});
impl SessionDelegateRequest {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.text.trim().is_empty() {
            return Err(invalid("delegation text must be nonblank"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionDelegateResult {
    pub task_message_id: MessageId,
    pub accepted: MessageAcceptedFacts,
    pub snapshot: DelegationSnapshot,
}
control_receipt!(SessionDelegateReceipt, SessionDelegateResult, agent_id: AgentId, session_id: SessionId);

validated_dto!(SessionDelegationsRequest, SessionDelegationsRequestWire {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    target: Option<SessionTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    task_message_id: Option<MessageId>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    operation_id: Option<OperationId>,
});
impl SessionDelegationsRequest {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match (&self.task_message_id, &self.operation_id) {
            (None, None) if self.target.is_none() => Err(invalid(
                "session.delegations requires target, task_message_id or operation_id",
            )),
            (Some(_), Some(_)) => Err(invalid(
                "task_message_id and operation_id are mutually exclusive",
            )),
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum DelegationLookupStatus {
    Found { delegation: Box<DelegationSnapshot> },
    NotRetained {},
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionDelegationsResult {
    pub host_id: HostId,
    pub host_incarnation: HostIncarnation,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outgoing: Vec<DelegationSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub incoming: Vec<DelegationSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lookup: Option<DelegationLookupStatus>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    const ID: &str = "9k3m7x2p5v8c4r6t0w1z";

    #[test]
    fn delegate_requires_nonblank_text_and_explicit_binding() {
        let mut wire = json!({
            "target":{"session_id":ID}, "binding":{"mode":"current"},
            "operation_id":ID, "text":"  review  "
        });
        let mut request: SessionDelegateRequest = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(json!(request), wire);
        request.text = " \t\n".into();
        assert!(request.validate().is_err());
        assert!(serde_json::from_value::<SessionDelegateRequest>(json!(request)).is_err());
        for key in [
            "message_id",
            "model",
            "reasoning",
            "allow_delegation",
            "caller",
            "automation_id",
        ] {
            let mut invalid = wire.clone();
            invalid[key] = Value::Null;
            assert!(serde_json::from_value::<SessionDelegateRequest>(invalid).is_err());
        }
        wire["message_id"] = json!(ID);
        wire["model"] = json!("demo/model");
        wire["reasoning"] = json!("high");
        wire["allow_delegation"] = json!(true);
        let request: SessionDelegateRequest = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(json!(request), wire);
        wire.as_object_mut().unwrap().remove("binding");
        assert!(serde_json::from_value::<SessionDelegateRequest>(wire).is_err());
    }

    #[test]
    fn turn_override_allows_either_selection_independently() {
        let empty = TurnModelOverride::default();
        assert!(empty.is_empty());
        assert!(empty.validate().is_err());
        for wire in [json!({"model":"demo/model"}), json!({"reasoning":"auto"})] {
            let value: TurnModelOverride = serde_json::from_value(wire.clone()).unwrap();
            value.validate().unwrap();
            assert_eq!(json!(value), wire);
        }
        for wire in [
            json!({"model":null}),
            json!({"reasoning":null}),
            json!({"agent_id":ID}),
        ] {
            assert!(serde_json::from_value::<TurnModelOverride>(wire).is_err());
        }
    }

    #[test]
    fn list_requires_target_and_lookup_accepts_only_one_identifier() {
        let target = json!({"session_id":ID});
        for wire in [
            json!({"target":target}),
            json!({"task_message_id":ID}),
            json!({"operation_id":ID}),
            json!({"target":target, "task_message_id":ID}),
            json!({"target":target, "operation_id":ID}),
        ] {
            let query: SessionDelegationsRequest = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(json!(query), wire);
        }
        for wire in [
            json!({}),
            json!({"task_message_id":ID, "operation_id":ID}),
            json!({"target":target, "task_message_id":ID, "operation_id":ID}),
            json!({"target":null, "task_message_id":ID}),
            json!({"target":target, "task_message_id":null}),
            json!({"target":target, "operation_id":null}),
        ] {
            assert!(serde_json::from_value::<SessionDelegationsRequest>(wire).is_err());
        }
    }

    #[test]
    fn execution_has_a_turn_only_after_start_and_an_outcome_only_after_finish() {
        let turn: TurnId = ID.parse().unwrap();
        for (name, turn_id, terminal, outcome) in [
            ("queued", None, false, None),
            ("running", Some(&turn), false, None),
            ("completed", Some(&turn), true, Some(TurnOutcome::Completed)),
            ("failed", Some(&turn), true, Some(TurnOutcome::Failed)),
            ("cancelled", Some(&turn), true, Some(TurnOutcome::Cancelled)),
            ("not_executed", None, true, None),
        ] {
            let mut wire = json!({"status":name});
            if turn_id.is_some() {
                wire["turn_id"] = json!(ID);
            }
            let status: DelegationExecutionStatus = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(json!(status), wire);
            assert_eq!(status.turn_id(), turn_id);
            assert_eq!(status.is_terminal(), terminal);
            assert_eq!(status.outcome(), outcome);
            wire["unexpected"] = json!(true);
            assert!(serde_json::from_value::<DelegationExecutionStatus>(wire).is_err());
        }
    }

    #[test]
    fn delivery_is_settled_even_when_handoff_failed_or_was_not_required() {
        let fault = Fault::new(FaultKind::SessionLifecycleClosed, "caller closed");
        for (wire, settled) in [
            (json!({"status":"not_applicable"}), true),
            (json!({"status":"pending"}), false),
            (json!({"status":"accepted", "message_id":ID}), true),
            (json!({"status":"failed", "fault":fault}), true),
        ] {
            let status: DelegationDeliveryStatus = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(status.is_settled(), settled);
            assert_eq!(json!(status), wire);
        }
    }

    #[test]
    fn receipt_and_lookup_share_the_snapshot_and_distinguish_missing_retention() {
        let snapshot = json!({
            "host_id":ID, "host_incarnation":ID, "task_message_id":ID, "operation_id":ID,
            "revision":1, "target":{"agent_id":ID, "session_id":ID},
            "execution":{"status":"queued"}, "delivery":{"status":"not_applicable"},
            "accepted_at":"2026-12-29T00:00:00Z"
        });
        let wire = json!({
            "host_id":ID, "host_incarnation":ID, "operation_id":ID, "agent_id":ID, "session_id":ID,
            "result":{"task_message_id":ID, "snapshot":snapshot, "accepted":{
                "delivery":"accepted", "queue":"next-turn", "controller_revision":3
            }}
        });
        let receipt: SessionDelegateReceipt = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(json!(receipt), wire);
        let mut wire = json!({"host_id":ID, "host_incarnation":ID});
        let empty: SessionDelegationsResult = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(json!(empty), wire);
        for lookup in [
            json!({"status":"found", "delegation":snapshot}),
            json!({"status":"not_retained"}),
        ] {
            wire["lookup"] = lookup;
            let result: SessionDelegationsResult = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(json!(result), wire);
        }
        wire["lookup"]["delegation"] = snapshot;
        assert!(serde_json::from_value::<SessionDelegationsResult>(wire).is_err());
    }

    #[test]
    fn queued_input_preserves_delegation_identity_and_terminal_facts() {
        let mut wire = json!({
            "input":{"message_id":ID, "mode":"follow_up", "text":"review"},
            "source":{"kind":"user"}, "queue":"next-turn", "order":1,
            "delegations":[{
                "parent":{"agent_id":ID,"session_id":ID}, "child":{"agent_id":ID,"session_id":ID},
                "origin":{"turn_id":ID,"tool_call_id":"call_1"}, "task_message_id":ID
            }]
        });
        let prior: QueuedInputRecord = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(json!(prior), wire);
        wire["delegation_task_id"] = json!(ID);
        for terminal in [
            json!({"kind":"executed", "turn_id":ID, "outcome":"cancelled"}),
            json!({"kind":"not_executed", "fault":Fault::new(FaultKind::SessionLifecycleClosed, "target closed")}),
        ] {
            wire["delegations"][0]["terminal"] = terminal;
            let record: QueuedInputRecord = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(json!(record), wire);
        }
    }
}
