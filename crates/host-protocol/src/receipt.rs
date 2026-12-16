use crate::{
    AgentId, Delivery, Fault, HostId, HostIncarnation, MessageAcceptedFacts, MessageId,
    OperationId, SessionId, ValidationError, invalid,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum CreateStep {
    Pending,
    Running,
    Succeeded,
    NotAttempted,
    Failed { error: Fault },
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CreateStatus {
    Pending,
    Running,
    Succeeded,
    NotAttempted,
    Failed,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateStepWire {
    status: CreateStatus,
    #[serde(default, deserialize_with = "crate::present")]
    error: Option<Fault>,
}
impl<'de> Deserialize<'de> for CreateStep {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let wire = CreateStepWire::deserialize(d)?;
        match (wire.status, wire.error) {
            (CreateStatus::Pending, None) => Ok(Self::Pending),
            (CreateStatus::Running, None) => Ok(Self::Running),
            (CreateStatus::Succeeded, None) => Ok(Self::Succeeded),
            (CreateStatus::NotAttempted, None) => Ok(Self::NotAttempted),
            (CreateStatus::Failed, Some(error)) => Ok(Self::Failed { error }),
            _ => Err(serde::de::Error::custom(
                "exactly the failed creation step must carry an error",
            )),
        }
    }
}
impl CreateStep {
    pub fn succeeded(&self) -> bool {
        matches!(self, Self::Succeeded)
    }
    pub fn in_progress(&self) -> bool {
        matches!(self, Self::Pending | Self::Running)
    }
    fn prevents_following(&self) -> bool {
        matches!(self, Self::Failed { .. } | Self::NotAttempted)
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentCreateSteps {
    pub agent: CreateStep,
    pub session: CreateStep,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::present"
    )]
    pub message: Option<CreateStep>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCreateSteps {
    pub session: CreateStep,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::present"
    )]
    pub message: Option<CreateStep>,
}

crate::validated_dto!(AgentCreateResult, AgentCreateResultWire, "AgentCreateResultWire" {
    steps: AgentCreateSteps,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    accepted: Option<MessageAcceptedFacts>,
});
crate::validated_dto!(SessionCreateResult, SessionCreateResultWire, "SessionCreateResultWire" {
    steps: SessionCreateSteps,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    accepted: Option<MessageAcceptedFacts>,
});

impl AgentCreateResult {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.steps.agent == CreateStep::NotAttempted {
            return Err(invalid(
                "the primary Agent creation step cannot be not_attempted",
            ));
        }
        validate_order(&self.steps.agent, &self.steps.session)?;
        if let Some(message) = &self.steps.message {
            validate_order(&self.steps.session, message)?;
        }
        validate_delivery(self.steps.message.as_ref(), self.accepted.as_ref())
    }
    pub fn without_delivery(steps: AgentCreateSteps) -> Self {
        Self {
            steps,
            accepted: None,
        }
    }
    pub fn accepted(
        steps: AgentCreateSteps,
        facts: MessageAcceptedFacts,
    ) -> Result<Self, ValidationError> {
        let result = Self {
            steps,
            accepted: Some(facts),
        };
        result.validate()?;
        Ok(result)
    }
}
impl SessionCreateResult {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.steps.session == CreateStep::NotAttempted {
            return Err(invalid(
                "the primary Session creation step cannot be not_attempted",
            ));
        }
        if let Some(message) = &self.steps.message {
            validate_order(&self.steps.session, message)?;
        }
        validate_delivery(self.steps.message.as_ref(), self.accepted.as_ref())
    }
    pub fn without_delivery(steps: SessionCreateSteps) -> Self {
        Self {
            steps,
            accepted: None,
        }
    }
    pub fn accepted(
        steps: SessionCreateSteps,
        facts: MessageAcceptedFacts,
    ) -> Result<Self, ValidationError> {
        let result = Self {
            steps,
            accepted: Some(facts),
        };
        result.validate()?;
        Ok(result)
    }
}

fn validate_order(previous: &CreateStep, next: &CreateStep) -> Result<(), ValidationError> {
    if previous.prevents_following() && *next != CreateStep::NotAttempted {
        return Err(invalid(
            "a failed prerequisite requires the next step to be not_attempted",
        ));
    }
    if previous.in_progress() && *next != CreateStep::Pending {
        return Err(invalid(
            "a step waiting for an unfinished prerequisite must remain pending",
        ));
    }
    if previous.succeeded() && *next == CreateStep::NotAttempted {
        return Err(invalid(
            "not_attempted must be justified by a failed prerequisite",
        ));
    }
    Ok(())
}
fn validate_delivery(
    message: Option<&CreateStep>,
    accepted: Option<&MessageAcceptedFacts>,
) -> Result<(), ValidationError> {
    match (message.is_some_and(CreateStep::succeeded), accepted) {
        (true, Some(facts)) if facts.delivery == Delivery::Accepted => Ok(()),
        (true, _) => Err(invalid(
            "a succeeded message step requires all acceptance facts",
        )),
        (false, None) => Ok(()),
        (false, Some(_)) => Err(invalid(
            "an unaccepted or unrequested message cannot carry acceptance facts",
        )),
    }
}

crate::validated_dto!(AgentCreateReceipt, AgentCreateReceiptWire, "AgentCreateReceiptWire" {
    host_id: HostId,
    host_incarnation: HostIncarnation,
    operation_id: OperationId,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    session_id: Option<SessionId>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    message_id: Option<MessageId>,
    result: AgentCreateResult,
});
crate::validated_dto!(SessionCreateReceipt, SessionCreateReceiptWire, "SessionCreateReceiptWire" {
    host_id: HostId,
    host_incarnation: HostIncarnation,
    operation_id: OperationId,
    agent_id: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    session_id: Option<SessionId>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    message_id: Option<MessageId>,
    result: SessionCreateResult,
});
impl AgentCreateReceipt {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.result.validate()?;
        if self.agent_id.is_some() != self.result.steps.agent.succeeded()
            || self.session_id.is_some() != self.result.steps.session.succeeded()
            || self.message_id.is_some() != self.result.steps.message.is_some()
        {
            return Err(invalid(
                "creation identities must exactly reflect published objects and requested message",
            ));
        }
        Ok(())
    }
    /// Progress queries may include pending/running; the ordinary create call
    /// returns terminal stage facts, not a fabricated asynchronous success.
    pub fn validate_call_return(&self) -> Result<(), ValidationError> {
        self.validate()?;
        if self.result.steps.agent.in_progress()
            || self.result.steps.session.in_progress()
            || self
                .result
                .steps
                .message
                .as_ref()
                .is_some_and(CreateStep::in_progress)
        {
            Err(invalid(
                "ordinary creation return cannot contain pending/running steps",
            ))
        } else {
            Ok(())
        }
    }
}
impl SessionCreateReceipt {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.result.validate()?;
        if self.session_id.is_some() != self.result.steps.session.succeeded()
            || self.message_id.is_some() != self.result.steps.message.is_some()
        {
            return Err(invalid(
                "creation identities must exactly reflect published objects and requested message",
            ));
        }
        Ok(())
    }
    pub fn validate_call_return(&self) -> Result<(), ValidationError> {
        self.validate()?;
        if self.result.steps.session.in_progress()
            || self
                .result
                .steps
                .message
                .as_ref()
                .is_some_and(CreateStep::in_progress)
        {
            Err(invalid(
                "ordinary creation return cannot contain pending/running steps",
            ))
        } else {
            Ok(())
        }
    }
}
