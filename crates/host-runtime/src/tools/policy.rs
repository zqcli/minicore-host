pub use minicore_host_protocol::{ApprovalDecision, ApprovalRisk};

use crate::value::valid_text;
use std::fmt;
use std::sync::Arc;

use thiserror::Error;

use crate::value::Text;

use super::tool::{ToolInvocation, ToolSpec};
use super::types::ToolName;

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum ToolPolicyError {
    #[error("tool policy evaluation was cancelled")]
    Cancelled,
    #[error("tool policy evaluation failed")]
    Failed,
    #[error("tool policy returned an invalid decision")]
    InvalidDecision,
    #[error("tool policy evaluation panicked")]
    Panicked,
    #[error("tool policy evaluation failed internally")]
    Internal,
}

#[derive(Clone, Debug)]
pub struct ToolPolicyRequest<'a> {
    pub invocation: &'a ToolInvocation,
    pub spec: &'a ToolSpec,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PendingInteraction {
    pub interaction_id: crate::ids::InteractionId,
    pub tool_call_id: crate::ids::ToolCallId,
    pub tool_name: ToolName,
    pub approval: ApprovalRequest,
}

#[derive(Clone, Eq, PartialEq)]
pub struct ApprovalRequest {
    pub prompt: Text,
    pub risk: ApprovalRisk,
}

impl ApprovalRequest {
    pub fn new(prompt: impl AsRef<str>, risk: ApprovalRisk) -> Result<Self, ToolPolicyError> {
        Ok(Self {
            prompt: checked_policy_text(prompt.as_ref())?,
            risk,
        })
    }

    pub fn validate(&self) -> Result<(), ToolPolicyError> {
        validate_policy_text(self.prompt.as_str())
    }
}

impl fmt::Debug for ApprovalRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ApprovalRequest")
            .field("prompt_bytes", &self.prompt.byte_len())
            .field("risk", &self.risk)
            .finish()
    }
}

#[derive(Clone, Eq, PartialEq)]
pub enum ToolDecision {
    Allow,
    InvalidInvocation { reason: Text },
    Deny { reason: Text },
    RequireApproval { request: ApprovalRequest },
}

impl ToolDecision {
    pub fn invalid_invocation(reason: impl AsRef<str>) -> Result<Self, ToolPolicyError> {
        Ok(Self::InvalidInvocation {
            reason: checked_policy_text(reason.as_ref())?,
        })
    }

    pub fn deny(reason: impl AsRef<str>) -> Result<Self, ToolPolicyError> {
        Ok(Self::Deny {
            reason: checked_policy_text(reason.as_ref())?,
        })
    }

    pub fn require_approval(request: ApprovalRequest) -> Result<Self, ToolPolicyError> {
        let decision = Self::RequireApproval { request };
        decision.validate()?;
        Ok(decision)
    }

    pub fn validate(&self) -> Result<(), ToolPolicyError> {
        match self {
            Self::Allow => Ok(()),
            Self::InvalidInvocation { reason } | Self::Deny { reason } => {
                validate_policy_text(reason.as_str())
            }
            Self::RequireApproval { request } => request.validate(),
        }
    }
}

impl fmt::Debug for ToolDecision {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Allow => formatter.write_str("Allow"),
            Self::InvalidInvocation { reason } => formatter
                .debug_struct("InvalidInvocation")
                .field("reason_bytes", &reason.byte_len())
                .finish(),
            Self::Deny { reason } => formatter
                .debug_struct("Deny")
                .field("reason_bytes", &reason.byte_len())
                .finish(),
            Self::RequireApproval { request } => formatter
                .debug_struct("RequireApproval")
                .field("request", request)
                .finish(),
        }
    }
}

pub trait ToolPolicy: Send + Sync + 'static {
    fn decide(&self, request: ToolPolicyRequest<'_>) -> Result<ToolDecision, ToolPolicyError>;
}

impl<T: ToolPolicy + ?Sized> ToolPolicy for Arc<T> {
    fn decide(&self, request: ToolPolicyRequest<'_>) -> Result<ToolDecision, ToolPolicyError> {
        (**self).decide(request)
    }
}

fn checked_policy_text(value: &str) -> Result<Text, ToolPolicyError> {
    validate_policy_text(value)?;
    Ok(Text::new(value))
}

fn validate_policy_text(value: &str) -> Result<(), ToolPolicyError> {
    if valid_text(value, false) {
        Ok(())
    } else {
        Err(ToolPolicyError::InvalidDecision)
    }
}
