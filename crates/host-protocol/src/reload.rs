//! Canonical Host reload requests and terminal reload results.
use crate::{
    AgentCreateReceipt, AgentId, ConfigRevision, Fault, OperationId, ValidationError, invalid,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Reload only the directory bound at startup. Paths, configuration candidates,
/// credentials and private preparation callbacks are never accepted over RPC.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostReloadRequest {
    pub operation_id: OperationId,
    pub expected_revision: ConfigRevision,
}

/// Stable declaration provenance belongs to the Agent owner, never AgentConfig.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentConfigurationSource {
    pub key: String,
}
impl AgentConfigurationSource {
    pub fn validate(&self) -> Result<(), ValidationError> {
        Self::validate_key(&self.key)
    }
    fn validate_key(key: &str) -> Result<(), ValidationError> {
        if key.trim().is_empty() || key.contains('\0') {
            return Err(invalid(
                "Agent configuration key must be nonblank and contain no NUL",
            ));
        }
        Ok(())
    }
}

/// Each entry reports the actual direct-owner result; creation retains its
/// existing Agent/Session steps, including a durable Agent with a failed Session.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentConfigurationResult {
    Created {
        key: String,
        receipt: Box<AgentCreateReceipt>,
    },
    Updated {
        key: String,
        agent_id: AgentId,
        config_revision: ConfigRevision,
    },
    Unchanged {
        key: String,
        agent_id: AgentId,
        config_revision: ConfigRevision,
    },
    Failed {
        key: String,
        agent_id: Option<AgentId>,
        error: Fault,
    },
}
impl AgentConfigurationResult {
    pub fn succeeded(&self) -> bool {
        match self {
            Self::Created { receipt, .. } => {
                receipt.result.steps.agent.succeeded() && receipt.result.steps.session.succeeded()
            }
            Self::Failed { .. } => false,
            _ => true,
        }
    }
    fn validate(&self) -> Result<(), ValidationError> {
        let key = match self {
            Self::Created { key, receipt } => {
                receipt.validate()?;
                key
            }
            Self::Updated { key, .. } | Self::Unchanged { key, .. } => key,
            Self::Failed { key, error, .. } => {
                error.validate()?;
                key
            }
        };
        AgentConfigurationSource::validate_key(key)
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartField {
    RemoteListen,
    Logging,
}

/// Terminal result returned directly by `host.reload` after reload completes.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "status",
    rename_all = "snake_case",
    try_from = "HostReloadResultWire"
)]
pub enum HostReloadResult {
    Applied {
        config_revision: ConfigRevision,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        agents: Vec<AgentConfigurationResult>,
    },
    PartiallyApplied {
        config_revision: ConfigRevision,
        agents: Vec<AgentConfigurationResult>,
        /// The first Session model reconciliation failure after Host publication.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_error: Option<Fault>,
    },
    RestartRequired {
        config_revision: ConfigRevision,
        fields: Vec<RestartField>,
    },
    Failed {
        config_revision: ConfigRevision,
        error: Fault,
    },
}

#[derive(Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum HostReloadResultWire {
    Applied {
        config_revision: ConfigRevision,
        #[serde(default)]
        agents: Vec<AgentConfigurationResult>,
    },
    PartiallyApplied {
        config_revision: ConfigRevision,
        agents: Vec<AgentConfigurationResult>,
        #[serde(default, deserialize_with = "crate::present")]
        session_error: Option<Fault>,
    },
    RestartRequired {
        config_revision: ConfigRevision,
        fields: Vec<RestartField>,
    },
    Failed {
        config_revision: ConfigRevision,
        error: Fault,
    },
}

impl TryFrom<HostReloadResultWire> for HostReloadResult {
    type Error = ValidationError;

    fn try_from(wire: HostReloadResultWire) -> Result<Self, Self::Error> {
        let value = match wire {
            HostReloadResultWire::Applied {
                config_revision,
                agents,
            } => Self::Applied {
                config_revision,
                agents,
            },
            HostReloadResultWire::PartiallyApplied {
                config_revision,
                agents,
                session_error,
            } => Self::PartiallyApplied {
                config_revision,
                agents,
                session_error,
            },
            HostReloadResultWire::RestartRequired {
                config_revision,
                fields,
            } => Self::RestartRequired {
                config_revision,
                fields,
            },
            HostReloadResultWire::Failed {
                config_revision,
                error,
            } => Self::Failed {
                config_revision,
                error,
            },
        };
        value.validate()?;
        Ok(value)
    }
}

impl HostReloadResult {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::Applied { agents, .. } => {
                for agent in agents {
                    agent.validate()?;
                }
                if agents.iter().any(|agent| !agent.succeeded()) {
                    return Err(invalid("applied reload cannot contain failed Agent work"));
                }
                Ok(())
            }
            Self::PartiallyApplied {
                agents,
                session_error,
                ..
            } => {
                for agent in agents {
                    agent.validate()?;
                }
                if let Some(error) = session_error {
                    error.validate()?;
                } else if agents.iter().all(AgentConfigurationResult::succeeded) {
                    return Err(invalid(
                        "partially applied reload needs an actual Agent or Session failure",
                    ));
                }
                Ok(())
            }
            Self::RestartRequired { fields, .. } => validate_restart_fields(fields),
            Self::Failed { error, .. } => error.validate(),
        }
    }
}

fn validate_restart_fields(fields: &[RestartField]) -> Result<(), ValidationError> {
    if fields.is_empty() || fields.iter().collect::<BTreeSet<_>>().len() != fields.len() {
        Err(invalid(
            "restart_required needs distinct actual changed fields",
        ))
    } else {
        Ok(())
    }
}
