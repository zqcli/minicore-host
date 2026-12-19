//! Client wait options and facts about one actual Host connection.
use crate::{
    HostId, HostIncarnation, HostLifecycle, OperationId, Revision, ValidationError, invalid,
};
use serde::{Deserialize, Serialize};

pub const DEFAULT_WAIT_TIMEOUT_MS: u64 = 30_000;

crate::validated_dto!(#[derive(Default)] CallOptions, CallOptionsWire {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::present")]
    wait_timeout_ms: Option<u64>,
});
impl CallOptions {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.wait_timeout_ms == Some(0) {
            Err(invalid(
                "wait_timeout_ms must be positive integer milliseconds",
            ))
        } else {
            Ok(())
        }
    }
    pub fn timeout_ms(&self) -> u64 {
        self.wait_timeout_ms.unwrap_or(DEFAULT_WAIT_TIMEOUT_MS)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlStateData {
    pub occupied: bool,
    pub revision: Revision,
}
crate::validated_dto!(
    ConnectionInfo,
    ConnectionInfoWire {
        host_id: HostId,
        host_incarnation: HostIncarnation,
        can_operate: bool,
        control: ControlStateData,
    }
);
impl ConnectionInfo {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.can_operate && !self.control.occupied {
            Err(invalid(
                "an operating connection implies occupied Host control",
            ))
        } else {
            Ok(())
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostShutdownStrategy {
    Graceful,
    Force,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostShutdownRequest {
    pub operation_id: OperationId,
    pub strategy: HostShutdownStrategy,
}
crate::validated_dto!(
    HostShutdownResult,
    HostShutdownResultWire {
        strategy: HostShutdownStrategy,
        lifecycle: HostLifecycle,
    }
);
impl HostShutdownResult {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match (self.strategy, self.lifecycle) {
            (
                HostShutdownStrategy::Graceful,
                HostLifecycle::Draining | HostLifecycle::Stopping | HostLifecycle::Stopped,
            )
            | (HostShutdownStrategy::Force, HostLifecycle::Stopping | HostLifecycle::Stopped) => {
                Ok(())
            }
            _ => Err(invalid(
                "shutdown requires its actual stopping/draining state; force cannot drain",
            )),
        }
    }
}
crate::control_receipt!(HostShutdownReceipt, HostShutdownResult);
