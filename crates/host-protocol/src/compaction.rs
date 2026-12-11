//! Manual compaction requests, cancellation, progress, and confirmed result facts.
use crate::{
    AgentId, Fault, HostId, HostIncarnation, OperationId, Revision, SessionId, SessionRef,
    ValidationError, invalid,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactRequest {
    pub target: SessionRef,
    pub operation_id: OperationId,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactCancelRequest {
    pub target: SessionRef,
    pub operation_id: OperationId,
    pub target_operation_id: OperationId,
}

/// Actual replacement coverage in the original native transcript. This is a
/// Session-local history position, not a controller revision or new identity.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionChange {
    pub source_position: u64,
    pub covered_items: u64,
    pub before_tokens: u64,
    pub after_tokens: u64,
}
/// Confirmed backend compaction, without claiming replacement of Host history.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalCompaction {
    pub compaction_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_tokens: Option<CompactionContextTokens>,
}
impl ExternalCompaction {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.compaction_id.trim().is_empty() {
            return Err(invalid(
                "external compaction requires its backend compaction ID",
            ));
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "outcome",
    rename_all = "snake_case",
    from = "CompactionOutcomeWire"
)]
pub enum CompactionOutcome {
    Compacted { change: CompactionChange },
    ExternalCompacted { compaction: ExternalCompaction },
    Unchanged,
    Cancelled,
    Failed { fault: Fault },
}
/// Estimated model-context sizes, not the summarization request's usage.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionContextTokens {
    pub before_tokens: u64,
    pub after_tokens: u64,
}

// Serde's internally tagged unit variants ignore extra fields. Empty struct
// variants in this private wire shape keep those outcomes strict while the
// public Rust enum retains its ordinary unit constructors.
#[derive(Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
enum CompactionOutcomeWire {
    Compacted { change: CompactionChange },
    ExternalCompacted { compaction: ExternalCompaction },
    Unchanged {},
    Cancelled {},
    Failed { fault: Fault },
}
impl From<CompactionOutcomeWire> for CompactionOutcome {
    fn from(value: CompactionOutcomeWire) -> Self {
        match value {
            CompactionOutcomeWire::Compacted { change } => Self::Compacted { change },
            CompactionOutcomeWire::ExternalCompacted { compaction } => {
                Self::ExternalCompacted { compaction }
            }
            CompactionOutcomeWire::Unchanged {} => Self::Unchanged,
            CompactionOutcomeWire::Cancelled {} => Self::Cancelled,
            CompactionOutcomeWire::Failed { fault } => Self::Failed { fault },
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum CompactionState {
    Preparing {},
    Summarizing {},
    Merging {},
    Committing {
        change: CompactionChange,
    },
    /// The backend has compacted; Host is saving the confirmed observation.
    CommittingExternal {
        compaction: ExternalCompaction,
    },
    Finished {
        result: CompactionOutcome,
    },
}
impl CompactionState {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if let Self::CommittingExternal { compaction }
        | Self::Finished {
            result: CompactionOutcome::ExternalCompacted { compaction },
        } = self
        {
            compaction.validate()?;
        }
        let change = match self {
            Self::Committing { change }
            | Self::Finished {
                result: CompactionOutcome::Compacted { change },
            } => Some(change),
            _ => None,
        };
        if let Some(change) = change
            && (change.covered_items == 0 || change.after_tokens >= change.before_tokens)
        {
            return Err(invalid(
                "compaction must cover native history and reduce its estimated request",
            ));
        }
        Ok(())
    }
    pub fn finished(&self) -> bool {
        matches!(self, Self::Finished { .. })
    }
}
crate::validated_dto!(CompactFacts, CompactFactsWire, "CompactFactsWire" {
    state: CompactionState,
    cancellation_requested: bool,
    controller_revision: Revision,
});
impl CompactFacts {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.state.validate()
    }
}
crate::validated_dto!(CompactReceipt, CompactReceiptWire, "CompactReceiptWire" {
    host_id: HostId,
    host_incarnation: HostIncarnation,
    operation_id: OperationId,
    agent_id: AgentId,
    session_id: SessionId,
    result: CompactFacts,
});
impl CompactReceipt {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.result.validate()
    }
}
crate::validated_dto!(CompactCancelResult, CompactCancelResultWire, "CompactCancelResultWire" {
    cancel_claimed: bool,
    target: CompactFacts,
});
impl CompactCancelResult {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.target.validate()?;
        if self.cancel_claimed
            && (!self.target.cancellation_requested
                || !matches!(
                    self.target.state,
                    CompactionState::Preparing {}
                        | CompactionState::Summarizing {}
                        | CompactionState::Merging {}
                ))
        {
            return Err(invalid(
                "claimed cancellation requires a precommit target with cancellation requested",
            ));
        }
        Ok(())
    }
}
crate::validated_dto!(CompactCancelReceipt, CompactCancelReceiptWire, "CompactCancelReceiptWire" {
    host_id: HostId,
    host_incarnation: HostIncarnation,
    operation_id: OperationId,
    target_operation_id: OperationId,
    agent_id: AgentId,
    session_id: SessionId,
    result: CompactCancelResult,
});
impl CompactCancelReceipt {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.result.validate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn compact_cancel_claim_requires_cancellable_original_phase_on_both_wire_paths() {
        let change = CompactionChange {
            source_position: 8,
            covered_items: 4,
            before_tokens: 500,
            after_tokens: 100,
        };
        let fault = Fault::new(crate::FaultKind::SessionCompactionFailed, "fixture failure");
        let states = [
            (CompactionState::Preparing {}, true),
            (CompactionState::Summarizing {}, true),
            (CompactionState::Merging {}, true),
            (
                CompactionState::Committing {
                    change: change.clone(),
                },
                false,
            ),
            (
                CompactionState::CommittingExternal {
                    compaction: ExternalCompaction {
                        compaction_id: "backend-checkpoint".into(),
                        summary: None,
                        context_tokens: None,
                    },
                },
                false,
            ),
            (
                CompactionState::Finished {
                    result: CompactionOutcome::Compacted { change },
                },
                false,
            ),
            (
                CompactionState::Finished {
                    result: CompactionOutcome::Cancelled,
                },
                false,
            ),
            (
                CompactionState::Finished {
                    result: CompactionOutcome::Unchanged,
                },
                false,
            ),
            (
                CompactionState::Finished {
                    result: CompactionOutcome::Failed { fault },
                },
                false,
            ),
        ];
        for (state, cancellable) in states {
            for cancellation_requested in [false, true] {
                for cancel_claimed in [false, true] {
                    let result = CompactCancelResult {
                        cancel_claimed,
                        target: CompactFacts {
                            state: state.clone(),
                            cancellation_requested,
                            controller_revision: 7,
                        },
                    };
                    let valid = !cancel_claimed || (cancellable && cancellation_requested);
                    assert_eq!(result.validate().is_ok(), valid, "{result:?}");
                    let wire = serde_json::json!({
                        "cancel_claimed": cancel_claimed,
                        "target": { "state": state, "cancellation_requested": cancellation_requested, "controller_revision": 7 }
                    });
                    assert_eq!(
                        serde_json::from_value::<CompactCancelResult>(wire).is_ok(),
                        valid,
                        "{result:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn compact_facts_reject_invalid_changes_and_unknown_fields() {
        for state in [
            serde_json::json!({"phase":"finished", "result":{"outcome":"compacted", "change":{"source_position":8,"covered_items":0,"before_tokens":500,"after_tokens":100}}}),
            serde_json::json!({"phase":"finished", "result":{"outcome":"compacted", "change":{"source_position":8,"covered_items":4,"before_tokens":500,"after_tokens":500}}}),
            serde_json::json!({"phase":"committing", "change":{"source_position":8,"covered_items":4,"before_tokens":500,"after_tokens":100},"persistence":"persisted"}),
            serde_json::json!({"phase":"preparing", "invented":true}),
            serde_json::json!({"phase":"finished", "result":{"outcome":"cancelled","invented":true}}),
            serde_json::json!({"phase":"finished", "result":{"outcome":"unchanged","invented":true}}),
            serde_json::json!({"phase":"finished", "result":{"outcome":"external_compacted","compaction":{"compaction_id":" "}}}),
            serde_json::json!({"phase":"committing_external","compaction":{"compaction_id":"id","covered_items":5}}),
        ] {
            assert!(
                serde_json::from_value::<CompactFacts>(serde_json::json!({
                    "state":state,"cancellation_requested":false,"controller_revision":1
                }))
                .is_err()
            );
        }
    }
    #[test]
    fn compact_committing_and_finished_roundtrip_wire_facts() {
        let change = CompactionChange {
            source_position: 8,
            covered_items: 4,
            before_tokens: 500,
            after_tokens: 100,
        };
        for state in [
            CompactionState::Committing {
                change: change.clone(),
            },
            CompactionState::Finished {
                result: CompactionOutcome::Compacted { change },
            },
            CompactionState::Finished {
                result: CompactionOutcome::Cancelled,
            },
            CompactionState::Finished {
                result: CompactionOutcome::ExternalCompacted {
                    compaction: ExternalCompaction {
                        compaction_id: "checkpoint-1".into(),
                        summary: Some("Backend continuation context".into()),
                        context_tokens: None,
                    },
                },
            },
        ] {
            let facts = CompactFacts {
                state,
                cancellation_requested: false,
                controller_revision: 7,
            };
            let value = serde_json::to_value(&facts).unwrap();
            assert_eq!(
                serde_json::from_value::<CompactFacts>(value).unwrap(),
                facts
            );
        }
    }
}
