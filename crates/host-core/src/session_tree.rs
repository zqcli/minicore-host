//! Read-only tree projection and independently owned fork result.
use minicore_host_protocol::{SessionIdentity, SessionRef, TurnId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTreeNode {
    pub turn_id: TurnId,
    pub parent: Option<TurnId>,
    pub depth: u32,
    pub prompt: Option<String>,
    /// Bounded presentation text, not content used for model context or drafts.
    pub reply: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTreeData {
    pub selected: Option<TurnId>,
    pub start_offset: u64,
    pub nodes: Vec<SessionTreeNode>,
    pub next_offset: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTreeSnapshot {
    pub source: SessionIdentity,
    pub data: SessionTreeData,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTreeSelectionData {
    pub remote_reset: bool,
    pub route_changed: bool,
    pub selected: Option<TurnId>,
    pub draft: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTreeSelectionSnapshot {
    pub source: SessionIdentity,
    pub data: SessionTreeSelectionData,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionForkSnapshot {
    pub source: SessionIdentity,
    pub data: SessionRef,
}
