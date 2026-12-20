//! Read-only tree projection and independently owned fork result.
use minicore_host_protocol::{SessionIdentity, SessionRef, SessionTreeRequest, TurnId};
use serde::{Deserialize, Serialize};
use std::ops::Range;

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

impl SessionTreeData {
    pub(crate) fn page(
        selected: Option<TurnId>,
        start_offset: u64,
        total: u64,
        nodes: Vec<SessionTreeNode>,
    ) -> Self {
        let end = start_offset + nodes.len() as u64;
        Self {
            selected,
            start_offset,
            nodes,
            next_offset: (end < total).then_some(end),
        }
    }
}

/// With no explicit offset, end the page at the current anchor.
pub(crate) fn page_range(
    request: SessionTreeRequest,
    selected_offset: Option<u64>,
    total: u64,
) -> Range<u64> {
    let limit = u64::from(request.limit);
    let start = request
        .offset
        .unwrap_or_else(|| selected_offset.unwrap_or(0).saturating_sub(limit - 1))
        .min(total);
    start..start.saturating_add(limit).min(total)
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
