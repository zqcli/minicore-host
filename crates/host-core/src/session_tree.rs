//! Read-only tree projection and independently owned fork result.
use minicore_host_protocol::{SessionIdentity, SessionRef, SessionTreeAnchor, SessionTreeRequest};
use serde::{Deserialize, Serialize};
use std::ops::Range;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTreeNode {
    pub anchor: SessionTreeAnchor,
    pub parent: Option<SessionTreeAnchor>,
    pub kind: SessionTreeNodeKind,
    /// Bounded presentation text, not content used for model context or drafts.
    pub preview: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionTreeNodeKind {
    User,
    Assistant,
    Partial,
    Completed,
    Failed,
    Cancelled,
}

impl SessionTreeNodeKind {
    pub fn selectable(self) -> bool {
        matches!(self, Self::User | Self::Assistant | Self::Completed)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTreeData {
    pub selected: Option<SessionTreeAnchor>,
    pub copy_anchor: Option<SessionTreeAnchor>,
    pub start_offset: u64,
    pub nodes: Vec<SessionTreeNode>,
    pub next_offset: Option<u64>,
}

impl SessionTreeData {
    pub(crate) fn page(
        selected: Option<SessionTreeAnchor>,
        copy_anchor: Option<SessionTreeAnchor>,
        start_offset: u64,
        total: u64,
        nodes: Vec<SessionTreeNode>,
    ) -> Self {
        let end = start_offset + nodes.len() as u64;
        Self {
            selected,
            copy_anchor,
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
    pub selected: Option<SessionTreeAnchor>,
    pub draft: Option<String>,
    /// The draft was read without selecting a route.
    pub read_only: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTreeSelectionSnapshot {
    pub source: SessionIdentity,
    pub data: SessionTreeSelectionData,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionForkData {
    pub session: SessionRef,
    pub draft: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionForkSnapshot {
    pub source: SessionIdentity,
    pub data: SessionForkData,
}
