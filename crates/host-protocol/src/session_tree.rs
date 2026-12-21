//! Coordinates for selecting or copying a settled conversation branch.
use crate::{OperationId, SessionRef, TurnId};
use serde::{Deserialize, Serialize};

/// A complete Turn boundary or one physical message in the Session journal.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SessionTreeAnchor {
    Turn(TurnId),
    Message(u64),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionForkPlacement {
    Child,
    Sibling,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionForkOrigin {
    pub session: SessionRef,
    #[serde(alias = "turn_id")]
    pub anchor: Option<SessionTreeAnchor>,
}

/// Chronological node pages keep their offsets as new Turns append.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTreeRequest {
    /// Omit to load the page containing the current anchor.
    pub offset: Option<u64>,
    pub limit: u16,
}

impl SessionTreeRequest {
    pub const MAX_LIMIT: u16 = 256;
}

impl Default for SessionTreeRequest {
    fn default() -> Self {
        Self {
            offset: None,
            limit: Self::MAX_LIMIT,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTreeSelectRequest {
    pub binding: crate::BindingExpectation,
    /// None selects the root before the first Turn.
    pub anchor: Option<SessionTreeAnchor>,
    /// Return the selected user's original input as a draft after selecting its prior route.
    #[serde(default)]
    pub edit_prompt: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionForkRequest {
    pub binding: crate::BindingExpectation,
    pub operation_id: OperationId,
    /// None copies the empty route at the root.
    pub anchor: Option<SessionTreeAnchor>,
    pub placement: SessionForkPlacement,
}
