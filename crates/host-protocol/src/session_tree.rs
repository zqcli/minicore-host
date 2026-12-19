//! Coordinates for selecting or copying a settled conversation branch.
use crate::{OperationId, SessionRef, TurnId};
use serde::{Deserialize, Serialize};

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
    pub turn_id: Option<TurnId>,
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
    #[serde(default)]
    pub reset_remote: bool,
    /// None selects the root before the first Turn.
    pub turn_id: Option<TurnId>,
    /// Select the Turn's parent and return its original user prompt as a draft.
    #[serde(default)]
    pub edit_prompt: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionForkRequest {
    pub binding: crate::BindingExpectation,
    pub operation_id: OperationId,
    /// None copies the empty route at the root.
    pub turn_id: Option<TurnId>,
    pub placement: SessionForkPlacement,
}
