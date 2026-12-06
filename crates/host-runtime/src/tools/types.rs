use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Maximum UTF-8 byte length retained in a sanitized [`ToolError`] detail.
pub const MAX_TOOL_ERROR_DETAIL_BYTES: usize = 256;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ToolErrorKind {
    Cancelled,
    Failed,
    TimedOut,
    Panicked,
    InvalidInvocation,
    Internal,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolError {
    Cancelled,
    Failed(Option<Box<str>>),
    TimedOut,
    Panicked,
    InvalidInvocation(Option<Box<str>>),
    Internal(Option<Box<str>>),
}

impl ToolError {
    pub const fn kind(&self) -> ToolErrorKind {
        match self {
            Self::Cancelled => ToolErrorKind::Cancelled,
            Self::Failed(_) => ToolErrorKind::Failed,
            Self::TimedOut => ToolErrorKind::TimedOut,
            Self::Panicked => ToolErrorKind::Panicked,
            Self::InvalidInvocation(_) => ToolErrorKind::InvalidInvocation,
            Self::Internal(_) => ToolErrorKind::Internal,
        }
    }

    pub fn detail(&self) -> Option<&str> {
        match self {
            Self::Failed(detail) | Self::InvalidInvocation(detail) | Self::Internal(detail) => {
                detail.as_deref()
            }
            Self::Cancelled | Self::TimedOut | Self::Panicked => None,
        }
    }

    pub const fn is_internal(&self) -> bool {
        matches!(self, Self::Internal(_))
    }

    pub const fn is_invalid_invocation(&self) -> bool {
        matches!(self, Self::InvalidInvocation(_))
    }

    pub fn failed(detail: impl AsRef<str>) -> Self {
        Self::Failed(sanitize_tool_error_detail(detail.as_ref()))
    }

    pub fn invalid_invocation(detail: impl AsRef<str>) -> Self {
        Self::InvalidInvocation(sanitize_tool_error_detail(detail.as_ref()))
    }

    pub fn internal(detail: impl AsRef<str>) -> Self {
        Self::Internal(sanitize_tool_error_detail(detail.as_ref()))
    }
}

impl fmt::Display for ToolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancelled => f.write_str("tool execution was cancelled"),
            Self::Failed(None) => f.write_str("tool execution failed"),
            Self::Failed(Some(detail)) => write!(f, "tool execution failed: {detail}"),
            Self::TimedOut => f.write_str("tool execution timed out"),
            Self::Panicked => f.write_str("tool operation panicked"),
            Self::InvalidInvocation(None) => f.write_str("tool invocation is invalid"),
            Self::InvalidInvocation(Some(detail)) => {
                write!(f, "tool invocation is invalid: {detail}")
            }
            Self::Internal(None) => f.write_str("tool operation failed internally"),
            Self::Internal(Some(detail)) => write!(f, "tool operation failed internally: {detail}"),
        }
    }
}

impl std::error::Error for ToolError {}

fn sanitize_tool_error_detail(raw: &str) -> Option<Box<str>> {
    let mut cleaned = String::new();
    let mut pending_space = false;
    for ch in raw.chars() {
        if ch.is_control() || ch.is_whitespace() {
            if !cleaned.is_empty() {
                pending_space = true;
            }
            continue;
        }
        if pending_space {
            cleaned.push(' ');
            pending_space = false;
        }
        cleaned.push(ch);
    }
    if cleaned.is_empty() {
        return None;
    }
    if cleaned.len() > MAX_TOOL_ERROR_DETAIL_BYTES {
        let mut cut = MAX_TOOL_ERROR_DETAIL_BYTES.saturating_sub(3);
        while cut > 0 && !cleaned.is_char_boundary(cut) {
            cut -= 1;
        }
        cleaned.truncate(cut);
        while cleaned.ends_with(' ') {
            cleaned.pop();
        }
        cleaned.push_str("...");
    }
    Some(cleaned.into_boxed_str())
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum ToolNameError {
    #[error("tool name must be 1..=64 bytes")]
    InvalidLength,
    #[error("tool name must use the stable symbolic grammar")]
    InvalidGrammar,
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum ToolValueError {
    #[error("tool value text is empty or contains disallowed control characters")]
    InvalidText,
    #[error("tool specification schema must be a JSON object")]
    InvalidSchema,
    #[error("tool input answer is invalid for the request")]
    InvalidAnswer,
}

#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ToolName(Box<str>);

impl ToolName {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for ToolName {
    type Err = ToolNameError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.is_empty() || value.len() > 64 {
            return Err(ToolNameError::InvalidLength);
        }
        if !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        {
            return Err(ToolNameError::InvalidGrammar);
        }
        Ok(Self(value.into()))
    }
}

crate::value::string_newtype_serde!(ToolName);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolResultOutcome {
    Success,
    Failed,
    Denied,
    Cancelled,
    InputProvided,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_error_detail_sanitizes_control_chars_and_bounds_length() {
        let error = ToolError::internal("  pipe\nread\tfailed:\x1b[31m broken  ");
        assert_eq!(error.kind(), ToolErrorKind::Internal);
        assert_eq!(error.detail(), Some("pipe read failed: [31m broken"));
        assert_eq!(
            error.to_string(),
            "tool operation failed internally: pipe read failed: [31m broken"
        );

        let empty = ToolError::invalid_invocation(" \n\t\r ");
        assert_eq!(empty.detail(), None);
        assert_eq!(empty.to_string(), "tool invocation is invalid");

        let long = "中".repeat(120);
        let bounded = ToolError::failed(long);
        let detail = bounded.detail().expect("truncated detail");
        assert!(detail.len() <= MAX_TOOL_ERROR_DETAIL_BYTES);
        assert!(detail.ends_with("..."));
    }
}
