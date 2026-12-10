use std::fmt;

use serde::{Deserialize, Serialize};

use crate::value::{Text, ValueError, valid_text};

#[derive(Clone, Eq, PartialEq, Serialize)]
pub struct DiagnosticSummary {
    message: Text,
    pub retryable: bool,
}

impl fmt::Debug for DiagnosticSummary {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DiagnosticSummary")
            .field("message_bytes", &self.message.byte_len())
            .field("retryable", &self.retryable)
            .finish()
    }
}

impl DiagnosticSummary {
    pub const fn message(&self) -> &Text {
        &self.message
    }

    pub fn new(message: Text, retryable: bool) -> Result<Self, ValueError> {
        if !valid_text(message.as_str(), true) {
            return Err(ValueError::InvalidText);
        }
        Ok(Self { message, retryable })
    }

    pub fn static_text(message: &'static str, retryable: bool) -> Self {
        Self::new(Text::new(message), retryable).expect("static diagnostic text is valid")
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DiagnosticSummaryWire {
    message: Text,
    retryable: bool,
}

impl<'de> Deserialize<'de> for DiagnosticSummary {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = DiagnosticSummaryWire::deserialize(deserializer)?;
        Self::new(value.message, value.retryable).map_err(serde::de::Error::custom)
    }
}
