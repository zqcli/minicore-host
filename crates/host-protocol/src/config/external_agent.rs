use super::{ModelRef, OrderedJsonObject};
use crate::{ValidationError, invalid};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{fmt, str::FromStr};

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct ExternalAgentId(Box<str>);
impl ExternalAgentId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl AsRef<str> for ExternalAgentId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}
impl fmt::Display for ExternalAgentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
impl FromStr for ExternalAgentId {
    type Err = ValidationError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if !(1..=64).contains(&s.len())
            || matches!(s, "native" | "chat_completions" | "responses")
            || !s
                .bytes()
                .all(|b| matches!(b,b'a'..=b'z'|b'0'..=b'9'|b'_'|b'-'))
        {
            return Err(invalid("invalid or reserved external agent id"));
        }
        Ok(Self(s.into()))
    }
}
impl<'de> Deserialize<'de> for ExternalAgentId {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// Execution backend source for an Agent/Session.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum AgentSource {
    #[default]
    Native,
    External(ExternalAgentId),
}
impl AgentSource {
    /// Whether this source executes via MiniCore's native model/tool loop.
    pub const fn is_native(&self) -> bool {
        matches!(self, Self::Native)
    }
    pub const fn is_external(&self) -> bool {
        !self.is_native()
    }
    pub fn as_str(&self) -> &str {
        match self {
            Self::Native => "native",
            Self::External(id) => id.as_str(),
        }
    }
}
impl fmt::Display for AgentSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for AgentSource {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}
impl<'de> Deserialize<'de> for AgentSource {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match String::deserialize(d)?.as_str() {
            "native" => Ok(Self::Native),
            id => id
                .parse()
                .map(Self::External)
                .map_err(serde::de::Error::custom),
        }
    }
}

/// Driver-owned JSON object. Encoding preserves outer key order; equality ignores it.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ExternalAgentConfig(OrderedJsonObject);
impl ExternalAgentConfig {
    pub fn is_empty(&self) -> bool {
        self.entries().is_empty()
    }
    pub fn entries(&self) -> &[(String, Value)] {
        self.0.entries()
    }
    pub fn as_object(&self) -> &OrderedJsonObject {
        &self.0
    }
    pub fn from_entries(entries: Vec<(String, Value)>) -> Result<Self, ValidationError> {
        OrderedJsonObject::from_entries(entries).map(Self)
    }
    pub fn from_json_value(value: Value) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value)
    }
}

/// Durable reference to an external agent conversation/session ID for resume.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalSessionRef {
    pub external_agent: AgentSource,
    pub session_id: String,
}

/// Latest context occupancy reported for an external conversation and model.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalContextSnapshot {
    pub model: ModelRef,
    pub external_session_id: String,
    pub used_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_tokens: Option<u64>,
}
