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

/// Package identity. Existing external agent IDs have a wider grammar.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "ExternalAgentId")]
pub struct ExtensionId(Box<str>);
impl ExtensionId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl AsRef<str> for ExtensionId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}
impl std::borrow::Borrow<str> for ExtensionId {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}
impl fmt::Display for ExtensionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
impl FromStr for ExtensionId {
    type Err = ValidationError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_from(s.parse::<ExternalAgentId>()?)
    }
}
impl TryFrom<ExternalAgentId> for ExtensionId {
    type Error = ValidationError;
    fn try_from(id: ExternalAgentId) -> Result<Self, Self::Error> {
        if !id.as_str().as_bytes()[0].is_ascii_alphanumeric()
            || matches!(
                id.as_str(),
                "core" | "host" | "system" | "default" | "builtin" | "process" | "all"
            )
        {
            return Err(invalid("invalid or reserved extension id"));
        }
        Ok(Self(id.0))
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_domain: Option<String>,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn external_session_without_resume_domain_round_trips_unchanged() {
        let old = serde_json::json!({"external_agent": "agy", "session_id": "remote"});
        let saved: ExternalSessionRef = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(saved.resume_domain, None);
        assert_eq!(serde_json::to_value(saved).unwrap(), old);
    }

    #[test]
    fn package_ids_are_stricter_than_external_agent_ids() {
        for name in [
            "",
            "A",
            "é",
            "a.b",
            "native",
            "chat_completions",
            "responses",
            &"a".repeat(65),
        ] {
            assert!(name.parse::<ExtensionId>().is_err());
        }
        for name in [
            "_a", "-a", "core", "host", "system", "default", "builtin", "process", "all",
        ] {
            let agent: ExternalAgentId = name.parse().unwrap();
            assert!(serde_json::from_value::<ExtensionId>(serde_json::json!(name)).is_err());
            assert!(ExtensionId::try_from(agent).is_err());
        }
        for name in ["0", "a_2-3", &"a".repeat(64)] {
            let id: ExtensionId = name.parse().unwrap();
            let value = serde_json::to_value(&id).unwrap();
            assert_eq!(value, name);
            assert_eq!(serde_json::from_value::<ExtensionId>(value).unwrap(), id);
        }
    }
}
