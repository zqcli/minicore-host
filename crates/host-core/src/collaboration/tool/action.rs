use super::super::types::invalid;
use crate::present;
use minicore_host_protocol::*;
use serde::{Deserialize, Deserializer};
use serde_json::Value;

pub(super) const MAX_WAIT_TIMEOUT_MS: u64 = 120_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AgentAction {
    Create(CreateAction),
    Delegate(DelegateAction),
    Send(SendAction),
    Inspect(InspectAction),
    Wait(WaitAction),
    Control(ControlAction),
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateAction {
    #[serde(default, deserialize_with = "present")]
    pub alias: Option<String>,
    #[serde(default, deserialize_with = "present")]
    pub text: Option<String>,
    #[serde(default, deserialize_with = "present")]
    pub agent: Option<String>,
    #[serde(default, deserialize_with = "present")]
    pub model: Option<ModelRef>,
    #[serde(default, deserialize_with = "present")]
    pub reasoning: Option<ReasoningPreference>,
    #[serde(default, deserialize_with = "present")]
    pub instructions: Option<String>,
    #[serde(default, deserialize_with = "workspace")]
    pub workspace: Option<WorkspaceRef>,
    #[serde(default, deserialize_with = "present")]
    pub mode: Option<StorageMode>,
    #[serde(default, deserialize_with = "present")]
    pub allow_delegation: Option<bool>,
}

fn workspace<'de, D: Deserializer<'de>>(d: D) -> Result<Option<WorkspaceRef>, D::Error> {
    let value = WorkspaceRef {
        path: String::deserialize(d)?,
    };
    value.validate().map_err(serde::de::Error::custom)?;
    Ok(Some(value))
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DelegateAction {
    pub target: String,
    pub text: String,
    #[serde(default, deserialize_with = "present")]
    pub alias: Option<String>,
    #[serde(default, deserialize_with = "present")]
    pub model: Option<ModelRef>,
    #[serde(default, deserialize_with = "present")]
    pub reasoning: Option<ReasoningPreference>,
    #[serde(default, deserialize_with = "present")]
    pub allow_delegation: Option<bool>,
}

fn steer() -> MessageMode {
    MessageMode::Steer
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SendAction {
    pub target: String,
    pub text: String,
    #[serde(default = "steer")]
    pub mode: MessageMode,
    #[serde(default, deserialize_with = "present")]
    pub in_reply_to: Option<MessageId>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum InspectTarget {
    #[default]
    Overview,
    SelfSession,
    Parent,
    Target(String),
}

impl<'de> Deserialize<'de> for InspectTarget {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let target = String::deserialize(d)?;
        Ok(match target.as_str() {
            "overview" => Self::Overview,
            "self" => Self::SelfSession,
            "parent" => Self::Parent,
            _ => Self::Target(target),
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectAction {
    #[serde(default)]
    pub target: InspectTarget,
    #[serde(default, deserialize_with = "present")]
    pub cursor: Option<String>,
    #[serde(default, deserialize_with = "present")]
    pub limit: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WaitAction {
    #[serde(default, deserialize_with = "present")]
    pub targets: Option<Vec<String>>,
    #[serde(default, deserialize_with = "present")]
    pub timeout_ms: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case", deny_unknown_fields)]
pub enum ControlAction {
    Cancel {
        target: String,
        #[serde(default, deserialize_with = "present")]
        task_message_id: Option<MessageId>,
    },
    Close {
        target: String,
    },
}

pub fn is_valid_alias(value: &str) -> bool {
    !matches!(value, "self" | "parent" | "children" | "overview")
        && value.len() <= 60
        && value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
        && value.parse::<SessionId>().is_err()
}

pub(in crate::collaboration) fn validate_alias(alias: &str) -> Result<(), Fault> {
    if !is_valid_alias(alias) {
        return Err(invalid(
            "alias must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,59}$ and cannot be a Session ID or reserved self, parent, children or overview",
        ));
    }
    Ok(())
}

fn address(target: &str) -> Result<(), Fault> {
    if target.parse::<SessionId>().is_err() && !is_valid_alias(target) {
        return Err(invalid("target must be a Session ID or local alias"));
    }
    Ok(())
}

fn nonblank(text: &str) -> Result<(), Fault> {
    if text.trim().is_empty() {
        return Err(invalid("text must be nonblank"));
    }
    Ok(())
}

fn decode<T: serde::de::DeserializeOwned>(
    map: &serde_json::Map<String, Value>,
    allowed: &'static str,
) -> Result<T, Fault> {
    let fields = map
        .iter()
        .filter(|(key, _)| *key != "action")
        .map(|(k, v)| (k.as_str(), v));
    let rest = serde::de::value::MapDeserializer::<_, serde_json::Error>::new(fields);
    T::deserialize(rest).map_err(|e| {
        let error = e.to_string();
        if error.starts_with("missing field ") {
            return invalid(error);
        }
        if error.starts_with("unknown field ") {
            return invalid(format!("unknown field; allowed fields: action, {allowed}"));
        }
        invalid(format!(
            "invalid field value; allowed fields: action, {allowed}"
        ))
    })
}

impl AgentAction {
    pub fn parse(arguments: impl std::borrow::Borrow<Value>) -> Result<Self, Fault> {
        let map = arguments
            .borrow()
            .as_object()
            .ok_or_else(|| invalid("arguments must be a JSON object"))?;
        match map.get("action").and_then(Value::as_str) {
            Some("create") => {
                let a: CreateAction = decode(
                    map,
                    "alias, text, agent, model, reasoning, instructions, workspace, mode, allow_delegation",
                )?;
                if let Some(alias) = &a.alias {
                    validate_alias(alias)?;
                }
                if let Some(text) = &a.text {
                    nonblank(text)?;
                } else if a.allow_delegation.is_some() {
                    return Err(invalid("allow_delegation requires a task text"));
                }
                if a.agent.as_ref().is_some_and(|s| {
                    s.is_empty()
                        || s.len() > 128
                        || s.chars().any(|c| c.is_control() || c.is_whitespace())
                }) {
                    return Err(invalid(
                        "agent must be a nonblank key or ID of up to 128 characters",
                    ));
                }
                Ok(Self::Create(a))
            }
            Some("delegate") => {
                let a: DelegateAction = decode(
                    map,
                    "target, text, alias, model, reasoning, allow_delegation",
                )?;
                nonblank(&a.text)?;
                address(&a.target)?;
                if let Some(alias) = &a.alias {
                    validate_alias(alias)?;
                }
                Ok(Self::Delegate(a))
            }
            Some("send") => {
                let a: SendAction = decode(map, "target, text, mode, in_reply_to")?;
                nonblank(&a.text)?;
                match a.target.as_str() {
                    "children" if a.in_reply_to.is_some() => {
                        return Err(invalid("children cannot use in_reply_to"));
                    }
                    "children" | "parent" => (),
                    target => address(target)?,
                }
                Ok(Self::Send(a))
            }
            Some("inspect") => {
                let a: InspectAction = decode(map, "target, cursor, limit")?;
                if let InspectTarget::Target(t) = &a.target {
                    address(t)?;
                }
                if a.target == InspectTarget::Overview && (a.limit.is_some() || a.cursor.is_some())
                {
                    return Err(invalid("cursor and limit require a specific Session"));
                }
                if a.limit == Some(0) || a.cursor.as_ref().is_some_and(|s| s.trim().is_empty()) {
                    return Err(invalid("limit must be positive and cursor nonblank"));
                }
                Ok(Self::Inspect(a))
            }
            Some("wait") => {
                let a: WaitAction = decode(map, "targets, timeout_ms")?;
                if let Some(targets) = &a.targets {
                    if targets.is_empty() {
                        return Err(invalid("targets cannot be empty"));
                    }
                    for target in targets {
                        address(target)?;
                    }
                }
                if a.timeout_ms.is_some_and(|ms| ms > MAX_WAIT_TIMEOUT_MS) {
                    return Err(invalid("timeout_ms must be at most 120000"));
                }
                Ok(Self::Wait(a))
            }
            Some("control") => {
                let a: ControlAction =
                    decode(map, "command, target, task_message_id (cancel only)")?;
                match &a {
                    ControlAction::Cancel {
                        target,
                        task_message_id,
                    } if target == "children" => {
                        if task_message_id.is_some() {
                            return Err(invalid("children cannot use task_message_id"));
                        }
                    }
                    ControlAction::Cancel { target, .. } | ControlAction::Close { target } => {
                        address(target)?
                    }
                }
                Ok(Self::Control(a))
            }
            _ => Err(invalid(
                "action must be create, delegate, send, inspect, wait or control",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ID: &str = "9k3m7x2p5v8c4r6t0w1z";

    #[test]
    fn aliases_do_not_collide_with_addresses_or_reserved_selectors() {
        for name in [
            "self",
            "parent",
            "children",
            "overview",
            ID,
            "",
            "a b",
            "_x",
            "x/y",
            "名字",
            &"x".repeat(61),
        ] {
            assert!(!is_valid_alias(name));
            for wire in [
                json!({"action":"create","alias":name}),
                json!({"action":"delegate","target":ID,"text":"task","alias":name}),
            ] {
                assert_eq!(
                    AgentAction::parse(wire).unwrap_err().kind(),
                    Some(FaultKind::SessionInputInvalid)
                );
            }
        }
        for name in ["x", "0.d_e-v", "root", "team", "member", &"x".repeat(60)] {
            assert!(is_valid_alias(name));
        }
        assert!(AgentAction::parse(json!({"action":"delegate","target":ID,"text":"task"})).is_ok());
        for name in ["self", "parent", "children", "overview"] {
            for wire in [
                json!({"action":"delegate","target":name,"text":"task"}),
                json!({"action":"wait","targets":[name]}),
                json!({"action":"control","target":name,"command":"close"}),
            ] {
                assert!(AgentAction::parse(wire).is_err());
            }
        }
    }

    #[test]
    fn valid_actions_and_action_specific_defaults() {
        let create = AgentAction::parse(json!({"action":"create","alias":"review"})).unwrap();
        assert!(matches!(
            create,
            AgentAction::Create(CreateAction {
                text: None,
                allow_delegation: None,
                ..
            })
        ));
        let send =
            AgentAction::parse(json!({"action":"send","target":"parent","text":"hi"})).unwrap();
        assert!(matches!(
            send,
            AgentAction::Send(SendAction {
                mode: MessageMode::Steer,
                ..
            })
        ));
        let inspect = AgentAction::parse(json!({"action":"inspect"})).unwrap();
        assert!(matches!(
            inspect,
            AgentAction::Inspect(InspectAction {
                target: InspectTarget::Overview,
                ..
            })
        ));
        for wire in [
            json!({"action":"create","agent":"dev","text":"task","instructions":"review","workspace":"/tmp/ws","mode":"persistent","model":"demo/model","reasoning":"high","allow_delegation":true}),
            json!({"action":"delegate","target":"review","text":"x","model":"demo/model","reasoning":"high","alias":"audit","allow_delegation":false}),
            json!({"action":"send","target":"children","text":"x","mode":"follow_up"}),
            json!({"action":"send","target":ID,"text":"x","in_reply_to":ID}),
            json!({"action":"inspect","target":"parent","cursor":"a","limit":1}),
            json!({"action":"inspect","target":"self"}),
            json!({"action":"wait","targets":["review",ID],"timeout_ms":120000}),
            json!({"action":"control","command":"cancel","target":ID,"task_message_id":ID}),
            json!({"action":"control","command":"cancel","target":"children"}),
            json!({"action":"control","command":"close","target":"review"}),
        ] {
            AgentAction::parse(wire).unwrap();
        }
    }

    #[test]
    fn reject_ambiguous_destructive_and_cross_action_fields() {
        for wire in [
            json!({}),
            json!({"action":"create","allow_delegation":false}),
            json!({"action":"create","text":null}),
            json!({"action":"create","text":"  "}),
            json!({"action":"create","mode":"steer"}),
            json!({"action":"create","member":"x"}),
            json!({"action":"delegate","text":"a"}),
            json!({"action":"delegate","target":"x"}),
            json!({"action":"send","target":"children","text":"a","in_reply_to":ID}),
            json!({"action":"send","target":"x","text":"a","mode":"memory"}),
            json!({"action":"send","target":"self","text":"a"}),
            json!({"action":"inspect","limit":2}),
            json!({"action":"inspect","target":"children"}),
            json!({"action":"inspect","target":"overview","cursor":"page"}),
            json!({"action":"inspect","target":"self","limit":0}),
            json!({"action":"wait","targets":[]}),
            json!({"action":"wait","timeout_ms":120001}),
            json!({"action":"control","command":"close","target":"x","task_message_id":ID}),
            json!({"action":"control","command":"close","scope":true}),
            json!({"action":"control","command":"cancel"}),
            json!({"action":"control","command":"cancel","target":"x","keep_inbox":true}),
            json!({"action":"control","command":"cancel","target":"children","task_message_id":ID}),
        ] {
            assert!(AgentAction::parse(&wire).is_err(), "{wire}");
        }
        for (action, forbidden) in [
            (
                "delegate",
                &["agent", "workspace", "instructions", "mode"][..],
            ),
            ("send", &["model", "reasoning", "allow_delegation"][..]),
        ] {
            for field in forbidden {
                let mut wire = json!({"action":action,"target":"review","text":"task"});
                wire[*field] = json!("private_value");
                let err = AgentAction::parse(wire).unwrap_err();
                assert!(!err.message().contains("private_value"));
                assert!(!err.message().split(", ").any(|name| name == *field));
            }
        }
    }
}
