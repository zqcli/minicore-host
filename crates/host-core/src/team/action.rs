use minicore_host_protocol::*;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

/// Five flat team-delegation actions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentAction {
    Create(CreateAction),
    Send(SendAction),
    Inspect(InspectAction),
    Wait(WaitAction),
    Control(ControlAction),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateAction {
    pub member: String,
    pub text: String,
    pub agent: Option<String>,
    pub model: Option<ModelRef>,
    pub reasoning: Option<ReasoningPreference>,
    pub instructions: Option<String>,
    pub workspace: Option<WorkspaceRef>,
    pub mode: Option<StorageMode>,
    pub allow_delegation: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendTarget {
    Parent,
    Children,
    Member(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendAction {
    pub target: SendTarget,
    pub text: String,
    pub mode: MessageMode,
    pub in_reply_to: Option<MessageId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InspectTarget {
    Team,
    Parent,
    SelfSession,
    Member(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InspectAction {
    pub target: InspectTarget,
    pub cursor: Option<String>,
    pub limit: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaitAction {
    pub members: Option<Vec<String>>,
    pub timeout_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ControlAction {
    Cancel { member: String, keep_inbox: bool },
    CloseMember { member: String },
    CloseScope,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateWire {
    member: String,
    text: String,
    #[serde(default, deserialize_with = "present")]
    agent: Option<String>,
    #[serde(default, deserialize_with = "present")]
    model: Option<ModelRef>,
    #[serde(default, deserialize_with = "present")]
    reasoning: Option<ReasoningPreference>,
    #[serde(default, deserialize_with = "present")]
    instructions: Option<String>,
    #[serde(default, deserialize_with = "present")]
    workspace: Option<String>,
    #[serde(default, deserialize_with = "present")]
    mode: Option<StorageMode>,
    #[serde(default, deserialize_with = "present")]
    allow_delegation: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SendWire {
    #[serde(default, deserialize_with = "present")]
    target: Option<String>,
    #[serde(default, deserialize_with = "present")]
    member: Option<String>,
    text: String,
    #[serde(default = "steer")]
    mode: MessageMode,
    #[serde(default, deserialize_with = "present")]
    in_reply_to: Option<MessageId>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InspectWire {
    #[serde(default, deserialize_with = "present")]
    target: Option<String>,
    #[serde(default, deserialize_with = "present")]
    member: Option<String>,
    #[serde(default, deserialize_with = "present")]
    cursor: Option<String>,
    #[serde(default, deserialize_with = "present")]
    limit: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WaitWire {
    #[serde(default, deserialize_with = "present")]
    members: Option<Vec<String>>,
    #[serde(default, deserialize_with = "present")]
    timeout_ms: Option<u64>,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum ControlCommand {
    Cancel,
    Close,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlWire {
    command: ControlCommand,
    #[serde(default, deserialize_with = "present")]
    member: Option<String>,
    #[serde(default, deserialize_with = "present")]
    keep_inbox: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    scope: Option<bool>,
}

fn steer() -> MessageMode {
    MessageMode::Steer
}
fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

impl AgentAction {
    pub fn parse(arguments: impl std::borrow::Borrow<Value>) -> Result<Self, Fault> {
        let Value::Object(map) = arguments.borrow() else {
            return Err(invalid("arguments must be a JSON object"));
        };
        let action = match map.get("action") {
            Some(Value::String(a)) => a,
            Some(_) => return Err(invalid("action must be a string")),
            None => {
                return Err(invalid(
                    "missing required field `action`; expected one of create, send, inspect, wait, control",
                ));
            }
        };
        match action.as_str() {
            "create" => {
                let w: CreateWire = decode_action(map, "create")?;
                validate_member(&w.member)?;
                if w.text.trim().is_empty() {
                    return Err(invalid("create requires nonblank text"));
                }
                if let Some(a) = &w.agent {
                    validate_agent_selector(a)?;
                }
                let workspace = w
                    .workspace
                    .map(|path| {
                        let ws = WorkspaceRef { path };
                        ws.validate().map_err(|e| invalid(e.to_string()))?;
                        Ok::<_, Fault>(ws)
                    })
                    .transpose()?;
                Ok(Self::Create(CreateAction {
                    member: w.member,
                    text: w.text,
                    agent: w.agent,
                    model: w.model,
                    reasoning: w.reasoning,
                    instructions: w.instructions,
                    workspace,
                    mode: w.mode,
                    allow_delegation: w.allow_delegation,
                }))
            }
            "send" => {
                let w: SendWire = decode_action(map, "send")?;
                if w.text.trim().is_empty() {
                    return Err(invalid("send requires nonblank text"));
                }
                let target = match (w.target.as_deref(), w.member) {
                    (Some("parent"), None) => SendTarget::Parent,
                    (Some("children"), None) => SendTarget::Children,
                    (t, m) => SendTarget::Member(resolve_member_pair("send", t, m)?),
                };
                if w.in_reply_to.is_some() && matches!(target, SendTarget::Children) {
                    return Err(invalid(
                        "in_reply_to cannot be used when targeting children",
                    ));
                }
                Ok(Self::Send(SendAction {
                    target,
                    text: w.text,
                    mode: w.mode,
                    in_reply_to: w.in_reply_to,
                }))
            }
            "inspect" => {
                let w: InspectWire = decode_action(map, "inspect")?;
                let target = match (w.target.as_deref(), w.member) {
                    (None | Some("team"), None) => InspectTarget::Team,
                    (Some("parent"), None) => InspectTarget::Parent,
                    (Some("self"), None) => InspectTarget::SelfSession,
                    (t, m) => InspectTarget::Member(resolve_member_pair("inspect", t, m)?),
                };
                if matches!(target, InspectTarget::Team)
                    && (w.cursor.is_some() || w.limit.is_some())
                {
                    return Err(invalid(
                        "cursor and limit are only valid when inspecting self, parent, or a member",
                    ));
                }
                if w.limit == Some(0) {
                    return Err(invalid("limit must be at least 1"));
                }
                if w.cursor.as_deref().is_some_and(|c| c.trim().is_empty()) {
                    return Err(invalid("cursor must not be blank when provided"));
                }
                Ok(Self::Inspect(InspectAction {
                    target,
                    cursor: w.cursor,
                    limit: w.limit,
                }))
            }
            "wait" => {
                let w: WaitWire = decode_action(map, "wait")?;
                if let Some(members) = &w.members {
                    if members.is_empty() {
                        return Err(invalid("wait members must not be empty when provided"));
                    }
                    for m in members {
                        validate_member(m)?;
                    }
                }
                Ok(Self::Wait(WaitAction {
                    members: w.members,
                    timeout_ms: w.timeout_ms,
                }))
            }
            "control" => {
                let w: ControlWire = decode_action(map, "control")?;
                match w.command {
                    ControlCommand::Cancel => {
                        if w.scope == Some(true) {
                            return Err(invalid("scope:true is only valid with command:\"close\""));
                        }
                        let member = w
                            .member
                            .ok_or_else(|| invalid("control command:\"cancel\" requires member"))?;
                        validate_member(&member)?;
                        Ok(Self::Control(ControlAction::Cancel {
                            member,
                            keep_inbox: w.keep_inbox.unwrap_or(false),
                        }))
                    }
                    ControlCommand::Close => {
                        if w.keep_inbox.is_some() {
                            return Err(invalid(
                                "keep_inbox is only valid with command:\"cancel\"",
                            ));
                        }
                        match (w.member, w.scope.unwrap_or(false)) {
                            (Some(member), false) => {
                                validate_member(&member)?;
                                Ok(Self::Control(ControlAction::CloseMember { member }))
                            }
                            (None, true) => Ok(Self::Control(ControlAction::CloseScope)),
                            (Some(_), true) => Err(invalid(
                                "control command:\"close\" cannot set both member and scope:true",
                            )),
                            (None, false) => Err(invalid(
                                "control command:\"close\" requires member or scope:true",
                            )),
                        }
                    }
                }
            }
            _ => Err(invalid(
                "unsupported action; expected one of create, send, inspect, wait, control",
            )),
        }
    }
}

fn resolve_member_pair(
    action: &str,
    target: Option<&str>,
    member: Option<String>,
) -> Result<String, Fault> {
    let name = match (target, member) {
        (Some("member") | None, Some(name)) => name,
        (Some("member"), None) => {
            return Err(invalid(format!(
                "{action} target \"member\" requires member name"
            )));
        }
        (Some(name), None) => name.to_owned(),
        (Some(t), Some(name)) if t == name => name,
        (Some(_), Some(_)) => {
            return Err(invalid(format!(
                "{action} accepts either target or member, not conflicting targets"
            )));
        }
        (None, None) => return Err(invalid(format!("{action} requires target or member"))),
    };
    validate_member(&name)?;
    Ok(name)
}

fn decode_action<T: serde::de::DeserializeOwned>(
    map: &serde_json::Map<String, Value>,
    action: &str,
) -> Result<T, Fault> {
    let fields = map
        .iter()
        .filter(|(key, _)| key.as_str() != "action")
        .map(|(key, value)| (key.as_str(), value));
    let rest = serde::de::value::MapDeserializer::<_, serde_json::Error>::new(fields);
    T::deserialize(rest).map_err(|error| {
        let msg = error.to_string();
        if msg.starts_with("unknown field ") {
            let fields = match action {
                "create" => "`action`, `member`, `text`, `agent`, `model`, `reasoning`, `instructions`, `workspace`, `mode`, `allow_delegation`",
                "send" => "`action`, `target`, `member`, `text`, `mode`, `in_reply_to`",
                "inspect" => "`action`, `target`, `member`, `cursor`, `limit`",
                "wait" => "`action`, `members`, `timeout_ms`",
                "control" => "`action`, `command`, `member`, `keep_inbox`, `scope`",
                _ => "`action`",
            };
            return invalid(format!("arguments contain an unknown field; `{action}` accepts {fields}"));
        }
        if msg.starts_with("unknown variant ") { return invalid("arguments contain an unsupported variant"); }
        for (p, r) in [("invalid type: ", "arguments contain an invalid type"), ("invalid value: ", "arguments contain an invalid value"), ("invalid length ", "arguments contain an invalid length")] {
            if msg.starts_with(p) {
                return invalid(msg.rsplit_once(", expected ").map_or_else(|| r.to_owned(), |(_, e)| format!("{r}; expected {e}")));
            }
        }
        invalid(msg)
    })
}

pub fn is_reserved_member_name(value: &str) -> bool {
    matches!(
        value,
        "parent" | "children" | "team" | "self" | "member" | "root"
    )
}

pub fn is_valid_member_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 60
        && !is_reserved_member_name(value)
        && value
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub(crate) fn validate_member(value: &str) -> Result<(), Fault> {
    if is_reserved_member_name(value) {
        return Err(invalid(format!(
            "member name `{value}` is reserved for target addressing"
        )));
    }
    if !is_valid_member_name(value) {
        return Err(invalid(
            "member must be 1..=60 ASCII characters matching ^[A-Za-z0-9][A-Za-z0-9._-]*$",
        ));
    }
    Ok(())
}

pub(crate) fn validate_agent_selector(value: &str) -> Result<(), Fault> {
    if value.is_empty()
        || value.len() > 128
        || value.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(invalid(
            "agent selector must be 1..=128 non-whitespace, non-control characters",
        ));
    }
    Ok(())
}

pub(crate) fn invalid(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::SessionInputInvalid, message.into())
}
