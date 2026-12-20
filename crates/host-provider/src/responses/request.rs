use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
};

use minicore_host_runtime::model::{
    AssistantPart, ModelDescriptor, ModelError, ModelErrorKind, ModelMessage, ModelRequest,
    ReasoningPreference, ToolCall,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{
    replay::{self, Replay, ReplayItem},
    wire,
};
use crate::{error, history};

#[cfg(test)]
mod tests;

/// OpenAI Responses rejects `max_output_tokens` below 16 (`pi#6265`).
const MIN_OUTPUT_TOKENS: u32 = 16;
const MAX_ID_LEN: usize = 64;

#[derive(Serialize)]
struct Request<'a> {
    model: &'a str,
    input: Vec<Input<'a>>,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    event: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream: Option<bool>,
    store: bool,
    truncation: &'static str,
    include: Vec<&'static str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tools: Vec<Tool<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_output_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning: Option<Reasoning>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt_cache_key: Option<&'a str>,
}

#[derive(Serialize)]
struct Reasoning {
    #[serde(skip_serializing_if = "Option::is_none")]
    effort: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<&'static str>,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Input<'a> {
    Message(Message<'a>),
    Call(Call<'a>),
    Output(Output<'a>),
    Native(wire::Item),
    NativeObject(Map<String, Value>),
}

#[derive(Serialize)]
struct Message<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    role: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    phase: Option<String>,
    content: Vec<Content<'a>>,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Content<'a> {
    InputText {
        text: &'a str,
    },
    OutputText {
        text: Cow<'a, str>,
        annotations: [(); 0],
    },
}

#[derive(Serialize)]
struct Call<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    call_id: String,
    name: &'a str,
    arguments: String,
}

#[derive(Serialize)]
struct Output<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    call_id: String,
    output: &'a str,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Tool<'a> {
    Function(Definition<'a>),
    WebSearch {
        #[serde(rename = "type")]
        kind: &'static str,
        external_web_access: bool,
    },
}

#[derive(Serialize)]
struct Definition<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    name: &'a str,
    description: &'a str,
    parameters: &'a Value,
    // Do not silently strengthen the Host's already-declared JSON schema.
    strict: bool,
}

/// Fast deterministic base-36 hash matching `pi`'s `shortHash` (`utils/hash.ts`).
fn short_hash(input: &str) -> String {
    let mut h1: u32 = 0xdead_beef;
    let mut h2: u32 = 0x41c6_ce57;
    for unit in input.encode_utf16() {
        let ch = u32::from(unit);
        h1 = (h1 ^ ch).wrapping_mul(2_654_435_761);
        h2 = (h2 ^ ch).wrapping_mul(1_597_334_677);
    }
    h1 = (h1 ^ (h1 >> 16)).wrapping_mul(2_246_822_507)
        ^ (h2 ^ (h2 >> 13)).wrapping_mul(3_266_489_909);
    h2 = (h2 ^ (h2 >> 16)).wrapping_mul(2_246_822_507)
        ^ (h1 ^ (h1 >> 13)).wrapping_mul(3_266_489_909);
    format!("{}{}", base36(h2), base36(h1))
}

fn base36(mut value: u32) -> String {
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    if value == 0 {
        return "0".to_owned();
    }
    let mut buf = [0u8; 8];
    let mut idx = buf.len();
    while value > 0 {
        idx -= 1;
        buf[idx] = DIGITS[(value % 36) as usize];
        value /= 36;
    }
    String::from_utf8(buf[idx..].to_vec()).expect("ASCII base36 digits")
}

fn is_valid_call_id(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= MAX_ID_LEN
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Maps non-Responses or overlong `call_id`s deterministically to valid
/// `[a-zA-Z0-9_-]` identifiers of at most 64 bytes while keeping valid IDs
/// unchanged and preserving 1:1 pairing between calls and outputs.
#[derive(Default)]
struct CallIdNormalizer {
    mapped: HashMap<String, String>,
    used: HashSet<String>,
}

impl CallIdNormalizer {
    fn normalize(&mut self, raw: &str) -> String {
        if let Some(existing) = self.mapped.get(raw) {
            return existing.clone();
        }
        let candidate = if is_valid_call_id(raw) && !self.used.contains(raw) {
            raw.to_owned()
        } else {
            let hash = short_hash(raw);
            let sanitized: String = raw
                .bytes()
                .map(|b| {
                    if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
                        b as char
                    } else {
                        '_'
                    }
                })
                .collect();
            let trimmed = sanitized.trim_end_matches('_');
            let mut attempt = 0u32;
            loop {
                let suffix = if attempt == 0 {
                    format!("_{hash}")
                } else {
                    format!("_{hash}_{attempt}")
                };
                let prefix_limit = MAX_ID_LEN.saturating_sub(suffix.len());
                let prefix = if trimmed.is_empty() {
                    "call"
                } else {
                    let end = trimmed.len().min(prefix_limit);
                    let cut = trimmed[..end].trim_end_matches('_');
                    if cut.is_empty() { "call" } else { cut }
                };
                let id = format!("{prefix}{suffix}");
                if !self.used.contains(&id) {
                    break id;
                }
                attempt += 1;
            }
        };
        self.used.insert(candidate.clone());
        self.mapped.insert(raw.to_owned(), candidate.clone());
        candidate
    }
}

fn normalize_function_item_id(same_model: bool, id: String) -> Option<String> {
    (same_model && id.starts_with("fc_") && id.len() <= MAX_ID_LEN).then_some(id)
}

fn normalize_message_id(id: String) -> String {
    if id.len() > MAX_ID_LEN {
        format!("msg_{}", short_hash(&id))
    } else {
        id
    }
}

fn invalid(reason: &'static str) -> ModelError {
    error::local_with_message(ModelErrorKind::InvalidRequest, reason)
}

pub(super) fn encode(
    model: &str,
    descriptor: &ModelDescriptor,
    request: &ModelRequest,
    websocket: bool,
    web_search: Option<bool>,
    prompt_cache_key: Option<&str>,
) -> Result<Vec<u8>, ModelError> {
    if !descriptor.supports_reasoning(request.reasoning()) {
        return Err(invalid(
            "model does not support the requested reasoning preference",
        ));
    }
    if !descriptor.supports_tools && !request.tools().is_empty() {
        return Err(invalid("model does not support tool calls"));
    }
    let mut call_ids = CallIdNormalizer::default();
    let mut input = Vec::new();
    for message in request.messages() {
        match message {
            ModelMessage::System(text) | ModelMessage::User(text) => {
                input.push(Input::Message(Message {
                    kind: "message",
                    role: if matches!(message, ModelMessage::System(_)) {
                        "system"
                    } else {
                        "user"
                    },
                    status: None,
                    id: None,
                    phase: None,
                    content: vec![Content::InputText { text }],
                }))
            }
            ModelMessage::Tool {
                tool_call_id,
                output,
                ..
            } => input.push(Input::Output(Output {
                kind: "function_call_output",
                call_id: call_ids.normalize(tool_call_id.as_str()),
                output: output.content().as_str(),
            })),
            ModelMessage::Assistant {
                parts,
                provider_replay,
            } => {
                if let Some(provider_replay) = provider_replay
                    && provider_replay.format() == replay::FORMAT
                    && let Ok(replay) = Replay::deserialize(provider_replay.payload())
                    && let Some(projected) = project(model, parts, replay, &mut call_ids)?
                {
                    input.extend(projected);
                    continue;
                }
                let start = input.len();
                for part in parts {
                    match part {
                        AssistantPart::Text(text) => input.push(output_text(Cow::Borrowed(text))),
                        AssistantPart::ToolCall(call) => {
                            input.push(Input::Call(call_input(call, None, &mut call_ids)?))
                        }
                        // A native reasoning item requires its original identity.
                        AssistantPart::Reasoning(_) => {}
                        AssistantPart::WebSearch(call) => {
                            input.push(output_text(Cow::Owned(history::web_search(call)?)))
                        }
                    }
                }
                if (!parts.is_empty() || provider_replay.is_some()) && input.len() == start {
                    input.push(output_text(Cow::Borrowed(history::OMITTED_REASONING)));
                }
            }
        }
    }
    let effort = match request.reasoning() {
        ReasoningPreference::Auto => None,
        ReasoningPreference::Disabled => Some("none"),
        ReasoningPreference::Low => Some("low"),
        ReasoningPreference::Medium => Some("medium"),
        ReasoningPreference::High => Some("high"),
        ReasoningPreference::XHigh => Some("xhigh"),
        ReasoningPreference::Max => Some("max"),
        ReasoningPreference::Ultra => Some("ultra"),
    };
    let summary = (request.reasoning() != ReasoningPreference::Disabled
        && descriptor
            .supported_reasoning
            .iter()
            .any(|p| !matches!(p, ReasoningPreference::Auto | ReasoningPreference::Disabled)))
    .then_some("auto");
    let mut include = vec!["reasoning.encrypted_content"];
    let mut tools: Vec<_> = request
        .tools()
        .iter()
        .map(|tool| {
            Tool::Function(Definition {
                kind: "function",
                name: tool.name().as_str(),
                description: tool.description().as_str(),
                parameters: tool.input_schema(),
                strict: false,
            })
        })
        .collect();
    if let Some(external_web_access) = web_search {
        include.push("web_search_call.action.sources");
        tools.push(Tool::WebSearch {
            kind: "web_search",
            external_web_access,
        });
    }
    let body = Request {
        model,
        input,
        event: websocket.then_some("response.create"),
        stream: (!websocket).then_some(true),
        store: false,
        truncation: "disabled",
        include,
        max_output_tokens: request
            .limits()
            .max_output_tokens()
            .map(|limit| limit.max(MIN_OUTPUT_TOKENS)),
        reasoning: (effort.is_some() || summary.is_some()).then_some(Reasoning { effort, summary }),
        prompt_cache_key,
        tools,
    };
    serde_json::to_vec(&body).map_err(|_| invalid("failed to serialize Responses API request"))
}

fn output_text(text: Cow<'_, str>) -> Input<'_> {
    Input::Message(Message {
        kind: "message",
        role: "assistant",
        status: Some("completed"),
        id: None,
        phase: None,
        content: vec![Content::OutputText {
            text,
            annotations: [],
        }],
    })
}

fn call_input<'a>(
    call: &'a ToolCall,
    id: Option<String>,
    call_ids: &mut CallIdNormalizer,
) -> Result<Call<'a>, ModelError> {
    Ok(Call {
        kind: "function_call",
        status: "completed",
        id,
        call_id: call_ids.normalize(call.tool_call_id().as_str()),
        name: call.name().as_str(),
        arguments: serde_json::to_string(call.arguments())
            .map_err(|_| invalid("failed to serialize tool call arguments"))?,
    })
}

/// Projects same-format v2 replay metadata onto Responses input items.
/// Returns `Ok(None)` to trigger safe portable canonical fallback when replay
/// metadata is incomplete or no longer matches the Runtime `parts`.
fn project<'a>(
    model: &str,
    parts: &'a [AssistantPart],
    replay: Replay,
    call_ids: &mut CallIdNormalizer,
) -> Result<Option<Vec<Input<'a>>>, ModelError> {
    if replay.status.as_deref() != Some("completed")
        || replay.incomplete_details.is_some()
        || replay.incomplete_tool_header.is_some()
    {
        return Ok(None);
    }
    let same_model = replay.model == model;
    if !same_model
        && parts
            .iter()
            .any(|part| matches!(part, AssistantPart::WebSearch(_)))
    {
        return Ok(None);
    }
    let mut calls = parts.iter().filter_map(AssistantPart::as_tool_call);
    let mut input = Vec::with_capacity(replay.items.len());
    for item in replay.items {
        match item {
            ReplayItem::Message { mut item } => {
                if item
                    .status
                    .as_deref()
                    .is_some_and(|status| status != "completed")
                {
                    return Ok(None);
                }
                if same_model {
                    item.id = normalize_message_id(item.id);
                } else {
                    item.id.clear();
                    item.phase = None;
                    item.encrypted_content = None;
                }
                input.push(Input::Native(item));
            }
            ReplayItem::FunctionCall { id, call_id, name } => {
                let Some(call) = calls.next() else {
                    return Ok(None);
                };
                if call.tool_call_id().as_str() != call_id || call.name().as_str() != name {
                    return Ok(None);
                }
                input.push(Input::Call(call_input(
                    call,
                    normalize_function_item_id(same_model, id),
                    call_ids,
                )?));
            }
            ReplayItem::Reasoning { mut item } => {
                if item.get("type").and_then(Value::as_str) != Some("reasoning")
                    || !item
                        .get("id")
                        .and_then(Value::as_str)
                        .is_some_and(wire::valid_id)
                    || item
                        .get("status")
                        .and_then(Value::as_str)
                        .is_some_and(|status| status != "completed")
                {
                    return Ok(None);
                }
                if same_model {
                    wire::strip_empty_encrypted_content(&mut item);
                    input.push(Input::NativeObject(item));
                }
            }
            ReplayItem::WebSearch { item } => {
                if same_model {
                    input.push(Input::Native(item));
                } else {
                    return Ok(None);
                }
            }
        }
    }
    if calls.next().is_some() {
        return Ok(None);
    }
    if input.is_empty() && !parts.is_empty() {
        return Ok(None);
    }
    Ok(Some(input))
}
