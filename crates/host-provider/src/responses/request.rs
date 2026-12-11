use minicore_host_runtime::model::{
    AssistantPart, ModelDescriptor, ModelError, ModelErrorKind, ModelMessage, ModelRequest,
    ReasoningPreference, ToolCall,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    replay::{self, Replay, ReplayItem},
    wire,
};
use crate::error;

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
    InputText { text: &'a str },
    OutputText { text: &'a str, annotations: [(); 0] },
}

#[derive(Serialize)]
struct Call<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    call_id: &'a str,
    name: &'a str,
    arguments: String,
}

#[derive(Serialize)]
struct Output<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    call_id: &'a str,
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
                call_id: tool_call_id.as_str(),
                output: output.content().as_str(),
            })),
            ModelMessage::Assistant {
                parts,
                provider_replay,
            } => {
                if let Some(provider_replay) = provider_replay {
                    if provider_replay.format() != replay::FORMAT {
                        return Err(invalid(
                            "incompatible provider replay format for Responses API",
                        ));
                    }
                    let replay = Replay::deserialize(provider_replay.payload())
                        .map_err(|_| invalid("corrupted Responses provider replay metadata"))?;
                    input.extend(project(model, parts, replay)?);
                    continue;
                }
                for part in parts {
                    match part {
                        AssistantPart::Text(text) => input.push(Input::Message(Message {
                            kind: "message",
                            role: "assistant",
                            status: Some("completed"),
                            id: None,
                            phase: None,
                            content: vec![Content::OutputText {
                                text,
                                annotations: [],
                            }],
                        })),
                        AssistantPart::ToolCall(call) => {
                            input.push(Input::Call(call_input(call, None)?))
                        }
                        // Native reasoning requires its actual item identity. Never
                        // discard it or manufacture a reasoning ID from display text.
                        AssistantPart::Reasoning(_) => {
                            return Err(invalid(
                                "Responses API cannot replay reasoning without native replay metadata",
                            ));
                        }
                        // Provider-hosted web search items replay natively via `provider_replay`.
                        AssistantPart::WebSearch(_) => {}
                    }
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
        max_output_tokens: request.limits().max_output_tokens(),
        reasoning: (effort.is_some() || summary.is_some()).then_some(Reasoning { effort, summary }),
        prompt_cache_key,
        tools,
    };
    serde_json::to_vec(&body).map_err(|_| invalid("failed to serialize Responses API request"))
}

fn call_input(call: &ToolCall, id: Option<String>) -> Result<Call<'_>, ModelError> {
    Ok(Call {
        kind: "function_call",
        status: "completed",
        id,
        call_id: call.tool_call_id().as_str(),
        name: call.name().as_str(),
        arguments: serde_json::to_string(call.arguments())
            .map_err(|_| invalid("failed to serialize tool call arguments"))?,
    })
}

fn project<'a>(
    model: &str,
    parts: &'a [AssistantPart],
    replay: Replay,
) -> Result<Vec<Input<'a>>, ModelError> {
    if replay.status.as_deref() != Some("completed")
        || replay.incomplete_details.is_some()
        || replay.incomplete_tool_header.is_some()
    {
        return Err(invalid("Responses replay is incomplete"));
    }
    let same_model = replay.model == model;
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
                    return Err(invalid("Responses replay message is incomplete"));
                }
                if !same_model {
                    item.id.clear();
                    item.phase = None;
                    item.encrypted_content = None;
                }
                input.push(Input::Native(item));
            }
            ReplayItem::FunctionCall { id, call_id, name } => {
                let call = calls
                    .next()
                    .ok_or_else(|| invalid("Responses replay function_call count mismatch"))?;
                if call.tool_call_id().as_str() != call_id || call.name().as_str() != name {
                    return Err(invalid("Responses replay function_call metadata mismatch"));
                }
                input.push(Input::Call(call_input(call, same_model.then_some(id))?));
            }
            ReplayItem::Reasoning { item } => {
                if item
                    .status
                    .as_deref()
                    .is_some_and(|status| status != "completed")
                {
                    return Err(invalid("Responses replay reasoning is incomplete"));
                }
                if same_model {
                    input.push(Input::Native(item));
                }
            }
            ReplayItem::WebSearch { item } => {
                if same_model {
                    input.push(Input::Native(item));
                }
            }
        }
    }
    if calls.next().is_some() {
        return Err(invalid("Responses replay function_call count mismatch"));
    }
    Ok(input)
}
