//! ACP tool-call unwrapping and `session/request_permission` handling.

use super::{mcp::MINICORE_MCP_SERVER_NAME, protocol::PermissionHandler};
use crate::acp::BuiltinToolsPolicy;
use crate::{ApprovalRisk, ExternalAgentTurnSink};
use minicore_host_protocol::ApprovalMode;
use serde_json::{Value, json};
use std::{collections::HashSet, sync::Arc};
use tokio_util::sync::CancellationToken;

/// Normalized tool identity extracted from an ACP `tool_call` / `tool_call_update`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NormalizedToolCall {
    pub tool_name: String,
    pub arguments: Value,
    pub is_minicore_mcp: bool,
}

/// Unwraps AGY's MCP tool call wrappers (`call_mcp_tool` with
/// `ServerName == "minicore"` or direct `mcp_minicore_<tool>`) into MiniCore's
/// canonical tool name and argument object.
pub fn normalize_for_display(update: &Value) -> NormalizedToolCall {
    let raw_name = update
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let title = update
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let raw_input = update
        .get("rawInput")
        .or_else(|| update.get("args"))
        .cloned()
        .unwrap_or(Value::Null);

    // Case 1: AGY `call_mcp_tool` proxy payload (`ServerName: "minicore"`, `ToolName`, `Arguments`),
    // regardless of whether ACP populated `name: "call_mcp_tool"` or a formatted `title`.
    if let Some(obj) = raw_input.as_object() {
        let server = obj
            .get("ServerName")
            .or_else(|| obj.get("serverName"))
            .or_else(|| obj.get("server_name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let tool = obj
            .get("ToolName")
            .or_else(|| obj.get("toolName"))
            .or_else(|| obj.get("tool_name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if server == MINICORE_MCP_SERVER_NAME && !tool.is_empty() {
            let args = obj
                .get("Arguments")
                .or_else(|| obj.get("arguments"))
                .cloned()
                .filter(Value::is_object)
                .unwrap_or_else(|| json!({}));
            return NormalizedToolCall {
                tool_name: sanitize_tool_name(tool),
                arguments: args,
                is_minicore_mcp: true,
            };
        }
    }

    // Case 2: Direct MCP tool declaration (`mcp_minicore_<tool>`, `minicore:<tool>`,
    // or `Run mcp_minicore_<tool>`).
    let mcp_prefix = format!("mcp_{MINICORE_MCP_SERVER_NAME}_");
    let colon_prefix = format!("{MINICORE_MCP_SERVER_NAME}:");
    if let Some(stripped) = raw_name
        .strip_prefix(&mcp_prefix)
        .or_else(|| raw_name.strip_prefix(&colon_prefix))
        && !stripped.is_empty()
    {
        return NormalizedToolCall {
            tool_name: sanitize_tool_name(stripped),
            arguments: normalize_arguments(raw_input),
            is_minicore_mcp: true,
        };
    }
    let title_prefix = format!("Run {mcp_prefix}");
    if let Some(rest) = title
        .strip_prefix(&title_prefix)
        .or_else(|| title.strip_prefix(&colon_prefix))
    {
        let stripped = rest.trim_end_matches('?').trim();
        if !stripped.is_empty() {
            return NormalizedToolCall {
                tool_name: sanitize_tool_name(stripped),
                arguments: normalize_arguments(raw_input),
                is_minicore_mcp: true,
            };
        }
    }

    // Case 3: Native AGY tool (fallback when `builtin_tools == allow` or proxy error).
    let fallback_name = if !raw_name.is_empty() {
        raw_name
    } else if !title.is_empty() {
        title
    } else {
        "acp_tool"
    };
    NormalizedToolCall {
        tool_name: sanitize_tool_name(fallback_name),
        arguments: normalize_arguments(raw_input),
        is_minicore_mcp: false,
    }
}

// This route only lets the peer reach the MCP server. The Host decides there.
fn classify_permission(request: &Value, registered: &HashSet<String>) -> bool {
    let call = &request["toolCall"];
    if call["toolCallId"]
        .as_str()
        .is_none_or(|id| id.trim().is_empty())
        || request["options"]
            .as_array()
            .and_then(|options| once_option(options, "allow_once"))
            .is_none()
    {
        return false;
    }
    let Some(raw) = call["name"].as_str() else {
        return false;
    };
    let input = call.get("rawInput").or_else(|| call.get("args"));
    if input.is_some_and(|v| !v.is_object())
        || (call.get("rawInput").is_some() && call.get("args").is_some())
    {
        return false;
    }
    let input = input.unwrap_or(&Value::Null);
    let name = if raw == "call_mcp_tool" {
        if input["ServerName"] != MINICORE_MCP_SERVER_NAME
            || ["Arguments", "arguments"]
                .iter()
                .any(|key| input.get(*key).is_some_and(|a| !a.is_object()))
        {
            return false;
        }
        input["ToolName"].as_str()
    } else {
        raw.strip_prefix("mcp_minicore_")
            .or_else(|| raw.strip_prefix("minicore:"))
    };
    let Some(name) = name.filter(|name| registered.contains(*name)) else {
        return false;
    };
    [request, call, input].iter().all(|v| {
        ["ServerName", "serverName", "server_name"]
            .iter()
            .all(|key| {
                v.get(*key)
                    .is_none_or(|server| server == MINICORE_MCP_SERVER_NAME)
            })
            && ["ToolName", "toolName", "tool_name"]
                .iter()
                .all(|key| v.get(*key).is_none_or(|tool| tool == name))
    })
}

fn once_option<'a>(options: &'a [Value], kind: &str) -> Option<&'a str> {
    let mut matches = options.iter().filter(|o| o["kind"] == kind);
    let id = matches.next()?["optionId"].as_str()?;
    (!id.trim().is_empty()
        && matches.next().is_none()
        && options.iter().filter(|o| o["optionId"] == id).count() == 1)
        .then_some(id)
}

fn normalize_arguments(value: Value) -> Value {
    match value {
        Value::Object(mut map) => {
            // AGY injects a synthetic `toolSummary` field into eager MCP tool
            // calls and strips it before forwarding to `tools/call`. Remove it
            // here to keep display payloads concise.
            map.remove("toolSummary");
            Value::Object(map)
        }
        Value::Null => json!({}),
        other => json!({ "input": other }),
    }
}

fn sanitize_tool_name(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(64));
    for ch in raw.chars() {
        if out.len() >= 64 {
            break;
        }
        if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-') {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        "acp_tool".to_owned()
    } else {
        out
    }
}

pub(super) fn build_permission_handler(
    approval: ApprovalMode,
    builtin_tools: BuiltinToolsPolicy,
    sink: Arc<dyn ExternalAgentTurnSink>,
    cancellation: CancellationToken,
    registered: Arc<HashSet<String>>,
) -> PermissionHandler {
    Arc::new(move |params: Value| {
        let is_minicore = classify_permission(&params, &registered);
        let sink = Arc::clone(&sink);
        let cancellation = cancellation.clone();
        Box::pin(async move {
            let call_id = params
                .pointer("/toolCall/toolCallId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            // Interactive user questions share `session/request_permission` in AGY;
            // never blindly auto-approve them as tool permissions.
            if cancellation.is_cancelled() || call_id.starts_with("interaction_") {
                return json!({ "outcome": { "outcome": "cancelled" } });
            }

            let options = params
                .get("options")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or_default();

            if is_minicore {
                return pick_permission_outcome(options, true);
            }
            if builtin_tools == BuiltinToolsPolicy::Deny {
                return pick_permission_outcome(options, false);
            }

            match approval {
                ApprovalMode::Auto => pick_permission_outcome(options, true),
                ApprovalMode::Ask => {
                    let tool_name = params
                        .pointer("/toolCall/name")
                        .and_then(Value::as_str)
                        .unwrap_or("acp_tool");
                    let title = params
                        .pointer("/toolCall/title")
                        .and_then(Value::as_str)
                        .unwrap_or(tool_name);
                    let prompt = format!("Allow Antigravity action `{tool_name}`: {title}?");
                    let approved = sink
                        .request_approval(&call_id, tool_name, prompt, ApprovalRisk::Medium)
                        .await
                        .unwrap_or(false);
                    if cancellation.is_cancelled() {
                        json!({ "outcome": { "outcome": "cancelled" } })
                    } else {
                        pick_permission_outcome(options, approved)
                    }
                }
            }
        })
    })
}

fn pick_permission_outcome(options: &[Value], allow: bool) -> Value {
    // Host approves or rejects this invocation only. Never upgrade that decision
    // to a persistent rule based on option ordering or opaque option IDs.
    let kind = if allow { "allow_once" } else { "reject_once" };
    let option_id = once_option(options, kind);
    if let Some(option_id) = option_id {
        json!({ "outcome": { "outcome": "selected", "optionId": option_id } })
    } else {
        json!({ "outcome": { "outcome": "cancelled" } })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permission_decisions_choose_only_single_invocation_options() {
        let options = vec![
            json!({"kind": "allow_always", "optionId": "persist-allow"}),
            json!({"kind": "reject_always", "optionId": "persist-reject"}),
            json!({"kind": "allow_once", "optionId": "this-allow"}),
            json!({"kind": "reject_once", "optionId": "this-reject"}),
        ];
        for (allow, id) in [(true, "this-allow"), (false, "this-reject")] {
            assert_eq!(
                pick_permission_outcome(&options, allow),
                json!({"outcome": {"outcome": "selected", "optionId": id}}),
            );
            for untrusted in [
                options[..2].to_vec(),
                vec![json!({"kind": "custom", "optionId": "allow_once"})],
                vec![json!({"kind": "allow_once"})],
                Vec::new(),
            ] {
                assert_eq!(
                    pick_permission_outcome(&untrusted, allow),
                    json!({"outcome": {"outcome": "cancelled"}}),
                );
            }
        }
    }
}
