//! ACP tool-call unwrapping and `session/request_permission` handling.

use minicore_ext_acp::{AcpPermissionDecision, MINICORE_MCP_SERVER_NAME, NormalizedToolCall};
use serde_json::{Value, json};
use std::collections::HashSet;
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
pub(super) fn classify_permission(
    request: &Value,
    registered: &HashSet<String>,
) -> AcpPermissionDecision {
    if request["toolCall"]["toolCallId"]
        .as_str()
        .is_some_and(|id| id.starts_with("interaction_"))
    {
        AcpPermissionDecision::Cancel
    } else if is_host_tool(request, registered) {
        AcpPermissionDecision::HostTool
    } else {
        AcpPermissionDecision::BuiltinTool
    }
}

fn is_host_tool(request: &Value, registered: &HashSet<String>) -> bool {
    let call = &request["toolCall"];
    if call["toolCallId"]
        .as_str()
        .is_none_or(|id| id.trim().is_empty())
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

#[cfg(test)]
#[path = "permissions_tests.rs"]
mod tests;
