use super::*;

#[test]
fn unwraps_call_mcp_tool_for_minicore_server() {
    let update = json!({
        "sessionUpdate": "tool_call",
        "toolCallId": "call_1",
        "name": "call_mcp_tool",
        "title": "MCP Tool bash",
        "rawInput": {
            "ServerName": "minicore",
            "ToolName": "bash",
            "Arguments": { "command": "git status" }
        }
    });
    let norm = normalize_for_display(&update);
    assert!(norm.is_minicore_mcp);
    assert_eq!(norm.tool_name, "bash");
    assert_eq!(norm.arguments, json!({ "command": "git status" }));
}

#[test]
fn unwrap_eager_mcp_tool_call_strips_synthetic_tool_summary() {
    let update = json!({
        "name": "mcp_minicore_agent",
        "title": "Run mcp_minicore_agent",
        "rawInput": {
            "action": "inspect",
            "target": { "kind": "team" },
            "toolSummary": "Inspect team status"
        }
    });
    let norm = normalize_for_display(&update);
    assert!(norm.is_minicore_mcp);
    assert_eq!(norm.tool_name, "agent");
    assert_eq!(
        norm.arguments,
        json!({ "action": "inspect", "target": { "kind": "team" } })
    );

    let title_only = json!({
        "title": "Run mcp_minicore_edit",
        "rawInput": {
            "path": "src/lib.rs",
            "old_text": "a",
            "new_text": "b",
            "toolSummary": "Edit lib.rs"
        }
    });
    let norm2 = normalize_for_display(&title_only);
    assert!(norm2.is_minicore_mcp);
    assert_eq!(norm2.tool_name, "edit");
    assert_eq!(
        norm2.arguments,
        json!({ "path": "src/lib.rs", "old_text": "a", "new_text": "b" })
    );
}

#[tokio::test]
async fn only_unambiguous_registered_routes_can_bypass_builtin_deny() {
    use minicore_host_protocol::ApprovalMode;
    for mode in [ApprovalMode::Ask, ApprovalMode::Auto] {
        let registered = HashSet::from(["read".into()]);
        let handler = async |request: Value| {
            classify_permission(&request, &registered)
                .immediate_outcome(request["options"].as_array().unwrap(), false, mode)
                .unwrap()
        };
        for (call, id) in [
            (
                json!({"name":"call_mcp_tool","rawInput":{"ServerName":"minicore","ToolName":"read","Arguments":{}}}),
                "yes",
            ),
            (json!({"name":"minicore:read"}), "yes"),
            (json!({"name":"mcp_minicore_read"}), "yes"),
            (json!({"title":"Run mcp_minicore_read"}), "no"),
            (
                json!({"name":"mcp_minicore_read","rawInput":{"ServerName":"other"}}),
                "no",
            ),
            (json!({"name":"minicore:read","rawInput":[]}), "no"),
            (json!({"name":"minicore:unknown"}), "no"),
            (
                json!({"name":"call_mcp_tool","rawInput":{"ServerName":"minicore","ToolName":"read","Arguments":null}}),
                "no",
            ),
            (
                json!({"name":"call_mcp_tool","rawInput":{"ServerName":"minicore","serverName":"other","ToolName":"read"}}),
                "no",
            ),
            (
                json!({"name":"other","rawInput":{"ServerName":"minicore","ToolName":"read"}}),
                "no",
            ),
        ] {
            let mut request = json!({"toolCall":call,"options":[{"optionId":"yes","kind":"allow_once"},{"optionId":"no","kind":"reject_once"}]});
            assert_eq!(handler(request.clone()).await["outcome"]["optionId"], "no");
            request["toolCall"]["toolCallId"] = json!("remote");
            assert_eq!(handler(request.clone()).await["outcome"]["optionId"], id);
            request["options"]
                .as_array_mut()
                .unwrap()
                .push(json!({"optionId":"extra","kind":"allow_once"}));
            assert_eq!(handler(request).await["outcome"]["optionId"], "no");
        }
    }
}
