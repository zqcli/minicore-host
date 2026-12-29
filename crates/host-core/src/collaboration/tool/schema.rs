use super::action::MAX_WAIT_TIMEOUT_MS;
use minicore_host_runtime::tools::ToolSpec;
use serde_json::{Value, json};
use std::sync::LazyLock;

/// Shared by discovery and the bound Runtime ToolSet.
pub fn agent_tool_spec() -> ToolSpec {
    static SPEC: LazyLock<ToolSpec> = LazyLock::new(|| {
        ToolSpec::new(
        "agent".parse().expect("static tool name"),
        concat!(
            "Collaborate across Sessions by session_id or local alias. Sessions in the same workspace share files.\n",
            "- `create` opens a Session. Add `text` to delegate an initial task; provide necessary context, as caller history is not copied.\n",
            "- `delegate` assigns `text` to an existing `target`. Each task runs asynchronously for one Turn, with a separate result notification.\n",
            "- `send` delivers ordinary `text` without requesting a result. `steer` can wake a wait; `follow_up` queues for the next Turn.\n",
            "- `inspect` returns your overview, aliases and catalogs, or a specific Session's state and bounded history.\n",
            "- `wait` wakes on input, task settlement, a watched Session becoming idle or closed, or timeout. Settlement does not imply success.\n",
            "- `control` cancels only your own tasks or closes a permitted Session."
        ), schema(),
    ).expect("static agent declaration is valid")
    });
    SPEC.clone()
}

fn schema() -> Value {
    const ID: &str = "^[0123456789abcdefghjkmnpqrstvwxyz]{20}$";
    json!({
        "type":"object", "additionalProperties":false, "required":["action"],
        "properties": {
            "action":{"type":"string", "enum":["create","delegate","send","inspect","wait","control"]},
            "alias":{"type":"string", "minLength":1, "maxLength":60, "pattern":"^[A-Za-z0-9][A-Za-z0-9._-]{0,59}$", "description":"Optional caller-local name to bind on create or delegate. Cannot be a Session ID, self, parent, children or overview."},
            "target":{"type":"string", "minLength":1, "description":"Session ID or local alias. Required for delegate, send and control. Send also accepts parent or children; cancel accepts children. Inspect also accepts overview (default), self or parent."},
            "text":{"type":"string", "minLength":1, "description":"Nonblank task for create (optional) or delegate (required); message body for send (required)."},
            "agent":{"type":"string", "minLength":1, "maxLength":128, "pattern":"^\\S+$", "description":"Configured agent key or ID (create only, defaults to caller's agent)."},
            "model":{"type":"string", "minLength":1, "maxLength":256, "pattern":"^[A-Za-z0-9_.:/-]+$", "description":"Model from available_models. Session default on create; one Turn override on delegate."},
            "reasoning":{"type":"string", "enum":["auto","disabled","low","medium","high","xhigh","max","ultra"], "description":"Reasoning preference for create, or one Turn on delegate."},
            "workspace":{"type":"string", "minLength":1, "description":"Directory override for create; otherwise inherits caller workspace."},
            "instructions":{"type":"string", "description":"Append to agent instructions on create."},
            "mode":{"type":"string", "enum":["memory","persistent","steer","follow_up"], "description":"Create: memory (default) or persistent. Send: steer (default) or follow_up."},
            "allow_delegation":{"type":"boolean", "description":"Permit subdelegation for this task within depth limits. Only delegate or create with text; defaults to false."},
            "in_reply_to":{"type":"string", "pattern":ID, "description":"Message being answered on send; not allowed for children."},
            "cursor":{"type":"string", "minLength":1, "description":"History cursor for inspect on a specific Session."},
            "limit":{"type":"integer", "minimum":1, "description":"History page size for inspect on a specific Session; defaults to 6."},
            "targets":{"type":"array", "minItems":1, "items":{"type":"string", "minLength":1}, "description":"Wait for current tasks at these Session IDs or aliases; if none at a target, watch it for idle or closed. Omit to watch all your active tasks. Exclude yourself."},
            "timeout_ms":{"type":"integer", "minimum":0, "maximum":MAX_WAIT_TIMEOUT_MS, "description":"Wait timeout in milliseconds (default 120000)."},
            "command":{"type":"string", "enum":["cancel","close"], "description":"Control only. Cancel your delegations to target, or close a memory Session or a persistent Session you created."},
            "task_message_id":{"type":"string", "pattern":ID, "description":"Only for control cancel on one target; restrict cancellation to one task."}
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn flat(value: &Value) {
        match value {
            Value::Object(map) => {
                for key in ["oneOf", "anyOf", "allOf", "$defs", "$ref"] {
                    assert!(!map.contains_key(key));
                }
                map.values().for_each(flat);
            }
            Value::Array(items) => items.iter().for_each(flat),
            _ => (),
        }
    }
    #[test]
    fn flat_six_action_declaration() {
        let spec = agent_tool_spec();
        let schema = spec.input_schema();
        flat(schema);
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["required"], json!(["action"]));
        assert_eq!(schema["additionalProperties"], false);
        let fields = &schema["properties"];
        assert_eq!(
            fields["action"]["enum"],
            json!(["create", "delegate", "send", "inspect", "wait", "control"])
        );
        assert_eq!(fields["timeout_ms"]["maximum"], 120000);
        assert_eq!(
            fields["alias"]["pattern"],
            "^[A-Za-z0-9][A-Za-z0-9._-]{0,59}$"
        );
        for name in ["member", "members", "scope", "keep_inbox"] {
            assert!(fields.get(name).is_none());
        }
    }
}
