use minicore_host_runtime::tools::ToolSpec;
use serde_json::{Value, json};
use std::sync::LazyLock;

/// One declaration is reused for discovery and the selected Runtime ToolSet.
pub fn agent_tool_spec() -> ToolSpec {
    static SPEC: LazyLock<ToolSpec> = LazyLock::new(|| {
        ToolSpec::new(
            "agent".parse().expect("static tool name"),
            concat!(
                "Collaborate with delegated agents. Members share filesystem changes and delegation capacity.\n",
                "- `create` accepts a task asynchronously. Provide `member` and `text` with the necessary context: a new child has its own instructions and no parent history. Only its final reply is automatically delivered to its direct parent.\n",
                "- `send` delivers `text` to a target. `steer` can wake a wait; `follow_up` queues for the next Turn. Idle members retain context. A reused handle addresses the current member.\n",
                "- `inspect` returns live team state, capacity and catalogs, or a specific Session's status and bounded history. Check `can_send` when resuming work.\n",
                "- `wait` wakes on settlement, new steer input or timeout. Settlement alone does not imply success.\n",
                "- `control` cancels a Turn or closes a member or scope."
            ),
            schema(),
        )
        .expect("static agent tool declaration is valid")
    });
    SPEC.clone()
}

fn schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["action"],
        "properties": {
            "action": {
                "type": "string",
                "enum": ["create", "send", "inspect", "wait", "control"],
                "description": "Delegation action to perform."
            },
            "member": {
                "type": "string",
                "minLength": 1,
                "maxLength": 60,
                "pattern": "^[A-Za-z0-9][A-Za-z0-9._-]{0,59}$",
                "description": "Team member handle (`[A-Za-z0-9._-]`; excludes reserved target names `parent`, `children`, `team`, `self`, `member`, `root`). Required on `create` and `control` (`cancel`, or `close` without `scope:true`); also usable on `send` and `inspect`."
            },
            "text": {
                "type": "string",
                "description": "Nonblank task prompt on `create`, or message body on `send`."
            },
            "agent": {
                "type": "string",
                "minLength": 1,
                "maxLength": 128,
                "pattern": "^\\S+$",
                "description": "Configured agent key or ID from `inspect(target=\"team\").available_agents` (`create` only; defaults to caller's agent)."
            },
            "model": {
                "type": "string",
                "minLength": 1,
                "maxLength": 256,
                "pattern": "^[A-Za-z0-9_.:/-]+$",
                "description": "Model identifier override from `available_models` (`create` only)."
            },
            "reasoning": {
                "type": "string",
                "enum": ["auto", "disabled", "low", "medium", "high", "xhigh", "max", "ultra"],
                "description": "Reasoning effort override (`create` only)."
            },
            "instructions": {
                "type": "string",
                "description": "Additional instructions appended after the target agent's base instructions (`create` only)."
            },
            "workspace": {
                "type": "string",
                "minLength": 1,
                "description": "Workspace directory path override (`create` only; inherits caller workspace when omitted)."
            },
            "mode": {
                "type": "string",
                "enum": ["persistent", "memory", "steer", "follow_up"],
                "description": "On `create`: storage lifecycle (`memory` default or `persistent`). On `send`: delivery mode (`steer` default or `follow_up`)."
            },
            "allow_delegation": {
                "type": "boolean",
                "default": false,
                "description": "On `create`: grant sub-delegation permission (only root may set `true`; defaults to `false`)."
            },
            "target": {
                "type": "string",
                "minLength": 1,
                "description": "On `send`: `\"parent\"`, `\"children\"`, or a member handle. On `inspect`: `\"team\"` (default), `\"parent\"`, `\"self\"`, or a member handle."
            },
            "in_reply_to": {
                "type": "string",
                "pattern": "^[0123456789abcdefghjkmnpqrstvwxyz]{20}$",
                "description": "Optional message ID being answered (`send` only, non-broadcast)."
            },
            "cursor": {
                "type": "string",
                "description": "Optional history pagination cursor (`inspect` on `self`, `parent`, or `member`)."
            },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "description": "Maximum history items returned (`inspect` on `self`, `parent`, or `member`; defaults to 6)."
            },
            "members": {
                "type": "array",
                "minItems": 1,
                "items": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": 60,
                    "pattern": "^[A-Za-z0-9][A-Za-z0-9._-]{0,59}$"
                },
                "description": "Member handles to watch for settlement (`wait` only; exclude yourself). Without `members`, the root watches the entire scope and delegated members wait only for input. Incoming steer input can wake either."
            },
            "timeout_ms": {
                "type": "integer",
                "minimum": 0,
                "maximum": 120000,
                "description": "Maximum wait duration in milliseconds (`wait` only; default and max `120000`)."
            },
            "command": {
                "type": "string",
                "enum": ["cancel", "close"],
                "description": "Control command (`control` only): `\"cancel\"` aborts a member's active turn; `\"close\"` shuts down a member or entire scope."
            },
            "keep_inbox": {
                "type": "boolean",
                "default": false,
                "description": "On `control` with `command:\"cancel\"`: preserve queued inbox messages instead of discarding them."
            },
            "scope": {
                "type": "boolean",
                "default": false,
                "description": "On `control` with `command:\"close\"`: set `true` on root to close the current team, not the root session. The root can continue and create a new team."
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::agent_tool_spec;
    use serde_json::Value;

    fn assert_no_combinators_or_defs(value: &Value) {
        match value {
            Value::Object(map) => {
                for forbidden in ["oneOf", "anyOf", "allOf", "$defs", "$ref"] {
                    assert!(
                        !map.contains_key(forbidden),
                        "flat agent tool schema must not contain `{forbidden}`"
                    );
                }
                for child in map.values() {
                    assert_no_combinators_or_defs(child);
                }
            }
            Value::Array(items) => {
                for child in items {
                    assert_no_combinators_or_defs(child);
                }
            }
            _ => {}
        }
    }

    #[test]
    fn agent_schema_is_a_flat_single_object() {
        let spec = agent_tool_spec();
        let schema = spec.input_schema();
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["additionalProperties"], false);
        assert_eq!(schema["required"], serde_json::json!(["action"]));
        assert!(schema["properties"].is_object());
        assert_no_combinators_or_defs(schema);
    }
}
