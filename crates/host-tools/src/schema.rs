use minicore_host_runtime::tools::ToolSpec;
use serde_json::{Map, Value, json};
use std::sync::LazyLock;

/// One declaration is reused for discovery and the selected Runtime ToolSet.
pub fn agent_tool_spec() -> ToolSpec {
    static SPEC: LazyLock<ToolSpec> = LazyLock::new(|| {
        ToolSpec::new(
            "agent".parse().expect("static tool name"),
            concat!(
                "Manage Agents and Sessions with `create`, `send`, `inspect`, `wait`, `update`, and `control`.\n\n",
                "Mechanics:\n",
                "- Async & fresh context: delegated `create` returns acceptance immediately. Each child starts fresh with only its config/role plus your `text` (and appended `settings.instructions`), not your conversation history.\n",
                "- Inheritance & workspace: omitting `agent` clones your Agent (model, reasoning, `web_search`, approval, workspace); passing `agent` selects a blueprint from `available_agents`; `settings` overrides per-field. Members sharing a workspace see each other's disk edits immediately.\n",
                "- Lifecycle & handoff: active -> `idle` (keeps full history; `can_send:true`) -> `closed`/`released`. When a child finishes with an empty queue, Host hands off ONLY its final Assistant reply to its direct parent (never automatically upward; late settlements arrive in a subsequent Turn).\n",
                "- Sub-delegation & capacity: only root can set `allow_delegation:true` (default `false`); all active members share one `delegation_capacity` limit (`inspect(team)`).\n\n",
                "Dispatch patterns (choose or combine freely; state each child's role, scope, and reporting expectation in `text` or `settings.instructions`):\n",
                "- Orchestrator + Parallel Workers: Parent acts as coordinator—splits work into non-overlapping slices, dispatches multiple `create` calls concurrently, and calls `wait` to gather results before synthesizing or scheduling next steps. Children act as independent executors—work without asking parent unless blocked, and report once in their final Assistant reply.\n",
                "- Co-working + Background Sidecars: Parent acts as an active worker—keeps its own non-overlapping slice locally, dispatches async child(ren) for separate tasks, continues working alongside them, and calls `wait` only when ready to integrate. Children act as autonomous sidecars—run quietly in the background without interrupting parent unless blocked, and report once in their final Assistant reply.\n",
                "- Interactive Collaboration: Parent acts as decision-maker/guide—dispatches child(ren), stays responsive via `wait` (waking on `input_available`), and answers or steers mid-run via `send`. Children act as interactive collaborators—send questions, checkpoints, or intermediate findings mid-run via `send(target:{kind:\"parent\"})` when parent input is needed, then deliver the complete result in their final Assistant reply.\n",
                "- Staged Pipeline / Review Loop: Parent acts as stage driver—dispatches stage 1, calls `wait`, passes outputs into stage 2 (new `create` for a fresh-context reviewer/next stage, or `send` to reuse an `idle` member with retained context). Children act as stage specialists—focus only on their stage, do not ask parent unless blocked, and report once in their final Assistant reply.\n",
                "- Peer Collaboration: Parent acts as facilitator—spawns named `member`s with each other's handles, lets them coordinate, and waits for final outputs (intervening on escalations). Children act as collaborating peers—message teammates mid-run via `send(target:{kind:\"member\",member})`, message `{kind:\"parent\"}` only when escalating, and each reports its outcome once in its final Assistant reply.\n",
                "- Hierarchical Sub-Team: Parent (root) acts as sponsor—grants `allow_delegation:true` to a lead child and either waits or works on non-overlapping tasks. The lead child acts as sub-coordinator—spawns, directs, and waits for its own sub-workers within shared capacity, then reports one consolidated result in its final Assistant reply to root.\n\n",
                "Actions:\n",
                "- `create`: nonblank `text` starts a delegated child Session (defaults: your Agent, `memory` mode) and requires a unique short `member` handle (`[A-Za-z0-9._-]`). Explicit `resource:\"session\"` without `text` creates an empty non-delegated Session (omit `member`). `resource:\"agent\"` requires `name` and `mode` (optional `from_agent`, `settings`, `text`).\n",
                "- `send`: targets `{kind:\"parent\"}`, `{kind:\"member\",member}` (parent -> idle open member starts a new delegation; peer sends are ordinary messages), `{kind:\"children\"}` (broadcast to active direct children), or `{kind:\"session\",agent_id,session_id}` (`delegate:true` requires `member`). Optional `in_reply_to` (non-broadcast). `mode:\"steer\"` (default: next-step / wakes `wait` / starts Turn if idle) or `mode:\"follow_up\"` (next Turn; does not wake current `wait`).\n",
                "- `inspect`: omit target for self; `{kind:\"team\"}` returns a live snapshot of all scope members, `delegation_capacity`, `available_agents`, and `available_models`; also supports `{kind:\"parent\"}`, `{kind:\"member\",member}`, and explicit IDs (`agent`, `session`, `turn`, `toolcall`) with optional `include_output:true` and `history_page`.\n",
                "- `wait`: blocks without consuming input; wakes on consumable `steer` (`input_available`), watched member settlement (`all_settled`; inspect `children.members` outcomes—settlement does not imply success), or timeout (default/max `120000`ms). Omit `members` for input (and active delegations when root), or pass `members:[...]` (never self).\n",
                "- `update`: modifies an existing Agent or Session (`resource`, `target`, `changes`).\n",
                "- `control`: `cancel_turn`, `cancel_session`, `close_session` (target `{member}` or `{agent_id,session_id}`), or `close_scope` (root)."
            ),
            schema(),
        )
        .expect("static agent tool declaration is valid")
    });
    SPEC.clone()
}
fn object(properties: Value, required: &[&str]) -> Value {
    json!({"type":"object", "properties":properties, "required":required, "additionalProperties":false})
}
fn reference(name: &str) -> Value {
    json!({"$ref":format!("#/$defs/{name}")})
}
fn branch(action: &str, extra: Value, required: &[&str]) -> Value {
    let mut properties = extra.as_object().expect("static object").clone();
    properties.insert("action".into(), json!({"const":action}));
    let mut required_fields = vec!["action"];
    required_fields.extend_from_slice(required);
    object(Value::Object(properties), &required_fields)
}
fn delegation_fields(mut branch: Value, startup: Value) -> Value {
    branch["properties"]["allow_delegation"] = json!({
        "type":"boolean", "description":"Only a root can set true on a new delegation. Defaults to false."
    });
    branch["allOf"] = json!([
        {"if":{"required":["allow_delegation"]},"then":startup}
    ]);
    branch
}
fn schema() -> Value {
    let id = json!({"type":"string","pattern":"^[0123456789abcdefghjkmnpqrstvwxyz]{20}$"});
    let member_name = json!({
        "type":"string",
        "minLength":1,
        "maxLength":60,
        "pattern":"^[A-Za-z0-9][A-Za-z0-9._-]{0,59}$"
    });
    let agent_selector = json!({
        "type":"string",
        "minLength":1,
        "maxLength":128,
        "pattern":"^\\S+$"
    });
    let text = json!({"type":"string"});
    let boolean = json!({"type":"boolean","default":false});
    let agent = object(
        json!({"host_id":id,"agent_id":id}),
        &["host_id", "agent_id"],
    );
    let session = object(
        json!({"agent_id":id,"session_id":id}),
        &["agent_id", "session_id"],
    );
    let session_selector = json!({
        "oneOf":[
            object(json!({"member":reference("member_name")}), &["member"]),
            reference("session_ref")
        ]
    });
    let role = object(
        json!({"name":{"type":"string","minLength":1},"description":text,"instructions":text}),
        &["name", "description"],
    );
    let compaction = object(
        json!({"enabled":{"type":"boolean"},"trigger_percent":{"type":"integer","minimum":1,"maximum":100},"target_percent":{"type":"integer","minimum":1,"maximum":99}}),
        &[],
    );
    let positive = json!({"type":"integer","minimum":1});
    let execution = object(
        json!({"approval":{"enum":["auto","ask"],"default":"ask"},"model_timeout_ms":{"type":"integer","minimum":1,"maximum":86400000},"tool_timeout_ms":positive,"model_retry_base_delay_ms":{"type":"integer","minimum":1,"maximum":30000},"compaction":compaction}),
        &[],
    );
    let settings_properties = json!({
        "role":role,
        "instructions":text,
        "model":{"type":"string","minLength":1,"maxLength":256,"pattern":"^[A-Za-z0-9_.:/-]+$"},
        "reasoning":{"enum":["auto","disabled","low","medium","high","xhigh","max","ultra"]},
        "web_search":{"enum":["live","cached","off"]},
        "tools":{"type":"array","items":object(json!({"name":{"type":"string","minLength":1}}), &["name"])},
        "workspace":{"anyOf":[{"type":"null"},object(json!({"path":{"type":"string","minLength":1}}), &["path"])]},
        "execution":execution
    });
    let mut agent_changes = settings_properties.clone();
    agent_changes["name"] = json!({"type":"string","minLength":1});
    let mut agent_changes = object(agent_changes, &[]);
    agent_changes["minProperties"] = json!(1);
    let mut session_changes = settings_properties.clone();
    session_changes["title"] = json!({"type":["string","null"],"minLength":1});
    let mut session_changes = object(session_changes, &[]);
    session_changes["minProperties"] = json!(1);
    let target = |kind: &str, fields: &[&str]| {
        let mut properties = Map::new();
        properties.insert("kind".into(), json!({"const":kind}));
        for field in fields {
            properties.insert(
                (*field).into(),
                if *field == "tool_call_id" {
                    text.clone()
                } else if *field == "member" {
                    reference("member_name")
                } else {
                    id.clone()
                },
            );
        }
        let mut required = vec!["kind"];
        required.extend_from_slice(fields);
        object(Value::Object(properties), &required)
    };
    let message_target = json!({
        "oneOf":[
            target("parent", &[]),
            target("member", &["member"]),
            target("children", &[]),
            target("session", &["agent_id","session_id"])
        ]
    });
    let create_agent_task =
        json!({"required":["text"],"properties":{"text":{"type":"string","pattern":"\\S"}}});
    let create_session_task = json!({
        "required":["member","text"],
        "properties":{"text":{"type":"string","pattern":"\\S"}}
    });
    let delegate_true = json!({"required":["delegate"],"properties":{"delegate":{"const":true}}});
    let mut alternatives = vec![
        delegation_fields(
            branch(
                "create",
                json!({
                    "resource":{"const":"agent"},
                    "name":{"type":"string","minLength":1},
                    "member":reference("member_name"),
                    "mode":reference("mode"),
                    "from_agent":agent_selector,
                    "settings":reference("settings"),
                    "text":text
                }),
                &["resource", "name", "mode"],
            ),
            create_agent_task.clone(),
        ),
        delegation_fields(
            branch(
                "create",
                json!({
                    "resource":{"const":"session","default":"session"},
                    "agent":agent_selector,
                    "member":reference("member_name"),
                    "mode":reference("mode"),
                    "settings":reference("settings"),
                    "text":text
                }),
                &[],
            ),
            create_session_task.clone(),
        ),
        delegation_fields(
            branch(
                "send",
                json!({
                    "target":message_target,
                    "text":text,
                    "mode":{"enum":["steer","follow_up"],"default":"steer"},
                    "delegate":boolean,
                    "member":reference("member_name"),
                    "in_reply_to":id
                }),
                &["target", "text"],
            ),
            delegate_true.clone(),
        ),
        branch(
            "wait",
            json!({
                "timeout_ms":{"type":"integer","minimum":0,"maximum":120000},
                "members":{"type":"array","minItems":1,"items":reference("member_name")}
            }),
            &[],
        ),
        branch(
            "update",
            json!({"resource":{"const":"agent"},"target":reference("agent_ref"),"changes":agent_changes}),
            &["resource", "target", "changes"],
        ),
        branch(
            "update",
            json!({"resource":{"const":"session"},"target":reference("session_ref"),"changes":session_changes}),
            &["resource", "target", "changes"],
        ),
        branch(
            "control",
            json!({"operation":{"const":"cancel_turn"},"target":reference("session_selector"),"turn_id":id,"keep_inbox":boolean}),
            &["operation", "target", "turn_id"],
        ),
        branch(
            "control",
            json!({"operation":{"const":"cancel_session"},"target":reference("session_selector"),"keep_inbox":boolean}),
            &["operation", "target"],
        ),
        branch(
            "control",
            json!({"operation":{"const":"close_session"},"target":reference("session_selector")}),
            &["operation", "target"],
        ),
        branch(
            "control",
            json!({"operation":{"const":"close_scope"}}),
            &["operation"],
        ),
    ];
    // Each inspect branch exposes only the flags which apply to its target.
    for (kind, fields, config, output) in [
        ("parent", vec![], true, true),
        ("member", vec!["member"], true, true),
        ("team", vec![], false, false),
        ("agent", vec!["host_id", "agent_id"], true, false),
        ("session", vec!["agent_id", "session_id"], true, true),
        (
            "turn",
            vec!["agent_id", "session_id", "turn_id"],
            false,
            true,
        ),
        (
            "toolcall",
            vec!["agent_id", "session_id", "turn_id", "tool_call_id"],
            false,
            true,
        ),
    ] {
        let mut properties = json!({"target":target(kind, &fields)});
        properties["include_config"] = if config {
            boolean.clone()
        } else {
            json!({"const":false})
        };
        properties["include_output"] = if output {
            boolean.clone()
        } else {
            json!({"const":false})
        };
        let mut rules = Vec::new();
        if matches!(kind, "session" | "parent" | "member") {
            properties["history_page"] = reference("history_page");
            rules.push(json!({"if":{"required":["history_page"]},"then":{"required":["include_output"],"properties":{"include_output":{"const":true}}}}));
        }
        if kind == "turn" || kind == "toolcall" {
            properties["output_range"] = reference("output_range");
            rules.push(json!({"if":{"required":["output_range"]},"then":{"required":["include_output"],"properties":{"include_output":{"const":true}}}}));
        }
        if kind == "turn" {
            properties["response_index"] = json!({"type":"integer","minimum":0});
            rules.push(
                json!({"if":{"required":["output_range"]},"then":{"required":["response_index"]}}),
            );
            rules.push(
                json!({"if":{"required":["response_index"]},"then":{"required":["output_range"]}}),
            );
        }
        let required = if kind == "session" {
            &[][..]
        } else {
            &["target"][..]
        };
        let mut inspect = branch("inspect", properties, required);
        if !rules.is_empty() {
            inspect["allOf"] = json!(rules);
        }
        alternatives.push(inspect);
    }
    alternatives[0]["allOf"]
        .as_array_mut()
        .expect("agent create constraints")
        .push(json!({"if":{"required":["member"]},"then":create_agent_task}));
    // Shorthand creation requires member+text; explicit Session creation may be empty.
    alternatives[1]["anyOf"] = json!([{"required":["resource"]}, create_session_task.clone()]);
    alternatives[1]["allOf"]
        .as_array_mut()
        .expect("session create constraints")
        .extend([
            json!({"if":{"required":["text"]},"then":create_session_task.clone()}),
            json!({"if":{"required":["member"]},"then":create_session_task}),
        ]);
    // The delegate flag requires an explicit Session target.
    alternatives[2]["allOf"]
        .as_array_mut()
        .expect("send grant constraints")
        .extend([
            json!({"if":delegate_true.clone(),"then":{"properties":{"target":target("session", &["agent_id","session_id"])}}}),
            json!({"if":{"required":["member"]},"then":delegate_true}),
            json!({"if":{"required":["in_reply_to"]},"then":{"not":{"properties":{"target":{"properties":{"kind":{"const":"children"}},"required":["kind"]}}}}}),
        ]);
    alternatives[3]["not"] = json!({"required":["members","targets"]});
    let output_range = object(
        json!({"channel":{"type":"string","minLength":1},"start":{"type":"integer","minimum":0},"end":{"type":"integer","minimum":0},"max_bytes":positive}),
        &["channel", "start", "end", "max_bytes"],
    );
    let history_page = object(
        json!({"cursor":{"type":["string","null"]},"limit":positive}),
        &["limit"],
    );
    json!({
        "type":"object",
        "oneOf":alternatives,
        "$defs":{
            "agent_ref":agent,
            "session_ref":session,
            "session_selector":session_selector,
            "member_name":member_name,
            "mode":{"enum":["persistent","memory"]},
            "settings":object(settings_properties, &[]),
            "output_range":output_range,
            "history_page":history_page
        }
    })
}
