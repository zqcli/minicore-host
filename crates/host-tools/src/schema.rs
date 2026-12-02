use minicore_host_runtime::tools::ToolSpec;
use serde_json::{Map, Value, json};
use std::sync::LazyLock;

/// One declaration is reused for discovery and the selected Runtime ToolSet.
pub fn agent_tool_spec() -> ToolSpec {
    static SPEC: LazyLock<ToolSpec> = LazyLock::new(|| {
        ToolSpec::new("agent".parse().expect("static tool name"),
        concat!(
            "Manage Agents and Sessions with create, send, inspect, wait, update and control. ",
            "create with nonblank text starts a delegated child Session asynchronously (defaults: your own Agent and memory mode). ",
            "Select an expert blueprint via agent from available_agents (e.g. \"reviewer\", \"coder\"; omit to clone your own Agent, or pass explicit target:{host_id,agent_id}). ",
            "Every delegated create with text MUST assign a unique short member handle ([A-Za-z0-9._-], e.g. \"reviewer\", \"auth-api\", \"auth-ui\") within this session's active delegation scope; use that member handle across send, inspect, wait and control. ",
            "Explicit resource:session without text creates an empty non-delegated Session (omit member). resource:agent requires name and mode, copying your Agent unless from_agent or from_agent_id selects another. ",
            "Only a root Session can set allow_delegation:true on a new delegation (shares max_children active direct slots, default 2). ",
            "Same-Agent children inherit your model, reasoning, web_search (when supported), approval policy and workspace; overrides go in settings (model, reasoning, web_search, instructions, role, tools, workspace, execution). On create, settings.instructions appends session-specific guidance after the target Agent's Role and Agent instructions rather than overwriting them. ",
            "send supports symmetrical scope routing plus explicit IDs: target:{kind:\"parent\"} messages your direct parent; target:{kind:\"member\",member:\"<member>\"} messages any child or teammate in your scope regardless of whether it is active or already completed (sending to a completed retained member automatically continues that Session with its existing history and hands off the new final reply when done); target:{kind:\"children\"} broadcasts to all your currently active direct children. ",
            "Explicit target:{kind:\"session\",agent_id,session_id} and non-delegated target:{kind:\"agent_default\",host_id,agent_id} remain supported; enrolling a new Session with delegate:true requires member. ",
            "send defaults to mode:steer (next step when busy, new Turn when idle); mode:follow_up queues for the next Turn and cannot wake a current-Turn wait, so use steer for active coordination. ",
            "Creation with text and delegated sends return acceptance, not completion. When a delegated Turn finishes with an empty queue, Host automatically hands off ONLY your final Assistant reply text to your direct parent; put your complete final deliverable in that final Assistant reply and do NOT duplicate it via send. ",
            "inspect without target shows your current Session. target:{kind:\"team\"} returns a complete live snapshot of every active and settled member in the collaboration scope (including each member's state, role, inbox counts, and settled summary); target:{kind:\"parent\"} inspects your direct parent; target:{kind:\"member\",member:\"<member>\"} inspects a specific active or settled member (falling back to its settled receipt after temporary release). Explicit ID targets (agent, session, turn, toolcall, message, receipt) remain available; Session/Parent/Member include_output:true reads a bounded latest history tail unless history_page is set. ",
            "wait blocks without consuming input (default 60000ms; user steer always wakes immediately). With no members/targets (mode:any) it wakes on incoming messages; pass mode:all and/or members:[\"<member>\"] (or targets:[session_ref]) to wait for delegated children to settle. A delegated member must name members or targets for mode:all; never include yourself. Root mode:all waits for the whole team. ",
            "control (cancel_turn, cancel_session, close_session) accepts target:{member:\"<member>\"} or target:{agent_id,session_id}; close_scope closes the root scope."
        ),
        schema()).expect("static agent tool declaration is valid")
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
    branch["properties"]["max_children"] = json!({
        "type":"integer", "minimum":1, "description":format!(
            "Active direct child limit when allow_delegation is true; defaults to {}.",
            crate::action::DEFAULT_MAX_CHILDREN,
        )
    });
    branch["allOf"] = json!([
        {"if":{"anyOf":[{"required":["allow_delegation"]},{"required":["max_children"]}]},"then":startup},
        {"if":{"required":["max_children"]},"then":{"required":["allow_delegation"],"properties":{"allow_delegation":{"const":true}}}}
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
    let host = object(json!({"host_id":id}), &["host_id"]);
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
        json!({"approval":{"enum":["auto","ask"],"default":"ask"},"prompt_timeout_ms":positive,"model_timeout_ms":{"type":"integer","minimum":1,"maximum":86400000},"policy_timeout_ms":positive,"tool_timeout_ms":positive,"model_retry_attempts":{"type":"integer","minimum":1,"maximum":4},"model_retry_base_delay_ms":{"type":"integer","minimum":1,"maximum":30000},"compaction":compaction}),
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
            target("agent_default", &["host_id","agent_id"]),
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
                    "target":reference("host_target"),
                    "name":{"type":"string","minLength":1},
                    "member":reference("member_name"),
                    "mode":reference("mode"),
                    "from_agent":agent_selector,
                    "from_agent_id":id,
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
                    "target":reference("agent_ref"),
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
                "timeout_ms":{"type":"integer","minimum":0},
                "members":{"type":"array","minItems":1,"items":reference("member_name")},
                "targets":{"type":"array","minItems":1,"items":reference("session_ref")},
                "mode":{"enum":["any","all"],"default":"any"}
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
        (
            "message",
            vec!["agent_id", "session_id", "message_id"],
            false,
            true,
        ),
        ("receipt", vec!["host_id", "operation_id"], false, false),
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
        .extend([
            json!({"not":{"required":["from_agent","from_agent_id"]}}),
            json!({"if":{"required":["member"]},"then":create_agent_task}),
        ]);
    // Shorthand creation requires member+text; explicit Session creation may be empty.
    alternatives[1]["anyOf"] = json!([{"required":["resource"]}, create_session_task.clone()]);
    alternatives[1]["allOf"]
        .as_array_mut()
        .expect("session create constraints")
        .extend([
            json!({"not":{"required":["agent","target"]}}),
            json!({"if":{"required":["text"]},"then":create_session_task.clone()}),
            json!({"if":{"required":["member"]},"then":create_session_task}),
        ]);
    // The delegate flag cannot resolve an Agent default/member/children/parent as a new delegation target.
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
            "host_target":host,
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
