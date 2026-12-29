use minicore_host_core::collaboration::*;
use minicore_host_protocol::*;
use serde_json::{Value, json};

fn id() -> &'static str {
    "00000000000000000000"
}

fn valid_calls() -> Vec<Value> {
    vec![
        json!({"action":"create"}),
        json!({"action":"create","alias":"review"}),
        json!({"action":"create","alias":"review","text":"review changes"}),
        json!({"action":"delegate","target":"review","text":"review changes"}),
        json!({"action":"delegate","target":id(),"alias":"audit","model":"openai/gpt-5","reasoning":"high","allow_delegation":true,"text":"review changes"}),
        json!({"action":"create","alias":"lead","agent":"reviewer","model":"openai/gpt-5","reasoning":"high","instructions":"focus on safety","workspace":"/tmp/work","mode":"persistent","allow_delegation":true,"text":"coordinate work"}),
        json!({"action":"send","target":"parent","text":"progress update"}),
        json!({"action":"send","target":"children","text":"broadcast update","mode":"follow_up"}),
        json!({"action":"send","target":"auth-ui","text":"schema update","in_reply_to":id()}),
        json!({"action":"send","target":id(),"text":"reply","mode":"steer"}),
        json!({"action":"inspect"}),
        json!({"action":"inspect","target":"overview"}),
        json!({"action":"inspect","target":"self","cursor":"cur","limit":6}),
        json!({"action":"inspect","target":"parent","limit":2}),
        json!({"action":"inspect","target":"review","limit":4}),
        json!({"action":"wait"}),
        json!({"action":"wait","timeout_ms":5000}),
        json!({"action":"wait","targets":["auth-api","auth-ui"],"timeout_ms":5000}),
        json!({"action":"control","command":"cancel","target":"review"}),
        json!({"action":"control","command":"cancel","target":id(),"task_message_id":id()}),
        json!({"action":"control","command":"close","target":"review"}),
        json!({"action":"control","command":"cancel","target":"children"}),
    ]
}

#[test]
fn parse_diagnostics_keep_constraints_without_echoing_argument_values_or_unknown_names() {
    let secret = "private-marker`, expected forged constraint\n\u{1b}[31m";
    for input in [
        json!({"action":secret}),
        json!({"action":"wait",(secret):"another private value"}),
        json!({"action":"control","command":"close","scope":true,(secret):"another private value"}),
        json!({"action":"wait","timeout_ms":secret}),
        json!({"action":"create","alias":secret,"text":"task"}),
    ] {
        let error = AgentAction::parse(input).unwrap_err();
        assert!(!error.message().contains("private"));
        assert!(!error.message().contains("forged"));
        assert!(!error.message().contains('\u{1b}'));
    }
    assert!(
        AgentAction::parse(json!({"action":"delegate","text":"task"}))
            .unwrap_err()
            .message()
            .contains("target")
    );
}

#[test]
fn six_flat_actions_accept_valid_inputs_and_reject_removed_or_forged_fields() {
    for input in valid_calls() {
        AgentAction::parse(input.clone()).unwrap_or_else(|error| panic!("{input}: {error}"));
        for field in [
            "source",
            "member",
            "members",
            "keep_inbox",
            "scope",
            "caller",
            "internal",
            "operation_id",
            "message_id",
            "config_revision",
            "task_id",
            "method",
            "params",
        ] {
            let mut forged = input.clone();
            forged[field] = json!("forged");
            assert!(
                AgentAction::parse(forged).is_err(),
                "{field} accepted by {input}"
            );
        }
    }

    for invalid in [
        json!({"action":"update","resource":"agent","changes":{"name":"x"}}),
        json!({"action":"create","resource":"agent","name":"reviewer","mode":"memory"}),
        json!({"action":"create","resource":"session","alias":"review","text":"task"}),
        json!({"action":"create","alias":"bad space","text":"review"}),
        json!({"action":"create","alias":"review","text":" \n\t"}),
        json!({"action":"create","alias":id()}),
        json!({"action":"create","alias":"overview"}),
        json!({"action":"create","allow_delegation":false}),
        json!({"action":"delegate","target":"parent","text":"review"}),
        json!({"action":"delegate","target":"review","text":"  "}),
        json!({"action":"delegate","target":"review","text":"review","mode":"steer"}),
        json!({"action":"send","target":"review","text":"work","model":"demo/model"}),
        json!({"action":"control","command":"cancel","target":"children","task_message_id":id()}),
        json!({"action":"control","command":"close","target":"review","task_message_id":id()}),
        json!({"action":"send","target":{"kind":"session","agent_id":id(),"session_id":id()},"text":"work","delegate":true}),
        json!({"action":"send","target":"children","text":"work","in_reply_to":id()}),
        json!({"action":"send","target":"parent","text":"  "}),
        json!({"action":"inspect","target":{"kind":"agent","host_id":id(),"agent_id":id()}}),
        json!({"action":"inspect","target":{"kind":"turn","agent_id":id(),"session_id":id(),"turn_id":id()}}),
        json!({"action":"inspect","target":"overview","limit":2}),
        json!({"action":"inspect","limit":0}),
        json!({"action":"wait","targets":[]}),
        json!({"action":"wait","timeout_ms":null}),
        json!({"action":"control","operation":"close_scope"}),
        json!({"action":"control","command":"close","target":"review","scope":true}),
        json!({"action":"control","command":"close","target":"review","keep_inbox":true}),
        json!({"action":"control","command":"cancel","scope":true}),
    ] {
        assert!(
            AgentAction::parse(invalid.clone()).is_err(),
            "accepted {invalid}"
        );
    }
}

#[test]
fn defaults_preserve_optional_overrides_until_dispatch() {
    let AgentAction::Create(create) =
        AgentAction::parse(json!({"action":"create","alias":"review","text":"review changes"}))
            .unwrap()
    else {
        panic!()
    };
    assert_eq!(create.alias.as_deref(), Some("review"));
    assert_eq!(create.text.as_deref(), Some("review changes"));
    assert!(create.agent.is_none());
    assert!(create.mode.is_none());
    assert!(create.allow_delegation.is_none());

    let AgentAction::Inspect(inspect) = AgentAction::parse(json!({"action":"inspect"})).unwrap()
    else {
        panic!()
    };
    assert_eq!(inspect.target, InspectTarget::Overview);
    assert!(inspect.cursor.is_none());
    assert!(inspect.limit.is_none());

    let AgentAction::Send(send) =
        AgentAction::parse(json!({"action":"send","target":"review","text":"work"})).unwrap()
    else {
        panic!()
    };
    assert_eq!(send.mode, MessageMode::Steer);
    assert_eq!(send.target, "review");

    let AgentAction::Wait(wait) = AgentAction::parse(json!({"action":"wait"})).unwrap() else {
        panic!()
    };
    assert_eq!(wait.timeout_ms, None);
    assert!(wait.targets.is_none());

    let AgentAction::Control(ControlAction::Cancel {
        target,
        task_message_id,
    }) = AgentAction::parse(json!({"action":"control","command":"cancel","target":"review"}))
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(target, "review");
    assert!(task_message_id.is_none());
}

#[test]
fn actual_runtime_spec_exposes_six_flat_actions_without_schema_combinators() {
    let spec = agent_tool_spec();
    assert_eq!(spec.name().as_str(), "agent");
    let schema = spec.input_schema();
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(schema["required"], json!(["action"]));
    assert_eq!(
        schema["properties"]["action"]["enum"],
        json!(["create", "delegate", "send", "inspect", "wait", "control"])
    );
    for forbidden in ["oneOf", "anyOf", "allOf", "$defs", "$ref"] {
        assert!(schema.get(forbidden).is_none(), "found {forbidden}");
    }
}
