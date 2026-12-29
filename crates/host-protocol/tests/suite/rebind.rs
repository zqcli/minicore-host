use minicore_host_protocol::*;
use serde_json::{Value, json};

const ID: &str = "9k3m7x2p5v8c4r6t0w1z";

#[test]
fn live_addresses_ignore_frozen_agent_identity_without_accepting_it_on_the_wire() {
    let frozen = SessionRef {
        agent_id: AgentId::new().unwrap(),
        session_id: ID.parse().unwrap(),
    };
    let target = SessionTarget::from(&frozen);
    assert_eq!(target, SessionTarget::from(frozen.clone()));
    assert_eq!(target, SessionTarget::from(&frozen.session_id));
    assert_eq!(target, SessionTarget::from(frozen.session_id.clone()));
    assert_eq!(json!(target), json!({"session_id":ID}));
    assert!(serde_json::from_value::<SessionTarget>(json!(frozen)).is_err());
    assert!(serde_json::from_value::<ToolListTarget>(json!(frozen)).is_err());
    assert!(matches!(
        serde_json::from_value::<ToolListTarget>(json!(target)).unwrap(),
        ToolListTarget::Session { .. }
    ));
    let mut scope = json!({"kind":"session","session_id":ID});
    assert!(serde_json::from_value::<SubscriptionScope>(scope.clone()).is_ok());
    scope["agent_id"] = json!(ID);
    assert!(serde_json::from_value::<SubscriptionScope>(scope).is_err());

    let query = UsageQueryRequest {
        root_session: Some(frozen.session_id.clone()),
        ..Default::default()
    };
    assert!(query.includes_session(&frozen.session_id, None, false));
    assert!(query.includes_session(&SessionId::new().unwrap(), Some(&frozen), true));
}

#[test]
fn session_extension_calls_and_tree_edits_require_explicit_binding() {
    let mut call = json!({"operation_id":ID,"extension_id":"demo","command":"apply","session":{"session_id":ID}});
    let mut tree = json!({"target":{"session_id":ID},"request":{"anchor":null}});
    for invalid in [
        Value::Null,
        json!({"mode":"revision"}),
        json!({"mode":"current","binding_revision":2}),
    ] {
        call["session"]["binding"] = invalid.clone();
        tree["request"]["binding"] = invalid;
        assert!(serde_json::from_value::<ExtensionCallRequest>(call.clone()).is_err());
        assert!(
            serde_json::from_value::<SessionScopedRequest<SessionTreeSelectRequest>>(tree.clone())
                .is_err()
        );
    }
    call["session"]["binding"] = json!({"mode":"current"});
    tree["request"]["binding"] = json!({"mode":"revision","binding_revision":2});
    assert!(serde_json::from_value::<ExtensionCallRequest>(call).is_ok());
    let selected: SessionScopedRequest<SessionTreeSelectRequest> =
        serde_json::from_value(tree).unwrap();
    assert_eq!(
        selected.request.binding,
        BindingExpectation::Revision {
            binding_revision: 2
        }
    );
}

#[test]
fn rebind_preserves_omissions_and_distinguishes_explicit_clears() {
    assert_eq!(json!(RebindOverrides::default()), json!({}));
    let mut wire = json!({
        "target":{"session_id":ID}, "operation_id":ID, "target_agent_id":ID,
        "expected_host_incarnation":ID, "expected_host_config_revision":1,
        "binding":{"mode":"revision","binding_revision":2},
        "expected_session_config_revision":3, "expected_target_agent_config_revision":4,
        "expected_route_generation":5, "expected_history_position":6,
        "overrides":{"workspace":null,"web_search":null}
    });
    let request: SessionRebindRequest = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(request.overrides.workspace, NullablePatch::Clear);
    assert_eq!(request.overrides.web_search, NullablePatch::Clear);
    assert_eq!(json!(request), wire);
    for field in ["model", "reasoning"] {
        let mut invalid = wire.clone();
        invalid["overrides"][field] = Value::Null;
        assert!(serde_json::from_value::<SessionRebindRequest>(invalid).is_err());
    }
    wire.as_object_mut().unwrap().remove("binding");
    assert!(serde_json::from_value::<SessionRebindRequest>(wire).is_err());
}

#[test]
fn portable_history_rejects_provider_only_fields_and_preserves_tool_identity() {
    let mut assistant = json!({"kind":"assistant_message","parts":[
        {"kind":"text","text":"checking"},
        {"kind":"tool_call","request_index":3,"call_id":"call_1","tool_name":"read","arguments":{"path":"README.md"}}
    ]});
    let result = json!({"kind":"tool_result","request_index":3,"call_id":"call_1","tool_name":"read","outcome":"denied","output":"not allowed"});
    for wire in [&assistant, &result] {
        let entry: ExternalHistoryEntry = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(json!(entry), *wire);
    }
    for field in ["signature", "encrypted"] {
        let mut invalid = assistant.clone();
        invalid["parts"][0][field] = json!("private");
        assert!(serde_json::from_value::<ExternalHistoryEntry>(invalid).is_err());
    }
    assistant["provider_replay"] = json!({});
    assert!(serde_json::from_value::<ExternalHistoryEntry>(assistant).is_err());
}

#[test]
fn continuity_requires_confirmed_position_and_coverage() {
    let mut receipt = json!({
        "host_id":ID, "host_incarnation":ID, "operation_id":ID, "session_id":ID,
        "result":{
            "binding_revision":7,"config_revision":5,"agent_id":ID,
            "effective_config":SessionConfig::default(),
            "external_continuity":{
                "kind":"confirmed", "reference":{"external_agent":"demo","session_id":"remote"},
                "binding_revision":7,"route_generation":3,"confirmed_position_exclusive":12,
                "coverage":{"kind":"compact_handoff","omitted_turns":1,"truncated_items":2}
            }
        }
    });
    let parsed: SessionRebindReceipt = serde_json::from_value(receipt.clone()).unwrap();
    assert_eq!(json!(parsed), receipt);
    for field in [
        "coverage",
        "confirmed_position_exclusive",
        "binding_revision",
        "route_generation",
    ] {
        let mut invalid = receipt.clone();
        invalid["result"]["external_continuity"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        assert!(serde_json::from_value::<SessionRebindReceipt>(invalid).is_err());
    }
    receipt["result"]["external_continuity"]["kind"] = json!("none");
    assert!(serde_json::from_value::<SessionRebindReceipt>(receipt).is_err());
}

#[test]
fn compact_handoff_coverage_round_trips() {
    let coverage = ExternalHistoryCoverage::CompactHandoff {
        omitted_turns: 2,
        truncated_items: 3,
    };
    let wire = json!({"kind":"compact_handoff","omitted_turns":2,"truncated_items":3});
    assert_eq!(json!(coverage), wire);
    assert_eq!(
        serde_json::from_value::<ExternalHistoryCoverage>(wire).unwrap(),
        coverage
    );
    let retired = json!({"kind":"explicit_trimmed","omitted_turns":2,"truncated_tool_outputs":3});
    assert!(serde_json::from_value::<ExternalHistoryCoverage>(retired).is_err());
}

#[test]
fn fork_origin_accepts_anchor_and_rejects_the_turn_id_alias() {
    let session = json!({"agent_id":ID,"session_id":ID});
    let current = json!({"session":session,"anchor":ID});
    let retired = json!({"session":session,"turn_id":ID});
    assert!(serde_json::from_value::<SessionForkOrigin>(current).is_ok());
    assert!(serde_json::from_value::<SessionForkOrigin>(retired).is_err());
}

#[test]
fn chunked_import_requires_structured_replay() {
    let mut wire = json!({"id":"demo","supports_compaction":false,"resume_capability":"process_local",
        "structured_history_replay":false,"chunked_history_import":true,"separate_session_prepare":true});
    assert!(serde_json::from_value::<ExternalAgentCapabilityDescription>(wire.clone()).is_err());
    wire["structured_history_replay"] = json!(true);
    let mut caps: ExternalAgentCapabilityDescription =
        serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(json!(caps), wire);
    caps.structured_history_replay = false;
    assert!(caps.validate().is_err());
}

#[test]
fn send_options_are_single_use_and_current_is_explicit() {
    let input: MessageInput =
        serde_json::from_value(json!({"message_id":ID,"mode":"follow_up","text":"hello"})).unwrap();
    let mut request = SendMessage::new(input.clone(), ID.parse::<SessionId>().unwrap());
    assert_eq!(json!(request)["binding"], json!({"mode":"current"}));
    request.history_scope = Some(HistoryScope::FullRawRoute);
    let wire = json!(request);
    assert_eq!(wire["history_scope"], "full_raw_route");
    assert_eq!(
        serde_json::from_value::<SendMessage>(wire).unwrap().input(),
        input
    );
}

#[test]
fn preview_is_read_only_but_all_binding_changes_require_operate() {
    let preview = Method::SessionRebindPreview.descriptor();
    assert_eq!(preview.interaction, InteractionKind::Query);
    assert_eq!(preview.access, AccessRequirement::Read);
    for method in [Method::SessionRebind, Method::SessionReconcile] {
        assert_eq!(method.descriptor().interaction, InteractionKind::Command);
        assert_eq!(method.descriptor().access, AccessRequirement::Operate);
    }
}

#[test]
fn rebind_blockers_are_machine_readable_and_omitted_when_empty() {
    let mut wire = json!({
        "host_incarnation":ID, "host_config_revision":1, "session_id":ID,
        "binding_revision":2, "session_config_revision":3, "source_agent_id":ID,
        "target_agent_id":ID, "target_agent_config_revision":4,
        "route_generation":null, "history_position":null, "source_changed":false,
        "model_compatible":true, "effective_model":"default", "suggested_model":null,
        "effective_workspace":null, "effective_external_cwd_fallback":false,
        "history_coverage":{"kind":"unknown"}, "estimated_payload_bytes":null,
        "estimated_tokens":null, "target_context_window":null, "capacity_status":{"kind":"unknown"},
        "tools_diff":{"added":[],"removed":[]}, "approval_diff":null,
        "cross_backend_disclosure":false, "blocking_reasons":[], "overrides":{}
    });
    let preview: SessionRebindPreview = serde_json::from_value(wire.clone()).unwrap();
    assert!(preview.blocking_kinds.is_empty());
    assert_eq!(json!(preview), wire);

    wire["blocking_kinds"] = json!(["active_turn", "delegation_active"]);
    wire["blocking_reasons"] = json!(["Turn running", "Pending handoff"]);
    let preview: SessionRebindPreview = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(
        preview.blocking_kinds,
        [
            RebindBlockerKind::ActiveTurn,
            RebindBlockerKind::DelegationActive
        ]
    );
    assert_eq!(json!(preview), wire);
}
