use minicore_host_protocol::*;
use serde_json::{Value, json};
use std::collections::BTreeSet;

const ID: &str = "9k3m7x2p5v8c4r6t0w1z";

#[test]
fn extension_model_api_is_disjoint_from_external_agent_names() {
    let api = ProviderApi::Extension("fixture".parse().unwrap());
    let wire = json!({"kind":"extension","extension_id":"fixture"});
    assert_eq!(json!(api), wire);
    assert_eq!(serde_json::from_value::<ProviderApi>(wire).unwrap(), api);
    assert!(api.compatible_with_source(&AgentSource::Native));
    assert!(!api.compatible_with_source(&AgentSource::External("fixture".parse().unwrap())));
    for name in ["chat_completions", "responses", "fixture", "extension"] {
        let legacy = serde_json::from_value::<ProviderApi>(json!(name)).unwrap();
        assert_eq!(json!(legacy), name);
        assert_ne!(legacy, api);
    }
    for wire in [
        json!({"kind":"extension","extension_id":"host"}),
        json!({"kind":"extension","extension_id":"-bad"}),
        json!({"kind":"extension","extension_id":"fixture","extra":true}),
        json!({"kind":"external","extension_id":"fixture"}),
        json!("extension:fixture"),
    ] {
        assert!(serde_json::from_value::<ProviderApi>(wire).is_err());
    }
}

#[test]
fn external_agent_wire_key_is_strict_across_configuration_and_resume() {
    fn check<T: serde::de::DeserializeOwned + serde::Serialize>(mut wire: Value) {
        let parsed: T = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(parsed).unwrap()["external_agent"],
            wire["external_agent"]
        );
        wire["harness"] = wire
            .as_object_mut()
            .unwrap()
            .remove("external_agent")
            .unwrap();
        assert!(serde_json::from_value::<T>(wire).is_err());
    }
    let mut agent = json!(AgentConfig::default());
    let mut session = json!(SessionConfig::default());
    let mut patch = json!({});
    for wire in [&mut agent, &mut session, &mut patch] {
        wire["source"] = json!("agy");
        wire["external_agent"] = json!({"command": "agy"});
    }
    check::<AgentConfig>(agent);
    check::<SessionConfig>(session);
    check::<AgentConfigPatch>(patch.clone());
    patch.as_object_mut().unwrap().remove("source");
    check::<SessionConfigPatch>(patch);
    check::<ExternalSessionRef>(json!({"external_agent":"agy", "session_id":"conversation"}));
}

#[test]
fn session_external_agent_patch_replaces_or_clears_launch_settings_only() {
    let patch: SessionConfigPatch =
        serde_json::from_value(json!({"external_agent":{"command":"agy"}})).unwrap();
    assert!(!patch.is_empty());
    assert!(SessionConfig::default().apply_patch(&patch).is_err());
    let agent = AgentConfig {
        source: AgentSource::External("agy".parse().unwrap()),
        ..Default::default()
    };
    let config = SessionConfig::from_agent(&agent, &SessionOverrides(patch)).unwrap();
    assert_eq!(
        serde_json::to_value(&config.external_agent).unwrap(),
        json!({"command":"agy"})
    );
    assert_eq!(
        config.apply_patch(&SessionConfigPatch::default()).unwrap(),
        config
    );
    let clear = serde_json::from_value(json!({"external_agent":null})).unwrap();
    let cleared = config.apply_patch(&clear).unwrap();
    assert!(cleared.external_agent.is_none());
    assert_eq!(
        cleared.source,
        AgentSource::External("agy".parse().unwrap())
    );
}

#[test]
fn ids_are_strict_random_and_opaque() {
    assert_eq!(ID.len(), ID_LENGTH);
    let parsed: HostId = ID.parse().unwrap();
    assert_eq!(parsed.as_str(), ID);
    assert_eq!(serde_json::to_value(&parsed).unwrap(), json!(ID));
    let mut seen = BTreeSet::new();
    for _ in 0..10_000 {
        let id = MessageId::new().unwrap();
        assert_eq!(id.as_str().len(), 20);
        assert!(id.as_str().bytes().all(|b| ID_ALPHABET.contains(&b)));
        assert!(seen.insert(id));
    }
}

#[test]
fn invalid_ids_are_not_normalized() {
    for invalid in [
        "",
        "a",
        "9k3m7x2p5v8c4r6t0w1",
        "9k3m7x2p5v8c4r6t0w1zz",
        "9K3m7x2p5v8c4r6t0w1z",
        "9i3m7x2p5v8c4r6t0w1z",
        "9l3m7x2p5v8c4r6t0w1z",
        "9o3m7x2p5v8c4r6t0w1z",
        "9u3m7x2p5v8c4r6t0w1z",
        "9-3m7x2p5v8c4r6t0w1z",
    ] {
        assert!(invalid.parse::<HostId>().is_err(), "{invalid}");
        assert!(serde_json::from_value::<HostId>(json!(invalid)).is_err());
    }
    assert!(serde_json::from_value::<HostId>(json!(123)).is_err());
}

#[test]
fn provider_tool_call_id_is_preserved_and_turn_scoped() {
    let upstream = ToolCallId::new("CALL_provider-I/O_123").unwrap();
    let reference = ToolCallRef {
        turn_id: ID.parse().unwrap(),
        tool_call_id: upstream.clone(),
    };
    let wire = serde_json::to_value(&reference).unwrap();
    assert_eq!(wire["tool_call_id"], json!(upstream.as_str()));
    assert_eq!(
        serde_json::from_value::<ToolCallRef>(wire).unwrap(),
        reference
    );
}

#[test]
fn references_contain_only_immediate_owner() {
    let session: SessionRef =
        serde_json::from_value(json!({"agent_id":ID,"session_id":ID})).unwrap();
    assert_eq!(session.agent_id.as_str(), ID);
    for wire in [
        json!({"host_id":ID,"agent_id":ID,"session_id":ID}),
        json!({"session_id":ID}),
        json!({"agent":{"id":ID},"session_id":ID}),
    ] {
        assert!(serde_json::from_value::<SessionRef>(wire).is_err());
    }
}

#[test]
fn mode_matrix_never_promotes_a_memory_owner() {
    use StorageMode::*;
    assert_eq!(Memory.session_mode(None).unwrap(), Memory);
    assert_eq!(Persistent.session_mode(None).unwrap(), Persistent);
    assert_eq!(Persistent.session_mode(Some(Memory)).unwrap(), Memory);
    assert!(Memory.session_mode(Some(Persistent)).is_err());
}

#[test]
fn configuration_roundtrips_without_runtime_state() {
    let config = AgentConfig::default();
    let wire = serde_json::to_value(&config).unwrap();
    assert_eq!(
        serde_json::from_value::<AgentConfig>(wire.clone()).unwrap(),
        config
    );
    for key in [
        "id",
        "mode",
        "host_id",
        "current_turn",
        "access_key",
        "system_prompt",
    ] {
        let mut extra = wire.clone();
        extra[key] = json!("injected");
        assert!(
            serde_json::from_value::<AgentConfig>(extra).is_err(),
            "{key}"
        );
    }
}

#[test]
fn patches_distinguish_omission_clear_and_replacement() {
    let original = SessionConfig {
        workspace: Some(WorkspaceRef {
            path: "/old".into(),
        }),
        tools: vec![ToolBinding {
            name: "read".into(),
        }],
        ..SessionConfig::default()
    };
    let omitted: SessionConfigPatch = serde_json::from_value(json!({})).unwrap();
    assert_eq!(original.apply_patch(&omitted).unwrap(), original);
    let clear: SessionConfigPatch =
        serde_json::from_value(json!({"workspace":null,"tools":[]})).unwrap();
    let candidate = original.apply_patch(&clear).unwrap();
    assert!(candidate.workspace.is_none());
    assert!(candidate.tools.is_empty());
    assert!(original.workspace.is_some());
    assert_eq!(original.tools.len(), 1);
    assert_eq!(
        serde_json::to_value(&clear).unwrap(),
        json!({"workspace":null,"tools":[]})
    );
    for key in ["role", "model", "reasoning", "tools", "execution"] {
        let mut wire = json!({});
        wire[key] = Value::Null;
        assert!(
            serde_json::from_value::<SessionConfigPatch>(wire).is_err(),
            "{key}"
        );
    }
    assert!(serde_json::from_value::<SessionConfigPatch>(json!({"role":{"name":"new"}})).is_err());
    assert!(serde_json::from_value::<SessionConfigPatch>(json!({"mode":"memory"})).is_err());
    assert!(serde_json::from_value::<SessionConfigPatch>(json!({"network":"hk"})).is_err());
}

#[test]
fn candidate_validation_preserves_original_and_independent_snapshot() {
    let mut agent = AgentConfig::default();
    let session = SessionConfig::from_agent(&agent, &SessionOverrides::default()).unwrap();
    agent.role.instructions = "new defaults".into();
    assert_eq!(session.role.instructions, "");
    let patch = SessionConfigPatch {
        tools: Some(vec![
            ToolBinding {
                name: "read".into(),
            },
            ToolBinding {
                name: "read".into(),
            },
        ]),
        ..Default::default()
    };
    assert!(session.apply_patch(&patch).is_err());
    assert!(session.tools.is_empty());

    // Constructed values still cross the same validation boundary on decode and validate.
    let mut invalid = session.clone();
    invalid.tools = patch.tools.unwrap();
    assert_eq!(invalid.validate().unwrap_err().0, "duplicate tool binding");
    assert!(
        serde_json::from_value::<SessionConfig>(serde_json::to_value(&invalid).unwrap()).is_err()
    );
    invalid.execution.model_timeout_ms = 0;
    assert_eq!(
        invalid.validate().unwrap_err().0,
        "execution timeouts must be positive milliseconds"
    );
    invalid.role.name.clear();
    assert_eq!(
        invalid.validate().unwrap_err().0,
        "role name must be nonblank and contain no NUL"
    );
}

#[test]
fn supported_execution_settings_exclude_application_quotas() {
    let wire = serde_json::to_value(ExecutionSettings::default()).unwrap();
    for key in [
        "event_capacity",
        "max_tool_rounds",
        "max_sessions",
        "max_input_bytes",
        "deadline",
    ] {
        let mut extra = wire.clone();
        extra[key] = json!(5);
        assert!(
            serde_json::from_value::<ExecutionSettings>(extra).is_err(),
            "{key}"
        );
    }
    for (key, value) in [
        ("model_timeout_ms", 0),
        ("model_timeout_ms", 86_400_001),
        ("model_retry_base_delay_ms", 30_001),
    ] {
        let mut bad = wire.clone();
        bad[key] = json!(value);
        assert!(serde_json::from_value::<ExecutionSettings>(bad).is_err());
    }
}

#[test]
fn invalid_config_values_fail_during_deserialization() {
    assert!(serde_json::from_value::<ModelRef>(json!("model with spaces")).is_err());
    assert!(serde_json::from_value::<ToolBinding>(json!({"name":""})).is_err());
    assert!(serde_json::from_value::<WorkspaceRef>(json!({"path":""})).is_err());
    assert!(
        serde_json::from_value::<Role>(json!({"name":"", "description":"", "instructions":""}))
            .is_err()
    );
    assert!(
        serde_json::from_value::<CompactionSettings>(
            json!({"enabled":true,"trigger_percent":95,"target_percent":95})
        )
        .is_err()
    );
}

#[test]
fn every_fault_type_and_code_has_one_registry_mapping() {
    let mut codes = BTreeSet::new();
    let mut names = BTreeSet::new();
    for kind in FAULT_KINDS {
        assert!(codes.insert(kind.code()));
        assert!(names.insert(kind.type_name()));
        let fault = Fault::new(*kind, "safe summary");
        let value = serde_json::to_value(&fault).unwrap();
        assert_eq!(value["type"], json!(kind.type_name()));
        assert_eq!(value["code"], json!(kind.code()));
        assert_eq!(serde_json::from_value::<Fault>(value).unwrap(), fault);
    }
    assert_eq!(FaultKind::SessionLifecycleClosed.code(), 3101);
    assert_eq!(FaultKind::HostAccessForbidden.code(), 1004);
    assert!(FaultKind::HostAccessForbidden.is_a(FaultClass::HostAccess));
    assert_eq!(FaultKind::HostAgentNotFound.code(), 1201);
    assert!(FaultKind::HostAgentNotFound.is_a(FaultClass::HostLookup));
    assert_eq!(FaultKind::SessionHistoryWriteFailed.code(), 3301);
    assert!(FaultKind::TurnModelUpstreamRateLimited.is_a(FaultClass::TurnModelUpstream));
}

#[test]
fn faults_reject_mismatched_codes_and_arbitrary_details() {
    for wire in [
        json!({"type":"SESSION_LIFECYCLE_CLOSED","code":3301,"message":"x"}),
        json!({"type":"SESSION_LIFECYCLE_CLOSED","code":3101,"message":"x","kind":"extra"}),
        json!({"type":"SESSION_LIFECYCLE_CLOSED","code":3101,"message":"x","details":{}}),
        json!({"type":"SESSION_HISTORY_WRITE_FAILED","code":3301,"message":"x","details":{"stage":"rename"}}),
        json!({"type":"SESSION_HISTORY_WRITE_FAILED","code":3301,"message":"x","details":{"stage":"sync","raw_error":"secret"}}),
        json!({"type":"TURN_MODEL_UPSTREAM_QUOTA_EXHAUSTED","code":4203,"message":"x","retry_after_ms":5}),
    ] {
        assert!(serde_json::from_value::<Fault>(wire).is_err());
    }
}

#[test]
fn typed_fault_details_and_wait_hints_are_not_retry_authorization() {
    let write = Fault::new(FaultKind::SessionHistoryWriteFailed, "sync failed")
        .with_details(FaultDetails::HistoryWrite(HistoryWriteDetails {
            stage: HistoryWriteStage::Sync,
        }))
        .unwrap();
    assert_eq!(
        serde_json::from_value::<Fault>(serde_json::to_value(&write).unwrap()).unwrap(),
        write
    );
    assert!(write.with_retry_after_ms(100).is_err());
    let upstream = Fault::new(FaultKind::TurnModelUpstreamRateLimited, "rate limited")
        .with_retry_after_ms(10)
        .unwrap();
    assert_eq!(upstream.retry_after_ms(), Some(10));
    for kind in [
        FaultKind::TurnModelUpstreamUnclassified,
        FaultKind::TurnModelStreamInterrupted,
        FaultKind::SessionCompactionFailed,
    ] {
        let fault = Fault::new(kind, "provider HTTP 400: Original 原因")
            .with_details(FaultDetails::Upstream(UpstreamDetails {
                http_status: Some(400),
                provider_type: Some("provider [REDACTED]".into()),
                provider_code: Some("original_code".into()),
                request_id: Some("req_actual".into()),
            }))
            .unwrap();
        assert_eq!(
            serde_json::from_value::<Fault>(serde_json::to_value(&fault).unwrap()).unwrap(),
            fault
        );
        assert!(fault.with_retry_after_ms(10).is_err());
    }
    assert!(
        Fault::new(FaultKind::SessionHistoryLoadFailed, "corrupt")
            .with_details(FaultDetails::HistoryLoad(HistoryLoadDetails {
                line: Some(0),
                byte_offset: None
            }))
            .is_err()
    );
}

#[test]
fn fault_optional_fields_are_absent_not_null_and_details_rules_are_registered() {
    for key in ["diagnostic_id", "details", "retry_after_ms"] {
        let mut wire = json!({"type":"SESSION_LIFECYCLE_CLOSED","code":3101,"message":"closed"});
        wire[key] = Value::Null;
        assert!(serde_json::from_value::<Fault>(wire).is_err(), "{key}");
    }
    assert_eq!(
        FaultKind::SessionHistoryWriteFailed.details_schema(),
        FaultDetailsSchema::HistoryWrite
    );
    assert_eq!(
        FaultKind::SessionHistoryLoadFailed.details_schema(),
        FaultDetailsSchema::HistoryLoad
    );
    assert_eq!(
        FaultKind::TurnModelUpstreamRateLimited.details_schema(),
        FaultDetailsSchema::Upstream
    );
    assert!(FaultKind::TurnModelUpstreamRateLimited.allows_retry_after_ms());
    assert!(!FaultKind::TurnModelUpstreamQuotaExhausted.allows_retry_after_ms());
}

#[test]
fn real_owner_resource_validation_does_not_substitute_or_mutate_config() {
    // A named test double only. No live provider or filesystem access occurs.
    struct TestResources;
    impl ConfigResources for TestResources {
        fn validate_model(
            &self,
            model: &ModelRef,
            _: ReasoningPreference,
        ) -> Result<(), ValidationError> {
            if model.as_str() == "configured/model" {
                Ok(())
            } else {
                Err(ValidationError("model is not configured".into()))
            }
        }
        fn validate_tool(&self, tool: &ToolBinding) -> Result<(), ValidationError> {
            if tool.name == "read" {
                Ok(())
            } else {
                Err(ValidationError("tool is not registered".into()))
            }
        }
        fn validate_workspace(&self, workspace: &WorkspaceRef) -> Result<(), ValidationError> {
            if workspace.path == "/bound" {
                Ok(())
            } else {
                Err(ValidationError("workspace cannot be bound".into()))
            }
        }
    }
    let original = SessionConfig::default();
    assert!(original.validate_resources(&TestResources).is_err());
    assert_eq!(original.model.as_str(), "default");
    let configured = SessionConfig {
        model: "configured/model".parse().unwrap(),
        tools: vec![ToolBinding {
            name: "read".into(),
        }],
        workspace: Some(WorkspaceRef {
            path: "/bound".into(),
        }),
        ..original.clone()
    };
    configured.validate_resources(&TestResources).unwrap();
    let mut invalid = configured.clone();
    invalid.tools.push(ToolBinding {
        name: "missing".into(),
    });
    assert!(invalid.validate_resources(&TestResources).is_err());
    assert_eq!(configured.tools.len(), 1);
}

#[test]
fn session_retry_override_is_no_longer_a_wire_setting() {
    let execution = json!({"model_retry_attempts": 1});
    assert!(serde_json::from_value::<ExecutionSettings>(execution.clone()).is_err());
    assert!(serde_json::from_value::<SessionConfigPatch>(json!({"execution": execution})).is_err());
    assert!(
        serde_json::to_value(ExecutionSettings::default())
            .unwrap()
            .get("model_retry_attempts")
            .is_none()
    );
}

#[test]
fn client_errors_have_registered_codes_without_becoming_business_failures() {
    for (error, code, type_name) in [
        (
            CallError::WaitTimeout {
                wait_timeout_ms: 30_000,
            },
            1801,
            "HOST_CLIENT_WAIT_TIMEOUT",
        ),
        (
            CallError::Connection {
                message: "connection reset".into(),
            },
            1802,
            "HOST_CLIENT_CONNECTION_FAILED",
        ),
        (
            CallError::Protocol {
                message: "invalid response framing".into(),
            },
            1803,
            "HOST_CLIENT_PROTOCOL_FAILED",
        ),
        (
            CallError::RpcProtocol {
                rpc_code: -32602,
                message: "Invalid params".into(),
            },
            1803,
            "HOST_CLIENT_PROTOCOL_FAILED",
        ),
    ] {
        assert_eq!(error.code(), code);
        assert_eq!(error.type_name(), type_name);
        assert!(error.to_string().contains(&code.to_string()));
        assert!(!matches!(error, CallError::Business(_)));
    }
    let error = CallError::RpcProtocol {
        rpc_code: -32602,
        message: "Invalid params".into(),
    };
    assert_eq!(error.rpc_code(), Some(-32602));
    assert_eq!(error.message(), "Invalid params");
    assert!(error.to_string().contains("JSON-RPC -32602"));
    let fault = Fault::new(FaultKind::SessionHistoryLoadFailed, "actual read failure");
    let error = CallError::Business(fault.clone());
    assert_eq!(error.code(), fault.code());
    assert_eq!(error.type_name(), fault.type_name());
    assert_eq!(error.to_string(), fault.to_string());
    assert_eq!(error.rpc_code(), None);
}

#[test]
fn external_agent_ids_are_bounded_and_disjoint_from_native_protocols() {
    for id in [
        "native",
        "chat_completions",
        "responses",
        "",
        "A",
        "a.b",
        &"x".repeat(65),
    ] {
        assert!(id.parse::<ExternalAgentId>().is_err());
    }
    for id in ["0", "a_b-c", &"x".repeat(64)] {
        let id: ExternalAgentId = id.parse().unwrap();
        let api = ProviderApi::External(id.clone());
        assert!(api.compatible_with_source(&AgentSource::External(id)));
        assert!(!api.compatible_with_source(&AgentSource::Native));
    }
}
