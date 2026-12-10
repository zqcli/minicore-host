use minicore_host_protocol::*;
use serde_json::json;
const ID: &str = "9k3m7x2p5v8c4r6t0w1z";

#[test]
fn reload_requires_operation_revision_and_rejects_candidates_or_paths() {
    let valid = json!({"operation_id":ID,"expected_revision":3});
    let request: HostReloadRequest = serde_json::from_value(valid.clone()).unwrap();
    assert_eq!(serde_json::to_value(request).unwrap(), valid);
    for field in ["operation_id", "expected_revision"] {
        let mut invalid = valid.clone();
        invalid.as_object_mut().unwrap().remove(field);
        assert!(serde_json::from_value::<HostReloadRequest>(invalid).is_err());
    }
    for (field, value) in [
        ("operation_id", json!("caller-made-short-id")),
        ("expected_revision", json!(-1)),
        ("expected_revision", json!(null)),
        ("candidate", json!({"name":"Host","access_key":"secret"})),
        ("config_dir", json!("/tmp/arbitrary")),
        ("caller", json!({"internal":true})),
        ("wait_timeout_ms", json!(100)),
    ] {
        let mut invalid = valid.clone();
        invalid[field] = value;
        assert!(serde_json::from_value::<HostReloadRequest>(invalid).is_err());
    }
}
#[test]
fn reload_result_preserves_each_terminal_owner_outcome() {
    for result in [
        json!({"status":"applied","config_revision":4}),
        json!({"status":"restart_required","config_revision":3,"fields":["remote_listen","logging"]}),
        json!({"status":"failed","config_revision":3,"error":Fault::new(FaultKind::HostConfigInvalid,"invalid candidate")}),
    ] {
        let parsed: HostReloadResult = serde_json::from_value(result.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), result);
    }
}

#[test]
fn reload_rejects_aliases_unrelated_targets_and_inconsistent_phase_fields() {
    for result in [
        json!({"status":"preparing","config_revision":3}),
        json!({"status":"applying","config_revision":3}),
        json!({"status":"accepted","config_revision":3}),
        json!({"status":"applying","config_revision":3,"error":Fault::new(FaultKind::HostConfigInvalid,"bad")}),
        json!({"status":"failed","config_revision":3}),
        json!({"status":"failed","config_revision":3,"error":null}),
        json!({"status":"restart_required","config_revision":3,"fields":[]}),
        json!({"status":"restart_required","config_revision":3,"fields":["network_listen"]}),
        json!({"status":"restart_required","config_revision":3,"fields":["logging","logging"]}),
        json!({"status":"applied","config_revision":4,"fields":["logging"]}),
        json!({"status":"partially_applied","config_revision":4,"agents":[],"session_error":null}),
    ] {
        assert!(serde_json::from_value::<HostReloadResult>(result).is_err());
    }
}

#[test]
fn reload_validation_rejects_fabricated_empty_restart_facts() {
    let value = HostReloadResult::RestartRequired {
        config_revision: 3,
        fields: vec![],
    };
    assert!(value.validate().is_err());
}

#[test]
fn reload_partial_results_require_real_failed_owner_facts() {
    let failure = json!({"status":"failed","key":"writer","agent_id":ID,"error":Fault::new(FaultKind::HostStorageUnavailable,"save failed")});
    let session_error = Fault::new(FaultKind::SessionHistoryWriteFailed, "Session save failed");
    for result in [
        json!({"status":"partially_applied","config_revision":4,"agents":[failure.clone()]}),
        json!({"status":"partially_applied","config_revision":4,"agents":[],"session_error":session_error}),
        json!({"status":"partially_applied","config_revision":4,"agents":[failure.clone()],"session_error":session_error}),
        json!({"status":"partially_applied","config_revision":4,"agents":[{"status":"unchanged","key":"writer","agent_id":ID,"config_revision":2}],"session_error":session_error}),
    ] {
        let parsed: HostReloadResult = serde_json::from_value(result.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), result);
    }
    assert!(
        serde_json::from_value::<HostReloadResult>(
            json!({"status":"applied","config_revision":4,"agents":[failure]})
        )
        .is_err()
    );
    assert!(
        serde_json::from_value::<HostReloadResult>(
            json!({"status":"partially_applied","config_revision":4,"agents":[]})
        )
        .is_err()
    );
}
