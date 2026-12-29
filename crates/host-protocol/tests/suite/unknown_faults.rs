use minicore_host_protocol::*;
use serde_json::{Value, json};

fn unknown() -> Value {
    json!({
        "type":"SESSION_FUTURE_FIXTURE_LEAF", "code":3599,
        "message":"future fixture failure, not a protocol error",
        "diagnostic_id":"fixture-diagnostic", "retry_after_ms":123,
        "details":{"future_field":["preserve", 42, {"nested":true}]}
    })
}

#[test]
fn unknown_fault_roundtrips_raw_facts_without_inventing_known_classification() {
    let wire = unknown();
    let fault: Fault = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(fault.kind(), None);
    assert_eq!(fault.code(), 3599);
    assert_eq!(fault.type_name(), "SESSION_FUTURE_FIXTURE_LEAF");
    assert_eq!(
        fault.message(),
        "future fixture failure, not a protocol error"
    );
    assert_eq!(fault.diagnostic_id(), Some("fixture-diagnostic"));
    assert_eq!(fault.retry_after_ms(), Some(123));
    assert!(
        matches!(fault.details(), Some(FaultDetails::Unrecognized(value)) if value == &wire["details"])
    );
    assert!(!fault.is_a(FaultClass::Session));
    assert!(!fault.is_a(FaultClass::Host));
    assert_eq!(serde_json::to_value(&fault).unwrap(), wire);
    assert!(fault.to_string().contains("3599"));
    fault.validate().unwrap();
}

#[test]
fn forward_compatibility_does_not_relax_registered_mapping_or_known_details() {
    for wire in [
        json!({"type":"HOST_ACCESS_INVALID","code":1499,"message":"wrong registered code"}),
        json!({"type":"HOST_UNKNOWN_FIXTURE","code":1001,"message":"known code alias"}),
        json!({"type":"HOST_ACCESS_INVALID","code":1001,"message":"wrong known details","details":{"future":true}}),
        json!({"type":"SESSION_HISTORY_WRITE_FAILED","code":3301,"message":"invalid schema","details":{"stage":"future"}}),
    ] {
        assert!(serde_json::from_value::<Fault>(wire).is_err());
    }
    assert!(
        Fault::new(FaultKind::HostAccessInvalid, "known")
            .with_details(FaultDetails::Unrecognized(json!({})))
            .is_err()
    );
    assert!(
        serde_json::from_value::<Fault>(unknown())
            .unwrap()
            .with_details(FaultDetails::HistoryWrite(HistoryWriteDetails {
                stage: HistoryWriteStage::Write
            }))
            .is_err()
    );
}

#[test]
fn unknown_faults_survive_nested_partial_creation_receipts() {
    // Only the unfamiliar fault is synthetic; construct the receipt with the
    // public typed shape so its partial-creation facts are checked normally.
    let fault: Fault = serde_json::from_value(unknown()).unwrap();
    let receipt = AgentCreateReceipt {
        host_id: HostId::new().unwrap(),
        host_incarnation: HostIncarnation::new().unwrap(),
        operation_id: OperationId::new().unwrap(),
        agent_id: Some(AgentId::new().unwrap()),
        session_id: None,
        message_id: None,
        result: AgentCreateResult::without_delivery(AgentCreateSteps {
            agent: CreateStep::Succeeded {},
            session: CreateStep::Failed {
                error: fault.clone(),
            },
            message: None,
        }),
    };
    let wire = serde_json::to_value(&receipt).unwrap();
    let decoded: AgentCreateReceipt = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(decoded, receipt);
    assert_eq!(serde_json::to_value(decoded).unwrap(), wire);
}

#[test]
fn ensure_diagnostic_id_attaches_missing_id_and_preserves_existing_id() {
    let generated =
        Fault::new(FaultKind::TurnModelRequestFailed, "local timeout").ensure_diagnostic_id();
    let id = generated.diagnostic_id().expect("generated diagnostic_id");
    assert!(id.starts_with("d_"));
    assert_eq!(id.len(), 2 + DIAGNOSTIC_ID_LENGTH);

    let preserved = Fault::new(FaultKind::TurnModelRequestFailed, "local timeout")
        .with_diagnostic_id("origin-diag-id")
        .ensure_diagnostic_id();
    assert_eq!(preserved.diagnostic_id(), Some("origin-diag-id"));
}

#[test]
fn delegation_blockers_share_one_lifecycle_fault_and_retire_3105() {
    let kind = FaultKind::SessionDelegationActive;
    assert_eq!(kind.code(), 3104);
    assert_eq!(kind.type_name(), "SESSION_DELEGATION_ACTIVE");
    assert!(kind.is_a(FaultClass::SessionLifecycle));
    assert!(!FAULT_KINDS.iter().any(|kind| kind.code() == 3105));
}

#[test]
fn error_codes_doc_matches_fault_registry() {
    use std::collections::BTreeSet;
    let doc_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("docs")
        .join("error-codes.md");
    let content = std::fs::read_to_string(&doc_path)
        .unwrap_or_else(|err| panic!("failed to read {}: {err}", doc_path.display()));
    assert!(content.contains(&format!(
        "Total registered leaves: **{}**.",
        FAULT_KINDS.len()
    )));
    let mut registered = BTreeSet::new();
    for kind in FAULT_KINDS {
        let code = kind.code();
        let name = kind.type_name();
        registered.insert((code, name.to_owned()));
        let row_prefix = format!("| `{code}` | `{name}` |");
        assert!(
            content.contains(&row_prefix),
            "docs/error-codes.md is missing registered fault row `{row_prefix}`"
        );
    }
    let mut documented = BTreeSet::new();
    for line in content.lines() {
        let trimmed = line.trim();
        let Some(rest) = trimmed.strip_prefix("| `") else {
            continue;
        };
        let Some((code_str, rest)) = rest.split_once("` | `") else {
            continue;
        };
        let Some((name, _)) = rest.split_once("` |") else {
            continue;
        };
        if code_str.len() == 4
            && let Ok(code) = code_str.parse::<u16>()
        {
            assert!(
                documented.insert((code, name.to_owned())),
                "duplicate fault row in docs/error-codes.md: {code} {name}"
            );
        }
    }
    assert_eq!(
        documented, registered,
        "docs/error-codes.md fault rows drifted from FAULT_KINDS in crates/host-protocol/src/fault.rs"
    );
}
