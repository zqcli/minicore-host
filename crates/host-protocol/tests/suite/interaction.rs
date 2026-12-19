use minicore_host_protocol::*;
use serde_json::json;

#[test]
fn answer_request_requires_target_operation_interaction_and_decision() {
    let request = InteractionAnswerRequest {
        binding: BindingExpectation::Current {},
        target: SessionTarget {
            session_id: SessionId::new().unwrap(),
        },
        operation_id: OperationId::new().unwrap(),
        interaction_id: InteractionId::new().unwrap(),
        decision: ApprovalDecision::AllowOnce,
    };
    let value = serde_json::to_value(&request).unwrap();
    assert_eq!(
        serde_json::from_value::<InteractionAnswerRequest>(value.clone()).unwrap(),
        request
    );
    for field in [
        "binding",
        "target",
        "operation_id",
        "interaction_id",
        "decision",
    ] {
        let mut missing = value.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(serde_json::from_value::<InteractionAnswerRequest>(missing).is_err());
        let mut null = value.clone();
        null[field] = json!(null);
        assert!(serde_json::from_value::<InteractionAnswerRequest>(null).is_err());
    }
    let mut invalid = value;
    invalid["internal"] = json!(true);
    assert!(serde_json::from_value::<InteractionAnswerRequest>(invalid).is_err());
}

#[test]
fn answered_receipt_roundtrips_without_claiming_completion() {
    let receipt = InteractionAnswerReceipt {
        host_id: HostId::new().unwrap(),
        host_incarnation: HostIncarnation::new().unwrap(),
        agent_id: AgentId::new().unwrap(),
        session_id: SessionId::new().unwrap(),
        turn_id: TurnId::new().unwrap(),
        load_id: LoadId::new().unwrap(),
        interaction_id: InteractionId::new().unwrap(),
        operation_id: OperationId::new().unwrap(),
        result: InteractionAnswerResult {
            status: InteractionAnswerStatus::Answered,
        },
    };
    let value = serde_json::to_value(&receipt).unwrap();
    let decoded: InteractionAnswerReceipt = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(decoded, receipt);
    for status in ["completed", "cancelled", "pending"] {
        let mut invalid = value.clone();
        invalid["result"]["status"] = json!(status);
        assert!(serde_json::from_value::<InteractionAnswerReceipt>(invalid).is_err());
    }
    let mut invalid = value;
    invalid["result"]["retry"] = json!(true);
    assert!(serde_json::from_value::<InteractionAnswerReceipt>(invalid).is_err());
}

#[test]
fn approval_risk_and_decision_serialize_snake_case() {
    for (risk, wire) in [
        (ApprovalRisk::Low, "low"),
        (ApprovalRisk::Medium, "medium"),
        (ApprovalRisk::High, "high"),
    ] {
        assert_eq!(serde_json::to_value(risk).unwrap(), json!(wire));
        assert_eq!(
            serde_json::from_value::<ApprovalRisk>(json!(wire)).unwrap(),
            risk
        );
    }
    for (decision, wire) in [
        (ApprovalDecision::AllowOnce, "allow_once"),
        (ApprovalDecision::Deny, "deny"),
    ] {
        assert_eq!(serde_json::to_value(decision).unwrap(), json!(wire));
        assert_eq!(
            serde_json::from_value::<ApprovalDecision>(json!(wire)).unwrap(),
            decision
        );
    }
}
