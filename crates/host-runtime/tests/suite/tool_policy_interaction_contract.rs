use crate::support::{invocation, spec};

use minicore_host_runtime::tools::{
    ApprovalDecision, ApprovalRequest, ApprovalRisk, ToolDecision, ToolInvocation, ToolPolicy,
    ToolPolicyError, ToolPolicyRequest, ToolSpec,
};
use minicore_host_runtime::value::Text;
use minicore_host_runtime::{
    InteractionAnswer, InteractionId, InteractionKind, PendingInteraction, ToolCallId,
};
use serde_json::json;

fn interaction_id() -> InteractionId {
    "9k3m7x2p5v8c4r6t0w1z".parse().unwrap()
}

fn tool_call_id() -> ToolCallId {
    "call_00000000000000000000000000000001".parse().unwrap()
}

fn decision_kind(decision: &ToolDecision) -> &'static str {
    match decision {
        ToolDecision::Allow => "allow",
        ToolDecision::InvalidInvocation { .. } => "invalid_invocation",
        ToolDecision::Deny { .. } => "deny",
        ToolDecision::RequireApproval { .. } => "require_approval",
    }
}

fn approval_decision_kind(decision: ApprovalDecision) -> &'static str {
    match decision {
        ApprovalDecision::AllowOnce => "allow_once",
        ApprovalDecision::Deny => "deny",
    }
}

fn approval_risk_kind(risk: ApprovalRisk) -> &'static str {
    match risk {
        ApprovalRisk::Low => "low",
        ApprovalRisk::Medium => "medium",
        ApprovalRisk::High => "high",
    }
}

#[derive(Clone)]
struct FixedPolicy {
    decision: ToolDecision,
}

impl ToolPolicy for FixedPolicy {
    fn decide(&self, _request: ToolPolicyRequest<'_>) -> Result<ToolDecision, ToolPolicyError> {
        Ok(self.decision.clone())
    }
}

struct InspectPolicy {
    invocation: ToolInvocation,
    spec: ToolSpec,
}

impl ToolPolicy for InspectPolicy {
    fn decide(&self, request: ToolPolicyRequest<'_>) -> Result<ToolDecision, ToolPolicyError> {
        assert_eq!(request.invocation, &self.invocation);
        assert_eq!(request.spec, &self.spec);
        Ok(ToolDecision::Allow)
    }
}

fn policy_request<'a>(invocation: &'a ToolInvocation, spec: &'a ToolSpec) -> ToolPolicyRequest<'a> {
    ToolPolicyRequest { invocation, spec }
}

#[test]
fn policy_port_is_sync_send_and_returns_only_typed_decisions() {
    fn assert_policy<T: ToolPolicy + Send + Sync + 'static>() {}

    assert_policy::<FixedPolicy>();
    let invocation = invocation("deploy", json!({"target": "production"}));
    let spec = spec("deploy", "deploy one release");
    let approval = ApprovalRequest::new("approve deployment", ApprovalRisk::High).unwrap();
    let decisions = [
        ToolDecision::Allow,
        ToolDecision::invalid_invocation("missing required field `target`").unwrap(),
        ToolDecision::deny("blocked by policy").unwrap(),
        ToolDecision::require_approval(approval.clone()).unwrap(),
    ];

    for expected in decisions {
        let policy = FixedPolicy {
            decision: expected.clone(),
        };
        assert_eq!(
            policy.decide(policy_request(&invocation, &spec)).unwrap(),
            expected
        );
    }

    assert_eq!(decision_kind(&ToolDecision::Allow), "allow");
    assert_eq!(
        approval_decision_kind(ApprovalDecision::AllowOnce),
        "allow_once"
    );
    assert_eq!(approval_decision_kind(ApprovalDecision::Deny), "deny");
    assert_eq!(approval_risk_kind(ApprovalRisk::Low), "low");
    assert_eq!(approval_risk_kind(ApprovalRisk::Medium), "medium");
    assert_eq!(approval_risk_kind(ApprovalRisk::High), "high");

    assert!(matches!(
        ToolDecision::RequireApproval { request: approval },
        ToolDecision::RequireApproval {
            request: ApprovalRequest {
                risk: ApprovalRisk::High,
                ..
            }
        }
    ));
}

#[test]
fn policy_request_borrows_exact_invocation_and_spec() {
    let invocation = invocation("deploy", json!({"target": "production"}));
    let spec = spec("deploy", "deploy one release");
    let request = policy_request(&invocation, &spec);
    assert!(std::ptr::eq(request.invocation, &invocation));
    assert!(std::ptr::eq(request.spec, &spec));
    let expected_invocation = request.invocation.clone();
    let expected_spec = request.spec.clone();

    let policy = InspectPolicy {
        invocation: expected_invocation,
        spec: expected_spec,
    };
    assert_eq!(policy.decide(request), Ok(ToolDecision::Allow));
}

#[test]
fn policy_text_is_checked_at_the_exact_boundary_and_debug_is_redacted() {
    let exact = "x".repeat(4_096);
    let oversized = "x".repeat(256 * 1024 + 1);
    assert!(ToolDecision::deny(&exact).is_ok());
    let large_denial = ToolDecision::deny(&oversized).unwrap();
    assert!(matches!(large_denial, ToolDecision::Deny { reason } if reason.as_str() == oversized));
    assert_eq!(
        ToolDecision::deny(""),
        Err(ToolPolicyError::InvalidDecision)
    );
    assert_eq!(
        ToolDecision::invalid_invocation("bad\0reason"),
        Err(ToolPolicyError::InvalidDecision)
    );
    assert_eq!(
        ToolDecision::InvalidInvocation {
            reason: Text::new(""),
        }
        .validate(),
        Err(ToolPolicyError::InvalidDecision)
    );
    assert!(ApprovalRequest::new(&exact, ApprovalRisk::Low).is_ok());
    let large_approval = ApprovalRequest::new(&oversized, ApprovalRisk::Medium).unwrap();
    assert_eq!(large_approval.prompt.as_str(), oversized);
    assert_eq!(
        ApprovalRequest::new("", ApprovalRisk::High),
        Err(ToolPolicyError::InvalidDecision)
    );

    let invalid_approval = ApprovalRequest {
        prompt: Text::new("bad\0prompt"),
        risk: ApprovalRisk::High,
    };
    assert_eq!(
        invalid_approval.validate(),
        Err(ToolPolicyError::InvalidDecision)
    );
    let invalid_denial = ToolDecision::Deny {
        reason: Text::new(""),
    };
    assert_eq!(
        invalid_denial.validate(),
        Err(ToolPolicyError::InvalidDecision)
    );

    let denial = ToolDecision::deny("private denial reason").unwrap();
    let invalid = ToolDecision::invalid_invocation("private invalid argument reason").unwrap();
    let approval = ApprovalRequest::new("private approval prompt", ApprovalRisk::Medium).unwrap();
    let invocation = invocation("deploy", json!({"target": "production"}));
    let spec = spec("deploy", "deploy one release");
    let request = policy_request(&invocation, &spec);
    for (debug, secret) in [
        (format!("{invalid:?}"), "private invalid argument reason"),
        (format!("{denial:?}"), "private denial reason"),
        (format!("{approval:?}"), "private approval prompt"),
        (format!("{request:?}"), "production"),
    ] {
        assert!(!debug.contains(secret));
    }
}

fn pending(kind: InteractionKind) -> PendingInteraction {
    PendingInteraction {
        interaction_id: interaction_id(),
        tool_call_id: tool_call_id(),
        tool_name: "deploy".parse().unwrap(),
        kind,
    }
}

#[test]
fn pending_interactions_keep_checked_ids_kinds_and_redacted_debug() {
    let approval = ApprovalRequest::new("approve secret deploy", ApprovalRisk::High).unwrap();
    let pending_approval = pending(InteractionKind::Approval(approval));
    assert_eq!(pending_approval.interaction_id, interaction_id());
    assert_eq!(pending_approval.tool_call_id, tool_call_id());
    assert_eq!(pending_approval.tool_name.as_str(), "deploy");
    assert!(!format!("{pending_approval:?}").contains("approve secret deploy"));
}

#[test]
fn interaction_answers_validate_approval_decisions() {
    let pending_approval = pending(InteractionKind::Approval(
        ApprovalRequest::new("approve", ApprovalRisk::Low).unwrap(),
    ));
    let allow_once = InteractionAnswer::Approval(ApprovalDecision::AllowOnce);
    let deny = InteractionAnswer::Approval(ApprovalDecision::Deny);
    assert!(pending_approval.validate_answer(&allow_once).is_ok());
    assert!(pending_approval.validate_answer(&deny).is_ok());
}
