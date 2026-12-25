use super::*;
use minicore_host_runtime::{
    ToolCallId,
    tools::{ToolInvocation, ToolSpec},
};
use serde_json::{Value, json};

struct PolicyFixture {
    invocation: ToolInvocation,
    spec: ToolSpec,
}

impl PolicyFixture {
    fn request(&self) -> ToolPolicyRequest<'_> {
        ToolPolicyRequest {
            invocation: &self.invocation,
            spec: &self.spec,
        }
    }
}

fn request(name: &str, arguments: Value) -> PolicyFixture {
    PolicyFixture {
        invocation: ToolInvocation::new(
            ToolCallId::new("policy-fixture-call").unwrap(),
            name.parse().unwrap(),
            arguments,
        )
        .unwrap(),
        spec: ToolSpec::new(
            name.parse().unwrap(),
            "Explicit policy test declaration",
            json!({"type":"object"}),
        )
        .unwrap(),
    }
}

fn assert_mode_decision(mode: ApprovalMode, decision: ToolDecision, read_only: bool) {
    decision.validate().unwrap();
    match (mode, read_only, decision) {
        (ApprovalMode::Auto, _, ToolDecision::Allow) | (_, true, ToolDecision::Allow) => {}
        (ApprovalMode::Ask, false, ToolDecision::RequireApproval { request }) => {
            assert_eq!(request.risk, ApprovalRisk::Medium);
        }
        other => panic!("unexpected policy decision: {other:?}"),
    }
}

#[test]
fn ordinary_and_external_tools_follow_the_two_mode_table() {
    for mode in [ApprovalMode::Ask, ApprovalMode::Auto] {
        let policy = Policy::new(mode, true, true, true, None);
        for name in [
            "read",
            "find_history",
            "write",
            "edit",
            "bash",
            "registered_external",
        ] {
            assert_mode_decision(
                mode,
                policy.decide(request(name, json!({})).request()).unwrap(),
                matches!(name, "read" | "find_history"),
            );
        }
    }
}

#[test]
fn all_valid_agent_branches_are_classified_from_the_dispatch_parser() {
    let actions = vec![
        (
            json!({"action":"create","member":"child-1","text":"delegate child"}),
            false,
        ),
        (
            json!({"action":"create","agent":"reviewer","member":"child-2","text":"delegate child","model":"gpt-5","reasoning":"high","instructions":"extra","workspace":"/tmp/ws","mode":"persistent","allow_delegation":true}),
            false,
        ),
        (
            json!({"action":"send","target":"parent","text":"progress"}),
            false,
        ),
        (
            json!({"action":"send","member":"child-1","text":"peer ping","mode":"follow_up"}),
            false,
        ),
        (
            json!({"action":"send","target":"children","text":"broadcast"}),
            false,
        ),
        (
            json!({"action":"control","command":"cancel","member":"child-1","keep_inbox":true}),
            false,
        ),
        (
            json!({"action":"control","command":"close","member":"child-1"}),
            false,
        ),
        (
            json!({"action":"control","command":"close","scope":true}),
            false,
        ),
        (json!({"action":"inspect"}), true),
        (json!({"action":"inspect","target":"team"}), true),
        (json!({"action":"inspect","target":"parent"}), true),
        (json!({"action":"inspect","target":"self","limit":4}), true),
        (json!({"action":"inspect","member":"child-1"}), true),
        (json!({"action":"wait"}), true),
        (json!({"action":"wait","members":["child-1"]}), true),
        (json!({"action":"wait","timeout_ms":0}), true),
    ];
    for mode in [ApprovalMode::Ask, ApprovalMode::Auto] {
        let policy = Policy::new(mode, true, true, true, None);
        for (arguments, read_only) in &actions {
            AgentAction::parse(arguments.clone()).expect("valid production dispatch branch");
            assert_mode_decision(
                mode,
                policy
                    .decide(request("agent", arguments.clone()).request())
                    .unwrap(),
                *read_only,
            );
        }
    }
}

#[test]
fn malformed_agent_arguments_fail_before_policy_approval_or_execution() {
    let missing_member_cancel = json!({"action":"control","command":"cancel"});
    for mode in [ApprovalMode::Ask, ApprovalMode::Auto] {
        let policy = Policy::new(mode, true, true, true, None);
        for arguments in [
            json!({"action":"unknown"}),
            json!({"action":"update"}),
            missing_member_cancel.clone(),
            json!({"action":"wait","command":"unrecognized"}),
            json!({"action":"wait","timeout_ms":-1}),
            json!({"action":"create","member":"lead","text":"delegate child","allow_delegation":null}),
            json!({"action":"inspect","target":"team","limit":5}),
        ] {
            assert!(matches!(
                policy
                    .decide(request("agent", arguments).request())
                    .unwrap(),
                ToolDecision::InvalidInvocation { .. }
            ));
        }
        let ToolDecision::InvalidInvocation { reason } = policy
            .decide(request("agent", missing_member_cancel.clone()).request())
            .unwrap()
        else {
            panic!("malformed input is distinct from a policy refusal")
        };
        assert_eq!(
            reason.as_str(),
            "invalid agent arguments: control command:\"cancel\" requires member"
        );
        let mut mismatched = request("read", json!({}));
        mismatched.spec = request("write", json!({})).spec;
        assert!(matches!(
            policy.decide(mismatched.request()).unwrap(),
            ToolDecision::Deny { .. }
        ));
    }
}

#[test]
fn approvals_do_not_cache_or_copy_arguments_into_prompts() {
    let workspace = tempfile::tempdir().unwrap();
    for _ in 0..2 {
        let policy = Policy::new(
            ApprovalMode::Ask,
            true,
            true,
            true,
            Some(workspace.path().to_path_buf()),
        );
        for _ in 0..2 {
            let decision = policy
                .decide(
                    request(
                        "write",
                        json!({"path":"private-path","content":"secret-fixture-content"}),
                    )
                    .request(),
                )
                .unwrap();
            let ToolDecision::RequireApproval { request } = decision else {
                panic!("each invocation needs its own approval")
            };
            assert_eq!(request.prompt.as_str(), "Allow tool `write` for this call?");
            assert_eq!(request.risk, ApprovalRisk::Medium);
            assert!(!format!("{request:?}").contains("secret-fixture-content"));
        }
    }
}

#[test]
fn external_names_cannot_claim_any_builtin_read_only_exemption() {
    for mode in [ApprovalMode::Ask, ApprovalMode::Auto] {
        let policy = Policy::new(mode, false, false, false, None);
        for (name, arguments) in [
            ("read", json!({})),
            ("find_history", json!({})),
            ("agent", json!({"action":"wait","timeout_ms":0})),
            ("agent", json!({"action":"inspect","target":"team"})),
        ] {
            assert_mode_decision(
                mode,
                policy.decide(request(name, arguments).request()).unwrap(),
                false,
            );
        }
    }
}

#[test]
fn cross_workspace_paths_require_approval_in_ask_and_allow_in_auto() {
    let parent = tempfile::tempdir().unwrap();
    let workspace = parent.path().join("ws");
    let sibling = parent.path().join("other");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&sibling).unwrap();
    std::fs::write(workspace.join("inside.txt"), "ok").unwrap();
    std::fs::write(sibling.join("outside.txt"), "ext").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&sibling, workspace.join("ext-link")).unwrap();

    let ask = Policy::new(ApprovalMode::Ask, true, true, true, Some(workspace.clone()));
    let auto = Policy::new(
        ApprovalMode::Auto,
        true,
        true,
        true,
        Some(workspace.clone()),
    );

    // Inside workspace read is allowed without approval in Ask mode.
    assert_eq!(
        ask.decide(request("read", json!({"path":"inside.txt"})).request())
            .unwrap(),
        ToolDecision::Allow
    );

    // Reading MiniCore's own spilled output log directory is also auto-allowed in Ask mode.
    let log_file = crate::local_tools::output_log_dir().join("probe-stdout.log");
    assert_eq!(
        ask.decide(request("read", json!({"path": log_file.to_string_lossy()})).request())
            .unwrap(),
        ToolDecision::Allow
    );

    // Outside-workspace read requires Medium approval in Ask mode (including symlinks).
    let outside_abs = sibling.join("outside.txt").to_string_lossy().into_owned();
    #[allow(unused_mut)]
    let mut outside_reads = vec![outside_abs.clone(), "../other/outside.txt".to_owned()];
    #[cfg(unix)]
    outside_reads.push("ext-link/outside.txt".to_owned());
    for raw in &outside_reads {
        let decision = ask
            .decide(request("read", json!({"path": raw})).request())
            .unwrap();
        let ToolDecision::RequireApproval { request: req } = decision else {
            panic!("expected outside read approval for {raw}, got {decision:?}");
        };
        assert_eq!(req.risk, ApprovalRisk::Medium);
        assert!(req.prompt.as_str().contains("outside workspace"));
        assert!(req.prompt.as_str().contains("outside.txt"));
        assert_eq!(
            auto.decide(request("read", json!({"path": raw})).request())
                .unwrap(),
            ToolDecision::Allow
        );
    }

    // Outside-workspace write/edit/bash require High approval in Ask, Allow in Auto.
    let sibling_str = sibling.to_string_lossy().into_owned();
    for (tool_name, args) in [
        ("write", json!({"path": outside_abs, "content": "x"})),
        (
            "edit",
            json!({"path": "../other/outside.txt", "old_text": "a", "new_text": "b"}),
        ),
        ("bash", json!({"command": "pwd", "cwd": sibling_str})),
        ("bash", json!({"command": "pwd", "cwd": ".."})),
    ] {
        let decision = ask
            .decide(request(tool_name, args.clone()).request())
            .unwrap();
        let ToolDecision::RequireApproval { request: req } = decision else {
            panic!("expected outside High approval for {tool_name}, got {decision:?}");
        };
        assert_eq!(req.risk, ApprovalRisk::High);
        assert!(req.prompt.as_str().contains("outside workspace"));
        assert_eq!(
            auto.decide(request(tool_name, args).request()).unwrap(),
            ToolDecision::Allow
        );
    }
}

#[test]
fn apply_patch_approves_all_targets_without_echoing_content() {
    let root = tempfile::tempdir().unwrap();
    let ask = Policy::new(
        ApprovalMode::Ask,
        true,
        true,
        true,
        Some(root.path().to_owned()),
    );
    let mut patch = String::from("*** Begin Patch\n");
    for i in 0..13 {
        patch.push_str(&format!("*** Add File: new-{i}\n+private text\n"));
    }
    patch.push_str("*** Update File: ../external.txt\n@@\n-old\n+new\n*** End Patch");
    let input = request("apply_patch", json!({"patch":patch}));
    let extra = request("apply_patch", json!({"patch":patch,"unknown":true}));
    assert!(matches!(
        ask.decide(extra.request()).unwrap(),
        ToolDecision::InvalidInvocation { .. }
    ));
    let ToolDecision::RequireApproval { request } = ask.decide(input.request()).unwrap() else {
        panic!("expected a single approval request")
    };
    assert_eq!(request.risk, ApprovalRisk::High);
    let prompt = request.prompt.as_str();
    assert_eq!(prompt.lines().count(), 15);
    assert!(prompt.contains("Update ../external.txt (outside workspace: "));
    assert!(!prompt.contains("private text"));
}

#[cfg(unix)]
#[test]
fn unresolved_symlink_is_not_classified_as_inside_workspace() {
    let workspace = tempfile::tempdir().unwrap();
    let root = workspace.path();
    std::os::unix::fs::symlink(root.join("absent"), root.join("dangling")).unwrap();
    assert!(resolve_policy_path(root, "dangling/file.txt").is_err());
    assert!(
        resolve_policy_path(root, "fresh/file.txt")
            .unwrap()
            .in_workspace
    );
    let ask = Policy::new(ApprovalMode::Ask, true, true, true, Some(root.to_owned()));
    assert!(!matches!(
        ask.decide(request("read", json!({"path":"dangling/file.txt"})).request())
            .unwrap(),
        ToolDecision::Allow
    ));
}
