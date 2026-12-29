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
        let policy = Policy::new(mode, true, true, true, None, None);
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
    let ask = Policy::new(ApprovalMode::Ask, true, true, true, None, None);
    let auto = Policy::new(ApprovalMode::Auto, true, true, true, None, None);
    for args in [
        json!({"action":"inspect"}),
        json!({"action":"inspect","target":"overview"}),
        json!({"action":"inspect","target":"self","limit":4}),
        json!({"action":"wait"}),
        json!({"action":"wait","targets":["worker"]}),
        json!({"action":"wait","timeout_ms":0}),
    ] {
        let call = request("agent", args);
        for policy in [&ask, &auto] {
            assert_eq!(policy.decide(call.request()).unwrap(), ToolDecision::Allow);
        }
    }
    use ApprovalRisk::{High, Medium};
    let task = "9k3m7x2p5v8c4r6t0w1z";
    let approval_cases: &[(Value, ApprovalRisk, &[&str])] = &[
        (
            json!({"action":"create","alias":"worker"}),
            Medium,
            &["create", "worker"],
        ),
        (
            json!({"action":"create","agent":"reviewer","alias":"worker","text":"private-task"}),
            Medium,
            &["create", "reviewer", "worker", "initial task"],
        ),
        (
            json!({"action":"delegate","target":"worker","text":"private-task"}),
            Medium,
            &["delegate", "worker"],
        ),
        (
            json!({"action":"delegate","target":"worker","text":"private-task","model":"provider/new","reasoning":"high"}),
            Medium,
            &[
                "worker",
                "provider/new",
                "high",
                "existing history will be sent to the selected model",
            ],
        ),
        (
            json!({"action":"delegate","target":"worker","text":"private-task","reasoning":"low"}),
            Medium,
            &[
                "worker",
                "low",
                "existing history will be sent to the selected model",
            ],
        ),
        (
            json!({"action":"send","target":"parent","text":"private-task"}),
            Medium,
            &["send", "parent"],
        ),
        (
            json!({"action":"send","target":"children","text":"private-task"}),
            Medium,
            &["send", "all children"],
        ),
        (
            json!({"action":"send","target":"worker","text":"private-task","mode":"follow_up"}),
            Medium,
            &["send", "worker", "follow_up"],
        ),
        (
            json!({"action":"inspect","target":"parent"}),
            Medium,
            &["history", "parent"],
        ),
        (
            json!({"action":"inspect","target":"worker"}),
            Medium,
            &["history", "worker"],
        ),
        (
            json!({"action":"control","command":"cancel","target":"worker"}),
            Medium,
            &["cancel", "worker", "active delegation"],
        ),
        (
            json!({"action":"control","command":"cancel","target":"children"}),
            Medium,
            &["cancel", "all your active delegations", "children"],
        ),
        (
            json!({"action":"control","command":"cancel","target":"worker","task_message_id":task}),
            Medium,
            &["cancel", "worker", task],
        ),
        (
            json!({"action":"control","command":"close","target":"worker"}),
            High,
            &["close", "worker"],
        ),
    ];
    for (args, risk, expected) in approval_cases {
        let call = request("agent", args.clone());
        assert_eq!(
            auto.decide(call.request()).unwrap(),
            ToolDecision::Allow,
            "{args}"
        );
        let ToolDecision::RequireApproval { request } = ask.decide(call.request()).unwrap() else {
            panic!("expected approval for {args}");
        };
        assert_eq!(request.risk, *risk);
        let prompt = request.prompt.as_str();
        assert!(!prompt.contains("private-task"));
        for fragment in *expected {
            assert!(
                prompt.contains(fragment),
                "{prompt} must identify {fragment}"
            );
        }
    }
}

#[test]
fn malformed_agent_arguments_fail_before_policy_approval_or_execution() {
    let missing_target_cancel = json!({"action":"control","command":"cancel"});
    for mode in [ApprovalMode::Ask, ApprovalMode::Auto] {
        let policy = Policy::new(mode, true, true, true, None, None);
        for arguments in [
            json!({"action":"unknown"}),
            json!({"action":"update"}),
            missing_target_cancel.clone(),
            json!({"action":"wait","command":"unrecognized"}),
            json!({"action":"wait","timeout_ms":-1}),
            json!({"action":"create","member":"lead","text":"delegate child","allow_delegation":null}),
            json!({"action":"inspect","target":"overview","limit":5}),
            json!({"action":"delegate","target":"worker"}),
        ] {
            assert!(matches!(
                policy
                    .decide(request("agent", arguments).request())
                    .unwrap(),
                ToolDecision::InvalidInvocation { .. }
            ));
        }
        let ToolDecision::InvalidInvocation { reason } = policy
            .decide(request("agent", missing_target_cancel.clone()).request())
            .unwrap()
        else {
            panic!("malformed input is distinct from a policy refusal")
        };
        assert_eq!(
            reason.as_str(),
            format!(
                "invalid agent arguments: {}",
                AgentAction::parse(&missing_target_cancel)
                    .unwrap_err()
                    .message()
            )
        );
        let mut mismatched = request("read", json!({}));
        mismatched.spec = request("write", json!({})).spec;
        assert!(matches!(
            policy.decide(mismatched.request()).unwrap(),
            ToolDecision::Deny { .. }
        ));
    }
}

#[tokio::test]
async fn approval_binds_live_turn_targets_and_rejects_alias_or_children_changes_before_dispatch() {
    use crate::{
        AgentTool, BoundResources, Host, InteractionRequestData, PreparedTurnBinding,
        ResourceFuture, ResourceResolver,
    };
    use minicore_host_protocol::*;
    use minicore_host_runtime::{
        ExecutionConfig, ExecutionOptions,
        model::{
            Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelMessage,
            ModelRequest, ModelStartFuture, ModelStream,
        },
        prompt::DefaultPromptProvider,
        tools::{ToolResultOutcome, ToolSet},
    };
    use std::{sync::Arc, time::Duration};
    use tokio::{sync::mpsc, time::timeout};

    // Only the delegated lead issues calls. Each real Runtime approval is a
    // deterministic gate between capturing the target and executing the tool.
    struct HeldModel {
        descriptor: ModelDescriptor,
        turn: TurnCapability,
        started: mpsc::UnboundedSender<(TurnCapability, ModelRequest)>,
    }
    impl Model for HeldModel {
        fn descriptor(&self) -> &ModelDescriptor {
            &self.descriptor
        }
        fn start<'a>(
            &'a self,
            request: ModelRequest,
            ctx: ModelCallContext,
        ) -> ModelStartFuture<'a> {
            self.started.send((self.turn.clone(), request)).unwrap();
            let delegated = self.turn.active_delegation_context().is_some();
            Box::pin(async move {
                let (id, target) = match (delegated, ctx.request_index) {
                    (true, 0) => ("late-alias", "worker"),
                    (true, 1) => ("expanded", "children"),
                    (true, 2) => ("unchanged", "children"),
                    (true, 3) => ("retry-alias", "worker"),
                    (true, 4) => ("reordered", "children"),
                    _ => return Ok(Box::pin(futures_util::stream::pending()) as ModelStream),
                };
                let args = json!({"action":"send","target":target,"text":"private"});
                let events = [
                    ModelEvent::ToolCallStart {
                        tool_call_id: id.parse().unwrap(),
                        tool_name: "agent".parse().unwrap(),
                    },
                    ModelEvent::tool_call_arguments_delta(id.parse().unwrap(), args.to_string()),
                    ModelEvent::ToolCallEnd {
                        tool_call_id: id.parse().unwrap(),
                    },
                    ModelEvent::Finish {
                        reason: ModelFinishReason::ToolCalls,
                    },
                ];
                Ok(Box::pin(futures_util::stream::iter(events.into_iter().map(Ok))) as ModelStream)
            })
        }
    }
    struct Resources(mpsc::UnboundedSender<(TurnCapability, ModelRequest)>);
    impl ResourceResolver for Resources {
        fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
            Ok(())
        }
        fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
            unreachable!("must prepare a Turn binding")
        }
        fn resolve_for_turn<'a>(
            &'a self,
            config: &'a SessionConfig,
            binding: PreparedTurnBinding,
        ) -> ResourceFuture<'a> {
            Box::pin(async move {
                let model = HeldModel {
                    descriptor: ModelDescriptor::new(
                        config.model.clone(),
                        128_000,
                        [config.reasoning].into(),
                        true,
                    )
                    .unwrap(),
                    turn: binding.capability(),
                    started: self.0.clone(),
                };
                let mut tools = ToolSet::builder();
                tools.register(AgentTool::new(
                    binding.capability(),
                    binding.collaboration()?,
                ));
                let tools = tools.build().unwrap();
                let policy = crate::runtime_resources::approval_policy(
                    ApprovalMode::Ask,
                    None,
                    &tools,
                    Some(binding.capability()),
                );
                Ok(BoundResources {
                    replay_origin: None,
                    execution: ExecutionConfig::new(
                        Arc::new(model),
                        config.reasoning,
                        tools,
                        Some(policy),
                        Arc::new(DefaultPromptProvider::new(None)),
                    )
                    .unwrap(),
                    options: ExecutionOptions::default(),
                })
            })
        }
    }

    let (started, mut turns) = mpsc::unbounded_channel();
    let host = Host::memory(Arc::new(Resources(started))).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let create = async |name: &str| {
        host.create_agent_async(
            &caller,
            AgentCreate {
                name: name.into(),
                mode: StorageMode::Memory,
                config: AgentConfig::default(),
                operation_id: OperationId::new().unwrap(),
                initial_message: None,
            },
        )
        .await
        .unwrap()
        .session_id
        .unwrap()
    };
    let root = create("root").await;
    let lead = create("lead").await;
    let worker = create("worker").await;
    let other = create("other").await;
    for target in [&worker, &other] {
        host.session_pause(
            &caller,
            SessionControlRequest {
                target: target.into(),
                operation_id: OperationId::new().unwrap(),
                binding: BindingExpectation::Current {},
            },
        )
        .unwrap();
    }
    host.send(
        &caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                text: "start".into(),
                mode: MessageMode::FollowUp,
                in_reply_to: None,
            },
            root.clone(),
        ),
    )
    .unwrap();
    let (root_turn, _) = timeout(Duration::from_secs(5), turns.recv())
        .await
        .unwrap()
        .unwrap();
    let delegate = |turn: &TurnCapability, target: &SessionId, alias: &str, allow| {
        turn.delegate_to_session(
            target.clone(),
            "work".into(),
            Some(alias.into()),
            None,
            Some(allow),
            ToolCallRef {
                turn_id: turn.source().turn.turn_id.clone(),
                tool_call_id: alias.parse().unwrap(),
            },
        )
        .unwrap()
        .1
        .task_message_id
    };
    delegate(&root_turn, &lead, "worker", true);
    let (lead_turn, _) = timeout(Duration::from_secs(5), turns.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lead_turn.source().session.session_id, lead);
    let pending = async |id: &str| {
        let mut states = host.session_states(&caller, &(&lead).into()).unwrap();
        timeout(Duration::from_secs(5), async {
            loop {
                if let Some(waiting) = states
                    .snapshot()
                    .unwrap()
                    .data
                    .pending_interactions
                    .into_iter()
                    .find(|p| p.tool_call_id.as_str() == id)
                {
                    let InteractionRequestData::Approval { prompt, .. } = waiting.request;
                    break (waiting.interaction_id, prompt);
                }
                states.changed().await.unwrap();
            }
        })
        .await
        .unwrap()
    };
    let approve = |interaction_id| {
        host.answer_interaction(
            &caller,
            InteractionAnswerRequest {
                target: (&lead).into(),
                operation_id: OperationId::new().unwrap(),
                binding: BindingExpectation::Current {},
                interaction_id,
                decision: ApprovalDecision::AllowOnce,
            },
        )
        .unwrap();
    };
    let mut next_result = async |id: &str, expected: ToolResultOutcome| {
        let (turn, request) = timeout(Duration::from_secs(5), turns.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn.source(), lead_turn.source());
        let Some((tool_call_id, output, outcome)) =
            request
                .messages()
                .iter()
                .rev()
                .find_map(|message| match message {
                    ModelMessage::Tool {
                        tool_call_id,
                        output,
                        outcome,
                    } => Some((tool_call_id, output, outcome)),
                    _ => None,
                })
        else {
            panic!("expected tool result")
        };
        assert_eq!(tool_call_id.as_str(), id);
        assert_eq!(*outcome, expected);
        if expected == ToolResultOutcome::Failed {
            assert!(
                output
                    .content()
                    .as_str()
                    .contains("submit a new call for approval")
            );
        }
    };
    let check_queues = |messages_to_worker: usize, messages_to_other: usize| {
        for (target, sent) in [(&worker, messages_to_worker), (&other, messages_to_other)] {
            let state = host.session_state(&caller, &target.into()).unwrap().data;
            assert_eq!(state.agent_next_step.len(), sent);
            assert_eq!(state.agent_next_turn.len(), 1);
        }
    };
    let (id, label) = pending("late-alias").await;
    assert!(label.contains("worker (unresolved)"));
    let first_worker_task = delegate(&lead_turn, &worker, "worker", false);
    approve(id);
    next_result("late-alias", ToolResultOutcome::Failed).await;
    let (id, label) = pending("expanded").await;
    assert!(label.contains(worker.as_str()) && !label.contains(other.as_str()));
    delegate(&lead_turn, &other, "other", false);
    approve(id);
    next_result("expanded", ToolResultOutcome::Failed).await;
    check_queues(0, 0);
    let (id, label) = pending("unchanged").await;
    assert!(label.contains(worker.as_str()) && label.contains(other.as_str()));
    approve(id);
    next_result("unchanged", ToolResultOutcome::Success).await;
    check_queues(1, 1);
    let (id, label) = pending("retry-alias").await;
    assert!(label.contains(&format!("worker ({worker})")));
    approve(id);
    next_result("retry-alias", ToolResultOutcome::Success).await;
    check_queues(2, 1);
    // Adding a second task on `worker` keeps active order `[worker, other]`.
    // Settling the first task while approval is pending flips order to `[other, worker]`
    // without changing the approved target set `{worker, other}`.
    lead_turn
        .delegate_to_session(
            worker.clone(),
            "second work".into(),
            None,
            None,
            Some(false),
            ToolCallRef {
                turn_id: lead_turn.source().turn.turn_id.clone(),
                tool_call_id: "worker-second".parse().unwrap(),
            },
        )
        .unwrap();
    let before_order: Vec<_> = lead_turn
        .collaboration()
        .unwrap()
        .active_outgoing_targets(&lead)
        .into_iter()
        .map(|(_, s)| s.session_id)
        .collect();
    assert_eq!(before_order, vec![worker.clone(), other.clone()]);
    let (id, label) = pending("reordered").await;
    assert!(label.contains(worker.as_str()) && label.contains(other.as_str()));
    lead_turn
        .cancel_delegations(worker.clone(), Some(first_worker_task))
        .unwrap();
    let after_order: Vec<_> = lead_turn
        .collaboration()
        .unwrap()
        .active_outgoing_targets(&lead)
        .into_iter()
        .map(|(_, s)| s.session_id)
        .collect();
    assert_eq!(after_order, vec![other.clone(), worker.clone()]);
    approve(id);
    next_result("reordered", ToolResultOutcome::Success).await;
    check_queues(3, 2);
    let auto = crate::runtime_resources::approval_policy(
        ApprovalMode::Auto,
        None,
        &ToolSet::default(),
        Some(lead_turn.clone()),
    );
    let call = request(
        "agent",
        json!({"action":"send","target":"children","text":"hello"}),
    );
    assert_eq!(auto.decide(call.request()).unwrap(), ToolDecision::Allow);
    assert!(
        lead_turn
            .take_approved_agent_target(call.invocation.tool_call_id())
            .is_none()
    );
    let policy = crate::runtime_resources::approval_policy(
        ApprovalMode::Ask,
        None,
        &ToolSet::default(),
        Some(lead_turn.clone()),
    );
    let prompt = |args| {
        let ToolDecision::RequireApproval { request } =
            policy.decide(request("agent", args).request()).unwrap()
        else {
            panic!("approval required")
        };
        request.prompt.as_str().to_owned()
    };
    let inspect = json!({"action":"inspect","target":"worker"});
    let broadcast = json!({"action":"send","target":"children","text":"private"});
    for args in [
        broadcast,
        json!({"action":"control","command":"cancel","target":"children"}),
    ] {
        let text = prompt(args);
        assert!(
            text.contains("children")
                && text.contains(worker.as_str())
                && text.contains(other.as_str())
        );
        assert!(!text.contains(root.as_str()) && !text.contains(lead.as_str()));
    }
    for args in [
        inspect,
        json!({"action":"control","command":"close","target":"worker"}),
        json!({"action":"control","command":"cancel","target":"worker"}),
    ] {
        assert!(prompt(args).contains(&format!("worker ({worker})")));
    }
    assert!(
        prompt(json!({"action":"send","target":"parent","text":"private"}))
            .contains(&format!("parent ({root})"))
    );
    let text = prompt(
        json!({"action":"delegate","target":"worker","model":"provider/new","reasoning":"high","text":"private"}),
    );
    assert!(text.contains(&format!("worker ({worker})")));
    assert!(text.contains("model=provider/new") && text.contains("reasoning=\"high\""));
    assert!(text.contains("existing history will be sent to the selected model"));
    assert!(!text.contains("private"));
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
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
            None,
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
        let policy = Policy::new(mode, false, false, false, None, None);
        for (name, arguments) in [
            ("read", json!({})),
            ("find_history", json!({})),
            ("agent", json!({"action":"wait","timeout_ms":0})),
            ("agent", json!({"action":"inspect","target":"overview"})),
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

    let ask = Policy::new(
        ApprovalMode::Ask,
        true,
        true,
        true,
        Some(workspace.clone()),
        None,
    );
    let auto = Policy::new(
        ApprovalMode::Auto,
        true,
        true,
        true,
        Some(workspace.clone()),
        None,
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
        None,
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
    let ask = Policy::new(
        ApprovalMode::Ask,
        true,
        true,
        true,
        Some(root.to_owned()),
        None,
    );
    assert!(!matches!(
        ask.decide(request("read", json!({"path":"dangling/file.txt"})).request())
            .unwrap(),
        ToolDecision::Allow
    ));
}
