use super::*;
use minicore_host_runtime::tools::ToolResultOutcome;
use std::sync::Arc;

struct BlockPatch;
impl BeforeToolcallHook for BlockPatch {
    fn meta(&self) -> HookMeta<'_> {
        HookMeta {
            priority: 0,
            extension_id: "test",
            hook_id: "deny-patch",
        }
    }
    fn before_toolcall<'a>(
        &'a self,
        ctx: &'a ToolcallHookContext,
    ) -> HookFuture<'a, ToolcallGateDecision> {
        Box::pin(async move {
            ToolcallGateDecision::Deny {
                reason: format!("blocked {}", ctx.tool_name),
            }
        })
    }
}

#[tokio::test]
async fn direct_mcp_cannot_skip_host_approval_or_hook_and_completion_respects_steer() {
    for mode in [ApprovalMode::Ask, ApprovalMode::Auto] {
        let f = storage::Fixture::new();
        let mut cfg = agy_host_config(&f.workspace);
        let patch = ToolBinding {
            name: "apply_patch".into(),
        };
        cfg.tools.push(patch.clone());
        let mut prepared = agy_builder()
            .unwrap()
            .prepare_with_credentials(cfg, empty_credentials())
            .await
            .unwrap();
        if mode == ApprovalMode::Auto {
            prepared = prepared
                .with_hooks(Arc::new(
                    HookRegistry::new()
                        .with_before_toolcall(Arc::new(BlockPatch))
                        .unwrap(),
                ))
                .unwrap();
        }
        let host = Host::memory_configured(prepared).unwrap();
        let conn = host.connect().unwrap();
        let caller = conn.caller();
        let mut config = agy_agent_config(
            &f.workspace,
            &f.command,
            &f.profile,
            "agy/gemini-4-hydrogen",
            &f.log,
        );
        config.session_defaults.execution.approval = mode;
        config.session_defaults.tools.push(patch);
        let created = host
            .create_agent_async(
                &caller,
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: "security".into(),
                    mode: StorageMode::Memory,
                    config,
                    default_session: None,
                    initial_message: None,
                },
            )
            .await
            .unwrap();
        let target = SessionRef {
            agent_id: created.agent_id.unwrap(),
            session_id: created.session_id.unwrap(),
        };
        let send = |text: &str| {
            host.send(
                &caller,
                SendMessage::new(
                    MessageInput {
                        message_id: MessageId::new().unwrap(),
                        mode: MessageMode::Steer,
                        text: text.into(),
                        in_reply_to: None,
                    },
                    target.clone(),
                ),
            )
            .unwrap()
        };
        let mut states = host.session_states(&caller, &target).unwrap();
        send("DIRECT_PATCH");
        if mode == ApprovalMode::Ask {
            let pending = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(interaction) = states
                        .snapshot()
                        .unwrap()
                        .data
                        .pending_interactions
                        .into_iter()
                        .next()
                    {
                        break interaction;
                    }
                    states.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            assert_eq!(pending.tool_call_id.as_str(), "hc_0");
            assert!(!f.workspace.join("created.txt").exists());
            let control = || SessionControlRequest {
                target: target.clone(),
                operation_id: OperationId::new().unwrap(),
            };
            host.session_pause(&caller, control()).unwrap();
            host.answer_interaction(
                &caller,
                InteractionAnswerRequest {
                    target: target.clone(),
                    operation_id: OperationId::new().unwrap(),
                    interaction_id: pending.interaction_id,
                    decision: ApprovalDecision::Deny,
                },
            )
            .unwrap();
            // The peer has ended the prompt. The completion handshake must wait
            // for resume, then consume this user steer in the very same Turn.
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let rows = crate::support::all_history(&host, &caller, &target)
                        .await
                        .unwrap();
                    if assistant_texts(&rows).contains("Done [") {
                        break;
                    }
                    states.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            assert!(states.snapshot().unwrap().data.active_turn_id.is_some());
            send("LATE_STEER");
            host.session_resume(&caller, control()).unwrap();
        }
        let turns = settled(&host, &caller, &target, 1).await;
        assert_eq!(turns.len(), 1);
        assert_eq!(
            turns[0].outcome,
            Some(TurnOutcome::Completed),
            "{:?}",
            turns[0].fault
        );
        let history = crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap();
        let results: Vec<_> = history
            .iter()
            .filter_map(|row| match &row.item {
                HistoryItemData::ToolResult {
                    tool_call_id,
                    result,
                    ..
                } => Some((tool_call_id.as_str(), result.outcome)),
                _ => None,
            })
            .collect();
        assert_eq!(results, vec![("hc_0", ToolResultOutcome::Denied)]);
        assert!(!f.workspace.join("created.txt").exists());
        assert!(
            read_log_events(&f.log)
                .iter()
                .any(|event| event["event"] == "direct_patch" && event["isError"] == true)
        );
        if mode == ApprovalMode::Ask {
            assert!(
                read_log_events(&f.log)
                    .iter()
                    .any(|event| event["event"] == "session/prompt"
                        && event["text"].as_str().unwrap().contains("LATE_STEER"))
            );
        }
        storage::stop(&host, &caller).await;
    }
}
