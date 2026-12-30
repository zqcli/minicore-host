//! Direct owner operations and real Runtime/journal work, with deterministic
//! test-only gates. No discovery field is set directly to manufacture a fact.
use super::*;
use minicore_host_runtime::{
    AssistantHistory, UserHistory, UserMessageKind,
    model::{AssistantPart, Usage},
};
use std::time::Duration;

struct UtilityGate {
    descriptor: ModelDescriptor,
    entered: Semaphore,
    release: Semaphore,
}
impl Model for UtilityGate {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn start<'a>(&'a self, _: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        Box::pin(async {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            Ok(Box::pin(futures_util::stream::iter(
                final_events("Compact summary of prior work.")
                    .into_iter()
                    .map(Ok),
            )) as ModelStream)
        })
    }
}
#[tokio::test]
async fn task071_owned_compaction_reports_only_actual_active_operation() {
    let utility = Arc::new(UtilityGate {
        descriptor: ModelDescriptor::new(
            "test/model".parse().unwrap(),
            4096,
            BTreeSet::from([ReasoningPreference::Auto]),
            true,
        )
        .unwrap(),
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let fixture = setup(
        Arc::new(Resources {
            model: utility.clone(),
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    let mut entries = Vec::new();
    for _ in 0..3 {
        let turn_id = TurnId::new().unwrap();
        let loop_id = LoopId::new().unwrap();
        entries.push(HistoryEntry::Input {
            received_at: minicore_host_protocol::Timestamp::now(),
            turn_id: turn_id.clone(),
            message_id: MessageId::new().unwrap(),
            source: MessageSource::User {},
            mode: MessageMode::FollowUp,
            in_reply_to: None,
            user: UserHistory {
                loop_id,
                kind: UserMessageKind::Prompt,
                input: UserInput::text("prior task ".repeat(100)).unwrap(),
            },
        });
        entries.push(HistoryEntry::Runtime {
            turn_id: turn_id.clone(),
            response_index: 0,
            item: HistoryItem::Assistant(AssistantHistory {
                loop_id,
                request_index: 0,
                model: "test/model".parse().unwrap(),
                reasoning: ReasoningPreference::Auto,
                content: vec![AssistantPart::Text(
                    "prior response facts ".repeat(100).into(),
                )],
                provider_replay: None,
                finish_reason: ModelFinishReason::Stop,
                usage: Usage::default(),
                timing: None,
            }),
        });
        entries.push(HistoryEntry::TurnFinished {
            remote_delivery: None,
            finished_at: minicore_host_protocol::Timestamp::now(),
            requests: 1,
            tool_rounds: 0,
            model_attempts: vec![1],
            turn_id,
            outcome: TurnOutcome::Completed,
            reason: None,
        });
    }
    fixture
        .session
        .backend
        .append(test_history_records(&fixture.session.id, entries))
        .await
        .unwrap();
    fixture
        .session
        .control(
            &fixture.connection.caller(),
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: fixture.session.session_ref().into(),
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Load,
        )
        .unwrap();
    until(&fixture, |state| {
        state.transcript.loaded && !state.runner.preparing
    })
    .await;
    let operation = OperationId::new().unwrap();
    fixture
        .session
        .compact(
            &fixture.connection.caller(),
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: fixture.session.session_ref().into(),
                operation_id: operation.clone(),
            },
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), utility.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let snapshot = fixture
        .session
        .snapshot(&fixture.connection.caller())
        .unwrap();
    let work = snapshot.data.owned_work.compaction.unwrap();
    assert!(
        matches!(work.source, CompactionSource::Manual { operation_id } if operation_id == operation)
    );
    assert!(matches!(work.state, CompactionState::Summarizing {}));
    assert!(snapshot.data.active_turn_id.is_none());
    utility.release.add_permits(1);
    until(&fixture, |state| state.compactor.active.is_none()).await;
    let snapshot = fixture
        .session
        .snapshot(&fixture.connection.caller())
        .unwrap();
    assert!(
        snapshot.data.owned_work.compaction.is_none(),
        "finished retained diagnostics are not active work"
    );
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .compactor
            .last
            .as_ref()
            .unwrap()
            .state
            .finished()
    );
}

#[tokio::test]
async fn missing_delegation_origin_keeps_shared_history_intact() {
    let f = setup(
        Arc::new(Resources {
            model: model(vec![final_events("no tool was invoked")]),
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    send(&f, "ordinary request");
    until(&f, |s| s.runner.completed.len() == 1).await;
    let (turn_id, records, revision) = {
        let s = f.session.lock();
        (
            s.runner.last_visible_result.clone().unwrap(),
            s.transcript.records.clone().unwrap(),
            s.runner_revision,
        )
    };
    assert!(!records.is_empty());
    let association = DelegationAssociation {
        parent: f.session.session_ref(),
        origin: ToolCallRef {
            turn_id,
            tool_call_id: "missing".parse().unwrap(),
        },
        child: SessionRef {
            agent_id: f.session.agent_id(),
            session_id: SessionId::new().unwrap(),
        },
        name: None,
        task_message_id: MessageId::new().unwrap(),
        parent_task_message_id: None,
        terminal: None,
    };
    f.session
        .record_delegation_owned(&association.origin, &association);
    let s = f.session.lock();
    assert!(Arc::ptr_eq(
        &records,
        s.transcript.records.as_ref().unwrap()
    ));
    assert_eq!(s.runner_revision, revision);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn settled_delegation_updates_outcome_and_saves_typed_notice() {
    let call = "delayed-start";
    let mut tools = ToolSet::builder();
    tools.register(CountTool {
        spec: ToolSpec::new(
            "count".parse().unwrap(),
            "real owner fixture",
            serde_json::json!({}),
        )
        .unwrap(),
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let parent = setup(
        Arc::new(Resources {
            model: model(vec![
                vec![
                    ModelEvent::ToolCallStart {
                        tool_call_id: call.parse().unwrap(),
                        tool_name: "count".parse().unwrap(),
                    },
                    ModelEvent::tool_call_arguments_delta(call.parse().unwrap(), "{}"),
                    ModelEvent::ToolCallEnd {
                        tool_call_id: call.parse().unwrap(),
                    },
                    ModelEvent::Finish {
                        reason: ModelFinishReason::ToolCalls,
                    },
                ],
                final_events("startup returned"),
                final_events("notice consumed"),
            ]),
            tools: tools.build().unwrap(),
        }),
        |inner| inner,
    );
    send(&parent, "parent work");
    until(&parent, |state| state.runner.completed.len() == 1).await;
    let caller = parent.connection.caller();
    let parent_ref = SessionRef {
        agent_id: parent.session.agent_id(),
        session_id: parent.session.id.clone(),
    };
    let turn_id = parent
        .session
        .lock()
        .runner
        .last_visible_result
        .clone()
        .unwrap();
    let origin = ToolCallRef {
        turn_id,
        tool_call_id: ToolCallId::new(call).unwrap(),
    };
    let before = parent
        .session
        .tool_get(&caller, &origin.turn_id, &origin.tool_call_id)
        .unwrap()
        .1;
    assert_eq!(before.state.state, crate::ToolCallState::Finished);
    parent.session.pause(&caller).unwrap();
    let child_ref = SessionRef {
        agent_id: parent.session.agent_id(),
        session_id: SessionId::new().unwrap(),
    };
    let task_message_id = MessageId::new().unwrap();
    let initial = crate::DelegationAssociation {
        parent: parent_ref,
        origin: origin.clone(),
        child: child_ref.clone(),
        name: Some("worker".into()),
        task_message_id: task_message_id.clone(),
        parent_task_message_id: None,
        terminal: None,
    };
    parent.session.record_delegation_owned(&origin, &initial);
    let id = TurnId::new().unwrap();
    let terminal = crate::DelegationAssociation {
        terminal: Some(DelegationTerminal::Executed {
            turn_id: id.clone(),
            outcome: TurnOutcome::Completed,
        }),
        ..initial.clone()
    };
    parent.session.record_delegation_owned(&origin, &terminal);
    // A delayed admission confirmation cannot retract the terminal result.
    parent.session.record_delegation_owned(&origin, &initial);
    let conflicting = crate::DelegationAssociation {
        terminal: Some(DelegationTerminal::Executed {
            turn_id: TurnId::new().unwrap(),
            outcome: TurnOutcome::Failed,
        }),
        ..initial
    };
    parent
        .session
        .record_delegation_owned(&origin, &conflicting);
    assert_eq!(terminal.terminal_turn_id(), Some(&id));
    assert_eq!(terminal.outcome(), Some(TurnOutcome::Completed));
    assert_eq!(
        parent
            .session
            .tool_get(&caller, &origin.turn_id, &origin.tool_call_id)
            .unwrap()
            .1
            .state
            .delegations
            .as_slice(),
        std::slice::from_ref(&terminal)
    );
    let after = parent
        .session
        .tool_get(&caller, &origin.turn_id, &origin.tool_call_id)
        .unwrap()
        .1;
    assert!(after.state.runner_revision > before.state.runner_revision);
    assert_eq!(
        serde_json::to_value(&after.result).unwrap(),
        serde_json::to_value(&before.result).unwrap()
    );
    let notice = MessageInput {
        message_id: MessageId::new().unwrap(),
        text: "actual final notice".into(),
        mode: MessageMode::FollowUp,
        in_reply_to: None,
    };
    let notice_id = notice.message_id.clone();
    let (_, handoff_rec) = parent
        .session
        .deliver_handoff_local(
            MessageSource::agent(child_ref),
            notice,
            &task_message_id,
            vec![terminal.clone()],
        )
        .unwrap();
    handoff_rec.emit();
    {
        let state = parent.session.lock();
        let message = state
            .inbox
            .agent
            .next_turn()
            .iter()
            .find(|input| input.message.message_id == notice_id)
            .unwrap();
        assert_eq!(
            message.delegations.as_slice(),
            std::slice::from_ref(&terminal)
        );
    }
    parent.session.resume(&caller).unwrap();
    until(&parent, |state| state.runner.completed.len() == 2).await;
    let saved = records(&parent);
    let notice = saved.iter().find(|row| matches!(&row.entry, HistoryEntry::Input { message_id, .. } if message_id == &notice_id)).unwrap();
    assert_eq!(notice.delegations, [terminal]);
    assert!(saved.iter().any(|row| matches!(&row.entry, HistoryEntry::Runtime { item: HistoryItem::ToolResult(result), .. } if result.call_id.as_str() == call)));
}
