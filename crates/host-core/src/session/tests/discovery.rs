//! Direct owner operations and real Runtime/journal work, with deterministic
//! test-only gates. No discovery field is set directly to manufacture a fact.
use super::*;
use crate::collaboration::{ChildDelegationSpec, ChildSettleHook, ChildSettlement};
use minicore_host_runtime::{
    AssistantHistory, UserHistory, UserMessageKind,
    model::{AssistantPart, Usage},
};
use std::{sync::Condvar, time::Duration};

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

struct HandoffGate {
    entered: Semaphore,
    released: Mutex<bool>,
    changed: Condvar,
    settlement: Mutex<Option<ChildSettlement>>,
}

impl HandoffGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: Semaphore::new(0),
            released: Mutex::new(false),
            changed: Condvar::new(),
            settlement: Mutex::new(None),
        })
    }

    fn hook(self: &Arc<Self>) -> ChildSettleHook {
        let gate = Arc::clone(self);
        Arc::new(move |settlement| {
            *gate.settlement.lock().unwrap() = Some(settlement);
            gate.entered.add_permits(1);
            let released = gate.released.lock().unwrap();
            let (_released, timeout) = gate
                .changed
                .wait_timeout_while(released, Duration::from_secs(5), |released| !*released)
                .unwrap();
            assert!(!timeout.timed_out(), "test must release result handoff");
        })
    }

    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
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
    parent
        .session
        .bind_root_scope_owned(Arc::new(|| {}))
        .unwrap();
    let child = SessionController::new(
        SessionId::new().unwrap(),
        parent.session.agent_id(),
        parent.session.host_id.clone(),
        parent.session.incarnation.clone(),
        SessionConfig::default(),
        parent.access.clone(),
        Arc::new(Resources {
            model: model(vec![final_events("actual child result")]),
            tools: ToolSet::default(),
        }),
        Arc::new(MemoryHistory::default()),
        vec![],
        0,
        Arc::new(AtomicBool::new(true)),
        0,
        None,
        SessionOrigin::Agent {},
    );
    child.publish_initial();
    let input = MessageInput {
        message_id: MessageId::new().unwrap(),
        text: "child work".into(),
        mode: MessageMode::FollowUp,
        in_reply_to: None,
    };
    let child_ref = SessionRef {
        agent_id: child.agent_id(),
        session_id: child.id.clone(),
    };
    let spec = ChildDelegationSpec {
        host_id: parent.session.host_id.clone(),
        host_incarnation: parent.session.incarnation.clone(),
        root: parent_ref.clone(),
        parent: parent_ref.clone(),
        child: child_ref.clone(),
        member: "worker".into(),
        task_message_id: input.message_id.clone(),
        origin: origin.clone(),
        temporary: false,
    };
    let gate = HandoffGate::new();
    let (_, record) = child
        .dispatch_delegated_local(
            &spec,
            MessageSource::agent(parent_ref.clone()),
            input,
            gate.hook(),
        )
        .unwrap();
    record.emit();
    let initial = crate::DelegationAssociation {
        root: Some(spec.root.clone()),
        parent: spec.parent.clone(),
        origin: spec.origin.clone(),
        child: spec.child.clone(),
        name: Some(spec.member.clone()),
        task_message_id: spec.task_message_id.clone(),
        outcome: None,
        terminal_turn_id: None,
    };
    parent.session.record_delegation_owned(&origin, &initial);
    child.wake_owned();
    tokio::time::timeout(Duration::from_secs(5), gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let settlement = gate.settlement.lock().unwrap().clone().unwrap();
    assert_eq!(settlement.outcome, Some(TurnOutcome::Completed));
    assert_eq!(
        settlement.terminal_turn_id,
        child.lock().runner.last_visible_result
    );
    assert!(settlement.terminal_turn_id.is_some());
    parent.session.update_delegation_outcome_owned(
        &origin,
        settlement.outcome,
        settlement.terminal_turn_id.clone(),
    );
    let terminal = crate::DelegationAssociation {
        outcome: Some(TurnOutcome::Completed),
        terminal_turn_id: settlement.terminal_turn_id,
        ..initial
    };
    let mut legacy = serde_json::to_value(&terminal).unwrap();
    legacy.as_object_mut().unwrap().remove("terminal_turn_id");
    assert!(
        serde_json::from_value::<crate::DelegationAssociation>(legacy)
            .unwrap()
            .terminal_turn_id
            .is_none()
    );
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
    gate.release();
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
            &spec.task_message_id,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn task071_result_handoff_and_scope_cleanup_are_published_before_waits() {
    let fixture = setup_with_origin(
        Arc::new(Resources {
            model: model(vec![
                final_events("child actual result"),
                final_events("later peer result"),
            ]),
            tools: ToolSet::default(),
        }),
        |inner| inner,
        SessionOrigin::Agent {},
    );
    let caller = fixture.connection.caller();
    let root_model_entered = Arc::new(Semaphore::new(0));
    let root = SessionController::new(
        SessionId::new().unwrap(),
        fixture.session.agent_id(),
        fixture.session.host_id.clone(),
        fixture.session.incarnation.clone(),
        SessionConfig::default(),
        fixture.access.clone(),
        Arc::new(Resources {
            model: Arc::new(PartialUntilCancelled {
                descriptor: ModelDescriptor::new(
                    "test/model".parse().unwrap(),
                    128_000,
                    BTreeSet::from([ReasoningPreference::Auto]),
                    true,
                )
                .unwrap(),
                consumed_delta: root_model_entered.clone(),
            }),
            tools: ToolSet::default(),
        }),
        Arc::new(MemoryHistory::default()),
        vec![],
        0,
        Arc::new(AtomicBool::new(true)),
        0,
        None,
        SessionOrigin::User {},
    );
    root.publish_initial();
    let root_closed = Arc::new(Semaphore::new(0));
    let root_closed_signal = root_closed.clone();
    root.bind_root_scope_owned(Arc::new(move || {
        root_closed_signal.add_permits(1);
    }))
    .unwrap();
    let root_ref = SessionRef {
        agent_id: root.agent_id(),
        session_id: root.id.clone(),
    };
    let message = MessageInput {
        message_id: MessageId::new().unwrap(),
        text: "delegated input".into(),
        mode: MessageMode::FollowUp,
        in_reply_to: None,
    };
    let spec = ChildDelegationSpec {
        host_id: root.host_id.clone(),
        host_incarnation: root.incarnation.clone(),
        root: root_ref.clone(),
        parent: root_ref.clone(),
        child: SessionRef {
            agent_id: fixture.session.agent_id(),
            session_id: fixture.session.id.clone(),
        },
        member: "worker".into(),
        task_message_id: message.message_id.clone(),
        origin: ToolCallRef {
            turn_id: TurnId::new().unwrap(),
            tool_call_id: ToolCallId::new("test-registration").unwrap(),
        },
        temporary: false,
    };
    let gate = HandoffGate::new();
    let child_idle = Arc::new(Semaphore::new(0));
    let idle_signal = child_idle.clone();
    let child = Arc::downgrade(&fixture.session);
    fixture.session.bind_idle_hook_owned(Arc::new(move || {
        let child = child.upgrade().unwrap();
        let state = child
            .state
            .try_lock()
            .expect("idle hook runs outside owner lock");
        assert!(!state.team.handoff_pending);
        assert!(!state.runner.driver_running);
        idle_signal.add_permits(1);
    }));
    fixture
        .session
        .dispatch_delegated_local(&spec, MessageSource::agent(root_ref), message, gate.hook())
        .unwrap()
        .1
        .emit();
    fixture.session.wake_owned();
    tokio::time::timeout(Duration::from_secs(5), gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let snapshot = fixture.session.snapshot(&caller).unwrap();
    assert!(snapshot.data.owned_work.result_handoff);
    assert!(snapshot.data.active_turn_id.is_none());
    assert!(snapshot.data.owned_work.tools.is_empty());
    assert_eq!(child_idle.available_permits(), 0);
    assert!(
        fixture
            .session
            .summary_for(&caller, AutomationMethod::SessionList)
            .unwrap()
            .unwrap()
            .owned_work
            .result_handoff
    );
    gate.release();
    tokio::time::timeout(Duration::from_secs(5), child_idle.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    until(&fixture, |state| !state.team.handoff_pending).await;
    let settlement = gate.settlement.lock().unwrap().take().unwrap();
    assert_eq!(settlement.outcome, Some(TurnOutcome::Completed));

    send(&fixture, "later peer message");
    tokio::time::timeout(Duration::from_secs(5), child_idle.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert_eq!(fixture.session.lock().runner.completed.len(), 2);

    root.send_owned(MessageInput {
        message_id: MessageId::new().unwrap(),
        text: "root running work".into(),
        mode: MessageMode::FollowUp,
        in_reply_to: None,
    })
    .unwrap();
    root_model_entered.acquire().await.unwrap().forget();
    let (receipt, handle, close_recs) = root.close_owned(OperationId::new().unwrap()).unwrap();
    assert_eq!(receipt.result.lifecycle, SessionCloseLifecycle::Closing);
    let snapshot = root.snapshot(&caller).unwrap();
    assert_eq!(snapshot.data.lifecycle, SessionLifecycle::Closing);
    assert!(snapshot.data.owned_work.scope_cleanup);
    assert_eq!(snapshot.data.end_reason.as_deref(), Some("explicit close"));
    let mut updates = root.subscribe_state(&caller).unwrap();
    if let Some(handle) = handle {
        handle.cancel();
    }
    diagnostic::emit(close_recs);
    tokio::time::timeout(Duration::from_secs(5), async {
        while updates.snapshot().unwrap().data.lifecycle != SessionLifecycle::Closed {
            updates.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    root_closed.acquire().await.unwrap().forget();
    assert!(!updates.snapshot().unwrap().data.owned_work.scope_cleanup);
}
