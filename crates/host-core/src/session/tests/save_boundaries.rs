use super::*;
use crate::storage::testing::LoadedHistoryTestExt as _;

#[tokio::test]
async fn real_files_confirm_response_tool_and_turn_boundaries_before_continuation() {
    let call_id = "tool-original-id".parse().unwrap();
    let first = vec![
        ModelEvent::ToolCallStart {
            tool_call_id: call_id,
            tool_name: "count".parse().unwrap(),
        },
        ModelEvent::tool_call_arguments_delta("tool-original-id".parse().unwrap(), "{}"),
        ModelEvent::ToolCallEnd {
            tool_call_id: "tool-original-id".parse().unwrap(),
        },
        ModelEvent::Finish {
            reason: ModelFinishReason::ToolCalls,
        },
    ];
    let model = model(vec![first, final_events("done")]);
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let mut builder = ToolSet::builder();
    builder.register(CountTool {
        spec: ToolSpec::new(
            "count".parse().unwrap(),
            "count fixture calls",
            serde_json::json!({}),
        )
        .unwrap(),
        calls: tool_calls.clone(),
    });
    let resources = Arc::new(Resources {
        model: model.clone(),
        tools: builder.build().unwrap(),
    });
    let gates = (0..4)
        .map(|_| Arc::new(Semaphore::new(0)))
        .collect::<Vec<_>>();
    let (entered, mut rx) = mpsc::unbounded_channel();
    let fixture = setup(resources, |inner| {
        Arc::new(GatedJournal {
            inner,
            gates: Mutex::new(gates.iter().cloned().collect()),
            entered,
            count: AtomicUsize::new(0),
        })
    });
    // Install the real metadata owner, then finish the paused-input checkpoint
    // before binding/model acceptance so it cannot mask a missing history one.
    install_metadata_owner(&fixture);
    fixture.session.pause(&fixture.connection.caller()).unwrap();
    send(&fixture, "run tool");
    until(&fixture, |state| !state.metadata.activity_saving).await;
    let input_checkpoint = fixture.store.load().unwrap().data.last_activity_at;
    fixture
        .session
        .resume(&fixture.connection.caller())
        .unwrap();
    assert_eq!(rx.recv().await, Some(0));
    // The real history backend is gated before append/settlement. Activity for
    // the newly accepted response already owns metadata work or is confirmed.
    {
        let state = fixture.session.state.lock().unwrap();
        let accepted = state
            .transcript
            .records
            .as_ref()
            .unwrap()
            .last()
            .unwrap()
            .recorded_at;
        assert!(accepted > input_checkpoint);
        assert!(
            state.metadata.activity_saving
                || state
                    .metadata
                    .record_base
                    .as_ref()
                    .unwrap()
                    .data
                    .last_activity_at
                    >= accepted
        );
    }
    until(&fixture, |state| !state.metadata.activity_saving).await;
    assert_eq!(
        fixture.store.load().unwrap().data.last_activity_at,
        fixture
            .session
            .info(&fixture.connection.caller())
            .unwrap()
            .last_activity_at
    );
    assert_eq!(tool_calls.load(Ordering::SeqCst), 0);
    assert!(records(&fixture).is_empty());
    {
        let state = fixture.session.state.lock().unwrap();
        assert_eq!(state.transcript.position, 2);
        assert_eq!(
            state.transcript.flushed_position, 0,
            "readable history is not a confirmed save checkpoint"
        );
    }
    // Receipt/query/queue mutation remains available while actual save work is held.
    fixture.session.pause(&fixture.connection.caller()).unwrap();
    gates[0].add_permits(1);
    // Explicit pause halts the active Turn right after the response save before
    // running the tool batch; resuming continues through the remaining boundaries.
    until(&fixture, |state| {
        state.transcript.flushed_position == state.transcript.position
    })
    .await;
    assert_eq!(tool_calls.load(Ordering::SeqCst), 0);
    assert_eq!(records(&fixture).len(), 2);
    assert_eq!(fixture.session.state.lock().unwrap().transcript.position, 2);
    fixture
        .session
        .resume(&fixture.connection.caller())
        .unwrap();
    assert_eq!(rx.recv().await, Some(1));
    assert_eq!(tool_calls.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    gates[1].add_permits(1);
    assert_eq!(rx.recv().await, Some(2));
    assert_eq!(model.calls.load(Ordering::SeqCst), 2);
    assert_eq!(records(&fixture).len(), 3);
    gates[2].add_permits(1);
    assert_eq!(rx.recv().await, Some(3));
    assert_eq!(records(&fixture).len(), 4);
    {
        let state = fixture.session.state.lock().unwrap();
        assert!(state.runner.completed.is_empty());
        assert_eq!(state.runner.last_outcome, None);
        assert_eq!(
            state.runner.active.as_ref().unwrap().info.state,
            TurnState::Finalizing
        );
    }
    until(&fixture, |state| !state.metadata.activity_saving).await;
    assert_eq!(fixture.store.load().unwrap().data.last_outcome, None);
    gates[3].add_permits(1);
    until(&fixture, |state| {
        state.runner.completed.len() == 1 && !state.metadata.activity_saving
    })
    .await;
    assert_eq!(
        fixture.store.load().unwrap().data.last_outcome,
        Some(TurnOutcome::Completed)
    );
    let saved = records(&fixture);
    assert_eq!(saved.len(), 5);
    assert_eq!(
        saved.iter().map(|r| r.position).collect::<Vec<_>>(),
        vec![0, 1, 2, 3, 4]
    );
    let state = fixture.session.state.lock().unwrap();
    let result = state.runner.completed.values().next().unwrap();
    assert_eq!(result.info.outcome, Some(TurnOutcome::Completed));
    assert_eq!(state.transcript.runtime_items.len(), 4);
}

#[tokio::test]
async fn real_partial_is_saved_as_partial_without_fabricated_assistant() {
    let model = model(vec![vec![ModelEvent::text_delta("unfinished actual text")]]);
    let fixture = setup(
        Arc::new(Resources {
            model,
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    send(&fixture, "respond");
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    let saved = records(&fixture);
    assert_eq!(saved.len(), 3);
    assert!(matches!(&saved[0].entry, HistoryEntry::Input { .. }));
    assert!(matches!(&saved[1].entry, HistoryEntry::Partial { .. }));
    assert!(matches!(
        &saved[2].entry,
        HistoryEntry::TurnFinished {
            outcome: TurnOutcome::Failed,
            ..
        }
    ));
    assert!(!saved.iter().any(|record| matches!(
        record.entry,
        HistoryEntry::Runtime {
            item: HistoryItem::Assistant(_),
            ..
        }
    )));
    let state = fixture.session.state.lock().unwrap();
    let result = state.runner.completed.values().next().unwrap();
    assert_eq!(result.info.outcome, Some(TurnOutcome::Failed));
    assert_eq!(
        state
            .transcript
            .records
            .as_ref()
            .unwrap()
            .iter()
            .filter(|record| matches!(record.entry, HistoryEntry::Partial { .. }))
            .count(),
        1
    );
    assert_eq!(state.runner.last_outcome, Some(TurnOutcome::Failed));
    assert!(
        SessionController::control_facts(&state)
            .pause_reasons
            .is_empty()
    );
}

#[tokio::test]
async fn protocol_complete_metadata_does_not_execute_or_reload_failed_tool_calls() {
    use minicore_host_runtime::model::ProviderReplay;

    let first_id = "valid-call".parse().unwrap();
    let second_id = "invalid-call".parse().unwrap();
    let invalid_arguments = "{\"value\":\"bad\u{1b}text\"}";
    let replay = ProviderReplay::new(
        "minicore-host.openai-chat.v1",
        serde_json::json!({"finish_reason": "tool_calls"}),
    )
    .unwrap();
    let events = vec![
        ModelEvent::ToolCallStart {
            tool_call_id: first_id,
            tool_name: "count".parse().unwrap(),
        },
        ModelEvent::tool_call_arguments_delta("valid-call".parse().unwrap(), "{}"),
        ModelEvent::ToolCallStart {
            tool_call_id: second_id,
            tool_name: "count".parse().unwrap(),
        },
        ModelEvent::tool_call_arguments_delta("invalid-call".parse().unwrap(), invalid_arguments),
        ModelEvent::ProviderReplay {
            replay: replay.clone(),
        },
        ModelEvent::ToolCallEnd {
            tool_call_id: "valid-call".parse().unwrap(),
        },
        ModelEvent::ToolCallEnd {
            tool_call_id: "invalid-call".parse().unwrap(),
        },
        ModelEvent::Finish {
            reason: ModelFinishReason::ToolCalls,
        },
    ];
    let model = model(vec![events, final_events("unexpected continuation")]);
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let mut builder = ToolSet::builder();
    builder.register(CountTool {
        spec: ToolSpec::new(
            "count".parse().unwrap(),
            "count fixture calls",
            serde_json::json!({}),
        )
        .unwrap(),
        calls: tool_calls.clone(),
    });
    let fixture = setup(
        Arc::new(Resources {
            model: model.clone(),
            tools: builder.build().unwrap(),
        }),
        |inner| inner,
    );
    send(&fixture, "preserve the failed response");
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    assert_eq!(tool_calls.load(Ordering::SeqCst), 0);
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    let expected = {
        let state = fixture.session.state.lock().unwrap();
        let result = state.runner.completed.values().next().unwrap();
        assert_eq!(result.info.outcome, Some(TurnOutcome::Failed));
        let partials = state
            .transcript
            .records
            .as_ref()
            .unwrap()
            .iter()
            .filter_map(|record| match &record.entry {
                HistoryEntry::Partial { partial, .. } => Some(partial),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(partials.len(), 1);
        let partial = partials[0];
        assert_eq!(partial.provider_replay.as_ref(), Some(&replay));
        assert_eq!(partial.content.len(), 1);
        assert_eq!(
            partial.content[0]
                .as_tool_call()
                .unwrap()
                .tool_call_id()
                .as_str(),
            "valid-call"
        );
        assert_eq!(partial.incomplete_tool_calls.len(), 1);
        assert_eq!(
            partial.incomplete_tool_calls[0].arguments_text,
            invalid_arguments
        );
        assert!(matches!(
            &state.transcript.runtime_items[..],
            [HistoryItem::User(_)]
        ));
        partial.clone()
    };
    fixture.session.begin_host_shutdown_owned(false);
    fixture
        .session
        .release_host_resources_owned()
        .await
        .unwrap();
    let loaded = fixture.store.read_history().unwrap();
    assert_eq!(loaded.records.len(), 3);
    assert!(matches!(
        &loaded.records[1].entry,
        HistoryEntry::Partial { partial, .. } if partial == &expected
    ));
    assert!(matches!(
        &loaded.runtime_history()[..],
        [HistoryItem::User(_)]
    ));
    assert_eq!(tool_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn partial_and_terminal_acceptance_register_original_saves_before_gated_io() {
    let model = model(vec![vec![ModelEvent::text_delta("unfinished actual text")]]);
    let gates = (0..3)
        .map(|_| Arc::new(Semaphore::new(0)))
        .collect::<Vec<_>>();
    let (entered, mut rx) = mpsc::unbounded_channel();
    let fixture = setup(
        Arc::new(Resources {
            model: model.clone(),
            tools: ToolSet::default(),
        }),
        |inner| {
            Arc::new(GatedJournal {
                inner,
                gates: Mutex::new(gates.iter().cloned().collect()),
                entered,
                count: AtomicUsize::new(0),
            })
        },
    );
    send(&fixture, "respond partially");
    for (boundary, gate) in gates.iter().enumerate() {
        assert_eq!(rx.recv().await, Some(boundary));
        let context = fixture
            .session
            .context(&fixture.connection.caller())
            .await
            .unwrap();
        assert!(context.data.block_reason.is_none());
        let history = context.data.history.unwrap();
        assert_eq!(history.position, boundary as u64 + 1);
        assert_eq!(history.raw_items, 1);
        assert!(history.latest_response.is_none());
        assert_eq!(records(&fixture).len(), boundary);
        {
            let state = fixture.session.state.lock().unwrap();
            let active = state.runner.active.as_ref().unwrap();
            assert!(state.transcript.flushed_position < state.transcript.position);
            assert_eq!(active.partial_accepted, boundary >= 1);
            assert_eq!(
                state
                    .transcript
                    .records
                    .as_ref()
                    .unwrap()
                    .iter()
                    .filter(|record| matches!(record.entry, HistoryEntry::Partial { .. }))
                    .count(),
                usize::from(boundary >= 1)
            );
            assert_eq!(active.terminal_accepted, boundary == 2);
            assert_eq!(
                state.transcript.records.as_ref().unwrap().len(),
                1 + usize::from(boundary >= 1) + usize::from(boundary == 2)
            );
            assert!(state.runner.completed.is_empty());
        }
        gate.add_permits(1);
    }
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    let saved = records(&fixture);
    assert_eq!(saved.len(), 3);
    assert!(matches!(saved[0].entry, HistoryEntry::Input { .. }));
    assert!(matches!(saved[1].entry, HistoryEntry::Partial { .. }));
    assert!(matches!(
        saved[2].entry,
        HistoryEntry::TurnFinished {
            outcome: TurnOutcome::Failed,
            ..
        }
    ));
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    let state = fixture.session.state.lock().unwrap();
    let result = state.runner.completed.values().next().unwrap();
    assert_eq!(result.info.outcome, Some(TurnOutcome::Failed));
    assert_eq!(
        state
            .transcript
            .records
            .as_ref()
            .unwrap()
            .iter()
            .filter(|record| matches!(record.entry, HistoryEntry::Partial { .. }))
            .count(),
        1
    );
    assert_eq!(state.transcript.flushed_position, state.transcript.position);
}

#[tokio::test]
async fn failed_save_retains_report_and_primary_failure_without_reappend_or_success() {
    let model = model(vec![vec![ModelEvent::text_delta(
        "partial before primary stream failure",
    )]]);
    let captured = Arc::new(Mutex::new(None));
    let out = captured.clone();
    let fixture = setup(
        Arc::new(Resources {
            model: model.clone(),
            tools: ToolSet::default(),
        }),
        |inner| {
            let fail = Arc::new(FailedSave {
                count: AtomicUsize::new(0),
                inner,
            });
            *out.lock().unwrap() = Some(fail.clone());
            fail
        },
    );
    send(&fixture, "fail twice");
    until_blocked(&fixture).await;
    assert_eq!(
        captured
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .count
            .load(Ordering::SeqCst),
        3
    );
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    assert!(records(&fixture).is_empty());
    let state = fixture.session.state.lock().unwrap();
    assert!(state.runner.active.is_none());
    assert_eq!(state.runner.completed.len(), 1);
    let result = state.runner.completed.values().next().unwrap();
    assert_eq!(result.info.state, TurnState::Finished);
    assert_eq!(result.info.outcome, Some(TurnOutcome::Failed));
    assert_eq!(
        result.info.fault.as_ref().unwrap().kind(),
        Some(FaultKind::TurnModelStreamInterrupted)
    );
    assert_eq!(
        state.lifecycle.block_reason.as_ref().unwrap().kind(),
        Some(FaultKind::SessionHistoryWriteFailed)
    );
    assert_eq!(state.transcript.runtime_items.len(), 1);
}

#[tokio::test]
async fn cancellation_during_save_keeps_save_owner_and_complete_response() {
    let model = model(vec![final_events("already complete")]);
    let gate = Arc::new(Semaphore::new(0));
    let (entered, mut rx) = mpsc::unbounded_channel();
    let fixture = setup(
        Arc::new(Resources {
            model,
            tools: ToolSet::default(),
        }),
        |inner| {
            Arc::new(GatedJournal {
                inner,
                gates: Mutex::new(VecDeque::from([gate.clone()])),
                entered,
                count: AtomicUsize::new(0),
            })
        },
    );
    send(&fixture, "complete then cancel");
    assert_eq!(rx.recv().await, Some(0));
    assert_eq!(
        fixture
            .session
            .cancel(
                &fixture.connection.caller(),
                None,
                false,
                None,
                BindingExpectation::Current {}
            )
            .unwrap()
            .0,
        controls::CancelStatus::Claimed
    );
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .runner
            .completed
            .is_empty()
    );
    assert!(DataRoot::acquire(fixture._dir.path().join("host")).is_err());
    gate.add_permits(1);
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    let saved = records(&fixture);
    assert_eq!(saved.len(), 3);
    let state = fixture.session.state.lock().unwrap();
    let result = state.runner.completed.values().next().unwrap();
    assert!(
        !state
            .transcript
            .records
            .as_ref()
            .unwrap()
            .iter()
            .any(|record| matches!(record.entry, HistoryEntry::Partial { .. }))
    );
    assert_eq!(result.info.outcome, Some(TurnOutcome::Cancelled));
    assert!(
        fixture
            .access
            .snapshot(&fixture.connection.caller())
            .unwrap()
            .occupied
    );
}

#[tokio::test]
async fn synchronous_backend_panics_are_failed_saves_not_lost_owners() {
    let fixture = setup(
        Arc::new(Resources {
            model: model(vec![final_events("complete fixture")]),
            tools: ToolSet::default(),
        }),
        |_| Arc::new(ConstructorPanicHistory),
    );
    send(&fixture, "capture constructor panic");
    until_blocked(&fixture).await;
    {
        let state = fixture.session.state.lock().unwrap();
        assert_eq!(
            state.lifecycle.block_reason.as_ref().unwrap().kind(),
            Some(FaultKind::SessionHistoryWriteFailed)
        );
        assert_eq!(state.runner.completed.len(), 1);
    }
    fixture
        .session
        .resume(&fixture.connection.caller())
        .unwrap();
    until(&fixture, |state| !state.runner.preparing).await;
    let state = fixture.session.state.lock().unwrap();
    assert_eq!(
        state.lifecycle.block_reason.as_ref().unwrap().kind(),
        Some(FaultKind::SessionHistoryWriteFailed)
    );
    assert!(state.transcript.loaded);
    assert!(
        state
            .transcript
            .records
            .as_deref()
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .any(|record| matches!(
                &record.entry,
                HistoryEntry::Runtime {
                    item: HistoryItem::Assistant(_),
                    ..
                }
            )),
        "failed resume flush must preserve unsaved in-memory output"
    );
}

#[tokio::test]
async fn usage_only_failed_request_is_saved_and_cold_read_without_invented_text() {
    let usage = minicore_host_runtime::model::Usage::from_optional(Some(19), None, None);
    let fixture = setup(
        Arc::new(Resources {
            model: model(vec![vec![ModelEvent::Usage { usage }]]),
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    send(&fixture, "record actual usage");
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    let turn_id = {
        let state = fixture.session.state.lock().unwrap();
        let result = state.runner.completed.values().next().unwrap();
        assert_eq!(result.info.outcome, Some(TurnOutcome::Failed));
        let partials = state
            .transcript
            .records
            .as_ref()
            .unwrap()
            .iter()
            .filter_map(|record| match &record.entry {
                HistoryEntry::Partial { partial, .. } => Some(partial),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(partials.len(), 1);
        let partial = partials[0];
        assert!(partial.content.is_empty());
        assert!(partial.incomplete_tool_calls.is_empty());
        assert_eq!(partial.usage, Some(usage));
        result.info.id.clone()
    };
    let stored = records(&fixture);
    assert!(
        matches!(&stored[1].entry, HistoryEntry::Partial { partial, .. } if partial.usage == Some(usage) && partial.content.is_empty())
    );
    let original = &fixture.session;
    let incarnation = HostIncarnation::new().unwrap();
    let access = ConnectionRegistry::new(original.host_id.clone(), incarnation.clone());
    let connection = access.connect().unwrap();
    let cold = SessionController::new(
        original.id.clone(),
        original.agent_id(),
        original.host_id.clone(),
        incarnation,
        original.info(&fixture.connection.caller()).unwrap().config,
        access,
        original.resources_owned().unwrap(),
        Arc::new(JournalHistory::new(fixture.store.clone())),
        Vec::new(),
        0,
        Arc::new(AtomicBool::new(true)),
        0,
        None,
        SessionOrigin::User {},
    );
    original.begin_host_shutdown_owned(false);
    original.release_host_resources_owned().await.unwrap();
    let saved = cold
        .turn_result_snapshot(&connection.caller(), &turn_id)
        .await
        .unwrap();
    assert_eq!(saved.partials().len(), 1);
    assert!(saved.partials()[0].partial.content.is_empty());
    assert_eq!(
        saved.partials()[0]
            .partial
            .usage
            .as_ref()
            .unwrap()
            .input_tokens(),
        Some(19)
    );
    assert!(cold.state.lock().unwrap().runner.active.is_none());
}

#[tokio::test]
async fn resume_after_journal_rollback_flushes_unsaved_tool_result_without_rerun() {
    let call_id = "tool-before-disk-full".parse().unwrap();
    let first = vec![
        ModelEvent::ToolCallStart {
            tool_call_id: call_id,
            tool_name: "count".parse().unwrap(),
        },
        ModelEvent::tool_call_arguments_delta("tool-before-disk-full".parse().unwrap(), "{}"),
        ModelEvent::ToolCallEnd {
            tool_call_id: "tool-before-disk-full".parse().unwrap(),
        },
        ModelEvent::Finish {
            reason: ModelFinishReason::ToolCalls,
        },
    ];
    let model = model(vec![first, final_events("should not rerun")]);
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let mut tools = ToolSet::builder();
    tools.register(CountTool {
        spec: ToolSpec::new(
            "count".parse().unwrap(),
            "count fixture calls",
            serde_json::json!({}),
        )
        .unwrap(),
        calls: tool_calls.clone(),
    });
    // First append (Input + Assistant ToolCall) succeeds; tool result + retry + terminal appends fail with rollback.
    let (fixture, _backend) = failure_setup(
        model.clone(),
        tools.build().unwrap(),
        vec![
            None,
            Some(crate::backend::TestAppendFault::Prefix(12)),
            Some(crate::backend::TestAppendFault::NoWrite),
            Some(crate::backend::TestAppendFault::NoWrite),
        ],
    );
    send(&fixture, "execute tool then fail disk");
    until_blocked(&fixture).await;
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    assert_eq!(tool_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        records(&fixture).len(),
        2,
        "only Input and Assistant ToolCall landed before rollback"
    );
    {
        let state = fixture.session.state.lock().unwrap();
        assert_eq!(state.transcript.flushed_position, 2);
        assert_eq!(state.transcript.position, 4);
    }
    let load_fault = fixture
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
        .unwrap_err();
    assert_eq!(
        load_fault.kind(),
        Some(FaultKind::SessionHistoryWriteFailed)
    );
    assert_eq!(fixture.session.lock().transcript.position, 4);
    assert_eq!(
        fixture
            .session
            .usage_cold_records(0)
            .await
            .unwrap()
            .unwrap()
            .len(),
        2,
        "usage must only include the confirmed prefix"
    );

    fixture
        .session
        .resume(&fixture.connection.caller())
        .unwrap();
    until(&fixture, |state| state.lifecycle.block_reason.is_none()).await;

    assert_eq!(
        model.calls.load(Ordering::SeqCst),
        1,
        "model must not rerun"
    );
    assert_eq!(tool_calls.load(Ordering::SeqCst), 1, "tool must not rerun");
    let saved = records(&fixture);
    assert_eq!(saved.len(), 4);
    assert_eq!(
        fixture
            .session
            .usage_cold_records(0)
            .await
            .unwrap()
            .unwrap()
            .len(),
        4
    );
    assert!(matches!(
        &saved[2].entry,
        HistoryEntry::Runtime {
            item: HistoryItem::ToolResult(_),
            ..
        }
    ));
    assert!(matches!(&saved[3].entry, HistoryEntry::TurnFinished { .. }));
    let state = fixture.session.state.lock().unwrap();
    assert_eq!(state.transcript.flushed_position, 4);
    assert_eq!(state.transcript.position, 4);
}

#[tokio::test]
async fn failed_history_save_blocks_shutdown_release_and_close() {
    for force in [false, true] {
        let (fixture, _) = failure_setup(
            model(vec![final_events("retain the actual response")]),
            ToolSet::default(),
            vec![Some(crate::backend::TestAppendFault::NoWrite); 4],
        );
        install_metadata_owner(&fixture);
        send(&fixture, "fail history persistence");
        until_blocked(&fixture).await;
        fixture.session.wait_quiescent_owned().await;
        let retained = fixture.session.lock().transcript.records.clone();

        fixture.session.begin_host_shutdown_owned(force);
        let status = fixture.session.shutdown_status_owned();
        assert!(!status.drained);
        assert!(!status.quiescent);
        assert_eq!(
            status.fault.unwrap().kind(),
            Some(FaultKind::SessionHistoryWriteFailed)
        );
        let fault = fixture
            .session
            .release_host_resources_owned()
            .await
            .unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryWriteFailed));
        assert!(!fixture.session.lock().lifecycle.released);
        assert!(fixture.session.store_owned().is_some());

        fixture
            .session
            .begin_close_owned(
                OperationId::new().unwrap(),
                BindingExpectation::Current {},
                None,
            )
            .unwrap();
        let fault = fixture.session.finish_close_owned(None).await.unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryWriteFailed));
        assert_eq!(
            fixture.session.lock().lifecycle.lifecycle,
            SessionLifecycle::Closing
        );
        assert_eq!(fixture.session.lock().transcript.records, retained);
        assert!(fixture.store.load().unwrap().data.closed.is_none());
    }
}

struct RecordingUsageSink {
    records: Mutex<Vec<crate::usage::UsageRecordFact>>,
}
impl crate::usage::SessionUsageSink for RecordingUsageSink {
    fn record_records(
        &self,
        _labels: &crate::usage::SessionUsageLabels,
        records: Vec<crate::usage::UsageRecordFact>,
    ) {
        self.records.lock().unwrap().extend(records);
    }
    fn sync_labels(&self, _labels: &crate::usage::SessionUsageLabels) {}
}

#[tokio::test]
async fn failed_history_append_does_not_push_usage_until_confirmed() {
    let usage =
        minicore_host_runtime::model::Usage::new(100, 50, 0).with_provider_total_tokens(Some(150));
    let events = vec![
        ModelEvent::text_delta("usage after confirm"),
        ModelEvent::Usage { usage },
        ModelEvent::Finish {
            reason: ModelFinishReason::Stop,
        },
    ];
    let (fixture, _backend) = failure_setup(
        model(vec![events]),
        ToolSet::default(),
        vec![
            Some(crate::backend::TestAppendFault::Prefix(10)),
            Some(crate::backend::TestAppendFault::NoWrite),
            Some(crate::backend::TestAppendFault::NoWrite),
        ],
    );
    let sink = Arc::new(RecordingUsageSink {
        records: Mutex::new(Vec::new()),
    });
    fixture.session.attach_usage_sink(
        Arc::downgrade(&sink) as std::sync::Weak<dyn crate::usage::SessionUsageSink>
    );

    send(&fixture, "fail then recover");
    until_blocked(&fixture).await;
    assert!(
        sink.records.lock().unwrap().is_empty(),
        "unconfirmed/rolled-back history must not advance usage ledger"
    );

    fixture
        .session
        .resume(&fixture.connection.caller())
        .unwrap();
    until(&fixture, |state| state.lifecycle.block_reason.is_none()).await;
    let pushed = sink.records.lock().unwrap();
    assert_eq!(pushed.len(), 3);
    assert!(matches!(
        &pushed[1].entry,
        crate::usage::UsageEntry::Assistant(_, actual, _) if *actual == usage
    ));
}

struct UncertainWriteBackend {
    inner: Arc<JournalHistory>,
    failed_once: AtomicBool,
}
impl HistoryBackend for UncertainWriteBackend {
    fn mode(&self) -> StorageMode {
        StorageMode::Persistent
    }
    fn load(&self) -> LoadFuture<'_> {
        self.inner.load()
    }
    fn append<'a>(&'a self, _: Vec<crate::storage::HistoryRecord>) -> SaveFuture<'a> {
        self.failed_once.store(true, Ordering::SeqCst);
        Box::pin(async {
            Err(Fault::new(
                FaultKind::SessionHistoryWriteFailed,
                "uncertain storage write",
            ))
        })
    }
    fn can_retry_append(&self) -> bool {
        !self.failed_once.load(Ordering::SeqCst)
    }
}

#[tokio::test]
async fn failed_cold_tree_save_requires_explicit_verified_resume() {
    for uncertain in [false, true] {
        let fixture = setup(
            Arc::new(Resources {
                model: model(Vec::new()),
                tools: ToolSet::default(),
            }),
            |inner| {
                if uncertain {
                    Arc::new(UncertainWriteBackend {
                        inner,
                        failed_once: AtomicBool::new(false),
                    })
                } else {
                    inner.inject_next_append_fault(crate::backend::TestAppendFault::NoWrite);
                    inner
                }
            },
        );
        let caller = fixture.connection.caller();
        let fault = fixture
            .session
            .tree_select(
                &caller,
                SessionTreeSelectRequest {
                    binding: BindingExpectation::Current {},
                    anchor: None,
                    edit_prompt: false,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryWriteFailed));
        until_blocked(&fixture).await;
        {
            let state = fixture.session.lock();
            assert!(state.transcript.loaded);
            assert_eq!(state.transcript.position, 0);
            assert_eq!(state.transcript.flushed_position, 0);
        }
        for kind in [SessionControlAction::Load, SessionControlAction::Unload] {
            let fault = fixture
                .session
                .control(
                    &caller,
                    SessionControlRequest {
                        binding: BindingExpectation::Current {},
                        target: fixture.session.session_ref().into(),
                        operation_id: OperationId::new().unwrap(),
                    },
                    kind,
                )
                .unwrap_err();
            assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryWriteFailed));
        }
        assert!(!fixture.session.shutdown_status_owned().quiescent);
        let resumed = fixture.session.resume(&caller);
        if uncertain {
            assert_eq!(
                resumed.unwrap_err().kind(),
                Some(FaultKind::SessionHistoryWriteFailed)
            );
            assert!(fixture.session.lock().lifecycle.block_reason.is_some());
        } else {
            resumed.unwrap();
            until(&fixture, |state| state.lifecycle.block_reason.is_none()).await;
            fixture.session.wait_quiescent_owned().await;
            assert!(fixture.session.shutdown_status_owned().drained);
        }
        assert!(records(&fixture).is_empty());
    }
}

#[tokio::test]
async fn resume_after_uncertain_write_preserves_in_memory_tail_and_stays_blocked() {
    let fixture = setup(
        Arc::new(Resources {
            model: model(vec![final_events("must not be silently dropped")]),
            tools: ToolSet::default(),
        }),
        |inner| {
            Arc::new(UncertainWriteBackend {
                inner,
                failed_once: AtomicBool::new(false),
            })
        },
    );
    send(&fixture, "trigger uncertain write");
    until_blocked(&fixture).await;

    let err = fixture
        .session
        .resume(&fixture.connection.caller())
        .unwrap_err();
    assert_eq!(err.kind(), Some(FaultKind::SessionHistoryWriteFailed));
    let state = fixture.session.state.lock().unwrap();
    assert_eq!(
        state.lifecycle.block_reason.as_ref().unwrap().kind(),
        Some(FaultKind::SessionHistoryWriteFailed)
    );
    assert_eq!(state.transcript.flushed_position, 0);
    assert_eq!(state.transcript.position, 3);
    assert!(
        state
            .transcript
            .records
            .as_deref()
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .any(|r| matches!(
                &r.entry,
                HistoryEntry::Runtime {
                    item: HistoryItem::Assistant(a),
                    ..
                } if a.content.iter().any(|p| matches!(
                    p,
                    minicore_host_runtime::model::AssistantPart::Text(t)
                        if t.as_ref() == "must not be silently dropped"
                ))
            )),
        "uncertain resume must keep unsaved in-memory records intact"
    );
}
