use super::*;

#[tokio::test]
async fn terminal_claim_failure_precedes_cancel_during_original_partial_save() {
    let (fixture, entered, release, _) = terminal_claim_fixture(
        vec![ModelEvent::text_delta("actual failed stream partial")],
        false,
    );
    send(&fixture, "fail before the save");
    entered.acquire().await.unwrap().forget();
    let before = {
        let state = fixture.session.state.lock().unwrap();
        let active = state.runner.active.as_ref().unwrap();
        assert_eq!(active.info.outcome, Some(TurnOutcome::Failed));
        active.info.clone()
    };
    let (cancel, _) = fixture
        .session
        .cancel(
            &fixture.connection.caller(),
            Some(&before.id),
            false,
            None,
            BindingExpectation::Current {},
        )
        .unwrap();
    release.add_permits(1);
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    assert_eq!(before.state, TurnState::Finalizing);
    assert_eq!(before.outcome, Some(TurnOutcome::Failed));
    assert_eq!(cancel.status, controls::CancelStatus::AlreadyEnding);
    let result = fixture
        .session
        .turn_result(&fixture.connection.caller(), &before.id)
        .unwrap();
    assert_eq!(result.info.outcome, Some(TurnOutcome::Failed));
    assert_eq!(
        result.info.fault.unwrap().kind(),
        Some(FaultKind::TurnModelStreamInterrupted)
    );
    assert!(result.info.cleanup_faults.is_empty());
    assert_single_terminal(&fixture, TurnOutcome::Failed, 1);
}

#[tokio::test]
async fn terminal_claim_cancel_precedes_later_history_failure() {
    let (fixture, entered, release, failing) =
        terminal_claim_fixture(final_events("actual complete response"), true);
    send(&fixture, "cancel before the save fails");
    entered.acquire().await.unwrap().forget();
    let turn = {
        let state = fixture.session.state.lock().unwrap();
        let active = state.runner.active.as_ref().unwrap();
        assert!(
            active.info.outcome.is_none(),
            "save precedes a successful terminal claim"
        );
        active.info.id.clone()
    };
    let (cancel, _) = fixture
        .session
        .cancel(
            &fixture.connection.caller(),
            Some(&turn),
            false,
            None,
            BindingExpectation::Current {},
        )
        .unwrap();
    assert_eq!(cancel.status, controls::CancelStatus::Claimed);
    release.add_permits(1);
    until_blocked(&fixture).await;
    {
        let state = fixture.session.state.lock().unwrap();
        let result = state.runner.completed.get(&turn).unwrap();
        assert_eq!(result.info.outcome, Some(TurnOutcome::Cancelled));
        assert!(result.info.fault.is_none());
        assert_eq!(
            state.lifecycle.block_reason.as_ref().unwrap().kind(),
            Some(FaultKind::SessionHistoryWriteFailed)
        );
    }
    failing.store(false, Ordering::SeqCst);
    fixture
        .session
        .resume(&fixture.connection.caller())
        .unwrap();
    until(&fixture, |state| state.lifecycle.block_reason.is_none()).await;
    let state = fixture.session.state.lock().unwrap();
    assert!(state.lifecycle.block_reason.is_none());
    assert_eq!(state.transcript.flushed_position, state.transcript.position);
    drop(state);
    let saved = records(&fixture);
    assert_eq!(saved.len(), 3);
    assert!(matches!(
        &saved[1].entry,
        HistoryEntry::Runtime {
            item: HistoryItem::Assistant(_),
            ..
        }
    ));
    assert!(matches!(
        &saved[2].entry,
        HistoryEntry::TurnFinished {
            outcome: TurnOutcome::Cancelled,
            ..
        }
    ));
}

#[tokio::test]
async fn terminal_claim_cancel_precedes_real_runtime_panic_report() {
    let entered = Arc::new(Semaphore::new(0));
    let fixture = setup(
        Arc::new(Resources {
            model: Arc::new(CancelDropPanicModel {
                descriptor: ModelDescriptor::new(
                    "test/model".parse().unwrap(),
                    128_000,
                    BTreeSet::from([ReasoningPreference::Auto]),
                    true,
                )
                .unwrap(),
                entered: entered.clone(),
            }),
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    send(&fixture, "cancel the actual Runtime stream");
    entered.acquire().await.unwrap().forget();
    let turn = fixture
        .session
        .state
        .lock()
        .unwrap()
        .runner
        .active
        .as_ref()
        .unwrap()
        .info
        .id
        .clone();
    let (cancel, _) = fixture
        .session
        .cancel(
            &fixture.connection.caller(),
            Some(&turn),
            false,
            None,
            BindingExpectation::Current {},
        )
        .unwrap();
    assert_eq!(cancel.status, controls::CancelStatus::Claimed);
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    let result = fixture
        .session
        .turn_result(&fixture.connection.caller(), &turn)
        .unwrap();
    assert_eq!(result.info.outcome, Some(TurnOutcome::Cancelled));
    assert!(result.info.fault.is_none());
    assert_eq!(result.info.cleanup_faults.len(), 1);
    assert_eq!(
        result.info.cleanup_faults[0].kind(),
        Some(FaultKind::TurnInternalUnexpected)
    );
}
