//! Actual Session/Runtime and production journal. Async gates and terminal-only
//! seed records below are explicit deterministic scheduling/storage fixtures.
use super::*;
use crate::storage::testing::read_history_bytes;
use tokio::sync::Semaphore;

fn restored(
    fixture: &Fixture,
    backend: Arc<dyn HistoryBackend>,
) -> (Arc<SessionController>, crate::ConnectionHandle) {
    let original = &fixture.session;
    let incarnation = HostIncarnation::new().unwrap();
    let access = ConnectionRegistry::new(original.host_id.clone(), incarnation.clone());
    let connection = access.connect().unwrap();
    let session = SessionController::new(
        original.id.clone(),
        original.agent_id(),
        original.host_id.clone(),
        incarnation,
        original.info(&fixture.connection.caller()).unwrap().config,
        access,
        original.resources_owned().unwrap(),
        backend,
        Vec::new(),
        0,
        Arc::new(AtomicBool::new(true)),
        0,
        fixture.store.clone(),
    );
    (session, connection)
}
fn seed(fixture: &Fixture) -> TurnId {
    seed_terminal(fixture, TurnOutcome::Failed)
}

fn seed_terminal(fixture: &Fixture, outcome: TurnOutcome) -> TurnId {
    let id = TurnId::new().unwrap();
    let mut journal = fixture.store.as_ref().unwrap().open_journal().unwrap();
    journal
        .append_entries(vec![
            HistoryEntry::ExternalCompaction {
                compaction: ExternalCompaction {
                    compaction_id: "global-fixture".into(),
                    summary: Some("global compaction is not owned by this Turn".into()),
                    context_tokens: None,
                },
            },
            HistoryEntry::TurnFinished {
                remote_delivery: None,
                finished_at: minicore_host_protocol::Timestamp::now(),
                requests: 0,
                tool_rounds: 0,
                model_attempts: Vec::new(),
                turn_id: id.clone(),
                outcome,
                reason: (outcome == TurnOutcome::Failed)
                    .then(|| "explicit terminal-only storage fixture".into()),
            },
        ])
        .unwrap();
    id
}

#[tokio::test]
async fn duplicate_input_positions_and_received_times_match_retained_and_cold_results() {
    let mut fixture = fixture(1, true);
    let caller = fixture.connection.caller();
    fixture.session.pause(&caller).unwrap();
    let input = MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::Steer,
        text: "相同输入 🦀".into(),
        in_reply_to: None,
    };
    fixture.session.send(&caller, input.clone()).unwrap();
    fixture.session.send(&caller, input.clone()).unwrap();
    let received: Vec<_> = fixture
        .session
        .lock()
        .inbox
        .user
        .next_step()
        .iter()
        .map(|message| message.received_at)
        .collect();
    fixture.session.resume(&caller).unwrap();
    started(&mut fixture).await;
    fixture.events[0]
        .send(ModelEvent::text_delta("one response to both inputs"))
        .unwrap();
    finish(&fixture.events[0]);
    until(&fixture, |state| !state.runner.completed.is_empty()).await;
    let turn = fixture.session.turns(&caller).unwrap().remove(0).id;
    let request = HistoryReadRequest {
        cursor: None,
        limit: 100,
        direction: HistoryDirection::Forward,
    };
    let rows = fixture
        .session
        .history_read(&caller, &request)
        .await
        .unwrap()
        .data
        .items;
    assert_eq!(
        rows.iter().map(|row| row.position).collect::<Vec<_>>(),
        [0, 1, 2, 3]
    );
    assert_eq!(received.len(), 2);
    for (row, received_at) in rows[..2].iter().zip(received) {
        assert_eq!(row.turn_id.as_ref(), Some(&turn));
        assert!(matches!(
            &row.item,
            HistoryItemData::User { received_at: Some(time), message_id: Some(id), text, .. }
                if *time == received_at && id == &input.message_id && text == &input.text
        ));
        assert!(row.recorded_at >= received_at);
    }
    let retained = fixture
        .session
        .turn_result_snapshot(&caller, &turn)
        .await
        .unwrap();
    assert_eq!(
        retained
            .history()
            .into_iter()
            .map(|row| row.position)
            .collect::<Vec<_>>(),
        [0, 1, 2]
    );
    let backend = Arc::new(JournalHistory::new(fixture.store.as_ref().unwrap().clone()));
    let (cold, connection) = restored(&fixture, backend);
    fixture.session.begin_host_shutdown_owned(false);
    fixture
        .session
        .release_host_resources_owned()
        .await
        .unwrap();
    let saved = cold
        .turn_result_snapshot(&connection.caller(), &turn)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(saved.history()).unwrap(),
        serde_json::to_value(retained.history()).unwrap()
    );
    let terminal = saved.saved_terminal().cloned().unwrap();
    assert_eq!(terminal.position, 3);
    assert_eq!(
        retained.info().cloned().unwrap().recorded_at,
        Some(terminal.recorded_at)
    );
    let cold_rows = cold
        .history_read(&connection.caller(), &request)
        .await
        .unwrap()
        .data
        .items;
    assert_eq!(
        serde_json::to_value(cold_rows).unwrap(),
        serde_json::to_value(rows).unwrap()
    );
    assert!(!cold.lock().transcript.loaded);
}

fn load(session: &Arc<SessionController>, caller: &CallerContext) {
    session
        .control(
            caller,
            SessionControlRequest {
                target: (&session.id).into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Load,
        )
        .unwrap();
}
async fn loaded(session: &SessionController) {
    let mut snapshots = session.snapshots.subscribe();
    tokio::time::timeout(Duration::from_secs(5), async {
        while session.state.lock().unwrap().runner.preparing {
            snapshots.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(
        session.state.lock().unwrap().lifecycle.residency,
        Residency::Loaded
    );
}
fn spawn_read(
    session: &Arc<SessionController>,
    caller: CallerContext,
    id: &TurnId,
) -> tokio::task::JoinHandle<Result<TurnResultSnapshot, Fault>> {
    let session = session.clone();
    let id = id.clone();
    tokio::spawn(async move { session.turn_result_snapshot(&caller, &id).await })
}
struct LoadPublicationGate {
    inner: Arc<JournalHistory>,
    entered: Semaphore,
    release: Semaphore,
    saved_reads: std::sync::atomic::AtomicUsize,
}
impl HistoryBackend for LoadPublicationGate {
    fn mode(&self) -> StorageMode {
        self.inner.mode()
    }
    fn load(&self) -> LoadFuture<'_> {
        Box::pin(async {
            let result = self.inner.load().await;
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            result
        })
    }
    fn read_saved_history(&self) -> LoadFuture<'_> {
        self.saved_reads.fetch_add(1, Ordering::Relaxed);
        self.inner.read_saved_history()
    }
    fn append<'a>(&'a self, entries: Vec<crate::storage::HistoryRecord>) -> SaveFuture<'a> {
        self.inner.append(entries)
    }
}

#[tokio::test]
async fn saved_read_during_loaded_journal_before_owner_publication_never_waits_for_execution() {
    let fixture = fixture(0, true);
    let id = seed(&fixture);
    let backend = Arc::new(LoadPublicationGate {
        inner: fixture.journal.as_ref().unwrap().clone(),
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
        saved_reads: std::sync::atomic::AtomicUsize::new(0),
    });
    let (session, connection) = restored(&fixture, backend.clone());
    let caller = connection.caller();
    load(&session, &caller);
    tokio::time::timeout(Duration::from_secs(5), backend.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert!(session.state.lock().unwrap().runner.preparing);
    let saved = tokio::time::timeout(
        Duration::from_secs(1),
        session.turn_result_snapshot(&caller, &id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        saved.saved_terminal().cloned().unwrap().outcome,
        TurnOutcome::Failed
    );
    assert!(
        saved.history().is_empty(),
        "do not assign the unbound global summary to this Turn"
    );
    assert!(session.state.lock().unwrap().runner.completed.is_empty());
    assert!(session.state.lock().unwrap().live_output.turns.is_empty());
    backend.release.add_permits(1);
    loaded(&session).await;
    let resident = session.turn_result_snapshot(&caller, &id).await.unwrap();
    assert_eq!(
        serde_json::to_value(resident.saved_terminal()).unwrap(),
        serde_json::to_value(saved.saved_terminal()).unwrap()
    );
    assert_eq!(backend.saved_reads.load(Ordering::Relaxed), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoked_saved_reader_returns_before_disk_finishes_and_does_not_cancel_load() {
    let fixture = fixture(0, true);
    let id = seed(&fixture);
    let gate = crate::backend::TestReadGate::new();
    fixture
        .journal
        .as_ref()
        .unwrap()
        .gate_cold_read(gate.clone());
    let reader = fixture.session.access.connect().unwrap();
    let read = spawn_read(&fixture.session, reader.caller(), &id);
    gate.reached().await;
    load(&fixture.session, &fixture.connection.caller());
    // Owner/admission state remains available while the actual disk-only guard
    // is held. The independent authorized loader must outlive this caller.
    assert!(fixture.session.state.lock().unwrap().runner.preparing);
    reader.close();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), read)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessInvalid)
    );
    gate.release();
    loaded(&fixture.session).await;
    assert!(
        fixture
            .session
            .turn_result_snapshot(&fixture.connection.caller(), &id)
            .await
            .is_ok()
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
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saved_reader_obeys_real_resource_retirement_after_inflight_io() {
    let fixture = fixture(0, true);
    let id = seed(&fixture);
    let gate = crate::backend::TestReadGate::new();
    fixture
        .journal
        .as_ref()
        .unwrap()
        .gate_cold_read(gate.clone());
    let read = spawn_read(&fixture.session, fixture.connection.caller(), &id);
    gate.reached().await;
    fixture.session.begin_host_shutdown_owned(false);
    let owner = fixture.session.clone();
    let release = tokio::spawn(async move { owner.release_host_resources_owned().await });
    tokio::time::timeout(Duration::from_secs(3), async {
        while !fixture.session.state.lock().unwrap().lifecycle.releasing {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        !release.is_finished(),
        "retirement must join the disk reader"
    );
    gate.release();
    assert_eq!(
        read.await.unwrap().unwrap_err().kind(),
        Some(FaultKind::HostLifecycleUnavailable)
    );
    release.await.unwrap().unwrap();
    assert_eq!(
        fixture
            .session
            .turn_result_snapshot(&fixture.connection.caller(), &id)
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostLifecycleUnavailable)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saved_reader_cannot_return_content_after_owner_reclamation() {
    let fixture = fixture(0, true);
    let id = seed(&fixture);
    let gate = crate::backend::TestReadGate::new();
    fixture
        .journal
        .as_ref()
        .unwrap()
        .gate_cold_read(gate.clone());
    let read = spawn_read(&fixture.session, fixture.connection.caller(), &id);
    gate.reached().await;
    // The actual body-reclamation fence, as used after source deletion. No
    // result-bearing state is synthesized for this scheduling fixture.
    fixture.session.reclaim_bodies();
    gate.release();
    assert_eq!(
        read.await.unwrap().unwrap_err().kind(),
        Some(FaultKind::AgentSessionNotFound)
    );
}

#[tokio::test]
async fn saved_results_keep_public_response_indexes_within_one_public_turn() {
    let mut fixture = fixture(3, true);
    let caller = fixture.connection.caller();
    send(&fixture, MessageMode::FollowUp);
    started(&mut fixture).await;
    let id = fixture.session.turns(&caller).unwrap()[0].id.clone();
    fixture.events[0]
        .send(ModelEvent::ToolCallStart {
            tool_call_id: "echo-0".parse().unwrap(),
            tool_name: "echo".parse().unwrap(),
        })
        .unwrap();
    fixture.events[0]
        .send(ModelEvent::tool_call_arguments_delta(
            "echo-0".parse().unwrap(),
            "{}",
        ))
        .unwrap();
    fixture.events[0]
        .send(ModelEvent::ToolCallEnd {
            tool_call_id: "echo-0".parse().unwrap(),
        })
        .unwrap();
    fixture.events[0]
        .send(ModelEvent::Finish {
            reason: ModelFinishReason::ToolCalls,
        })
        .unwrap();
    started(&mut fixture).await;
    send(&fixture, MessageMode::Steer);
    fixture.events[1]
        .send(ModelEvent::ProviderReplay {
            replay: minicore_host_runtime::model::ProviderReplay::new(
                "fixture/v1",
                serde_json::json!({"opaque":"complete empty response"}),
            )
            .unwrap(),
        })
        .unwrap();
    finish(&fixture.events[1]);
    started(&mut fixture).await;
    fixture.events[2]
        .send(ModelEvent::text_delta("unfinished second Runtime Loop"))
        .unwrap();
    drop(fixture.events.remove(2));
    until(&fixture, |state| state.runner.completed.contains_key(&id)).await;
    let live = fixture
        .session
        .turn_result_snapshot(&caller, &id)
        .await
        .unwrap();
    let raw_history = fixture.session.history(&caller).unwrap();
    let loops: Vec<_> = raw_history
        .iter()
        .filter_map(|item| {
            if let HistoryItem::User(user) = item {
                Some(user.loop_id)
            } else {
                None
            }
        })
        .collect();
    assert_eq!(loops.len(), 2);
    assert_eq!(loops[0], loops[1]);
    assert_eq!(live.partials()[0].response_index, 2);
    let store = fixture.store.as_ref().unwrap();
    let before = read_history_bytes(store.canonical_path().join("history.jsonl")).unwrap();
    // Create only a new metadata owner and read backend, not an old execution.
    let backend = Arc::new(JournalHistory::new(store.clone()));
    let (session, connection) = restored(&fixture, backend);
    fixture.session.begin_host_shutdown_owned(false);
    fixture
        .session
        .release_host_resources_owned()
        .await
        .unwrap();
    let caller = connection.caller();
    for with_load in [false, true] {
        if with_load {
            load(&session, &caller);
            loaded(&session).await;
        }
        let saved = session.turn_result_snapshot(&caller, &id).await.unwrap();
        assert_eq!(saved.saved_terminal().unwrap().outcome, TurnOutcome::Failed);
        assert_eq!(
            serde_json::to_value(saved.history()).unwrap(),
            serde_json::to_value(live.history()).unwrap()
        );
        assert_eq!(
            serde_json::to_value(saved.partials()).unwrap(),
            serde_json::to_value(live.partials()).unwrap()
        );
        assert_eq!(
            saved
                .history()
                .into_iter()
                .filter_map(|item| item.response_index)
                .collect::<Vec<_>>(),
            [0, 0, 1]
        );
        assert_eq!(saved.partials()[0].response_index, 2);
        assert!(saved.load_id().is_none());
        assert!(session.state.lock().unwrap().runner.completed.is_empty());
        assert!(session.state.lock().unwrap().live_output.turns.is_empty());
        assert!(fixture.started.try_recv().is_err());
        assert_public(&saved);
        assert_eq!(
            read_history_bytes(store.canonical_path().join("history.jsonl")).unwrap(),
            before
        );
    }
}

#[tokio::test]
async fn failed_route_append_after_remote_reset_does_not_restore_remote() {
    let fixture = fixture(0, true);
    let caller = fixture.connection.caller();
    let store = fixture.store.as_ref().unwrap();
    // Only a completed Turn is a selectable branch tip.
    let original = seed_terminal(&fixture, TurnOutcome::Completed);
    let mut saved = store.load().unwrap();
    let source = AgentSource::External("agy".parse().unwrap());
    let continuity = ExternalContinuity::Confirmed {
        reference: ExternalSessionRef {
            external_agent: source.clone(),
            session_id: "remote".into(),
            resume_domain: None,
        },
        binding_revision: 0,
        route_generation: 0,
        confirmed_position_exclusive: 2,
        coverage: ExternalHistoryCoverage::FullActiveRoute {},
    };
    saved.data.effective_config.source = source.clone();
    saved.data.external_continuity = continuity.clone();
    store.save(&saved).unwrap();
    {
        let mut state = fixture.session.lock();
        state.info.config.source = source;
        state.metadata.record_base = Some(saved);
        state.external.continuity = continuity.clone();
    }
    let select = |reset_remote| {
        fixture.session.tree_select(
            &caller,
            SessionTreeSelectRequest {
                binding: BindingExpectation::Current {},
                reset_remote,
                turn_id: None,
                edit_prompt: false,
            },
        )
    };
    assert_eq!(
        select(false).await.unwrap_err().kind(),
        Some(FaultKind::SessionTreeUnsupported)
    );
    assert_eq!(store.load().unwrap().data.external_continuity, continuity);
    fixture
        .journal
        .as_ref()
        .unwrap()
        .inject_next_append_fault(TestAppendFault::NoWrite);
    let outcome = select(true).await.unwrap();
    assert!(outcome.remote_reset);
    assert!(!outcome.route_changed);
    assert_eq!(outcome.selected.as_ref(), Some(&original));
    assert_eq!(
        store.load().unwrap().data.external_continuity,
        ExternalContinuity::None {}
    );
    let state = fixture.session.lock();
    assert_eq!(state.external.current(), &ExternalContinuity::None {});
    assert_eq!(state.external.invalidation_epoch, 1);
    assert_eq!(state.external.next_remote_generation, 1);
    assert_eq!(state.transcript.tree.selected(), Some(&original));
    assert_eq!(state.transcript.tree.generation(), 0);
}
