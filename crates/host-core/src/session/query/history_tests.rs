//! Deterministic scheduling fixtures around the production journal and Session.
//! No live provider or TUI validation is claimed.
use super::*;
use crate::JournalHistory;
use crate::storage::testing::read_history_bytes;
use crate::storage::{AgentData, AgentRecord, DataRoot, HostRecord, SessionData};
use minicore_host_runtime::{
    history::SummaryHistory,
    model::{
        Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelRequest,
        ModelStartFuture, ModelStream, ReasoningPreference,
    },
    prompt::DefaultPromptProvider,
    tools::ToolSet,
};
use std::{collections::BTreeSet, sync::atomic::AtomicUsize, time::Duration};
use tokio::sync::Semaphore;

struct ModelFixture {
    descriptor: ModelDescriptor,
    calls: AtomicUsize,
}
impl Model for ModelFixture {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn start<'a>(&'a self, _: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::text_delta("new owner response")),
                Ok(ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                }),
            ])) as ModelStream)
        })
    }
}
struct Resources(Arc<ModelFixture>);
impl ResourceResolver for Resources {
    fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
        Ok(())
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            Ok(BoundResources {
                execution: ExecutionConfig::new(
                    self.0.clone(),
                    ReasoningPreference::Auto,
                    ToolSet::default(),
                    None,
                    Arc::new(DefaultPromptProvider::new(None)),
                )
                .unwrap(),
                options: ExecutionOptions::default(),
            })
        })
    }
}
fn resources() -> (Arc<dyn ResourceResolver>, Arc<ModelFixture>) {
    let model = Arc::new(ModelFixture {
        descriptor: ModelDescriptor::new(
            "test/model".parse().unwrap(),
            128_000,
            BTreeSet::from([ReasoningPreference::Auto]),
            true,
        )
        .unwrap(),
        calls: AtomicUsize::new(0),
    });
    (Arc::new(Resources(model.clone())), model)
}
struct Gate {
    entered: Semaphore,
    released: Semaphore,
}
impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: Semaphore::new(0),
            released: Semaphore::new(0),
        })
    }
    async fn wait(&self) {
        self.entered.add_permits(1);
        self.released.acquire().await.unwrap().forget();
    }
    async fn reached(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    fn release(&self) {
        self.released.add_permits(1);
    }
}
struct GatedLoadFixture {
    inner: Arc<JournalHistory>,
    gate: Arc<Gate>,
}
impl HistoryBackend for GatedLoadFixture {
    fn mode(&self) -> StorageMode {
        self.inner.mode()
    }
    fn load(&self) -> LoadFuture<'_> {
        Box::pin(async move {
            let result = self.inner.load().await;
            self.gate.wait().await;
            result
        })
    }
    fn read_cold(&self) -> HistoryReadFuture<'_> {
        self.inner.read_cold()
    }
    fn append<'a>(&'a self, entries: Vec<crate::storage::HistoryRecord>) -> SaveFuture<'a> {
        self.inner.append(entries)
    }
}
struct Fixture {
    _dir: tempfile::TempDir,
    store: SessionStore,
    session: Arc<SessionController>,
    connection: crate::ConnectionHandle,
    model: Arc<ModelFixture>,
}
fn summary(text: &str) -> HistoryEntry {
    HistoryEntry::Summary {
        summary: SummaryHistory {
            content: Text::new(text),
        },
    }
}
fn setup(wrap: impl FnOnce(Arc<JournalHistory>) -> Arc<dyn HistoryBackend>) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let root = DataRoot::acquire(dir.path()).unwrap();
    let host_id = HostId::new().unwrap();
    let host = root.host(host_id.clone());
    host.save_host(&HostRecord::new(
        host_id.clone(),
        crate::HostConfig::default(),
        0,
    ))
    .unwrap();
    let agent_id = AgentId::new().unwrap();
    let agent = host.agent(agent_id.clone(), StorageMode::Persistent);
    agent
        .save(&AgentRecord::new(
            agent_id.clone(),
            host_id.clone(),
            AgentData {
                configuration: crate::storage::AgentConfiguration::Inline {
                    name: "task052 fixture".into(),
                    config: AgentConfig::default(),
                },
                mode: StorageMode::Persistent,
                config_revision: 0,
                default_session_id: None,
            },
        ))
        .unwrap();
    let id = SessionId::new().unwrap();
    let store = agent.session(id.clone(), StorageMode::Persistent).unwrap();
    let config = SessionConfig {
        instructions: String::new(),
        model: "test/model".parse().unwrap(),
        ..SessionConfig::default()
    };
    store
        .create(&SessionRecord::new(
            id.clone(),
            agent_id.clone(),
            SessionData {
                tree_parent: None,
                forked_from: None,
                inherited_history_len: 0,
                created_at: minicore_host_protocol::Timestamp::now(),
                last_activity_at: minicore_host_protocol::Timestamp::now(),
                title: None,
                first_user_preview: None,
                last_outcome: None,
                mode: StorageMode::Persistent,
                agent_config_revision: 0,
                config_revision: 0,
                effective_config: config.clone(),
                parent: None,
                delegation_root: None,
                closed: None,
                external_session: None,
                external_context: None,
            },
        ))
        .unwrap();
    let mut journal = store.open_journal().unwrap();
    journal.accept(vec![summary("persisted seed")]).unwrap();
    journal.persist_pending().unwrap();
    drop(journal);
    let incarnation = HostIncarnation::new().unwrap();
    let access = ConnectionRegistry::new(host_id.clone(), incarnation.clone());
    let connection = access.connect().unwrap();
    let (resources, model) = resources();
    let session = SessionController::new(
        id,
        agent_id,
        host_id,
        incarnation,
        config,
        access,
        resources,
        wrap(Arc::new(JournalHistory::new(store.clone()))),
        Vec::new(),
        Arc::new(AtomicBool::new(true)),
    );
    *session.store.lock().unwrap() = Some(store.clone());
    Fixture {
        _dir: dir,
        store,
        session,
        connection,
        model,
    }
}
fn read_request() -> HistoryReadRequest {
    HistoryReadRequest {
        direction: minicore_host_protocol::HistoryDirection::Forward,
        cursor: None,
        limit: 100,
    }
}
fn load(fixture: &Fixture) {
    fixture
        .session
        .control(
            &fixture.connection.caller(),
            SessionControlRequest {
                target: SessionRef {
                    agent_id: fixture.session.agent_id.clone(),
                    session_id: fixture.session.id.clone(),
                },
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Load,
        )
        .unwrap();
}
async fn settled(fixture: &Fixture) {
    let mut snapshots = fixture.session.snapshots.subscribe();
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture.session.state.lock().unwrap().runner.preparing {
            snapshots.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn load_winner_history_read_uses_owner_publication() {
    let gate = Gate::new();
    let fixture = setup(|inner| {
        Arc::new(GatedLoadFixture {
            inner,
            gate: gate.clone(),
        })
    });
    load(&fixture);
    gate.reached().await;
    let caller = fixture.connection.caller();
    let request = read_request();
    let read = fixture.session.history_read(&caller, &request);
    tokio::pin!(read);
    assert!(futures_util::poll!(read.as_mut()).is_pending());
    gate.release();
    let page = tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(&page.data.items[..], [HistoryRecordData { item: HistoryItemData::Summary { text }, .. }] if text == "persisted seed")
    );
    settled(&fixture).await;
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .lifecycle
            .block_reason
            .is_none()
    );
    assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 0);
}

struct GatedReadFixture {
    inner: Arc<dyn HistoryBackend>,
    gate: Arc<Gate>,
    fail_appends: AtomicBool,
}
impl HistoryBackend for GatedReadFixture {
    fn mode(&self) -> StorageMode {
        self.inner.mode()
    }
    fn load(&self) -> LoadFuture<'_> {
        self.inner.load()
    }
    fn read_cold(&self) -> HistoryReadFuture<'_> {
        Box::pin(async move {
            let result = self.inner.read_cold().await;
            self.gate.wait().await;
            result
        })
    }
    fn append<'a>(&'a self, entries: Vec<crate::storage::HistoryRecord>) -> SaveFuture<'a> {
        if self.fail_appends.load(Ordering::SeqCst) {
            return Box::pin(async {
                Err(Fault::new(
                    FaultKind::SessionHistoryWriteFailed,
                    "injected append failure",
                ))
            });
        }
        self.inner.append(entries)
    }
}
async fn finished(fixture: &Fixture) {
    let mut snapshots = fixture.session.snapshots.subscribe();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if !fixture
                .session
                .state
                .lock()
                .unwrap()
                .runner
                .completed
                .is_empty()
            {
                return;
            }
            snapshots.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
}
fn input(text: &str) -> MessageInput {
    MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::FollowUp,
        text: text.into(),
        in_reply_to: None,
    }
}
fn spawn_read(
    fixture: &Fixture,
    caller: CallerContext,
) -> tokio::task::JoinHandle<Result<SessionHistorySnapshot, Fault>> {
    let session = fixture.session.clone();
    tokio::spawn(async move { session.history_read(&caller, &read_request()).await })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_winner_serializes_load_without_blocking_other_session() {
    let read_gate = crate::backend::TestReadGate::new();
    let load_gate = Gate::new();
    let fixture = setup(|inner| {
        inner.gate_cold_read(read_gate.clone());
        Arc::new(GatedLoadFixture {
            inner,
            gate: load_gate.clone(),
        })
    });
    let before = read_history_bytes(fixture.store.canonical_path().join("history.jsonl")).unwrap();
    let read = spawn_read(&fixture, fixture.connection.caller());
    read_gate.reached().await;
    load(&fixture);
    assert!(fixture.session.state.lock().unwrap().runner.preparing);

    // Actual Runtime and a separate production Session/journal continue while
    // this Session's disk-only mutex is held by its content read.
    let unrelated = setup(|inner| inner);
    unrelated
        .session
        .send(&unrelated.connection.caller(), input("independent work"))
        .unwrap();
    finished(&unrelated).await;
    assert_eq!(unrelated.model.calls.load(Ordering::SeqCst), 1);
    assert!(
        unrelated
            .session
            .state
            .lock()
            .unwrap()
            .lifecycle
            .block_reason
            .is_none()
    );
    assert!(!read.is_finished());
    read_gate.release();
    let page = read.await.unwrap().unwrap();
    assert_eq!(page.data.items.len(), 1);
    load_gate.reached().await;
    load_gate.release();
    settled(&fixture).await;
    let state = fixture.session.state.lock().unwrap();
    assert!(state.transcript.loaded);
    assert!(state.lifecycle.block_reason.is_none());
    assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 0);
    drop(state);
    assert_eq!(
        read_history_bytes(fixture.store.canonical_path().join("history.jsonl")).unwrap(),
        before
    );
}

#[tokio::test]
async fn delayed_read_returns_newer_owner_records_not_opening_baseline() {
    let loaded = Gate::new();
    let read_gate = Gate::new();
    let fixture = setup(|inner| {
        Arc::new(GatedReadFixture {
            inner: Arc::new(GatedLoadFixture {
                inner,
                gate: loaded.clone(),
            }),
            gate: read_gate.clone(),
            fail_appends: AtomicBool::new(false),
        })
    });
    load(&fixture);
    loaded.reached().await;
    let read = spawn_read(&fixture, fixture.connection.caller());
    read_gate.reached().await;
    loaded.release();
    settled(&fixture).await;
    fixture
        .session
        .send(
            &fixture.connection.caller(),
            input("accepted after the opening read"),
        )
        .unwrap();
    finished(&fixture).await;
    read_gate.release();
    let page = read.await.unwrap().unwrap();
    assert_eq!(page.data.items.len(), 4);
    assert!(
        matches!(&page.data.items[1].item, HistoryItemData::User { text, .. } if text == "accepted after the opening read")
    );
    assert!(matches!(
        &page.data.items[2].item,
        HistoryItemData::Assistant { .. }
    ));
    assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn delayed_cold_snapshot_yields_to_newer_retained_history() {
    let read_gate = Gate::new();
    let fixture = setup(|inner| {
        Arc::new(GatedReadFixture {
            inner,
            gate: read_gate.clone(),
        })
    });
    let read = spawn_read(&fixture, fixture.connection.caller());
    read_gate.reached().await;
    load(&fixture);
    settled(&fixture).await;
    fixture
        .session
        .send(
            &fixture.connection.caller(),
            input("newer than cold snapshot"),
        )
        .unwrap();
    finished(&fixture).await;
    read_gate.release();
    let page = read.await.unwrap().unwrap();
    assert_eq!(page.data.items.len(), 4);
    assert!(
        matches!(&page.data.items[1].item, HistoryItemData::User { text, .. } if text == "newer than cold snapshot")
    );
}

#[tokio::test]
async fn timed_out_read_does_not_cancel_accepted_load() {
    let gate = Gate::new();
    let fixture = setup(|inner| {
        Arc::new(GatedLoadFixture {
            inner,
            gate: gate.clone(),
        })
    });
    load(&fixture);
    gate.reached().await;
    assert!(
        tokio::time::timeout(
            Duration::from_millis(1),
            fixture
                .session
                .history_read(&fixture.connection.caller(), &read_request())
        )
        .await
        .is_err()
    );
    assert!(fixture.session.state.lock().unwrap().runner.preparing);
    gate.release();
    settled(&fixture).await;
    assert!(fixture.session.state.lock().unwrap().transcript.loaded);
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .lifecycle
            .block_reason
            .is_none()
    );
}

#[tokio::test]
async fn disconnect_ends_only_read_wait_before_load_publication() {
    let gate = Gate::new();
    let read_gate = Gate::new();
    let fixture = setup(|inner| {
        Arc::new(GatedReadFixture {
            inner: Arc::new(GatedLoadFixture {
                inner,
                gate: gate.clone(),
            }),
            gate: read_gate.clone(),
            fail_appends: AtomicBool::new(false),
        })
    });
    load(&fixture);
    gate.reached().await;
    let reader = fixture.session.access.connect().unwrap();
    assert!(!reader.initial_info().can_operate);
    let caller = reader.caller();
    let request = read_request();
    let read = fixture.session.history_read(&caller, &request);
    tokio::pin!(read);
    tokio::select! {
        _ = read_gate.reached() => {}
        result = &mut read => panic!("read returned before owner publication: {result:?}"),
    }
    read_gate.release();
    assert!(futures_util::poll!(read.as_mut()).is_pending());
    reader.close();
    let fault = tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::HostAccessInvalid));
    assert!(fixture.session.state.lock().unwrap().runner.preparing);
    gate.release();
    settled(&fixture).await;
    assert!(fixture.session.state.lock().unwrap().transcript.loaded);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_disk_reader_does_not_cancel_waiting_load() {
    let gate = crate::backend::TestReadGate::new();
    let fixture = setup(|inner| {
        inner.gate_cold_read(gate.clone());
        inner
    });
    let read = spawn_read(&fixture, fixture.connection.caller());
    gate.reached().await;
    load(&fixture);
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());
    gate.release();
    settled(&fixture).await;
    assert!(fixture.session.state.lock().unwrap().transcript.loaded);
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .lifecycle
            .block_reason
            .is_none()
    );
}

#[tokio::test]
async fn cold_snapshot_checks_source_lifetime_at_return() {
    let gate = Gate::new();
    let fixture = setup(|inner| {
        Arc::new(GatedReadFixture {
            inner,
            gate: gate.clone(),
            fail_appends: AtomicBool::new(false),
        })
    });
    let read = spawn_read(&fixture, fixture.connection.caller());
    gate.reached().await;
    {
        let mut state = fixture.session.state.lock().unwrap();
        state.lifecycle.reclaimed = true;
        fixture.session.publish(&mut state);
    }
    gate.release();
    assert_eq!(
        read.await.unwrap().unwrap_err().kind(),
        Some(FaultKind::AgentSessionNotFound)
    );
}

#[tokio::test]
async fn cold_read_is_read_only_and_preserves_pause_and_queued_input() {
    let fixture = setup(|inner| inner);
    fixture
        .session
        .control(
            &fixture.connection.caller(),
            SessionControlRequest {
                target: SessionRef {
                    agent_id: fixture.session.agent_id.clone(),
                    session_id: fixture.session.id.clone(),
                },
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Pause,
        )
        .unwrap();
    fixture
        .session
        .send(&fixture.connection.caller(), input("must remain queued"))
        .unwrap();
    let before = fixture
        .session
        .snapshot(&fixture.connection.caller())
        .unwrap();
    let bytes = std::fs::read(fixture.store.canonical_path().join("history.jsonl")).unwrap();
    let reader = fixture.session.access.connect().unwrap();
    assert!(!reader.initial_info().can_operate);
    let page = fixture
        .session
        .history_read(&reader.caller(), &read_request())
        .await
        .unwrap();
    assert_eq!(page.data.items.len(), 1);
    assert_eq!(
        serde_json::to_value(before).unwrap(),
        serde_json::to_value(
            fixture
                .session
                .snapshot(&fixture.connection.caller())
                .unwrap()
        )
        .unwrap()
    );
    assert_eq!(
        std::fs::read(fixture.store.canonical_path().join("history.jsonl")).unwrap(),
        bytes
    );
    assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 0);
    assert!(!fixture.session.state.lock().unwrap().transcript.loaded);
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .records
            .is_none()
    );
}

#[tokio::test]
async fn cold_pages_keep_public_positions_and_input_provenance_across_noncontent_records() {
    use minicore_host_runtime::{
        AssistantHistory, UserHistory, UserMessageKind,
        model::{AssistantPart, ModelPartial, Usage},
    };

    let fixture = setup(|inner| inner);
    let turn_id = TurnId::new().unwrap();
    let loop_id = LoopId::new().unwrap();
    let message_id = MessageId::new().unwrap();
    let reply = MessageId::new().unwrap();
    // Explicit saved-record fixture spanning every public content variant.
    let entries = vec![
        HistoryEntry::Input {
            received_at: minicore_host_protocol::Timestamp::now(),
            turn_id: turn_id.clone(),
            message_id: message_id.clone(),
            source: MessageSource::User,
            mode: MessageMode::Steer,
            in_reply_to: Some(reply.clone()),
            user: UserHistory {
                loop_id,
                kind: UserMessageKind::Steering,
                input: UserInput::text("original input 原文").unwrap(),
            },
        },
        HistoryEntry::Runtime {
            turn_id: turn_id.clone(),
            response_index: 0,
            item: HistoryItem::Assistant(AssistantHistory {
                loop_id,
                request_index: 0,
                model: "test/model".parse().unwrap(),
                reasoning: ReasoningPreference::Auto,
                content: vec![AssistantPart::Text("complete response".into())],
                provider_replay: None,
                finish_reason: ModelFinishReason::Stop,
                usage: Usage::default(),
                timing: None,
            }),
        },
        HistoryEntry::Partial {
            turn_id: turn_id.clone(),
            loop_id,
            response_index: 1,
            partial: ModelPartial {
                request_index: 1,
                content: vec![AssistantPart::Text("unfinished response".into())],
                incomplete_tool_calls: Vec::new(),
                usage: None,
                provider_replay: None,
            },
        },
        HistoryEntry::TurnFinished {
            finished_at: minicore_host_protocol::Timestamp::now(),
            requests: 2,
            tool_rounds: 0,
            model_attempts: vec![1, 1],
            turn_id,
            outcome: TurnOutcome::Cancelled,
            reason: Some("saved-record fixture".into()),
        },
        summary("literal summary"),
        HistoryEntry::Compaction {
            source_position: 6,
            covered_items: 1,
            context_tokens: None,
            summary: SummaryHistory {
                content: Text::new("compacted seed"),
            },
        },
        HistoryEntry::TurnFinished {
            finished_at: minicore_host_protocol::Timestamp::now(),
            requests: 0,
            tool_rounds: 0,
            model_attempts: Vec::new(),
            turn_id: TurnId::new().unwrap(),
            outcome: TurnOutcome::Completed,
            reason: None,
        },
    ];
    let mut journal = fixture.store.open_journal().unwrap();
    journal.accept(entries.clone()).unwrap();
    journal.persist_pending().unwrap();
    drop(journal);
    let expected = fixture
        .store
        .read_history()
        .unwrap()
        .records
        .iter()
        .map(|record| HistoryRecordData::from_record(record, AgentSource::Native))
        .collect::<Vec<_>>();
    assert_eq!(expected.len(), 8);
    assert!(matches!(&expected[1].item, HistoryItemData::User {
        text, message_id: Some(id), source: Some(MessageSource::User),
        mode: Some(MessageMode::Steer), in_reply_to: Some(actual_reply), ..
    } if text == "original input 原文" && id == &message_id && actual_reply == &reply));
    for limit in [1, 2, 3, 100] {
        let mut cursor = None;
        let mut actual = Vec::new();
        loop {
            let page = fixture
                .session
                .history_read(
                    &fixture.connection.caller(),
                    &HistoryReadRequest {
                        direction: minicore_host_protocol::HistoryDirection::Forward,
                        cursor,
                        limit,
                    },
                )
                .await
                .unwrap();
            actual.extend(page.data.items);
            cursor = page.data.next_cursor;
            if cursor.is_none() {
                break;
            }
            assert_eq!(
                cursor,
                Some(format!(
                    "v3.{}.{}.f.{}.{}.0",
                    fixture.session.incarnation,
                    fixture.session.id,
                    actual.len(),
                    expected.len()
                ))
            );
        }
        assert_eq!(
            serde_json::to_value(actual).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
    }
    for position in [expected.len(), expected.len() + 1] {
        let result = fixture
            .session
            .history_read(
                &fixture.connection.caller(),
                &HistoryReadRequest {
                    direction: minicore_host_protocol::HistoryDirection::Forward,
                    cursor: Some(format!(
                        "v3.{}.{}.f.{position}.{}.0",
                        fixture.session.incarnation,
                        fixture.session.id,
                        expected.len()
                    )),
                    limit: 1,
                },
            )
            .await;
        if position == expected.len() {
            let page = result.unwrap();
            assert!(page.data.items.is_empty());
            assert!(page.data.next_cursor.is_none());
        } else {
            assert_eq!(
                result.unwrap_err().kind(),
                Some(FaultKind::SessionHistoryCursorInvalid)
            );
        }
    }
    assert!(!fixture.session.state.lock().unwrap().transcript.loaded);
    assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn corrupt_and_partial_cold_histories_fail_without_repair_or_prefix() {
    use std::io::Write;
    for tail in [b"{broken}\n".as_slice(), b"{\"schema_version\":".as_slice()] {
        let fixture = setup(|inner| inner);
        let path = fixture.store.canonical_path().join("history.jsonl");
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(tail)
            .unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let before = fixture
            .session
            .snapshot(&fixture.connection.caller())
            .unwrap();
        let fault = fixture
            .session
            .history_read(
                &fixture.connection.caller(),
                &HistoryReadRequest {
                    direction: minicore_host_protocol::HistoryDirection::Forward,
                    cursor: None,
                    limit: 1,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryLoadFailed));
        let encoded = serde_json::to_value(&fault).unwrap();
        assert!(encoded.to_string().contains("byte_offset"));
        assert_eq!(std::fs::read(path).unwrap(), bytes);
        assert_eq!(
            serde_json::to_value(before).unwrap(),
            serde_json::to_value(
                fixture
                    .session
                    .snapshot(&fixture.connection.caller())
                    .unwrap()
            )
            .unwrap()
        );
        assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 0);
    }
}

struct InternalReaderFixture;
impl crate::control::InternalAuthority for InternalReaderFixture {
    fn check(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn source(&self) -> MessageSource {
        MessageSource::User
    }
}
#[tokio::test]
async fn internal_cold_reader_does_not_require_external_connection_identity() {
    let fixture = setup(|inner| inner);
    let caller = CallerContext::internal(&fixture.session.access, Arc::new(InternalReaderFixture));
    let page = fixture
        .session
        .history_read(&caller, &read_request())
        .await
        .unwrap();
    assert_eq!(page.data.items.len(), 1);
}

struct UnsupportedReadFixture(Arc<AtomicUsize>);
impl HistoryBackend for UnsupportedReadFixture {
    fn mode(&self) -> StorageMode {
        StorageMode::Persistent
    }
    fn load(&self) -> LoadFuture<'_> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(Vec::new()) })
    }
    fn append<'a>(&'a self, _: Vec<crate::storage::HistoryRecord>) -> SaveFuture<'a> {
        panic!("read must not append")
    }
}
#[tokio::test]
async fn unsupported_custom_read_never_falls_back_to_mutating_load() {
    let loads = Arc::new(AtomicUsize::new(0));
    let fixture = setup(|_| Arc::new(UnsupportedReadFixture(loads.clone())));
    let fault = fixture
        .session
        .history_read(&fixture.connection.caller(), &read_request())
        .await
        .unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryLoadFailed));
    assert_eq!(loads.load(Ordering::SeqCst), 0);
}

struct GatedResourcesFixture {
    inner: Arc<dyn ResourceResolver>,
    gate: Arc<Gate>,
}
impl ResourceResolver for GatedResourcesFixture {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.inner.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            self.gate.wait().await;
            self.inner.resolve(config).await
        })
    }
}
#[tokio::test]
async fn loaded_history_publication_does_not_wait_for_runtime_resource_preparation() {
    let loaded = Gate::new();
    let read_gate = Gate::new();
    let preparing = Gate::new();
    let fixture = setup(|inner| {
        Arc::new(GatedReadFixture {
            inner: Arc::new(GatedLoadFixture {
                inner,
                gate: loaded.clone(),
            }),
            gate: read_gate.clone(),
            fail_appends: AtomicBool::new(false),
        })
    });
    {
        let mut resources = fixture.session.resources.lock().unwrap();
        let inner = resources.take().unwrap();
        *resources = Some(Arc::new(GatedResourcesFixture {
            inner,
            gate: preparing.clone(),
        }));
    }
    fixture
        .session
        .send(&fixture.connection.caller(), input("load then prepare"))
        .unwrap();
    loaded.reached().await;
    let caller = fixture.connection.caller();
    let request = read_request();
    let read = fixture.session.history_read(&caller, &request);
    tokio::pin!(read);
    tokio::select! {
        _ = read_gate.reached() => {}
        result = &mut read => panic!("read returned before owner publication: {result:?}"),
    }
    read_gate.release();
    assert!(futures_util::poll!(read.as_mut()).is_pending());
    loaded.release();
    preparing.reached().await;
    let page = tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page.data.items.len(), 1);
    assert!(fixture.session.state.lock().unwrap().runner.preparing);
    assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 0);
    preparing.release();
    finished(&fixture).await;
}

#[tokio::test]
async fn delayed_cold_read_preserves_newer_failed_save_and_resume_reloads() {
    let gate = Gate::new();
    let mut backend = None;
    let fixture = setup(|inner| {
        let wrapped = Arc::new(GatedReadFixture {
            inner,
            gate: gate.clone(),
            fail_appends: AtomicBool::new(false),
        });
        backend = Some(wrapped.clone());
        wrapped
    });
    let backend = backend.unwrap();
    let path = fixture.store.canonical_path().join("history.jsonl");
    let bytes = read_history_bytes(&path).unwrap();
    let read = spawn_read(&fixture, fixture.connection.caller());
    gate.reached().await;
    load(&fixture);
    settled(&fixture).await;
    backend.fail_appends.store(true, Ordering::SeqCst);
    let mut snapshots = fixture.session.snapshots.subscribe();
    fixture
        .session
        .send(
            &fixture.connection.caller(),
            input("accepted but unconfirmed"),
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            {
                let state = fixture.session.state.lock().unwrap();
                if !state.runner.driver_running && state.lifecycle.block_reason.is_some() {
                    return;
                }
            }
            snapshots.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    gate.release();
    let page = read.await.unwrap().unwrap();
    assert_eq!(page.data.items.len(), 4);
    {
        let state = fixture.session.state.lock().unwrap();
        assert_eq!(
            state.lifecycle.block_reason.as_ref().unwrap().kind(),
            Some(FaultKind::SessionHistoryWriteFailed)
        );
        assert_eq!(state.runner.completed.len(), 1);
    }
    assert_eq!(read_history_bytes(&path).unwrap(), bytes);
    assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 1);
    backend.fail_appends.store(false, Ordering::SeqCst);
    fixture
        .session
        .resume(&fixture.connection.caller())
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if fixture
                .session
                .state
                .lock()
                .unwrap()
                .lifecycle
                .block_reason
                .is_none()
            {
                return;
            }
            snapshots.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 1);
    let retained = fixture
        .session
        .history_read(&fixture.connection.caller(), &read_request())
        .await
        .unwrap();
    assert_eq!(retained.data.items.len(), 1);
}

#[tokio::test]
async fn absent_cold_history_fails_without_creating_a_journal() {
    let fixture = setup(|inner| inner);
    let path = fixture.store.canonical_path().join("history.jsonl");
    std::fs::remove_file(&path).unwrap();
    assert_eq!(
        fixture
            .session
            .history_read(&fixture.connection.caller(), &read_request())
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionHistoryLoadFailed)
    );
    assert!(!path.exists());
    assert!(!fixture.session.state.lock().unwrap().transcript.loaded);
}

#[tokio::test]
async fn complete_cold_last_line_without_newline_is_accepted_unchanged() {
    let fixture = setup(|inner| inner);
    let path = fixture.store.canonical_path().join("history.jsonl");
    let mut bytes = std::fs::read(&path).unwrap();
    assert_eq!(bytes.pop(), Some(b'\n'));
    std::fs::write(&path, &bytes).unwrap();
    let page = fixture
        .session
        .history_read(&fixture.connection.caller(), &read_request())
        .await
        .unwrap();
    assert_eq!(page.data.items.len(), 1);
    assert_eq!(std::fs::read(path).unwrap(), bytes);
}

struct MemoryReadFixture;
impl HistoryBackend for MemoryReadFixture {
    fn mode(&self) -> StorageMode {
        StorageMode::Memory
    }
    fn load(&self) -> LoadFuture<'_> {
        panic!("memory read must not load")
    }
    fn read_cold(&self) -> HistoryReadFuture<'_> {
        panic!("memory read must not enter disk fallback")
    }
    fn append<'a>(&'a self, _: Vec<crate::storage::HistoryRecord>) -> SaveFuture<'a> {
        panic!("memory read must not append")
    }
}
#[tokio::test]
async fn memory_retained_read_never_enters_a_storage_backend() {
    let host_id = HostId::new().unwrap();
    let incarnation = HostIncarnation::new().unwrap();
    let access = ConnectionRegistry::new(host_id.clone(), incarnation.clone());
    let connection = access.connect().unwrap();
    let (resources, model) = resources();
    let session = SessionController::new(
        SessionId::new().unwrap(),
        AgentId::new().unwrap(),
        host_id,
        incarnation,
        SessionConfig::default(),
        access,
        resources,
        Arc::new(MemoryReadFixture),
        vec![HistoryItem::Summary(SummaryHistory {
            content: Text::new("memory only"),
        })],
        Arc::new(AtomicBool::new(true)),
    );
    let page = session
        .history_read(&connection.caller(), &read_request())
        .await
        .unwrap();
    assert!(
        matches!(&page.data.items[..], [HistoryRecordData { item: HistoryItemData::Summary { text }, .. }] if text == "memory only")
    );
    assert!(session.store.lock().unwrap().is_none());
    assert_eq!(model.calls.load(Ordering::SeqCst), 0);
}

fn control_request(target: &SessionRef) -> SessionControlRequest {
    SessionControlRequest {
        target: target.clone(),
        operation_id: OperationId::new().unwrap(),
    }
}
#[tokio::test]
async fn real_host_cold_read_load_and_runtime_preserve_read_only_boundaries() {
    let fixture = setup(|inner| inner);
    let target = SessionRef {
        agent_id: fixture.session.agent_id.clone(),
        session_id: fixture.session.id.clone(),
    };
    let path = fixture.store.canonical_path().join("history.jsonl");
    let Fixture {
        _dir: dir,
        store,
        session,
        connection,
        model: _,
    } = fixture;
    drop(session);
    drop(connection);
    drop(store);
    let (resources, model) = resources();
    let host = crate::Host::open_persistent(
        dir.path(),
        HostSettings {
            name: "task052 Host".into(),
        },
        resources,
    )
    .await
    .unwrap();
    let operator = host.connect().unwrap();
    let reader = host.connect().unwrap();
    let caller = operator.caller();
    assert!(!reader.initial_info().can_operate);
    host.session_pause(&caller, control_request(&target))
        .unwrap();
    host.send(
        &caller,
        SendMessage::new(input("queued until explicit resume"), target.clone()),
    )
    .unwrap();
    let session_owner = host.session(&caller, &target).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while session_owner
            .state
            .lock()
            .unwrap()
            .metadata
            .activity_saving
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let before = host.session_state(&caller, &target).unwrap();
    let bytes = std::fs::read(&path).unwrap();
    let page = host
        .history_read(&reader.caller(), &target, &read_request())
        .await
        .unwrap();
    assert_eq!(page.data.items.len(), 1);
    assert_eq!(
        serde_json::to_value(&before).unwrap(),
        serde_json::to_value(host.session_state(&caller, &target).unwrap()).unwrap()
    );
    assert!(session_owner.turns(&caller).unwrap().is_empty());
    assert_eq!(model.calls.load(Ordering::SeqCst), 0);
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(
        host.session_load(&reader.caller(), control_request(&target))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessReadOnly)
    );
    let mut states = host.session_states(&caller, &target).unwrap();
    host.session_load(&caller, control_request(&target))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while states.snapshot().unwrap().data.owned_work.preparing {
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let loaded = states.snapshot().unwrap();
    assert_eq!(loaded.data.residency, Residency::Loaded);
    assert_eq!(loaded.data.next_turn.len(), 1);
    assert!(loaded.data.block_reason.is_none());
    assert_eq!(model.calls.load(Ordering::SeqCst), 0);
    host.session_resume(&caller, control_request(&target))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while states.snapshot().unwrap().data.last_result.is_none() {
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let turn = session_owner.turns(&caller).unwrap().pop().unwrap();
    assert_eq!(turn.outcome, Some(TurnOutcome::Completed));
    let latest = host
        .history_read(&reader.caller(), &target, &read_request())
        .await
        .unwrap();
    assert_eq!(latest.data.items.len(), 4);
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Graceful,
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while host.info(&caller).unwrap().lifecycle != HostLifecycle::Stopped {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(host.info(&caller).unwrap().shutdown_fault.is_none());
}

#[tokio::test]
async fn fixed_windows_page_backwards_without_admitting_later_appends() {
    let fixture = setup(|inner| inner);
    let append = |text: &str| {
        let mut journal = fixture.store.open_journal().unwrap();
        journal.accept(vec![summary(text)]).unwrap();
        journal.persist_pending().unwrap();
    };
    append("第二条 🦀");
    append("third");
    let caller = fixture.connection.caller();
    let first = fixture
        .session
        .history_read(
            &caller,
            &HistoryReadRequest {
                cursor: None,
                limit: 2,
                direction: HistoryDirection::Backward,
            },
        )
        .await
        .unwrap();
    assert_eq!(first.data.upper_bound, 3);
    assert_eq!(
        first
            .data
            .items
            .iter()
            .map(|row| row.position)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert!(
        matches!(&first.data.items[0].item, HistoryItemData::Summary { text } if text == "第二条 🦀")
    );
    append("outside first window");
    let next = fixture
        .session
        .history_read(
            &caller,
            &HistoryReadRequest {
                cursor: first.data.next_cursor.clone(),
                limit: 2,
                direction: HistoryDirection::Backward,
            },
        )
        .await
        .unwrap();
    assert_eq!(next.data.upper_bound, 3);
    assert_eq!(
        next.data
            .items
            .iter()
            .map(|row| row.position)
            .collect::<Vec<_>>(),
        [0]
    );
    assert!(next.data.next_cursor.is_none());
    assert_eq!(
        fixture
            .session
            .history_read(
                &caller,
                &HistoryReadRequest {
                    cursor: first.data.next_cursor,
                    limit: 2,
                    direction: HistoryDirection::Forward,
                }
            )
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionHistoryCursorInvalid)
    );

    // The same bounded slicing applies after owner load, while cold reading
    // above neither created a Runner nor changed activity metadata.
    let before = fixture.session.info(&caller).unwrap().last_activity_at;
    load(&fixture);
    settled(&fixture).await;
    let first = fixture
        .session
        .history_read(
            &caller,
            &HistoryReadRequest {
                cursor: None,
                limit: 1,
                direction: HistoryDirection::Forward,
            },
        )
        .await
        .unwrap();
    assert_eq!(first.data.upper_bound, 4);
    fixture
        .session
        .send(&caller, input("new owner input"))
        .unwrap();
    finished(&fixture).await;
    let rest = fixture
        .session
        .history_read(
            &caller,
            &HistoryReadRequest {
                cursor: first.data.next_cursor,
                limit: 100,
                direction: HistoryDirection::Forward,
            },
        )
        .await
        .unwrap();
    assert_eq!(rest.data.upper_bound, 4);
    assert_eq!(
        rest.data
            .items
            .iter()
            .map(|row| row.position)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert!(rest.data.next_cursor.is_none());
    let activity = fixture.session.info(&caller).unwrap().last_activity_at;
    assert!(activity >= before);
    fixture
        .session
        .history_read(&caller, &read_request())
        .await
        .unwrap();
    assert_eq!(
        fixture.session.info(&caller).unwrap().last_activity_at,
        activity
    );
}

#[tokio::test]
async fn native_positions_and_received_times_join_live_saved_and_duplicate_inputs() {
    use crate::{ActivityEvent, ObservationEvent, ObservationNotification};
    let fixture = setup(|inner| inner);
    let caller = fixture.connection.caller();
    let mut events = fixture
        .session
        .access
        .observation
        .register(
            &caller,
            &fixture.session.access,
            SubscribeRequest {
                scope: SubscriptionScope::Session {
                    agent_id: fixture.session.agent_id.clone(),
                    session_id: fixture.session.id.clone(),
                },
                categories: BTreeSet::from([EventCategory::Completion, EventCategory::Message]),
            },
        )
        .unwrap();
    fixture.session.pause(&caller).unwrap();
    let mut message = input("相同输入 🦀");
    message.mode = MessageMode::Steer;
    fixture.session.send(&caller, message.clone()).unwrap();
    fixture.session.send(&caller, message).unwrap();
    let received = fixture
        .session
        .state
        .lock()
        .unwrap()
        .messages
        .iter()
        .map(|message| message.received_at)
        .collect::<Vec<_>>();
    fixture.session.resume(&caller).unwrap();
    finished(&fixture).await;
    let rows = fixture
        .session
        .history_read(&caller, &read_request())
        .await
        .unwrap()
        .data
        .items;
    assert_eq!(
        rows.iter().map(|row| row.position).collect::<Vec<_>>(),
        [0, 1, 2, 3, 4]
    );
    for (row, received_at) in rows[1..3].iter().zip(&received) {
        assert!(
            matches!(&row.item, HistoryItemData::User { received_at: Some(value), .. } if value == received_at)
        );
        assert!(row.recorded_at >= *received_at);
    }
    let turn = rows[1].turn_id.as_ref().unwrap();
    assert_eq!(rows[2].turn_id.as_ref(), Some(turn));
    assert_eq!(rows[3].response_index, Some(0));
    assert!(
        matches!(&rows[4].item, HistoryItemData::TurnFinished { terminal } if terminal.requests == 1 && terminal.tool_rounds == 0 && terminal.model_attempts == [1])
    );
    let result = fixture
        .session
        .turn_result_snapshot(&caller, turn)
        .await
        .unwrap();
    assert_eq!(
        result
            .data
            .history
            .iter()
            .map(|row| row.position)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );

    let resources = fixture.session.resources_owned().unwrap();
    let config = fixture.session.info(&caller).unwrap().config;
    fixture.session.begin_host_shutdown_owned(true);
    fixture.session.wait_quiescent_owned().await;
    fixture
        .session
        .release_host_resources_owned()
        .await
        .unwrap();
    let incarnation = HostIncarnation::new().unwrap();
    let access = ConnectionRegistry::new(fixture.session.host_id.clone(), incarnation.clone());
    let connection = access.connect().unwrap();
    let cold = SessionController::new(
        fixture.session.id.clone(),
        fixture.session.agent_id.clone(),
        fixture.session.host_id.clone(),
        incarnation,
        config,
        access,
        resources,
        Arc::new(JournalHistory::new(fixture.store.clone())),
        Vec::new(),
        Arc::new(AtomicBool::new(true)),
    );
    let saved_rows = cold
        .history_read(&connection.caller(), &read_request())
        .await
        .unwrap()
        .data
        .items;
    assert_eq!(
        serde_json::to_value(&saved_rows).unwrap(),
        serde_json::to_value(&rows).unwrap()
    );
    let saved = cold
        .turn_result_snapshot(&connection.caller(), turn)
        .await
        .unwrap();
    assert!(saved.source.load_id.is_none());
    assert_eq!(
        serde_json::to_value(&saved.data.history).unwrap(),
        serde_json::to_value(&result.data.history).unwrap()
    );
    let terminal = saved.data.saved_terminal.unwrap();
    assert_eq!(terminal.position, 4);
    let retained_state = result.data.info.as_ref().unwrap();
    assert_eq!(retained_state.recorded_at, Some(terminal.recorded_at));
    assert_eq!(retained_state.finished_at, Some(terminal.finished_at));
    assert!(!cold.state.lock().unwrap().transcript.loaded);

    let mut bound = Vec::new();
    loop {
        let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let ObservationNotification::Event(push) = event else {
            panic!("unexpected resync")
        };
        match push.event {
            ObservationEvent::Activity(ActivityEvent::MessageAccepted { data, .. }) => {
                assert!(data.history_position.is_none())
            }
            ObservationEvent::Activity(ActivityEvent::MessageBound { data, .. }) => {
                let position = data.history_position.unwrap();
                assert_eq!(data.recorded_at, Some(rows[position as usize].recorded_at));
                bound.push(position);
            }
            ObservationEvent::Activity(ActivityEvent::ModelFinished { data, .. }) => {
                assert_eq!(data.history_position, 3);
                assert_eq!(data.recorded_at, rows[3].recorded_at);
            }
            ObservationEvent::Activity(ActivityEvent::TurnFinished { data, .. }) => {
                assert_eq!(data.history_position, Some(4));
                assert_eq!(data.recorded_at, retained_state.recorded_at);
                assert_eq!(data.finished_at, retained_state.finished_at);
                break;
            }
            _ => {}
        }
    }
    assert_eq!(bound, [1, 2]);
}

struct CountingReadFixture {
    inner: Arc<JournalHistory>,
    reads: Arc<AtomicUsize>,
}
impl HistoryBackend for CountingReadFixture {
    fn mode(&self) -> StorageMode {
        self.inner.mode()
    }
    fn load(&self) -> LoadFuture<'_> {
        self.inner.load()
    }
    fn read_cold(&self) -> HistoryReadFuture<'_> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.read_cold()
    }
    fn append<'a>(&'a self, entries: Vec<HistoryRecord>) -> SaveFuture<'a> {
        self.inner.append(entries)
    }
}
fn counted_fixture(entries: Vec<HistoryEntry>) -> (Fixture, Arc<AtomicUsize>) {
    let reads = Arc::new(AtomicUsize::new(0));
    let fixture = setup(|inner| {
        Arc::new(CountingReadFixture {
            inner,
            reads: reads.clone(),
        })
    });
    let mut journal = fixture.store.open_journal().unwrap();
    journal.accept(entries).unwrap();
    journal.persist_pending().unwrap();
    drop(journal);
    (fixture, reads)
}

#[tokio::test]
async fn partial_page_cursor_preserves_cold_window_without_another_read() {
    for direction in [HistoryDirection::Forward, HistoryDirection::Backward] {
        let (fixture, reads) =
            counted_fixture(vec![summary("second"), summary("third"), summary("fourth")]);
        let request = HistoryReadRequest {
            direction,
            ..read_request()
        };
        let (page, cursor) = fixture
            .session
            .history_read_with_cursor(&fixture.connection.caller(), &request)
            .await
            .unwrap();
        assert_eq!(page.data.items.len(), 4);
        assert!(page.data.next_cursor.is_none());
        let next = cursor.after(2).unwrap();
        assert!(next.is_some());
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "cursor creation does not reread history"
        );

        let mut journal = fixture.store.open_journal().unwrap();
        journal
            .accept(vec![summary("outside the captured window")])
            .unwrap();
        journal.persist_pending().unwrap();
        drop(journal);
        let rest = fixture
            .session
            .history_read(
                &fixture.connection.caller(),
                &HistoryReadRequest {
                    cursor: next,
                    ..request
                },
            )
            .await
            .unwrap()
            .data;
        assert_eq!(rest.upper_bound, page.data.upper_bound);
        assert!(rest.next_cursor.is_none());
        let expected = match direction {
            HistoryDirection::Forward => &page.data.items[2..],
            HistoryDirection::Backward => &page.data.items[..2],
        };
        assert_eq!(
            serde_json::to_value(rest.items).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
        assert!(!fixture.session.state.lock().unwrap().transcript.loaded);
    }
}

#[tokio::test]
async fn cold_pagination_reuses_bounded_blocks_in_both_directions() {
    for direction in [HistoryDirection::Forward, HistoryDirection::Backward] {
        let (fixture, reads) =
            counted_fixture((1..750).map(|i| summary(&format!("row {i}"))).collect());
        let mut cursor = None;
        for page_index in 0..15 {
            let page = fixture
                .session
                .history_read(
                    &fixture.connection.caller(),
                    &HistoryReadRequest {
                        cursor,
                        limit: 50,
                        direction,
                    },
                )
                .await
                .unwrap();
            let start = match direction {
                HistoryDirection::Forward => page_index * 50,
                HistoryDirection::Backward => 750 - (page_index + 1) * 50,
            };
            assert_eq!(page.data.upper_bound, 750);
            assert_eq!(
                page.data
                    .items
                    .iter()
                    .map(|row| row.position)
                    .collect::<Vec<_>>(),
                (start..start + 50).collect::<Vec<_>>()
            );
            cursor = page.data.next_cursor;
            assert_eq!(cursor.is_none(), page_index == 14);
            if let Some(cache) = &fixture.session.state.lock().unwrap().transcript.cold_cache {
                assert!(cache.items.len() <= transcript::read::ColdHistoryCache::MAX_RECORDS);
            }
        }
        // Three validated blocks, not fifteen full-file decodes. No Runner or
        // retained execution history was created just to read the transcript.
        assert_eq!(reads.load(Ordering::SeqCst), 3);
        let state = fixture.session.state.lock().unwrap();
        assert!(state.transcript.cold_cache.is_none());
        assert!(state.transcript.records.is_none());
        assert!(!state.transcript.loaded);
        assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn cached_pages_check_access_and_fresh_queries_revalidate_the_file() {
    let (fixture, reads) = counted_fixture(vec![summary("second"), summary("third")]);
    let request = HistoryReadRequest {
        limit: 1,
        ..read_request()
    };
    let first = fixture
        .session
        .history_read(&fixture.connection.caller(), &request)
        .await
        .unwrap();
    let reader = fixture.session.access.connect().unwrap();
    let revoked = reader.caller();
    reader.close();
    let fault = fixture
        .session
        .history_read(
            &revoked,
            &HistoryReadRequest {
                cursor: first.data.next_cursor,
                ..request.clone()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::HostAccessInvalid));
    assert_eq!(reads.load(Ordering::SeqCst), 1);

    let mut journal = fixture.store.open_journal().unwrap();
    journal.accept(vec![summary("new saved tail")]).unwrap();
    journal.persist_pending().unwrap();
    drop(journal);
    let fresh = fixture
        .session
        .history_read(&fixture.connection.caller(), &request)
        .await
        .unwrap();
    assert_eq!(fresh.data.upper_bound, 4);
    assert_eq!(reads.load(Ordering::SeqCst), 2);

    // A cached valid prefix must not turn a new query of a corrupt file into
    // success. The old block is replaced, rather than surviving the failed read.
    std::fs::write(
        fixture.store.canonical_path().join("history.jsonl"),
        b"broken\n",
    )
    .unwrap();
    let fault = fixture
        .session
        .history_read(&fixture.connection.caller(), &request)
        .await
        .unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryLoadFailed));
    assert_eq!(reads.load(Ordering::SeqCst), 3);
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .cold_cache
            .is_none()
    );
}

#[tokio::test]
async fn owner_load_releases_cold_block_and_retained_history_wins() {
    let (fixture, reads) = counted_fixture(vec![summary("second")]);
    fixture
        .session
        .history_read(
            &fixture.connection.caller(),
            &HistoryReadRequest {
                limit: 1,
                ..read_request()
            },
        )
        .await
        .unwrap();
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .cold_cache
            .is_some()
    );
    load(&fixture);
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .cold_cache
            .is_none()
    );
    settled(&fixture).await;
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .cold_cache
            .is_none()
    );
    fixture
        .session
        .send(&fixture.connection.caller(), input("new owner input"))
        .unwrap();
    finished(&fixture).await;
    let page = fixture
        .session
        .history_read(&fixture.connection.caller(), &read_request())
        .await
        .unwrap();
    assert_eq!(page.data.upper_bound, 5);
    assert!(
        matches!(&page.data.items[2].item, HistoryItemData::User { text, .. } if text == "new owner input")
    );
    assert_eq!(reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn read_ahead_byte_budget_never_truncates_large_history_records() {
    let large = "x".repeat(transcript::read::ColdHistoryCache::MAX_BYTES + 1);
    let (fixture, reads) = counted_fixture(vec![summary(&large), summary("tail")]);
    let request = HistoryReadRequest {
        limit: 1,
        ..read_request()
    };
    let first = fixture
        .session
        .history_read(&fixture.connection.caller(), &request)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .cold_cache
            .as_ref()
            .unwrap()
            .items
            .len(),
        1
    );
    let second = fixture
        .session
        .history_read(
            &fixture.connection.caller(),
            &HistoryReadRequest {
                cursor: first.data.next_cursor,
                ..request.clone()
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(&second.data.items[0].item, HistoryItemData::Summary { text } if text == &large)
    );
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .cold_cache
            .is_none()
    );
    let last = fixture
        .session
        .history_read(
            &fixture.connection.caller(),
            &HistoryReadRequest {
                cursor: second.data.next_cursor,
                ..request
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(&last.data.items[0].item, HistoryItemData::Summary { text } if text == "tail")
    );
    assert!(last.data.next_cursor.is_none());
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .cold_cache
            .is_none()
    );
    assert_eq!(reads.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn tree_pages_reuse_one_cold_index_without_loading_execution() {
    let (fixture, reads) = counted_fixture(
        (0..1025)
            .map(|_| HistoryEntry::TurnFinished {
                finished_at: Timestamp::now(),
                requests: 0,
                tool_rounds: 0,
                model_attempts: Vec::new(),
                turn_id: TurnId::new().unwrap(),
                outcome: TurnOutcome::Completed,
                reason: None,
            })
            .collect(),
    );
    let caller = fixture.connection.caller();
    let mut offset = 0;
    let mut count = 0;
    loop {
        let page = fixture
            .session
            .tree(
                &caller,
                SessionTreeRequest {
                    offset: Some(offset),
                    limit: 256,
                },
            )
            .await
            .unwrap();
        count += page.nodes.len();
        match page.next_offset {
            Some(next) => offset = next,
            None => break,
        }
    }
    assert_eq!(count, 1025);
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    let state = fixture.session.state.lock().unwrap();
    assert!(state.transcript.records.is_none());
    assert!(!state.transcript.loaded);
    assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn unload_frees_ram_and_supports_cold_reads_then_reload_followup_in_both_modes() {
    for mode in [StorageMode::Memory, StorageMode::Persistent] {
        let dir = tempfile::tempdir().unwrap();
        let (resources, model) = resources();
        let host = match mode {
            StorageMode::Memory => crate::Host::memory(resources).unwrap(),
            StorageMode::Persistent => crate::Host::open_persistent(
                dir.path(),
                HostSettings {
                    name: "unload fixture".into(),
                },
                resources,
            )
            .await
            .unwrap(),
        };
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let created = host
            .create_agent_async(
                &caller,
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: format!("unload-fixture-{mode:?}"),
                    mode,
                    config: AgentConfig::default(),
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
        let mut states = host.session_states(&caller, &target).unwrap();
        host.send(
            &caller,
            SendMessage::new(input("first turn"), target.clone()),
        )
        .unwrap();
        let first_turn_id = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let snap = states.snapshot().unwrap().data;
                if let Some(last) = snap.last_result
                    && snap.active_turn_id.is_none()
                    && !snap.owned_work.preparing
                    && snap.owned_work.compaction.is_none()
                {
                    break last.turn_id;
                }
                states.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        host.session_unload(&caller, control_request(&target))
            .unwrap();
        {
            let owner = host.session(&caller, &target).unwrap();
            let state = owner.state.lock().unwrap();
            assert_eq!(state.lifecycle.residency, Residency::Unloaded);
            assert!(!state.transcript.loaded);
            assert!(state.transcript.records.is_none());
            assert!(state.transcript.runtime_items.is_empty());
            assert!(state.transcript.tree.nodes().is_empty());
            assert!(state.live_output.turns.is_empty());
            assert!(state.runner.completed.is_empty());
            assert!(state.runner.completion_order.is_empty());
        }

        let cold_history = host
            .history_read(&caller, &target, &read_request())
            .await
            .unwrap();
        assert_eq!(cold_history.data.items.len(), 3);
        let cold_tree = host
            .session_tree(&caller, &target, SessionTreeRequest::default())
            .await
            .unwrap();
        assert_eq!(cold_tree.data.nodes.len(), 1);
        assert_eq!(cold_tree.data.nodes[0].turn_id, first_turn_id);
        let cold_turn = host
            .turn_result_snapshot(&caller, &target, &first_turn_id)
            .await
            .unwrap();
        assert_eq!(cold_turn.data.history.len(), 2);

        host.session_load(&caller, control_request(&target))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let snap = states.snapshot().unwrap().data;
                if snap.residency == Residency::Loaded && !snap.owned_work.preparing {
                    break;
                }
                states.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        host.send(
            &caller,
            SendMessage::new(input("follow-up after reload"), target.clone()),
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let snap = states.snapshot().unwrap().data;
                if let Some(last) = snap.last_result
                    && last.turn_id != first_turn_id
                    && snap.active_turn_id.is_none()
                    && !snap.owned_work.preparing
                {
                    break;
                }
                states.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        assert_eq!(model.calls.load(Ordering::SeqCst), 2);
        let final_history = host
            .history_read(&caller, &target, &read_request())
            .await
            .unwrap();
        assert_eq!(final_history.data.items.len(), 6);
    }
}
