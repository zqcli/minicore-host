//! Real Runtime, Session owners and temporary journals. The model below is an
//! explicitly scripted fixture; only the separate HTTP tests use a provider.
use super::*;
use crate::backend::TestAppendFault;
use crate::storage::testing::read_history_bytes;
use minicore_host_runtime::{
    AssistantHistory, UserHistory, UserMessageKind,
    model::{AssistantPart, ModelMessage, Usage},
    prompt::{PromptFuture, PromptHistory, PromptProvider, PromptRequest},
};
use std::time::Duration;

#[tokio::test]
async fn manual_prompt_refresh_preserves_a_concurrent_persistent_update() {
    let fixture = setup(
        UtilityResources::new(UtilityModel::new(vec![], false), ToolSet::default()),
        |inner| inner,
    );
    install_metadata_owner(&fixture);
    seed_history(&fixture, false, vec![]).await;
    until(&fixture, |s| !s.metadata.activity_saving).await;
    let session = &fixture.session;
    let caller = fixture.connection.caller();
    let mut role = session.info(&caller).unwrap().config.role;
    role.instructions = "refreshed role".into();
    session.attach_agent_prompts(
        Arc::new(Mutex::new((role.clone(), "agent default".into()))),
        PromptInheritance {
            role: true,
            instructions: true,
        },
    );
    let gate = Arc::new(metadata::MetadataSaveGate {
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    session.lock().metadata.save_gate = Some(gate.clone());
    let update = session.update_control(
        &caller,
        SessionUpdateRequest {
            binding: BindingExpectation::Current {},
            target: session.session_ref().into(),
            operation_id: OperationId::new().unwrap(),
            expected_config_revision: 0,
            changes: SessionUpdateChanges {
                title: NullablePatch::Unchanged,
                config: SessionConfigPatch {
                    instructions: Some("session override".into()),
                    ..Default::default()
                },
            },
        },
    );
    tokio::pin!(update);
    tokio::select! {
        result = &mut update => panic!("expected a pending save: {result:?}"),
        _ = gate.entered.acquire() => {}
    }
    session.lock().metadata.save_gate = None;
    start(&fixture);
    gate.release.add_permits(1);
    update.await.unwrap();
    compacted(&fixture).await;
    until(&fixture, |s| !s.metadata.activity_saving).await;
    let info = session.info(&caller).unwrap();
    assert_eq!(info.config.role, role);
    assert_eq!(info.config.instructions, "session override");
    assert_eq!(info.config_revision, 2);
    let saved = fixture.store.load().unwrap().data;
    assert_eq!(saved.effective_config, info.config);
    assert_eq!(saved.config_revision, info.config_revision);
    assert!(saved.prompt_inheritance.role && !saved.prompt_inheritance.instructions);
}

#[tokio::test]
async fn compaction_model_rejection_keeps_original_message_and_source() {
    let error = upstream_rejection();
    let model = Arc::new(RejectedModel {
        descriptor: UtilityModel::new(Vec::new(), false).descriptor.clone(),
        error: error.clone(),
        calls: AtomicUsize::new(0),
    });
    let fixture = setup(
        UtilityResources::new(model.clone(), ToolSet::default()),
        |inner| inner,
    );
    seed(&fixture, false).await;
    start(&fixture);
    let activity = compacted(&fixture).await;
    let CompactionState::Finished {
        result: CompactionOutcome::Failed { fault },
    } = &activity.state
    else {
        panic!("compaction should retain the upstream failure");
    };
    assert_eq!(fault.kind(), Some(FaultKind::SessionCompactionFailed));
    assert_eq!(fault.message(), error.diagnostic().message().as_str());
    let Some(FaultDetails::Upstream(source)) = fault.details() else {
        panic!("upstream details missing")
    };
    assert_eq!(source.http_status, Some(503));
    assert_eq!(source.request_id.as_deref(), Some("req_original"));
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    assert_eq!(markers(&fixture), 0);
}

#[tokio::test]
async fn compaction_retains_reported_usage_with_or_without_a_projection() {
    for succeeds in [true, false] {
        let usage = Usage::default().with_provider_token_parts(Some(2), Some(1));
        let mut events = vec![ModelEvent::Usage { usage }];
        if succeeds {
            events.extend(final_events("Keep the open task and its existing results."));
        }
        let model = Arc::new(FixtureModel {
            descriptor: UtilityModel::new(Vec::new(), false).descriptor.clone(),
            calls: AtomicUsize::new(0),
            scripts: Mutex::new(VecDeque::from([events])),
        });
        let fixture = setup(
            UtilityResources::new(model.clone(), ToolSet::default()),
            |inner| inner,
        );
        seed(&fixture, false).await;
        let before = fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .runtime_items
            .clone();
        start(&fixture);
        let activity = compacted(&fixture).await;
        assert_eq!(
            matches!(
                activity.state,
                CompactionState::Finished {
                    result: CompactionOutcome::Compacted { .. }
                }
            ),
            succeeds,
        );
        assert_eq!(model.calls.load(Ordering::SeqCst), 1);
        assert_eq!(markers(&fixture), usize::from(succeeds));
        let saved = records(&fixture);
        let record = saved.last().unwrap();
        assert_eq!(record.utility_usage.len(), 1);
        assert_eq!(
            record.utility_usage[0]
                .usage
                .as_ref()
                .unwrap()
                .provider_input_tokens(),
            Some(2)
        );
        assert_eq!(
            record.utility_usage[0]
                .usage
                .as_ref()
                .unwrap()
                .provider_output_tokens(),
            Some(1)
        );
        assert_eq!(record.usage_model.as_ref().unwrap().as_str(), "test/model");
        if !succeeds {
            assert!(matches!(record.entry, HistoryEntry::UtilityUsage));
            assert_eq!(
                *fixture
                    .session
                    .state
                    .lock()
                    .unwrap()
                    .transcript
                    .runtime_items,
                *before
            );
        }
    }
}

struct UtilityModel {
    descriptor: ModelDescriptor,
    utility_calls: AtomicUsize,
    requests: Mutex<Vec<(bool, ModelRequest, ModelCallContext)>>,
    scripts: Mutex<VecDeque<Vec<ModelEvent>>>,
    utility_entered: Semaphore,
    utility_gate: Option<Arc<Semaphore>>,
}
impl UtilityModel {
    fn new(scripts: Vec<Vec<ModelEvent>>, gated: bool) -> Arc<Self> {
        Arc::new(Self {
            descriptor: ModelDescriptor::new(
                "test/model".parse().unwrap(),
                4096,
                BTreeSet::from([ReasoningPreference::Auto]),
                true,
            )
            .unwrap(),
            utility_calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            scripts: Mutex::new(scripts.into()),
            utility_entered: Semaphore::new(0),
            utility_gate: gated.then(|| Arc::new(Semaphore::new(0))),
        })
    }
    async fn entered(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.utility_entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
}
impl Model for UtilityModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn start<'a>(
        &'a self,
        request: ModelRequest,
        context: ModelCallContext,
    ) -> ModelStartFuture<'a> {
        let utility = matches!(request.messages().first(),Some(ModelMessage::System(text)) if text.starts_with("Summarize historical conversation data"));
        self.requests
            .lock()
            .unwrap()
            .push((utility, request, context));
        if utility {
            self.utility_calls.fetch_add(1, Ordering::SeqCst);
        }
        Box::pin(async move {
            let events = if utility {
                self.utility_entered.add_permits(1);
                if let Some(gate) = &self.utility_gate {
                    gate.acquire().await.unwrap().forget();
                }
                final_events("Summary: retain the original task and recorded outcomes.")
            } else {
                self.scripts
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("declared normal model response")
            };
            Ok(Box::pin(futures_util::stream::iter(events.into_iter().map(Ok))) as ModelStream)
        })
    }
}
struct HistoryPrompt;
impl PromptProvider for HistoryPrompt {
    fn prepare<'a>(&'a self, request: PromptRequest<'a>) -> PromptFuture<'a> {
        assert!(matches!(&request.history, PromptHistory::Projected { .. }));
        Box::pin(crate::prepare_prompt_history(request))
    }
}
struct UtilityResources {
    model: Arc<dyn Model>,
    tools: ToolSet,
    prepare_entered: Semaphore,
    prepare_gate: Option<Arc<Semaphore>>,
}
impl UtilityResources {
    fn new(model: Arc<dyn Model>, tools: ToolSet) -> Arc<Self> {
        Arc::new(Self {
            model,
            tools,
            prepare_entered: Semaphore::new(0),
            prepare_gate: None,
        })
    }
}
impl ResourceResolver for UtilityResources {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        config
            .validate()
            .map_err(|error| Fault::new(FaultKind::SessionConfigInvalid, error.to_string()))
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            Ok(BoundResources {
                replay_origin: None,
                execution: ExecutionConfig::new(
                    self.model.clone(),
                    ReasoningPreference::Auto,
                    self.tools.clone(),
                    None,
                    Arc::new(HistoryPrompt),
                )
                .unwrap(),
                options: ExecutionOptions {
                    model_timeout: Duration::from_millis(config.execution.model_timeout_ms),
                    ..ExecutionOptions::default()
                },
            })
        })
    }
    fn resolve_for_turn<'a>(
        &'a self,
        config: &'a SessionConfig,
        _: crate::PreparedTurnBinding,
    ) -> ResourceFuture<'a> {
        Box::pin(async move {
            self.prepare_entered.add_permits(1);
            if let Some(gate) = &self.prepare_gate {
                gate.acquire().await.unwrap().forget();
            }
            self.resolve(config).await
        })
    }
}
pub(super) fn seed_entries(pairs: usize) -> Vec<HistoryEntry> {
    let mut entries = Vec::new();
    for index in 0..pairs {
        let turn = TurnId::new().unwrap();
        let loop_id = LoopId::new().unwrap();
        entries.push(HistoryEntry::Input {
            received_at: minicore_host_protocol::Timestamp::now(),
            turn_id: turn.clone(),
            message_id: MessageId::new().unwrap(),
            source: MessageSource::User {},
            mode: MessageMode::FollowUp,
            in_reply_to: None,
            user: UserHistory {
                loop_id,
                kind: UserMessageKind::Prompt,
                input: UserInput::text(format!(
                    "old task {index} {}",
                    "history detail ".repeat(95)
                ))
                .unwrap(),
            },
        });
        entries.push(HistoryEntry::Runtime {
            turn_id: turn.clone(),
            response_index: 0,
            item: HistoryItem::Assistant(AssistantHistory {
                loop_id,
                request_index: 0,
                model: "test/model".parse().unwrap(),
                reasoning: ReasoningPreference::Auto,
                content: vec![AssistantPart::Text(
                    format!("old answer {index} {}", "recorded fact ".repeat(100)).into(),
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
            turn_id: turn,
            outcome: TurnOutcome::Completed,
            reason: None,
        });
    }
    entries
}
async fn seed(fixture: &Fixture, automatic: bool) {
    seed_history(fixture, automatic, seed_entries(3)).await;
}
async fn seed_history(fixture: &Fixture, automatic: bool, entries: Vec<HistoryEntry>) {
    let execution = crate::session::transcript::execution_origin(&fixture.session.lock());
    fixture
        .session
        .backend
        .append(
            entries
                .into_iter()
                .enumerate()
                .map(|(position, entry)| {
                    let mut record =
                        HistoryRecord::new(fixture.session.id.clone(), position as u64, entry);
                    record.execution = Some(execution.clone());
                    record
                })
                .collect(),
        )
        .await
        .unwrap();
    {
        let mut state = fixture.session.state.lock().unwrap();
        state.info.config.execution.compaction = CompactionSettings {
            enabled: automatic,
            trigger_percent: 50,
            target_percent: 20,
        };
    }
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
    until(fixture, |state| {
        state.transcript.loaded && !state.runner.preparing
    })
    .await;
}
fn start(fixture: &Fixture) -> OperationId {
    let id = OperationId::new().unwrap();
    let receipt = fixture
        .session
        .compact(
            &fixture.connection.caller(),
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: fixture.session.session_ref().into(),
                operation_id: id.clone(),
            },
        )
        .unwrap();
    assert!(matches!(
        receipt.result.state,
        CompactionState::Preparing { .. }
    ));
    id
}
async fn compacted(fixture: &Fixture) -> CompactionActivity {
    until(fixture, |state| {
        state.compactor.active.is_none() && state.compactor.last.is_some()
    })
    .await;
    fixture
        .session
        .state
        .lock()
        .unwrap()
        .compactor
        .last
        .clone()
        .unwrap()
}
fn markers(fixture: &Fixture) -> usize {
    records(fixture)
        .iter()
        .filter(|record| matches!(record.entry, HistoryEntry::Compaction { .. }))
        .count()
}
fn cancel(fixture: &Fixture, target: OperationId) -> CompactCancelReceipt {
    fixture
        .session
        .compact_cancel(
            &fixture.connection.caller(),
            CompactCancelRequest {
                binding: BindingExpectation::Current {},
                target: fixture.session.session_ref().into(),
                operation_id: OperationId::new().unwrap(),
                target_operation_id: target,
            },
        )
        .unwrap()
}

#[tokio::test]
async fn compaction_repeated_durable_coverage_reloads_without_touching_raw_history() {
    let model = UtilityModel::new(vec![final_events(&"new answer ".repeat(200))], false);
    let fixture = setup(
        UtilityResources::new(model.clone(), ToolSet::default()),
        |inner| inner,
    );
    seed(&fixture, false).await;
    let path = fixture.store.canonical_path().join("history.jsonl");
    let original = read_history_bytes(&path).unwrap();
    let raw = fixture
        .session
        .history(&fixture.connection.caller())
        .unwrap();
    start(&fixture);
    let first = compacted(&fixture).await;
    let CompactionState::Finished {
        result: CompactionOutcome::Compacted { change },
    } = first.state
    else {
        panic!("expected a persisted compaction");
    };
    assert!(read_history_bytes(&path).unwrap().starts_with(&original));
    assert_eq!(
        fixture
            .session
            .history(&fixture.connection.caller())
            .unwrap(),
        raw
    );
    let coverage = fixture
        .session
        .state
        .lock()
        .unwrap()
        .transcript
        .projection
        .as_ref()
        .unwrap()
        .marker
        .covered_items;
    send(&fixture, &"new task ".repeat(250));
    until(&fixture, |state| {
        state.runner.completed.len() == 1 && !state.runner.driver_running
    })
    .await;
    let raw = fixture
        .session
        .history(&fixture.connection.caller())
        .unwrap();
    start(&fixture);
    compacted(&fixture).await;
    assert_eq!(markers(&fixture), 2);
    let expected_projection = fixture
        .session
        .state
        .lock()
        .unwrap()
        .transcript
        .projection
        .clone()
        .unwrap();
    let expected = expected_projection.marker.project(&raw).unwrap();
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .projection
            .as_ref()
            .unwrap()
            .marker
            .covered_items
            > coverage
    );
    fixture
        .session
        .control(
            &fixture.connection.caller(),
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: fixture.session.session_ref().into(),
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Unload,
        )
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
    let rows = fixture
        .session
        .history_read(
            &fixture.connection.caller(),
            &HistoryReadRequest {
                cursor: None,
                limit: 100,
                direction: HistoryDirection::Forward,
            },
        )
        .await
        .unwrap()
        .data
        .items;
    assert!(rows.iter().any(|row| matches!(
        &row.item,
        HistoryItemData::Compaction { source_position, context_tokens: Some(tokens), .. }
            if *source_position == change.source_position
                && tokens.before_tokens == change.before_tokens
                && tokens.after_tokens == change.after_tokens
    )));
    let state = fixture.session.state.lock().unwrap();
    assert_eq!(*state.transcript.runtime_items, raw);
    assert_eq!(
        state.transcript.projection.as_ref(),
        Some(&expected_projection)
    );
    assert_eq!(
        expected
            .iter()
            .filter(|item| matches!(item, HistoryItem::Summary(_)))
            .count(),
        1
    );
    assert_eq!(state.transcript.position, records(&fixture).len() as u64);
}

#[tokio::test]
async fn compaction_manual_keeps_both_queues_and_explicit_pause_and_stale_cancel_target() {
    let model = UtilityModel::new(Vec::new(), true);
    let fixture = setup(
        UtilityResources::new(model.clone(), ToolSet::default()),
        |inner| inner,
    );
    seed(&fixture, false).await;
    fixture.session.pause(&fixture.connection.caller()).unwrap();
    let first = start(&fixture);
    model.entered().await;
    send(&fixture, "follow-up queued");
    fixture
        .session
        .send(
            &fixture.connection.caller(),
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::Steer,
                text: "steer queued".into(),
                in_reply_to: None,
            },
        )
        .unwrap();
    assert_eq!(
        fixture
            .session
            .control(
                &fixture.connection.caller(),
                SessionControlRequest {
                    binding: BindingExpectation::Current {},
                    target: fixture.session.session_ref().into(),
                    operation_id: OperationId::new().unwrap()
                },
                SessionControlAction::Unload
            )
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionBusy)
    );
    let claimed = cancel(&fixture, first.clone());
    assert!(claimed.result.cancel_claimed);
    assert!(!cancel(&fixture, first.clone()).result.cancel_claimed);
    let result = compacted(&fixture).await;
    assert!(matches!(
        result.state,
        CompactionState::Finished {
            result: CompactionOutcome::Cancelled {}
        }
    ));
    assert_eq!(markers(&fixture), 0);
    let _second = start(&fixture);
    model.entered().await;
    let late = cancel(&fixture, first.clone());
    assert!(!late.result.cancel_claimed);
    assert_eq!(late.result.target.state, result.state);
    assert!(
        !fixture
            .session
            .state
            .lock()
            .unwrap()
            .compactor
            .active
            .as_ref()
            .unwrap()
            .activity
            .cancellation_requested
    );
    model.utility_gate.as_ref().unwrap().add_permits(10);
    compacted(&fixture).await;
    // Later work replaces the public latest activity, not the original
    // operation's retained terminal outcome.
    let late = cancel(&fixture, first.clone());
    assert!(!late.result.cancel_claimed);
    assert_eq!(late.result.target.state, result.state);
    assert!(late.result.target.cancellation_requested);
    let state = fixture.session.state.lock().unwrap();
    assert!(state.lifecycle.paused);
    assert!(state.runner.active.is_none());
    assert!(state.runner.completed.is_empty());
    assert_eq!(state.inbox.user.next_step().len(), 1);
    assert_eq!(state.inbox.user.next_turn().len(), 1);
    assert!(state.compactor.last.as_ref().unwrap().state.finished());
}

#[tokio::test]
async fn compaction_reused_operation_id_does_not_redirect_cancellation_to_later_work() {
    let model = UtilityModel::new(Vec::new(), true);
    let fixture = setup(
        UtilityResources::new(model.clone(), ToolSet::default()),
        |inner| inner,
    );
    seed(&fixture, false).await;
    let operation = start(&fixture);
    model.entered().await;
    assert!(cancel(&fixture, operation.clone()).result.cancel_claimed);
    compacted(&fixture).await;
    let _second = fixture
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
    model.entered().await;
    let error = fixture
        .session
        .compact_cancel(
            &fixture.connection.caller(),
            CompactCancelRequest {
                binding: BindingExpectation::Current {},
                target: fixture.session.session_ref().into(),
                operation_id: OperationId::new().unwrap(),
                target_operation_id: operation.clone(),
            },
        )
        .unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionCompactionNotFound));
    assert!(
        !fixture
            .session
            .state
            .lock()
            .unwrap()
            .compactor
            .active
            .as_ref()
            .unwrap()
            .activity
            .cancellation_requested
    );
    model.utility_gate.as_ref().unwrap().add_permits(10);
    let completed = compacted(&fixture).await;
    assert!(matches!(
        completed.state,
        CompactionState::Finished {
            result: CompactionOutcome::Compacted { .. }
        }
    ));
}

#[tokio::test]
async fn compaction_manual_and_turn_preparation_share_one_admission_boundary() {
    let model = UtilityModel::new(vec![final_events("done")], false);
    let gate = Arc::new(Semaphore::new(0));
    let resources = Arc::new(UtilityResources {
        model,
        tools: ToolSet::default(),
        prepare_entered: Semaphore::new(0),
        prepare_gate: Some(gate.clone()),
    });
    let fixture = setup(resources.clone(), |inner| inner);
    seed(&fixture, false).await;
    send(&fixture, "prepare this turn");
    resources.prepare_entered.acquire().await.unwrap().forget();
    assert_eq!(
        fixture
            .session
            .compact(
                &fixture.connection.caller(),
                CompactRequest {
                    binding: BindingExpectation::Current {},
                    target: fixture.session.session_ref().into(),
                    operation_id: OperationId::new().unwrap()
                }
            )
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionBusy)
    );
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .inbox
            .user
            .next_turn()
            .len()
            == 1
    );
    gate.add_permits(1);
    until(&fixture, |state| state.runner.completed.len() == 1).await;
}

/// Gate only the real compaction marker, leaving ordinary Runtime batches alone.
struct CompactionJournal {
    inner: Arc<JournalHistory>,
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
    failure: Mutex<Option<TestAppendFault>>,
    appends: AtomicUsize,
}
impl HistoryBackend for CompactionJournal {
    fn mode(&self) -> StorageMode {
        StorageMode::Persistent
    }
    fn load(&self) -> LoadFuture<'_> {
        self.inner.load()
    }
    fn append<'a>(&'a self, entries: Vec<crate::storage::HistoryRecord>) -> SaveFuture<'a> {
        Box::pin(async move {
            if entries
                .iter()
                .any(|entry| matches!(&entry.entry, HistoryEntry::Compaction { .. }))
            {
                self.appends.fetch_add(1, Ordering::SeqCst);
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
                if let Some(failure) = self.failure.lock().unwrap().take() {
                    self.inner.inject_next_append_fault(failure);
                }
            }
            self.inner.append(entries).await
        })
    }
    fn release(&self) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send + '_>> {
        self.inner.release()
    }
}
fn gated_fixture(
    model: Arc<UtilityModel>,
    fault: Option<TestAppendFault>,
) -> (Fixture, Arc<CompactionJournal>) {
    let mut backend = None;
    let fixture = setup(UtilityResources::new(model, ToolSet::default()), |inner| {
        let value = Arc::new(CompactionJournal {
            inner,
            entered: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(0)),
            failure: Mutex::new(fault),
            appends: AtomicUsize::new(0),
        });
        backend = Some(value.clone());
        value
    });
    (fixture, backend.unwrap())
}
#[tokio::test]
async fn compaction_commit_claim_defeats_cancel_and_force_waits_for_original_save() {
    let model = UtilityModel::new(Vec::new(), false);
    let (fixture, backend) = gated_fixture(model, None);
    seed(&fixture, false).await;
    let id = start(&fixture);
    backend.entered.acquire().await.unwrap().forget();
    assert!(!cancel(&fixture, id).result.cancel_claimed);
    fixture.session.begin_host_shutdown_owned(true);
    assert!(!fixture.session.shutdown_status_owned().quiescent);
    assert!(
        fixture
            .session
            .release_host_resources_owned()
            .await
            .is_err()
    );
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .projection
            .is_none()
    );
    backend.release.add_permits(1);
    compacted(&fixture).await;
    assert_eq!(markers(&fixture), 1);
    fixture
        .session
        .release_host_resources_owned()
        .await
        .unwrap();
}

#[tokio::test]
async fn compaction_original_failure_survives_cancel_and_independent_save_failure_once() {
    for (cancel_first, fail_save) in [(false, true), (true, false), (true, true)] {
        // Explicit scripted model fixture returns an empty utility stream.
        // The production utility engine rejects that actual response.
        let model = Arc::new(FixtureModel {
            descriptor: ModelDescriptor::new(
                "test/model".parse().unwrap(),
                4096,
                BTreeSet::from([ReasoningPreference::Auto]),
                true,
            )
            .unwrap(),
            calls: AtomicUsize::new(0),
            scripts: Mutex::new(VecDeque::from(vec![Vec::new(); 4])),
        });
        let (entered, mut received) = mpsc::unbounded_channel();
        let mut backend = None;
        let fixture = setup(
            UtilityResources::new(model.clone(), ToolSet::default()),
            |inner| {
                let journal = Arc::new(GatedJournal {
                    inner,
                    gates: Mutex::new(VecDeque::new()),
                    entered,
                    count: AtomicUsize::new(0),
                });
                backend = Some(journal.clone());
                journal
            },
        );
        seed(&fixture, true).await;
        assert_eq!(received.recv().await, Some(0));
        let gate = Arc::new(Semaphore::new(0));
        backend
            .as_ref()
            .unwrap()
            .gates
            .lock()
            .unwrap()
            .push_back(gate.clone());
        send(&fixture, "original utility failure before cancellation");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), received.recv())
                .await
                .unwrap(),
            Some(1)
        );
        let (turn, original_fault) = {
            let state = fixture.session.state.lock().unwrap();
            let active = state.runner.active.as_ref().unwrap();
            assert_eq!(active.info.state, TurnState::Finalizing);
            let CompactionState::Finished {
                result: CompactionOutcome::Failed { fault },
            } = &state.compactor.last.as_ref().unwrap().state
            else {
                panic!("actual utility must have failed")
            };
            assert_eq!(fault.kind(), Some(FaultKind::SessionCompactionFailed));
            assert_eq!(active.info.fault.as_ref(), Some(fault));
            (active.info.id.clone(), fault.clone())
        };
        let path = fixture.store.canonical_path().join("history.jsonl");
        let original = path.with_extension("original");
        if fail_save {
            // Real production Journal identity refusal, not injected errno.
            std::fs::rename(&path, &original).unwrap();
            std::fs::write(&path, b"").unwrap();
        }
        let outcome = if cancel_first {
            let (cancel, _) = fixture
                .session
                .cancel(
                    &fixture.connection.caller(),
                    Some(&turn),
                    true,
                    None,
                    BindingExpectation::Current {},
                )
                .unwrap();
            assert_eq!(cancel.status, controls::CancelStatus::AlreadyEnding);
            TurnOutcome::Failed
        } else {
            TurnOutcome::Failed
        };
        let primary = Some(original_fault.clone());
        let cleanup = Vec::new();
        gate.add_permits(1);
        if fail_save {
            until_blocked(&fixture).await;
            let state = fixture.session.state.lock().unwrap();
            assert_eq!(
                state.lifecycle.block_reason.as_ref().unwrap().kind(),
                Some(FaultKind::SessionHistoryWriteFailed)
            );
            drop(state);
            std::fs::remove_file(&path).unwrap();
            std::fs::rename(&original, &path).unwrap();
            fixture
                .session
                .resume(&fixture.connection.caller())
                .unwrap();
        }
        let result = fixture
            .session
            .wait_turn(&fixture.connection.caller(), &turn)
            .await
            .unwrap();
        assert_eq!(result.info.outcome, Some(outcome));
        assert_eq!(result.info.fault, primary);
        assert_eq!(result.info.cleanup_faults, cleanup);
        assert_eq!(model.calls.load(Ordering::SeqCst), 1);
        assert_eq!(markers(&fixture), 0);
    }
}

#[tokio::test]
async fn compaction_prompt_cancellation_fences_terminal_handoff_then_commits_marker() {
    let model = UtilityModel::new(Vec::new(), false);
    let (fixture, backend) = gated_fixture(model.clone(), None);
    seed(&fixture, true).await;
    let raw = fixture
        .session
        .history(&fixture.connection.caller())
        .unwrap();
    send(&fixture, "fresh input must survive cancellation");
    backend.entered.acquire().await.unwrap().forget();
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
    fixture
        .session
        .cancel(
            &fixture.connection.caller(),
            Some(&turn),
            true,
            None,
            BindingExpectation::Current {},
        )
        .unwrap();
    let accepted = fixture
        .session
        .history(&fixture.connection.caller())
        .unwrap();
    assert_eq!(&accepted[..raw.len()], &raw);
    assert!(matches!(&accepted[raw.len()..], [HistoryItem::User(_)]));
    assert_eq!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .runner
            .active
            .as_ref()
            .unwrap()
            .save_cursor,
        raw.len()
    );
    assert!(
        matches!(
            fixture
                .session
                .state
                .lock()
                .unwrap()
                .compactor
                .active
                .as_ref()
                .unwrap()
                .activity
                .state,
            CompactionState::Committing { .. }
        ),
        "cancellation must not abort an already-committing compaction"
    );
    backend.release.add_permits(1);
    let result = fixture
        .session
        .wait_turn(&fixture.connection.caller(), &turn)
        .await
        .unwrap();
    assert_eq!(result.info.outcome, Some(TurnOutcome::Cancelled));
    let snapshot = fixture
        .session
        .turn_result_snapshot(&fixture.connection.caller(), &turn)
        .await
        .unwrap();
    assert!(matches!(
        &snapshot.history()[..],
        [crate::TurnHistoryItemData {
            item: crate::HistoryItemData::User { text, .. },
            ..
        }] if text == "fresh input must survive cancellation"
    ));
    assert_eq!(markers(&fixture), 1);
    assert_eq!(backend.appends.load(Ordering::SeqCst), 1);
    assert!(
        model
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|(utility, _, _)| *utility)
    );
}

#[tokio::test]
async fn compaction_automatic_af_rebuild_uses_new_projection_and_preserves_queued_steer() {
    let model = UtilityModel::new(vec![final_events("normal response")], true);
    let fixture = setup(
        UtilityResources::new(model.clone(), ToolSet::default()),
        |inner| inner,
    );
    seed(&fixture, true).await;
    send(&fixture, "initial fresh input");
    model.entered().await;
    let before = fixture.session.state.lock().unwrap().transcript.position;
    fixture
        .session
        .send(
            &fixture.connection.caller(),
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::Steer,
                text: "A/F new instruction verbatim".into(),
                in_reply_to: None,
            },
        )
        .unwrap();
    assert_eq!(
        fixture.session.state.lock().unwrap().transcript.position,
        before
    );
    model.utility_gate.as_ref().unwrap().add_permits(10);
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    {
        let requests = model.requests.lock().unwrap();
        let normal = requests
            .iter()
            .filter(|(utility, _, _)| !*utility)
            .collect::<Vec<_>>();
        assert_eq!(normal.len(), 1);
        assert_eq!(normal[0].2.request_index, 0);
        let json = serde_json::to_string(&normal[0].1).unwrap();
        assert!(json.contains("<compaction-summary>"));
        assert!(json.contains("A/F new instruction verbatim"));
        assert!(json.contains("initial fresh input"));
    }
    assert_eq!(markers(&fixture), 1);
    let turn_id = {
        let state = fixture.session.state.lock().unwrap();
        let result = state.runner.completed.values().next().unwrap();
        assert_eq!(result.info.requests, 1);
        assert!(state.inbox.user.next_step().is_empty());
        result.info.id.clone()
    };
    let snapshot = fixture
        .session
        .turn_result_snapshot(&fixture.connection.caller(), &turn_id)
        .await
        .unwrap();
    assert_eq!(snapshot.history().len(), 3);
}

struct VerboseTool {
    spec: ToolSpec,
    calls: Arc<AtomicUsize>,
}
impl Tool for VerboseTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    fn execute<'a>(&'a self, _: ToolInvocation, _: ToolContext) -> ToolFuture<'a> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(ToolExecutionOutcome::Completed(
                ToolOutput::new("actual tool output ".repeat(110)).unwrap(),
            ))
        })
    }
}
fn verbose_tool_response(index: usize) -> Vec<ModelEvent> {
    let id: minicore_host_runtime::ToolCallId = format!("count-{index}").parse().unwrap();
    vec![
        ModelEvent::text_delta("tool decision context ".repeat(100)),
        ModelEvent::ToolCallStart {
            tool_call_id: id.clone(),
            tool_name: "count".parse().unwrap(),
        },
        ModelEvent::tool_call_arguments_delta(id.clone(), "{}"),
        ModelEvent::ToolCallEnd { tool_call_id: id },
        ModelEvent::Finish {
            reason: ModelFinishReason::ToolCalls,
        },
    ]
}
#[tokio::test]
async fn automatic_compaction_only_anchors_to_usage_from_the_current_projection() {
    for fresh_usage in [false, true] {
        let mut response = verbose_tool_response(0);
        if fresh_usage {
            response.insert(
                0,
                ModelEvent::Usage {
                    usage: Usage::new(3_200, 20, 0),
                },
            );
        }
        let model = UtilityModel::new(vec![response, final_events("finished with steer")], true);
        let mut tools = ToolSet::builder();
        let calls = Arc::new(AtomicUsize::new(0));
        tools.register(CountTool {
            spec: ToolSpec::new(
                "count".parse().unwrap(),
                "count once",
                serde_json::json!({}),
            )
            .unwrap(),
            calls: calls.clone(),
        });
        let fixture = setup(
            UtilityResources::new(model.clone(), tools.build().unwrap()),
            |inner| inner,
        );
        // The small last response will be retained, but its usage describes
        // the longer prefix that is about to be replaced.
        let mut entries = seed_entries(3);
        let HistoryEntry::Runtime {
            item: HistoryItem::Assistant(recent),
            ..
        } = &mut entries[7]
        else {
            panic!("expected the most recent historical response");
        };
        recent.content = vec![AssistantPart::Text("old recent answer".into())];
        recent.usage = Usage::new(3_200, 8, 0);
        seed_history(&fixture, true, entries).await;
        send(&fixture, "original task");
        model.entered().await;
        fixture
            .session
            .send_with_source(
                &fixture.connection.caller(),
                MessageInput {
                    message_id: MessageId::new().unwrap(),
                    mode: MessageMode::Steer,
                    text: format!("team directive {}", "new details ".repeat(300)),
                    in_reply_to: None,
                },
                MessageSource::agent(SessionRef {
                    agent_id: AgentId::new().unwrap(),
                    session_id: SessionId::new().unwrap(),
                }),
                BindingExpectation::Current {},
                None,
                None,
            )
            .unwrap();
        model.utility_gate.as_ref().unwrap().add_permits(16);
        until(&fixture, |state| state.runner.completed.len() == 1).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let checkpoints = records(&fixture)
            .into_iter()
            .filter_map(|record| match record.entry {
                HistoryEntry::Compaction {
                    source_position,
                    covered_items,
                    ..
                } => Some((source_position, covered_items)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            checkpoints.len(),
            if fresh_usage { 2 } else { 1 },
            "{checkpoints:?}"
        );
        let requests = model.requests.lock().unwrap();
        let normal = requests
            .iter()
            .filter(|(utility, _, _)| !*utility)
            .collect::<Vec<_>>();
        assert_eq!(normal.len(), 2, "both ordinary requests must run");
        let first = serde_json::to_string(&normal[0].1).unwrap();
        assert!(first.contains("<compaction-summary>"));
        assert!(first.contains("team directive"));
        assert!(first.contains("old recent answer"));
    }
}

#[tokio::test]
async fn compaction_long_public_turn_covers_its_own_saved_tool_batches_without_reslicing_result() {
    let model = UtilityModel::new(
        vec![
            verbose_tool_response(0),
            verbose_tool_response(1),
            verbose_tool_response(2),
            final_events("finished one long turn"),
        ],
        false,
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut tools = ToolSet::builder();
    tools.register(VerboseTool {
        spec: ToolSpec::new(
            "count".parse().unwrap(),
            "count once",
            serde_json::json!({}),
        )
        .unwrap(),
        calls: calls.clone(),
    });
    let fixture = setup(
        UtilityResources::new(model.clone(), tools.build().unwrap()),
        |inner| inner,
    );
    {
        let mut state = fixture.session.state.lock().unwrap();
        state.info.config.tools = vec![ToolBinding {
            name: "count".into(),
        }];
        state.info.config.execution.compaction = CompactionSettings {
            enabled: true,
            trigger_percent: 45,
            target_percent: 20,
        };
    }
    send(&fixture, &"long original input ".repeat(80));
    // Each next request is admitted only after the preceding response/tool saves
    // and any automatic compaction settle. Bound those real phases separately:
    // this long Turn performs several durable appends on the Windows filesystem.
    // Early completion still reaches the exact outcome/count assertions below.
    for expected in 1..=4 {
        until(&fixture, |state| {
            !state.runner.completed.is_empty()
                || state
                    .runner
                    .active
                    .as_ref()
                    .is_some_and(|active| active.info.requests >= expected)
        })
        .await;
    }
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    let (turn_id, covered_items) = {
        let state = fixture.session.state.lock().unwrap();
        let result = state.runner.completed.values().next().unwrap();
        assert_eq!(
            result.info.outcome,
            Some(TurnOutcome::Completed),
            "{:?}",
            result.info
        );
        assert_eq!(result.info.requests, 4);
        assert_eq!(result.info.tool_rounds, 3);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(state.transcript.runtime_items.len(), 8);
        assert!(
            state
                .transcript
                .projection
                .as_ref()
                .unwrap()
                .marker
                .covered_items
                >= 3,
            "first same-Turn tool batch must be covered"
        );
        let responses = state
            .transcript
            .runtime_items
            .iter()
            .filter_map(|item| match item {
                HistoryItem::Assistant(value) => Some(value.request_index),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(responses, vec![0, 1, 2, 3]);
        (
            result.info.id.clone(),
            state
                .transcript
                .projection
                .as_ref()
                .unwrap()
                .marker
                .covered_items,
        )
    };
    let _ = covered_items;
    let snapshot = fixture
        .session
        .turn_result_snapshot(&fixture.connection.caller(), &turn_id)
        .await
        .unwrap();
    assert_eq!(snapshot.history().len(), 8);
    assert!(model.utility_calls.load(Ordering::SeqCst) > 0);
    assert_eq!(
        model
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(utility, _, _)| !*utility)
            .count(),
        4
    );
}

#[tokio::test]
async fn compaction_partial_marker_failure_stays_blocked_until_valid_history_on_resume() {
    let model = UtilityModel::new(Vec::new(), false);
    let (fixture, backend) = gated_fixture(model.clone(), Some(TestAppendFault::Prefix(17)));
    seed(&fixture, false).await;
    start(&fixture);
    backend.entered.acquire().await.unwrap().forget();
    backend.release.add_permits(1);
    until(&fixture, |state| state.lifecycle.block_reason.is_some()).await;
    assert_eq!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .lifecycle
            .block_reason
            .as_ref()
            .unwrap()
            .kind(),
        Some(FaultKind::SessionHistoryWriteFailed)
    );
    let before = read_history_bytes(fixture.store.canonical_path().join("history.jsonl")).unwrap();
    fixture
        .session
        .resume(&fixture.connection.caller())
        .unwrap();
    until(&fixture, |state| {
        !state.runner.preparing && state.lifecycle.block_reason.is_none()
    })
    .await;
    assert_eq!(
        read_history_bytes(fixture.store.canonical_path().join("history.jsonl")).unwrap(),
        before
    );
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .projection
            .is_none()
    );
    assert_eq!(backend.appends.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn compaction_memory_releases_ram_on_unload_and_reloads_projection_without_files() {
    let directory = tempfile::tempdir().unwrap();
    let model = UtilityModel::new(Vec::new(), false);
    let host_id = HostId::new().unwrap();
    let incarnation = HostIncarnation::new().unwrap();
    let access = ConnectionRegistry::new(host_id.clone(), incarnation.clone());
    let connection = access.connect().unwrap();
    let mut config = SessionConfig {
        instructions: String::new(),
        model: "test/model".parse().unwrap(),
        ..SessionConfig::default()
    };
    config.execution.compaction.target_percent = 20;
    let entries = seed_entries(3);
    let raw = entries
        .iter()
        .filter_map(HistoryEntry::runtime_item)
        .collect::<Vec<_>>();
    let session = SessionController::new(
        SessionId::new().unwrap(),
        AgentId::new().unwrap(),
        host_id,
        incarnation,
        config,
        access,
        UtilityResources::new(model, ToolSet::default()),
        Arc::new(MemoryHistory::default()),
        Vec::new(),
        0,
        Arc::new(AtomicBool::new(true)),
        0,
        None,
        SessionOrigin::User {},
    );
    session
        .backend
        .append(test_history_records(&session.id, entries))
        .await
        .unwrap();
    session
        .control(
            &connection.caller(),
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: session.session_ref().into(),
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Load,
        )
        .unwrap();
    let mut states = session.snapshots.subscribe();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            {
                let state = session.state.lock().unwrap();
                if state.transcript.loaded && !state.runner.preparing {
                    break;
                }
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    session.pause(&connection.caller()).unwrap();
    session
        .compact(
            &connection.caller(),
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: session.session_ref().into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while session.state.lock().unwrap().compactor.active.is_some() {
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let projection = session
        .state
        .lock()
        .unwrap()
        .transcript
        .projection
        .clone()
        .unwrap();
    session
        .control(
            &connection.caller(),
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: session.session_ref().into(),
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Unload,
        )
        .unwrap();
    {
        let state = session.state.lock().unwrap();
        assert!(state.transcript.projection.is_none());
        assert!(state.transcript.runtime_items.is_empty());
        assert!(state.transcript.records.is_none());
        assert!(!state.transcript.loaded);
        assert!(state.lifecycle.paused);
        assert!(state.runner.completed.is_empty());
        assert!(matches!(
            &state.compactor.last.as_ref().unwrap().state,
            CompactionState::Finished {
                result: CompactionOutcome::Compacted { .. }
            }
        ));
    }
    session
        .control(
            &connection.caller(),
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: session.session_ref().into(),
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Load,
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            {
                let state = session.state.lock().unwrap();
                if state.transcript.loaded && !state.runner.preparing {
                    break;
                }
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let state = session.state.lock().unwrap();
    assert_eq!(state.transcript.projection.as_ref(), Some(&projection));
    assert_eq!(*state.transcript.runtime_items, raw);
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
}

fn delayed_history() -> Vec<HistoryEntry> {
    use minicore_host_runtime::{
        ToolResultHistory,
        model::ToolCall,
        tools::{ToolOutput, ToolResultOutcome},
    };
    let mut entries = seed_entries(3);
    let HistoryEntry::Runtime {
        turn_id,
        item: HistoryItem::Assistant(template),
        ..
    } = &entries[1]
    else {
        unreachable!()
    };
    let assistant = |wave, ids: &[&str]| {
        let mut a = template.clone();
        a.request_index = wave;
        a.finish_reason = ModelFinishReason::ToolCalls;
        for (index, id) in ids.iter().enumerate() {
            a.content.push(AssistantPart::ToolCall(
                ToolCall::new(
                    id.parse().unwrap(),
                    "read".parse().unwrap(),
                    serde_json::json!({"file": id}),
                    index as u32,
                )
                .unwrap(),
            ));
        }
        HistoryEntry::Runtime {
            turn_id: turn_id.clone(),
            response_index: wave,
            item: HistoryItem::Assistant(a),
        }
    };
    let result = |wave, id: &str, output: &str| HistoryEntry::Runtime {
        turn_id: turn_id.clone(),
        response_index: wave,
        item: HistoryItem::ToolResult(ToolResultHistory {
            loop_id: template.loop_id,
            request_index: wave,
            call_id: id.parse().unwrap(),
            tool_name: "read".parse().unwrap(),
            outcome: ToolResultOutcome::Success,
            output: ToolOutput::new(output).unwrap(),
        }),
    };
    // Reused ID in a later wave, interrupted between two sibling results.
    let waves = [
        assistant(0, &["a"]),
        assistant(1, &["a", "b"]),
        result(1, "a", "first sibling"),
        result(0, "a", "late result"),
        result(1, "b", "second sibling"),
    ];
    let HistoryEntry::Runtime {
        response_index,
        item: HistoryItem::Assistant(final_answer),
        ..
    } = &mut entries[1]
    else {
        unreachable!()
    };
    *response_index = 2;
    final_answer.request_index = 2;
    let HistoryEntry::TurnFinished {
        requests,
        tool_rounds,
        model_attempts,
        ..
    } = &mut entries[2]
    else {
        unreachable!()
    };
    *requests = 3;
    *tool_rounds = 2;
    *model_attempts = vec![1; 3];
    entries.splice(1..1, waves);
    entries
}

#[tokio::test]
async fn manual_and_automatic_compaction_keep_interleaved_waves_whole() {
    for automatic in [false, true] {
        let model = UtilityModel::new(vec![final_events("normal response")], false);
        let fixture = setup(
            UtilityResources::new(model.clone(), ToolSet::default()),
            |inner| inner,
        );
        seed_history(&fixture, automatic, delayed_history()).await;
        let before = crate::prompt_history::HISTORY_REWRITES.get();
        if automatic {
            send(&fixture, "continue");
            until(&fixture, |state| state.runner.completed.len() == 1).await;
            assert_eq!(
                fixture
                    .session
                    .lock()
                    .runner
                    .completed
                    .values()
                    .next()
                    .unwrap()
                    .info
                    .outcome,
                Some(TurnOutcome::Completed)
            );
        } else {
            start(&fixture);
        }
        let activity = compacted(&fixture).await;
        assert!(
            matches!(&activity.state, CompactionState::Finished {
            result: CompactionOutcome::Compacted { change }
        } if change.covered_items >= 6),
            "{activity:?}"
        );
        assert_eq!(markers(&fixture), 1);
        // Automatic compaction builds a second prompt from the new summary.
        assert_eq!(
            crate::prompt_history::HISTORY_REWRITES.get() - before,
            1 + usize::from(automatic)
        );
        let requests = model.requests.lock().unwrap();
        assert!(requests.iter().any(|(utility, request, _)| {
            if !*utility {
                return false;
            }
            let wire = serde_json::to_string(request).unwrap();
            ["first sibling", "late result", "second sibling"]
                .into_iter()
                .all(|text| wire.contains(text))
                && !wire.contains("missing; execution and outcome are unknown")
        }));
    }
}

#[tokio::test]
async fn compaction_old_missing_result_remains_unknown_and_no_tool_is_replayed() {
    let model = UtilityModel::new(vec![final_events("new response")], false);
    let fixture = setup(
        UtilityResources::new(model.clone(), ToolSet::default()),
        |inner| inner,
    );
    let mut entries = seed_entries(3);
    if let HistoryEntry::Runtime {
        item: HistoryItem::Assistant(assistant),
        ..
    } = &mut entries[1]
    {
        assistant.content.push(AssistantPart::ToolCall(
            minicore_host_runtime::model::ToolCall::new(
                "old-missing".parse().unwrap(),
                "historical_tool".parse().unwrap(),
                serde_json::json!({"path":"original"}),
                0,
            )
            .unwrap(),
        ));
        assistant.finish_reason = ModelFinishReason::ToolCalls;
    }
    fixture
        .session
        .backend
        .append(test_history_records(&fixture.session.id, entries.clone()))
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
    {
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .info
            .config
            .execution
            .compaction
            .target_percent = 20;
    }
    let raw = fixture
        .session
        .history(&fixture.connection.caller())
        .unwrap();
    start(&fixture);
    compacted(&fixture).await;
    assert_eq!(
        fixture
            .session
            .history(&fixture.connection.caller())
            .unwrap(),
        raw
    );
    let source = {
        let requests = model.requests.lock().unwrap();
        serde_json::to_string(&requests.iter().find(|(utility, _, _)| *utility).unwrap().1).unwrap()
    };
    assert!(source.contains("old-missing"));
    assert!(source.contains("missing; execution and outcome are unknown"));
    send(&fixture, "continue with recorded facts");
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    let state = fixture.session.state.lock().unwrap();
    assert!(
        state
            .transcript
            .runtime_items
            .iter()
            .all(|item| !matches!(item, HistoryItem::ToolResult(_)))
    );
    assert_eq!(
        state
            .runner
            .completed
            .values()
            .next()
            .unwrap()
            .info
            .tool_rounds,
        0
    );
}

#[tokio::test]
async fn compaction_manual_first_holds_startup_while_other_session_runs_and_graceful_drains() {
    let model = UtilityModel::new(vec![final_events("queued turn after utility")], true);
    let resources = UtilityResources::new(model.clone(), ToolSet::default());
    let fixture = setup(resources.clone(), |inner| inner);
    seed(&fixture, false).await;
    start(&fixture);
    model.entered().await;
    send(&fixture, "unpaused queue waits for compaction");
    assert_eq!(resources.prepare_entered.available_permits(), 0);
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .runner
            .active
            .is_none()
    );
    let other = setup(
        UtilityResources::new(
            UtilityModel::new(vec![final_events("other session runs")], false),
            ToolSet::default(),
        ),
        |inner| inner,
    );
    send(&other, "independent work");
    until(&other, |state| state.runner.completed.len() == 1).await;
    fixture.session.begin_host_shutdown_owned(false);
    assert!(!fixture.session.shutdown_status_owned().drained);
    assert!(
        !fixture
            .session
            .state
            .lock()
            .unwrap()
            .compactor
            .active
            .as_ref()
            .unwrap()
            .activity
            .cancellation_requested
    );
    model.utility_gate.as_ref().unwrap().add_permits(10);
    until(&fixture, |state| {
        state.runner.completed.len() == 1 && !state.runner.driver_running
    })
    .await;
    assert!(fixture.session.shutdown_status_owned().drained);
    fixture
        .session
        .release_host_resources_owned()
        .await
        .unwrap();
}

#[tokio::test]
async fn compaction_close_cancels_utility_without_marker_and_retains_preclose_history() {
    let model = UtilityModel::new(Vec::new(), true);
    let fixture = setup(
        UtilityResources::new(model.clone(), ToolSet::default()),
        |inner| inner,
    );
    seed(&fixture, false).await;
    let raw = fixture
        .session
        .history(&fixture.connection.caller())
        .unwrap();
    start(&fixture);
    model.entered().await;
    fixture
        .session
        .close_owned(OperationId::new().unwrap())
        .unwrap();
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .compactor
            .active
            .as_ref()
            .unwrap()
            .activity
            .cancellation_requested
    );
    let result = compacted(&fixture).await;
    assert!(matches!(
        result.state,
        CompactionState::Finished {
            result: CompactionOutcome::Cancelled {}
        }
    ));
    assert_eq!(markers(&fixture), 0);
    assert_eq!(
        fixture
            .session
            .history(&fixture.connection.caller())
            .unwrap(),
        raw
    );
    assert!(
        model
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|(_, _, context)| context.cancellation.is_cancelled())
    );
    assert_eq!(
        fixture.session.state.lock().unwrap().lifecycle.lifecycle,
        SessionLifecycle::Closing
    );
}

#[tokio::test]
async fn compaction_automatic_old_missing_tail_keeps_unknown_exchange_usable() {
    let model = UtilityModel::new(vec![final_events("new response")], false);
    let fixture = setup(
        UtilityResources::new(model.clone(), ToolSet::default()),
        |inner| inner,
    );
    let mut entries = seed_entries(3);
    if let HistoryEntry::Runtime {
        item: HistoryItem::Assistant(assistant),
        ..
    } = &mut entries[7]
    {
        assistant.content.push(AssistantPart::ToolCall(
            minicore_host_runtime::model::ToolCall::new(
                "old-tail-missing".parse().unwrap(),
                "historical_tool".parse().unwrap(),
                serde_json::json!({}),
                0,
            )
            .unwrap(),
        ));
        assistant.finish_reason = ModelFinishReason::ToolCalls;
    }
    fixture
        .session
        .backend
        .append(test_history_records(&fixture.session.id, entries))
        .await
        .unwrap();
    {
        let mut state = fixture.session.state.lock().unwrap();
        state.info.config.execution.compaction = CompactionSettings {
            enabled: true,
            trigger_percent: 50,
            target_percent: 10,
        };
    }
    send(&fixture, "new input after the historical missing result");
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    let state = fixture.session.state.lock().unwrap();
    let result = state.runner.completed.values().next().unwrap();
    assert_eq!(
        result.info.outcome,
        Some(TurnOutcome::Completed),
        "{:?}; {:?}",
        result.info,
        state.compactor.last
    );
    assert_eq!(result.info.tool_rounds, 0);
    assert!(
        state
            .transcript
            .runtime_items
            .iter()
            .all(|item| !matches!(item, HistoryItem::ToolResult(_)))
    );
    let requests = model.requests.lock().unwrap();
    let normal = requests.iter().find(|(utility, _, _)| !*utility).unwrap();
    assert!(
        serde_json::to_string(&normal.1)
            .unwrap()
            .contains("current history has no corresponding result record")
    );
}

#[tokio::test]
async fn automatic_and_manual_summary_use_independent_budget_and_one_operation_deadline() {
    for automatic in [false, true] {
        let model = UtilityModel::new(vec![final_events("new ordinary response")], true);
        let fixture = setup(
            UtilityResources::new(model.clone(), ToolSet::default()),
            |inner| inner,
        );
        seed(&fixture, automatic).await;
        {
            let mut state = fixture.session.state.lock().unwrap();
            state.info.config.execution.model_timeout_ms = 2_000;
        }
        if automatic {
            send(&fixture, "new input");
        } else {
            start(&fixture);
        }
        model.entered().await;
        tokio::time::sleep(Duration::from_millis(120)).await;
        {
            let state = fixture.session.state.lock().unwrap();
            assert!(matches!(
                state
                    .compactor
                    .active
                    .as_ref()
                    .map(|work| &work.activity.state),
                Some(CompactionState::Summarizing {})
            ));
            assert!(state.compactor.last.as_ref().is_none_or(|work| !matches!(
                work.state,
                CompactionState::Finished {
                    result: CompactionOutcome::Failed { .. }
                }
            )));
        }
        model.utility_gate.as_ref().unwrap().add_permits(20);
        if automatic {
            until(&fixture, |state| state.runner.completed.len() == 1).await;
            assert_eq!(
                fixture
                    .session
                    .state
                    .lock()
                    .unwrap()
                    .runner
                    .completed
                    .values()
                    .next()
                    .unwrap()
                    .info
                    .outcome,
                Some(TurnOutcome::Completed)
            );
        } else {
            assert!(matches!(
                compacted(&fixture).await.state,
                CompactionState::Finished {
                    result: CompactionOutcome::Compacted { .. }
                }
            ));
        }
        assert_eq!(markers(&fixture), 1);
        let requests = model.requests.lock().unwrap();
        let deadlines = requests
            .iter()
            .filter(|(utility, _, _)| *utility)
            .map(|(_, _, context)| context.deadline)
            .collect::<Vec<_>>();
        assert!(!deadlines.is_empty());
        assert!(deadlines.iter().all(|deadline| deadline == &deadlines[0]));
    }
}

#[tokio::test]
async fn automatic_compaction_preserves_bound_input_positions_and_cold_snapshot() {
    use crate::{
        ActivityEvent, HistoryItemData, HistoryRecordData, ObservationEvent,
        ObservationNotification,
    };

    let model = UtilityModel::new(
        vec![
            final_events(&"prior result ".repeat(250)),
            final_events("second reply 🦀"),
        ],
        true,
    );
    let (fixture, backend) = gated_fixture(model.clone(), None);
    let caller = fixture.connection.caller();
    fixture
        .session
        .state
        .lock()
        .unwrap()
        .info
        .config
        .execution
        .compaction
        .enabled = false;
    send(&fixture, &"original task ".repeat(80));
    until(&fixture, |state| {
        state.runner.completed.len() == 1 && !state.runner.driver_running
    })
    .await;
    assert_eq!(records(&fixture).len(), 3);
    fixture
        .session
        .state
        .lock()
        .unwrap()
        .info
        .config
        .execution
        .compaction = CompactionSettings {
        enabled: true,
        trigger_percent: 20,
        target_percent: 10,
    };
    let mut events = fixture
        .access
        .observation
        .register(
            &caller,
            &fixture.access,
            SubscribeRequest {
                scope: SubscriptionScope::Session {
                    session_id: fixture.session.id.clone(),
                },
                categories: BTreeSet::from([EventCategory::Completion, EventCategory::Message]),
            },
        )
        .unwrap();
    send(&fixture, "second Turn input 原文");
    model.entered().await;
    fixture
        .session
        .send(
            &caller,
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::Steer,
                text: "steering input accepted during compaction 🦀".into(),
                in_reply_to: None,
            },
        )
        .unwrap();
    model.utility_gate.as_ref().unwrap().add_permits(10);
    backend.entered.acquire().await.unwrap().forget();
    let original_input = {
        let state = fixture.session.state.lock().unwrap();
        let rows = state.transcript.records.as_ref().unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[3].position, 3);
        assert_eq!(state.transcript.position, 4);
        assert_eq!(state.runner.active.as_ref().unwrap().save_cursor, 2);
        HistoryRecordData::from_record(&rows[3]).unwrap()
    };
    backend.release.add_permits(1);
    until(&fixture, |state| {
        state.runner.completed.len() == 2 && !state.runner.driver_running
    })
    .await;
    assert_eq!(backend.appends.load(Ordering::SeqCst), 1);
    assert_eq!(model.utility_calls.load(Ordering::SeqCst), 1);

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
    let disk = records(&fixture);
    let projected = disk
        .iter()
        .map(|record| HistoryRecordData::from_record(record).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        serde_json::to_value(&rows).unwrap(),
        serde_json::to_value(&projected).unwrap()
    );
    assert_eq!(
        rows.iter().map(|row| row.position).collect::<Vec<_>>(),
        (0..rows.len() as u64).collect::<Vec<_>>()
    );
    assert_eq!(
        serde_json::to_value(&rows[3]).unwrap(),
        serde_json::to_value(&original_input).unwrap()
    );
    assert!(matches!(
        &rows[4].item,
        HistoryItemData::Compaction {
            source_position: 4,
            covered_items: 2,
            ..
        }
    ));
    assert_eq!(markers(&fixture), 1);
    let turns = fixture
        .session
        .state
        .lock()
        .unwrap()
        .runner
        .completed
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    let mut retained = Vec::new();
    for turn in &turns {
        let result = fixture
            .session
            .turn_result_snapshot(&caller, turn)
            .await
            .unwrap();
        for item in &result.history() {
            assert_eq!(rows[item.position as usize].turn_id.as_ref(), Some(turn));
            assert_eq!(rows[item.position as usize].recorded_at, item.recorded_at);
        }
        retained.push(result);
    }
    let mut bound = Vec::new();
    let mut finished = 0;
    while finished < 1 {
        let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let ObservationNotification::Event(push) = event else {
            panic!("unexpected resync")
        };
        match push.event {
            ObservationEvent::Activity(ActivityEvent::MessageBound { data, .. }) => {
                let position = data.history_position.unwrap();
                assert_eq!(data.recorded_at, Some(rows[position as usize].recorded_at));
                assert!(
                    matches!(&rows[position as usize].item, HistoryItemData::User { received_at: Some(received), .. } if *received == data.received_at)
                );
                bound.push(position);
            }
            ObservationEvent::Activity(ActivityEvent::ModelFinished { data, .. }) => {
                assert_eq!(
                    data.recorded_at,
                    rows[data.history_position as usize].recorded_at
                );
                assert!(matches!(
                    rows[data.history_position as usize].item,
                    HistoryItemData::Assistant { .. }
                ));
            }
            ObservationEvent::Activity(ActivityEvent::TurnFinished { data, .. }) => {
                let row = &rows[data.history_position.unwrap() as usize];
                assert_eq!(data.recorded_at, Some(row.recorded_at));
                assert!(
                    matches!(&row.item, HistoryItemData::TurnFinished { terminal,.. } if Some(terminal.finished_at) == data.finished_at)
                );
                finished += 1;
            }
            _ => {}
        }
    }
    assert_eq!(bound, [3, 5]);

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
        fixture.session.agent_id(),
        fixture.session.host_id.clone(),
        incarnation,
        config,
        access,
        resources,
        Arc::new(JournalHistory::new(fixture.store.clone())),
        Vec::new(),
        0,
        Arc::new(AtomicBool::new(true)),
        0,
        None,
        SessionOrigin::User {},
    );
    let cold_rows = cold
        .history_read(&connection.caller(), &request)
        .await
        .unwrap()
        .data
        .items;
    assert_eq!(
        serde_json::to_value(cold_rows).unwrap(),
        serde_json::to_value(&rows).unwrap()
    );
    for (turn, original) in turns.iter().zip(retained) {
        let saved = cold
            .turn_result_snapshot(&connection.caller(), turn)
            .await
            .unwrap();
        assert!(saved.load_id().is_none());
        assert_eq!(
            serde_json::to_value(saved.history()).unwrap(),
            serde_json::to_value(original.history()).unwrap()
        );
        let terminal = saved.saved_terminal().cloned().unwrap();
        let state = original.info().cloned().unwrap();
        assert_eq!(state.history_position, Some(terminal.position));
        assert_eq!(state.recorded_at, Some(terminal.recorded_at));
        assert_eq!(state.finished_at, Some(terminal.finished_at));
    }
    assert!(!cold.state.lock().unwrap().transcript.loaded);
}

#[tokio::test]
async fn selecting_before_compaction_excludes_future_summary_from_actual_model_request() {
    let model = UtilityModel::new(vec![final_events("new branch answer")], false);
    let fixture = setup(
        UtilityResources::new(model.clone(), ToolSet::default()),
        |inner| inner,
    );
    seed(&fixture, false).await;
    let caller = fixture.connection.caller();
    let turns: Vec<_> = fixture
        .session
        .lock()
        .transcript
        .records
        .as_ref()
        .unwrap()
        .iter()
        .filter_map(|record| match &record.entry {
            HistoryEntry::TurnFinished { turn_id, .. } => Some(turn_id.clone()),
            _ => None,
        })
        .collect();
    let first = turns[0].clone();
    let original_tip = turns[2].clone();
    start(&fixture);
    let compacted = compacted(&fixture).await;
    assert!(matches!(
        compacted.state,
        CompactionState::Finished {
            result: CompactionOutcome::Compacted { .. }
        }
    ));
    let original_projection = fixture
        .session
        .state
        .lock()
        .unwrap()
        .transcript
        .projection
        .clone();
    fixture
        .session
        .tree_select(
            &caller,
            SessionTreeSelectRequest {
                binding: BindingExpectation::Current {},
                anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(first)),
                edit_prompt: false,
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
            .projection
            .is_none()
    );
    send(&fixture, "new branch input");
    until(&fixture, |state| {
        state.runner.completed.len() == 1 && state.runner.active.is_none()
    })
    .await;
    {
        let requests = model.requests.lock().unwrap();
        let request = &requests.iter().find(|(utility, _, _)| !utility).unwrap().1;
        let text = serde_json::to_string(request.messages()).unwrap();
        assert!(
            text.contains("old task 0")
                && text.contains("old answer 0")
                && text.contains("new branch input")
        );
        assert!(
            !text.contains("old task 1")
                && !text.contains("old task 2")
                && !text.contains("Summary: retain")
        );
    }
    let selected = fixture
        .session
        .tree(&caller, SessionTreeRequest::default())
        .await
        .unwrap()
        .selected;
    let branch = fixture
        .session
        .export_for_fork(&caller, selected, BindingExpectation::Current {})
        .await
        .unwrap();
    assert!(
        !branch
            .records
            .iter()
            .any(|record| matches!(record.entry, HistoryEntry::Compaction { .. }))
    );
    let original = fixture
        .session
        .export_for_fork(
            &caller,
            Some(minicore_host_protocol::SessionTreeAnchor::Turn(
                original_tip.clone(),
            )),
            BindingExpectation::Current {},
        )
        .await
        .unwrap();
    let marker = original
        .records
        .iter()
        .find(|record| matches!(record.entry, HistoryEntry::Compaction { .. }))
        .unwrap();
    assert!(
        matches!(&marker.entry, HistoryEntry::Compaction { source_position, .. } if *source_position == marker.position)
    );
    fixture
        .session
        .tree_select(
            &caller,
            SessionTreeSelectRequest {
                binding: BindingExpectation::Current {},
                anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(
                    original_tip,
                )),
                edit_prompt: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        fixture.session.state.lock().unwrap().transcript.projection,
        original_projection
    );
}
