//! Real Session owners, Runtime and (for save failure) the actual journal.
//! Only model events and the journal acknowledgement failure are test fixtures.
use super::*;
use crate::StateEvent;
use crate::backend::{JournalHistory, TestAppendFault};
use crate::storage::testing::read_history_bytes;
use crate::storage::{AgentData, AgentRecord, DataRoot, HostRecord, SessionData};
use minicore_host_runtime::{
    model::{
        Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelRequest,
        ModelStartFuture, ModelStream, ReasoningPreference as RuntimeReasoning,
    },
    prompt::DefaultPromptProvider,
    tools::{
        Tool, ToolContext, ToolExecutionOutcome, ToolFuture, ToolInvocation, ToolOutput, ToolSet,
        ToolSpec,
    },
};
use std::{collections::BTreeSet, time::Duration};
use tokio::sync::mpsc;

struct ScriptedModel {
    descriptor: ModelDescriptor,
    rounds: Mutex<VecDeque<mpsc::UnboundedReceiver<ModelEvent>>>,
    started: mpsc::UnboundedSender<()>,
}
impl Model for ScriptedModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn start<'a>(&'a self, _: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        let receiver = self
            .rounds
            .lock()
            .unwrap()
            .pop_front()
            .expect("declared model round");
        self.started.send(()).unwrap();
        Box::pin(async move {
            Ok(Box::pin(futures_util::stream::unfold(
                (receiver, false),
                |(mut receiver, done)| async move {
                    if done {
                        return None;
                    }
                    receiver.recv().await.map(|event| {
                        let done = matches!(event, ModelEvent::Finish { .. });
                        (Ok(event), (receiver, done))
                    })
                },
            )) as ModelStream)
        })
    }
}
struct Echo(ToolSpec);
impl Tool for Echo {
    fn spec(&self) -> &ToolSpec {
        &self.0
    }
    fn execute<'a>(&'a self, _: ToolInvocation, _: ToolContext) -> ToolFuture<'a> {
        Box::pin(async {
            Ok(ToolExecutionOutcome::Completed(
                ToolOutput::new("actual fixture result").unwrap(),
            ))
        })
    }
}
struct Resources(Arc<ScriptedModel>);
impl ResourceResolver for Resources {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        config
            .validate()
            .map_err(|error| Fault::new(FaultKind::SessionConfigInvalid, error.to_string()))
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async {
            let mut tools = ToolSet::builder();
            tools.register(Echo(
                ToolSpec::new(
                    "echo".parse().unwrap(),
                    "fixture echo",
                    serde_json::json!({"type":"object"}),
                )
                .unwrap(),
            ));
            Ok(BoundResources {
                replay_origin: None,
                execution: ExecutionConfig::new(
                    self.0.clone(),
                    RuntimeReasoning::Auto,
                    tools.build().unwrap(),
                    None,
                    Arc::new(DefaultPromptProvider::new(None)),
                )
                .unwrap(),
                options: ExecutionOptions {
                    model_retry_attempts: 1,
                    ..ExecutionOptions::default()
                },
            })
        })
    }
}
struct Fixture {
    _directory: tempfile::TempDir,
    connection: crate::ConnectionHandle,
    session: Arc<SessionController>,
    events: Vec<mpsc::UnboundedSender<ModelEvent>>,
    started: mpsc::UnboundedReceiver<()>,
    journal: Option<Arc<JournalHistory>>,
    store: Option<SessionStore>,
}
fn fixture(rounds: usize, persistent: bool) -> Fixture {
    let directory = tempfile::tempdir().unwrap();
    let host_id = HostId::new().unwrap();
    let incarnation = HostIncarnation::new().unwrap();
    let agent_id = AgentId::new().unwrap();
    let session_id = SessionId::new().unwrap();
    let access = ConnectionRegistry::new(host_id.clone(), incarnation.clone());
    let connection = access.connect().unwrap();
    let config = SessionConfig {
        instructions: String::new(),
        model: "fixture/model".parse().unwrap(),
        ..Default::default()
    };
    let mut events = Vec::new();
    let mut streams = VecDeque::new();
    for _ in 0..rounds {
        let (sender, receiver) = mpsc::unbounded_channel();
        events.push(sender);
        streams.push_back(receiver);
    }
    let (started, starts) = mpsc::unbounded_channel();
    let model = Arc::new(ScriptedModel {
        descriptor: ModelDescriptor::new(
            "fixture/model".parse().unwrap(),
            128000,
            BTreeSet::from([RuntimeReasoning::Auto]),
            true,
        )
        .unwrap(),
        rounds: Mutex::new(streams),
        started,
    });
    let store = persistent.then(|| {
        let root = DataRoot::acquire(directory.path()).unwrap();
        let host = root.host(host_id.clone());
        host.save_host(&HostRecord::new(
            host_id.clone(),
            crate::HostConfig::default(),
            0,
        ))
        .unwrap();
        let agent = host.agent(agent_id.clone(), StorageMode::Persistent);
        agent
            .save(&AgentRecord::new(
                agent_id.clone(),
                host_id.clone(),
                AgentData {
                    configuration: crate::storage::AgentConfiguration::Inline {
                        name: "query fixture".into(),
                        config: AgentConfig::default(),
                    },
                    mode: StorageMode::Persistent,
                    config_revision: 0,
                },
            ))
            .unwrap();
        let store = host.session(session_id.clone(), StorageMode::Persistent);
        store
            .create(&SessionRecord::new(
                session_id.clone(),
                agent_id.clone(),
                SessionData {
                    origin: SessionOrigin::User {},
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
                    prompt_inheritance: Default::default(),
                    created_by_session_id: None,
                    closed: None,
                    binding_revision: 0,
                    external_continuity: ExternalContinuity::None {},
                    external_context: None,
                },
            ))
            .unwrap();
        store
    });
    let journal = store
        .as_ref()
        .map(|store| Arc::new(JournalHistory::new(store.clone())));
    let backend: Arc<dyn HistoryBackend> = match &journal {
        Some(journal) => journal.clone(),
        None => Arc::new(MemoryHistory::default()),
    };
    let session = SessionController::new(
        session_id,
        agent_id,
        host_id,
        incarnation,
        config,
        access,
        Arc::new(Resources(model)),
        backend,
        Vec::new(),
        0,
        Arc::new(AtomicBool::new(true)),
        0,
        store.clone(),
        SessionOrigin::User {},
    );
    Fixture {
        _directory: directory,
        connection,
        session,
        events,
        started: starts,
        journal,
        store,
    }
}
fn send(fixture: &Fixture, mode: MessageMode) -> MessageId {
    let message_id = MessageId::new().unwrap();
    fixture
        .session
        .send(
            &fixture.connection.caller(),
            MessageInput {
                message_id: message_id.clone(),
                text: "real query task".into(),
                mode,
                in_reply_to: None,
            },
        )
        .unwrap();
    message_id
}
async fn started(fixture: &mut Fixture) {
    tokio::time::timeout(Duration::from_secs(3), fixture.started.recv())
        .await
        .unwrap()
        .unwrap();
}
fn finish(events: &mpsc::UnboundedSender<ModelEvent>) {
    events
        .send(ModelEvent::Finish {
            reason: ModelFinishReason::Stop,
        })
        .unwrap();
}
async fn until(fixture: &Fixture, condition: impl Fn(&SessionState) -> bool) {
    let mut snapshots = fixture.session.snapshots.subscribe();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if condition(&fixture.session.state.lock().unwrap()) {
                return;
            }
            snapshots.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
}
fn assert_public(value: &impl serde::Serialize) {
    let wire = serde_json::to_string(value).unwrap();
    for key in ["\"loop_id\":", "\"request_index\":", "\"provider_replay\":"] {
        assert!(!wire.contains(key), "unexpected Runtime metadata: {wire}");
    }
}

#[tokio::test]
async fn original_config_and_actual_indexes_survive_tool_only_empty_response_and_next_request_partial()
 {
    let mut fixture = fixture(4, false);
    let caller = fixture.connection.caller();
    let original = fixture.session.info(&caller).unwrap().config;
    send(&fixture, MessageMode::FollowUp);
    started(&mut fixture).await;
    let first = fixture.session.turns(&caller).unwrap().remove(0).id;
    let first_source = fixture
        .session
        .turn_identity(&fixture.session.turn_info(&caller, &first).unwrap());
    fixture
        .session
        .update_control(
            &caller,
            SessionUpdateRequest {
                target: (&fixture.session.id).into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: 0,
                changes: SessionUpdateChanges {
                    config: SessionConfigPatch {
                        role: Some(Role {
                            name: "next Turn binding".into(),
                            ..Role::default()
                        }),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();
    let detail = fixture.session.turn_info(&caller, &first).unwrap();
    assert_eq!(detail.config, original);
    assert_eq!(detail.config_revision, 0);
    for index in 0..2 {
        let id: ToolCallId = format!("echo-{index}").parse().unwrap();
        fixture.events[0]
            .send(ModelEvent::ToolCallStart {
                tool_call_id: id.clone(),
                tool_name: "echo".parse().unwrap(),
            })
            .unwrap();
        fixture.events[0]
            .send(ModelEvent::tool_call_arguments_delta(
                id.clone(),
                serde_json::json!({"chosen": index}).to_string(),
            ))
            .unwrap();
        fixture.events[0]
            .send(ModelEvent::ToolCallEnd { tool_call_id: id })
            .unwrap();
    }
    fixture.events[0]
        .send(ModelEvent::Finish {
            reason: ModelFinishReason::ToolCalls,
        })
        .unwrap();
    started(&mut fixture).await;
    // A still-running Turn whose earlier tool round finished must not expand
    // a broad baseline by replaying its finished tools. Precise reads still do.
    let (current, positions) = fixture
        .session
        .observation_baseline(None, true, true, None, true)
        .unwrap();
    assert!(
        current
            .iter()
            .any(|item| matches!(item, StateEvent::Turn { source, .. } if source.turn_id == first))
    );
    assert!(
        current
            .iter()
            .all(|item| !matches!(item, StateEvent::Toolcall { .. }))
    );
    assert!(
        positions
            .iter()
            .all(|item| !matches!(item.source, OutputSource::Toolcall { .. }))
    );
    let (retained, _) = fixture
        .session
        .observation_baseline(None, true, true, None, false)
        .unwrap();
    assert_eq!(retained.iter().filter(|item| matches!(item, StateEvent::Toolcall { data, .. } if data.state == crate::ToolCallState::Finished)).count(), 2);
    // Inputs queued during the final response are taken by the next internal
    // Loop, after this complete empty response ends the first Runtime Loop.
    send(&fixture, MessageMode::Steer);
    fixture.events[1]
        .send(ModelEvent::ProviderReplay {
            replay: minicore_host_runtime::model::ProviderReplay::new(
                "fixture/v1",
                serde_json::json!({"opaque":"empty complete response"}),
            )
            .unwrap(),
        })
        .unwrap();
    finish(&fixture.events[1]);
    started(&mut fixture).await;
    let continued = fixture.session.turn_info(&caller, &first).unwrap();
    assert_eq!(fixture.session.turn_identity(&continued), first_source);
    assert_eq!(continued.config, original);
    assert_eq!(continued.config_revision, 0);
    fixture.events[2]
        .send(ModelEvent::reasoning_delta("推理💭"))
        .unwrap();
    fixture.events[2]
        .send(ModelEvent::text_delta("unfinished 第二 Loop"))
        .unwrap();
    // A real stream termination creates the authoritative partial report.
    let sender = fixture.events.remove(2);
    drop(sender);
    until(&fixture, |state| {
        state.runner.completed.contains_key(&first)
    })
    .await;
    let raw_history = fixture.session.history(&caller).unwrap();
    let users: Vec<_> = raw_history
        .iter()
        .filter_map(|item| {
            if let HistoryItem::User(user) = item {
                Some(user.loop_id)
            } else {
                None
            }
        })
        .collect();
    assert_eq!(users.len(), 2);
    assert_eq!(users[0], users[1]);
    let raw_assistants: Vec<_> = raw_history
        .iter()
        .filter_map(|item| {
            if let HistoryItem::Assistant(response) = item {
                Some(response.request_index)
            } else {
                None
            }
        })
        .collect();
    assert_eq!(raw_assistants, [0, 1]);
    let result = fixture
        .session
        .turn_result_snapshot(&caller, &first)
        .await
        .unwrap();
    assert_eq!(result.identity(), first_source);
    assert_eq!(result.config().unwrap(), &original);
    assert_eq!(result.info().unwrap().config_revision, 0);
    assert_eq!(result.info().unwrap().outcome, Some(TurnOutcome::Failed));
    assert_eq!(
        result
            .history()
            .into_iter()
            .filter_map(|item| item.response_index)
            .collect::<Vec<_>>(),
        [0, 0, 0, 1]
    );
    assert_eq!(result.partials().len(), 1);
    assert_eq!(result.partials()[0].response_index, 2);
    assert_eq!(result.history().len(), raw_history.len());
    let rows = fixture
        .session
        .history_read(
            &caller,
            &HistoryReadRequest {
                anchor_turn_id: None,
                cursor: None,
                limit: 100,
                direction: HistoryDirection::Forward,
            },
        )
        .await
        .unwrap()
        .data
        .items;
    assert!(result.saved_terminal().is_none());
    for item in &result.history() {
        assert_eq!(rows[item.position as usize].turn_id.as_ref(), Some(&first));
        assert_eq!(rows[item.position as usize].recorded_at, item.recorded_at);
    }
    let partial = result.partials()[0];
    assert_eq!(
        rows[partial.position as usize].recorded_at,
        partial.recorded_at
    );
    assert_eq!(rows[partial.position as usize].response_index, Some(2));
    let terminal_row = rows.last().unwrap();
    let HistoryItemData::TurnFinished { terminal, .. } = &terminal_row.item else {
        panic!("actual memory terminal")
    };
    let state = result.info().unwrap();
    assert_eq!(state.history_position, Some(terminal_row.position));
    assert_eq!(state.recorded_at, Some(terminal_row.recorded_at));
    assert_eq!(state.finished_at, Some(terminal.finished_at));
    assert_eq!(terminal.requests, 3);
    assert_eq!(terminal.tool_rounds, 1);
    assert_eq!(terminal.model_attempts, [1, 1, 1]);
    // Empty complete projections remain complete, while the readable body of
    // the failed request remains a partial and never adds an Assistant item.
    for (response_index, expected) in [(0, ""), (1, ""), (2, "unfinished 第二 Loop")] {
        let (_, output) = fixture
            .session
            .turn_output_read(
                &caller,
                &first,
                response_index,
                &TextReadRequest {
                    channel: "text".into(),
                    start: 0,
                    end: 1000,
                    max_bytes: 1000,
                },
            )
            .unwrap();
        assert_eq!(output.text, expected);
        assert_eq!(output.end, expected.len() as u64);
    }
    let (_, reasoning) = fixture
        .session
        .turn_output_read(
            &caller,
            &first,
            2,
            &TextReadRequest {
                channel: "reasoning".into(),
                start: 0,
                end: "推理💭".len() as u64,
                max_bytes: 1,
            },
        )
        .unwrap();
    assert_eq!(reasoning.text, "推");
    assert_eq!(reasoning.end, "推".len() as u64);
    assert!(reasoning.has_more);
    let (states, positions) = fixture
        .session
        .observation_baseline(Some(&first), true, true, None, false)
        .unwrap();
    let model_positions: BTreeMap<_, _> = positions
        .into_iter()
        .filter_map(|position| match position.source {
            OutputSource::Model { source } => {
                Some(((source.response_index, position.channel), position.end))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        model_positions,
        BTreeMap::from([
            ((0, "text".into()), 0),
            ((0, "reasoning".into()), 0),
            ((1, "text".into()), 0),
            ((1, "reasoning".into()), 0),
            ((2, "text".into()), "unfinished 第二 Loop".len() as u64),
            ((2, "reasoning".into()), "推理💭".len() as u64),
        ])
    );
    for index in 0..2 {
        let id: ToolCallId = format!("echo-{index}").parse().unwrap();
        let (identity, data) = fixture.session.tool_get(&caller, &first, &id).unwrap();
        assert_eq!(identity.tool_call_id, id);
        assert_eq!(data.arguments, serde_json::json!({"chosen": index}));
        assert_eq!(data.state.response_index, 0);
        assert_eq!(data.state.state, crate::ToolCallState::Finished);
        assert_eq!(
            data.result.unwrap().output.content().as_str(),
            "actual fixture result"
        );
        assert!(states.iter().any(|state| matches!(
            state,
            crate::StateEvent::Toolcall { source, data }
                if source.tool_call_id == id
                    && data.response_index == 0
                    && data.state == crate::ToolCallState::Finished
        )));
    }
    assert!(
        !result
            .history()
            .into_iter()
            .any(|item| matches!(item.item, HistoryItemData::Partial { .. }))
    );
    assert_public(&result);
    let finished = fixture.session.turn_info(&caller, &first).unwrap();
    assert_eq!(finished.config, original);
    send(&fixture, MessageMode::FollowUp);
    fixture.session.resume(&caller).unwrap();
    started(&mut fixture).await;
    let second = fixture.session.turns(&caller).unwrap().pop().unwrap().id;
    assert_ne!(second, first);
    let (current, positions) = fixture
        .session
        .observation_baseline(None, true, true, None, true)
        .unwrap();
    assert!(
        current.iter().any(
            |item| matches!(item, StateEvent::Turn { source, .. } if source.turn_id == second)
        )
    );
    assert!(
        !current
            .iter()
            .any(|item| matches!(item, StateEvent::Turn { source, .. } if source.turn_id == first))
    );
    assert!(positions.iter().all(|item| match &item.source {
        OutputSource::Toolcall { source } => source.turn.turn_id == second,
        OutputSource::Model { source } => source.turn.turn_id == second,
    }));
    fixture.events[2]
        .send(ModelEvent::text_delta("new Turn complete response"))
        .unwrap();
    finish(&fixture.events[2]);
    until(&fixture, |state| {
        state.runner.completed.contains_key(&second)
    })
    .await;
    let second = fixture
        .session
        .turn_result_snapshot(&caller, &second)
        .await
        .unwrap();
    assert_eq!(second.info().unwrap().config_revision, 1);
    assert_eq!(second.config().unwrap().role.name, "next Turn binding");
    assert_eq!(
        second
            .history()
            .into_iter()
            .filter_map(|item| item.response_index)
            .collect::<Vec<_>>(),
        [0]
    );
    assert_eq!(
        fixture
            .session
            .turn_result_snapshot(&caller, &first)
            .await
            .unwrap()
            .config()
            .unwrap(),
        &original
    );
    let (states, _) = fixture
        .session
        .observation_baseline(None, true, false, None, false)
        .unwrap();
    let (current, positions) = fixture
        .session
        .observation_baseline(None, true, true, None, true)
        .unwrap();
    assert!(
        current
            .iter()
            .all(|item| matches!(item, StateEvent::Session { .. }))
    );
    assert!(positions.is_empty());
    for state in states {
        let wire = serde_json::to_value(state).unwrap();
        assert!(wire["data"].get("config").is_none());
    }
}

#[tokio::test]
async fn accepted_complete_history_stays_queryable_across_save_failure_without_rewriting() {
    let mut fixture = fixture(1, true);
    let caller = fixture.connection.caller();
    let original = fixture.session.info(&caller).unwrap().config;
    fixture
        .journal
        .as_ref()
        .unwrap()
        .inject_next_append_fault(TestAppendFault::FullWrite);
    send(&fixture, MessageMode::FollowUp);
    started(&mut fixture).await;
    fixture.events[0]
        .send(ModelEvent::text_delta("complete but initially unconfirmed"))
        .unwrap();
    finish(&fixture.events[0]);
    until(&fixture, |state| !state.runner.completed.is_empty()).await;
    let turn = fixture.session.turns(&caller).unwrap().remove(0).id;
    let detail = fixture.session.turn_info(&caller, &turn).unwrap();
    assert_eq!(detail.config, original);
    assert_eq!(detail.outcome, Some(TurnOutcome::Completed));
    let (_, body) = fixture
        .session
        .turn_output_read(
            &caller,
            &turn,
            0,
            &TextReadRequest {
                channel: "text".into(),
                start: 0,
                end: "complete but initially unconfirmed".len() as u64,
                max_bytes: 1000,
            },
        )
        .unwrap();
    assert_eq!(body.text, "complete but initially unconfirmed");
    let path = fixture
        .store
        .as_ref()
        .unwrap()
        .canonical_path()
        .join("history.jsonl");
    let before = read_history_bytes(&path).unwrap();
    assert!(!before.is_empty());
    fixture.session.resume(&caller).unwrap();
    until(&fixture, |state| {
        state.runner.completed.contains_key(&turn) && state.lifecycle.block_reason.is_none()
    })
    .await;
    let result = fixture
        .session
        .turn_result_snapshot(&caller, &turn)
        .await
        .unwrap();
    assert_eq!(result.config().unwrap(), &original);
    assert_eq!(result.info().unwrap().outcome, Some(TurnOutcome::Completed));
    assert!(result.partials().is_empty());
    assert_eq!(result.history().len(), 2);
    assert_eq!(result.history()[1].response_index, Some(0));
    assert_public(&result);
    let after = read_history_bytes(&path).unwrap();
    assert_eq!(after, before);
    assert_eq!(String::from_utf8(after).unwrap().lines().count(), 3);
}

#[path = "saved_tests.rs"]
mod saved_tests;
