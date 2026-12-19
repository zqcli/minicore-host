//! Actual Host -> Agent -> Session -> Runtime ownership; only models are gated fixtures.
use futures_util::{FutureExt, stream};
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{
        Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelRequest,
        ModelStartFuture, ModelStream, ReasoningPreference,
    },
    prompt::DefaultPromptProvider,
    tools::ToolSet,
};
use std::{
    collections::{BTreeSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc};

type Events = mpsc::UnboundedSender<ModelEvent>;
struct ModelFixture {
    descriptor: ModelDescriptor,
    rounds: Mutex<VecDeque<mpsc::UnboundedReceiver<ModelEvent>>>,
    starts: mpsc::UnboundedSender<()>,
}
impl Model for ModelFixture {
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
        self.starts.send(()).unwrap();
        Box::pin(async move {
            Ok(Box::pin(stream::unfold(
                (receiver, false),
                |(mut receiver, done)| async move {
                    if done {
                        None
                    } else {
                        receiver.recv().await.map(|event| {
                            let done = matches!(event, ModelEvent::Finish { .. });
                            (Ok(event), (receiver, done))
                        })
                    }
                },
            )) as ModelStream)
        })
    }
}
struct Resources {
    model: Arc<ModelFixture>,
    bindings: mpsc::UnboundedSender<PreparedTurnBinding>,
    prepare_gate: Option<Arc<Semaphore>>,
    fail: AtomicBool,
}
impl ResourceResolver for Resources {
    fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
        Ok(())
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        panic!("Turn preparation must use its candidate binding")
    }
    fn resolve_for_turn<'a>(
        &'a self,
        _: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> ResourceFuture<'a> {
        self.bindings.send(binding.clone()).unwrap();
        Box::pin(async move {
            assert!(binding.capability().check_active().is_err());
            if let Some(gate) = &self.prepare_gate {
                gate.acquire().await.unwrap().forget();
            }
            if self.fail.load(Ordering::SeqCst) {
                return Err(Fault::new(
                    FaultKind::SessionResourceMissing,
                    "gated binding failure",
                ));
            }
            Ok(BoundResources {
                replay_origin: None,
                execution: ExecutionConfig::new(
                    Arc::clone(&self.model) as Arc<dyn Model>,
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
struct Fixture {
    resources: Arc<Resources>,
    host: Arc<Host>,
    connection: ConnectionHandle,
    events: Vec<Events>,
    starts: mpsc::UnboundedReceiver<()>,
    bindings: mpsc::UnboundedReceiver<PreparedTurnBinding>,
}
fn setup(rounds: usize, prepare_gate: Option<Arc<Semaphore>>, fail: bool) -> Fixture {
    let mut events = Vec::new();
    let mut streams = VecDeque::new();
    for _ in 0..rounds {
        let (tx, rx) = mpsc::unbounded_channel();
        events.push(tx);
        streams.push_back(rx);
    }
    let (starts, started) = mpsc::unbounded_channel();
    let (bindings, bound) = mpsc::unbounded_channel();
    let model = Arc::new(ModelFixture {
        descriptor: ModelDescriptor::new(
            "fixture/model".parse().unwrap(),
            128000,
            BTreeSet::from([ReasoningPreference::Auto]),
            true,
        )
        .unwrap(),
        rounds: Mutex::new(streams),
        starts,
    });
    let resources = Arc::new(Resources {
        model,
        bindings,
        prepare_gate,
        fail: AtomicBool::new(fail),
    });
    let host = Host::memory(resources.clone()).unwrap();
    let connection = host.connect().unwrap();
    Fixture {
        resources,
        host,
        connection,
        events,
        starts: started,
        bindings: bound,
    }
}
async fn agent(f: &Fixture) -> SessionRef {
    let receipt = f
        .host
        .create_agent_async(
            &f.connection.caller(),
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "delegation fixture".into(),
                mode: StorageMode::Memory,
                config: AgentConfig::default(),
                initial_message: None,
            },
        )
        .await
        .unwrap();
    SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    }
}
fn input(mode: MessageMode) -> MessageInput {
    MessageInput {
        message_id: MessageId::new().unwrap(),
        mode,
        text: "actual fixture task".into(),
        in_reply_to: None,
    }
}
fn send(f: &Fixture, target: &SessionRef) -> MessageInput {
    let input = input(MessageMode::FollowUp);
    f.host
        .send(
            &f.connection.caller(),
            SendMessage::new(input.clone(), target.clone()),
        )
        .unwrap();
    input
}
fn complete(events: &Events, text: &str) {
    events.send(ModelEvent::text_delta(text)).unwrap();
    events
        .send(ModelEvent::Finish {
            reason: ModelFinishReason::Stop,
        })
        .unwrap();
}
async fn recv<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("explicit gate must progress")
        .expect("sender alive")
}
async fn finished(f: &Fixture, target: &SessionRef, turn: &TurnId) {
    crate::support::wait_turn(&f.host, &f.connection.caller(), target, turn)
        .await
        .unwrap();
}
fn pause(host: &Host, caller: &CallerContext, target: &SessionRef) {
    host.session_pause(
        caller,
        SessionControlRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
}
fn resume(host: &Host, caller: &CallerContext, target: &SessionRef) {
    host.session_resume(
        caller,
        SessionControlRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
}
fn cancel_session(host: &Host, caller: &CallerContext, target: &SessionRef, keep_inbox: bool) {
    host.session_cancel(
        caller,
        SessionCancelRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
            keep_inbox,
        },
    )
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn candidate_failure_never_publishes_turn_or_consumes_queued_input() {
    let gate = Arc::new(Semaphore::new(0));
    let mut f = setup(0, Some(gate.clone()), true);
    let target = agent(&f).await;
    let task = send(&f, &target);
    let candidate = recv(&mut f.bindings).await;
    assert!(candidate.capability().check_active().is_err());
    assert!(
        crate::support::all_history(&f.host, &f.connection.caller(), &target)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        f.host
            .input_list(&f.connection.caller(), &SessionTarget::from(&target))
            .unwrap()
            .next_turn
            .iter()
            .any(|msg| msg.input.message_id == task.message_id)
    );
    let mut states = f
        .host
        .session_states(&f.connection.caller(), &SessionTarget::from(&target))
        .unwrap();
    gate.add_permits(1);
    while states.snapshot().unwrap().data.block_reason.is_none() {
        states.changed().await.unwrap();
    }
    assert!(candidate.capability().check_active().is_err());
    assert!(
        crate::support::all_history(&f.host, &f.connection.caller(), &target)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_capability_outlives_external_connection_but_not_original_turn() {
    let mut f = setup(1, None, false);
    let parent = agent(&f).await;
    let target = agent(&f).await;
    send(&f, &parent);
    let cap = recv(&mut f.bindings).await.capability();
    recv(&mut f.starts).await;
    pause(&f.host, &f.connection.caller(), &target);
    f.connection.close();
    cap.check_active().unwrap();
    let message = input(MessageMode::FollowUp);
    cap.send(SendMessage::new(message.clone(), target.clone()))
        .unwrap();
    let replacement = f.host.connect().unwrap();
    assert!(
        f.host
            .input_list(&replacement.caller(), &SessionTarget::from(&target))
            .unwrap()
            .agent_next_turn
            .iter()
            .any(|record| record.input.message_id == message.message_id
                && matches!(&record.source, MessageSource::Agent { source, .. } if source == &parent))
    );
    f.connection = replacement;
    complete(&f.events[0], "parent done");
    finished(&f, &parent, &cap.source().turn.turn_id).await;
    assert!(cap.check_active().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_ignores_next_turn_and_paused_next_step_without_consuming() {
    let mut f = setup(1, None, false);
    let parent = agent(&f).await;
    send(&f, &parent);
    let cap = recv(&mut f.bindings).await.capability();
    recv(&mut f.starts).await;
    let waiting = cap.wait_input();
    tokio::pin!(waiting);
    assert!(waiting.as_mut().now_or_never().is_none());
    f.host
        .send(
            &f.connection.caller(),
            SendMessage::new(input(MessageMode::FollowUp), parent.clone()),
        )
        .unwrap();
    assert!(waiting.as_mut().now_or_never().is_none());
    pause(&f.host, &f.connection.caller(), &parent);
    let steer = input(MessageMode::Steer);
    f.host
        .send(
            &f.connection.caller(),
            SendMessage::new(steer.clone(), parent.clone()),
        )
        .unwrap();
    assert!(waiting.as_mut().now_or_never().is_none());
    resume(&f.host, &f.connection.caller(), &parent);
    waiting.await.unwrap();
    assert!(
        f.host
            .input_list(&f.connection.caller(), &SessionTarget::from(&parent))
            .unwrap()
            .next_step
            .iter()
            .any(|msg| msg.input.message_id == steer.message_id)
    );
    cancel_session(&f.host, &f.connection.caller(), &parent, false);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_and_config_use_one_snapshot_revision_and_conflicts_do_not_overwrite() {
    let mut f = setup(1, None, false);
    let parent = agent(&f).await;
    send(&f, &parent);
    let cap = recv(&mut f.bindings).await.capability();
    recv(&mut f.starts).await;
    let caller = f.connection.caller();
    let snapshot = cap.session_snapshot(&parent).unwrap();
    let mut config = snapshot.config.clone();
    config.role.instructions = "new effective role".into();
    f.host
        .session_update(
            &caller,
            SessionUpdateRequest {
                binding: BindingExpectation::Current {},
                target: parent.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: snapshot.config_revision,
                changes: SessionUpdateChanges {
                    reset_remote: false,
                    title: NullablePatch::Set("new title".into()),
                    config: SessionConfigPatch {
                        role: Some(config.role.clone()),
                        ..Default::default()
                    },
                },
            },
        )
        .await
        .unwrap();
    let updated = cap.session_snapshot(&parent).unwrap();
    assert_eq!(updated.title.as_deref(), Some("new title"));
    assert_eq!(updated.config, config);
    assert_eq!(updated.config_revision, snapshot.config_revision + 1);
    assert_eq!(
        f.host
            .session_update(
                &caller,
                SessionUpdateRequest {
                    binding: BindingExpectation::Current {},
                    target: parent.session_id.clone().into(),
                    operation_id: OperationId::new().unwrap(),
                    expected_config_revision: snapshot.config_revision,
                    changes: SessionUpdateChanges {
                        reset_remote: false,
                        title: NullablePatch::Set("stale title".into()),
                        config: Default::default(),
                    },
                },
            )
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionConfigConflict)
    );
    assert_eq!(
        cap.session_snapshot(&parent).unwrap().title.as_deref(),
        Some("new title")
    );
    let target = AgentRef {
        host_id: cap.source().host_id.clone(),
        agent_id: parent.agent_id.clone(),
    };
    let snapshot = cap.agent_snapshot(&target).unwrap();
    let mut config = snapshot.config.clone();
    config.role.instructions = "new default role".into();
    f.host
        .agent_update(
            &caller,
            AgentUpdateRequest {
                target: target.clone(),
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: snapshot.config_revision,
                changes: AgentUpdateChanges {
                    name: Some("new Agent name".into()),
                    config: AgentConfigPatch {
                        role: Some(config.role.clone()),
                        ..Default::default()
                    },
                },
            },
        )
        .await
        .unwrap();
    let updated = cap.agent_snapshot(&target).unwrap();
    assert_eq!(updated.name, "new Agent name");
    assert_eq!(updated.config, config);
    assert_eq!(
        f.host
            .agent_update(
                &caller,
                AgentUpdateRequest {
                    target: target.clone(),
                    operation_id: OperationId::new().unwrap(),
                    expected_config_revision: snapshot.config_revision,
                    changes: AgentUpdateChanges {
                        name: Some("stale Agent".into()),
                        config: Default::default(),
                    },
                },
            )
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::AgentConfigConflict)
    );
    assert_eq!(
        cap.session_snapshot(&parent)
            .unwrap()
            .config
            .role
            .instructions,
        "new effective role"
    );
    complete(&f.events[0], "bound old Turn still runs");
    finished(&f, &parent, &cap.source().turn.turn_id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persisted_title_and_name_are_confirmed_with_the_same_config_candidate() {
    let directory = tempfile::tempdir().unwrap();
    let mut f = setup(1, None, false);
    f.host = Host::open_persistent(
        directory.path(),
        HostSettings {
            name: "metadata fixture".into(),
        },
        f.resources.clone(),
    )
    .await
    .unwrap();
    f.connection = f.host.connect().unwrap();
    let created = f
        .host
        .create_agent_async(
            &f.connection.caller(),
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "before".into(),
                mode: StorageMode::Persistent,
                config: AgentConfig::default(),
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let parent = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    send(&f, &parent);
    let cap = recv(&mut f.bindings).await.capability();
    recv(&mut f.starts).await;
    let caller = f.connection.caller();
    let session = cap.session_snapshot(&parent).unwrap();
    let mut config = session.config;
    config.role.instructions = "persisted role".into();
    f.host
        .session_update(
            &caller,
            SessionUpdateRequest {
                binding: BindingExpectation::Current {},
                target: parent.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: session.config_revision,
                changes: SessionUpdateChanges {
                    reset_remote: false,
                    title: NullablePatch::Set("persisted title".into()),
                    config: SessionConfigPatch {
                        role: Some(config.role.clone()),
                        ..Default::default()
                    },
                },
            },
        )
        .await
        .unwrap();
    let session_path = directory
        .path()
        .join("sessions")
        .join(parent.session_id.as_str())
        .join("session.json");
    let record: minicore_host_core::storage::SessionRecord =
        serde_json::from_slice(&std::fs::read(session_path).unwrap()).unwrap();
    assert_eq!(record.data.title.as_deref(), Some("persisted title"));
    assert_eq!(record.data.effective_config, config);
    assert_eq!(record.data.config_revision, 1);
    let target = AgentRef {
        host_id: cap.source().host_id.clone(),
        agent_id: parent.agent_id.clone(),
    };
    let agent = cap.agent_snapshot(&target).unwrap();
    f.host
        .agent_update(
            &caller,
            AgentUpdateRequest {
                target: target.clone(),
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: agent.config_revision,
                changes: AgentUpdateChanges {
                    name: Some("persisted name".into()),
                    config: Default::default(),
                },
            },
        )
        .await
        .unwrap();
    let record: minicore_host_core::storage::AgentRecord = serde_json::from_slice(
        &std::fs::read(
            directory
                .path()
                .join("agents")
                .join(format!("{}.json", parent.agent_id.as_str())),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        record.data.configuration,
        minicore_host_core::storage::AgentConfiguration::Inline {
            name: "persisted name".into(),
            config: agent.config,
        }
    );
    assert_eq!(record.data.config_revision, 1);
    complete(&f.events[0], "done");
    finished(&f, &parent, &cap.source().turn.turn_id).await;
    let mut states = f
        .host
        .events_subscribe(
            &f.connection.caller(),
            SubscribeRequest {
                scope: SubscriptionScope::Host {
                    host_id: target.host_id.clone(),
                },
                categories: BTreeSet::from([EventCategory::State]),
            },
        )
        .unwrap();
    f.host
        .shutdown(
            &f.connection.caller(),
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Graceful,
            },
        )
        .unwrap();
    while f.host.info(&f.connection.caller()).unwrap().lifecycle != HostLifecycle::Stopped {
        states.recv().await.unwrap();
    }
    let reopened = Host::open_persistent(
        directory.path(),
        HostSettings {
            name: "ignored".into(),
        },
        f.resources.clone(),
    )
    .await
    .unwrap();
    let connection = reopened.connect().unwrap();
    assert_eq!(
        reopened
            .session_info(&connection.caller(), &SessionTarget::from(&parent))
            .unwrap()
            .title
            .as_deref(),
        Some("persisted title")
    );
    assert_eq!(
        reopened
            .agent_info(&connection.caller(), &target)
            .unwrap()
            .name,
        "persisted name"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parent_pause_cascades_to_delegated_children_and_resume_preserves_explicit_child_pause() {
    let mut f = crate::support::gated_host::Fixture::new();
    let caller = f.connection.caller();
    let mut config = AgentConfig::default();
    config.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    let receipt = f
        .host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "pause cascade".into(),
                mode: StorageMode::Memory,
                config,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let parent = SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    };

    f.send(&parent, "coordinate");
    let root = f.next(&parent).await;
    root.tool(
        "create-a",
        serde_json::json!({"action":"create", "member":"worker-a", "text":"first task a"}),
    );
    let (root, child_a_call) = f.delegated_calls(&parent).await;
    let child_a = child_a_call.source.session.clone();

    root.tool(
        "create-b",
        serde_json::json!({"action":"create", "member":"worker-b", "text":"first task b"}),
    );
    let (root, child_b_call) = f.delegated_calls(&parent).await;
    let child_b = child_b_call.source.session.clone();

    // Queue a follow-up for worker-a while it is still running turn 1.
    root.tool(
        "queue-a",
        serde_json::json!({"action":"send", "target":"worker-a", "mode":"follow_up", "text":"second task a"}),
    );
    let root = f.next(&parent).await;

    // Explicitly pause child_b before pausing parent.
    let child_b_paused = f
        .host
        .session_pause(
            &caller,
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: child_b.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    assert_eq!(child_b_paused.result.pause_reasons, [PauseReason::Explicit]);

    // Pausing parent cascades ParentPaused to both delegated children.
    let parent_paused = f
        .host
        .session_pause(
            &caller,
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: parent.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    assert_eq!(parent_paused.result.pause_reasons, [PauseReason::Explicit]);

    let state_a = f
        .host
        .session_state(&caller, &SessionTarget::from(&child_a))
        .unwrap();
    assert_eq!(state_a.data.scheduling, Scheduling::Paused);
    assert_eq!(state_a.data.pause_reasons, [PauseReason::ParentPaused]);

    let state_b = f
        .host
        .session_state(&caller, &SessionTarget::from(&child_b))
        .unwrap();
    assert_eq!(state_b.data.scheduling, Scheduling::Paused);
    assert_eq!(
        state_b.data.pause_reasons,
        [PauseReason::Explicit, PauseReason::ParentPaused]
    );

    // Finishing child_a's active turn does not start its queued follow-up while parent is paused.
    child_a_call.complete("child_a first done");
    f.finished(&child_a_call.source).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(120), f.calls.recv())
            .await
            .is_err(),
        "child_a must remain paused until parent resumes"
    );

    // Resuming parent clears ParentPaused on child_a and starts its queued Turn,
    // while keeping child_b explicitly paused.
    let parent_resumed = f
        .host
        .session_resume(
            &caller,
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: parent.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    assert_eq!(parent_resumed.result.scheduling, Scheduling::Auto);

    let state_a_after = f
        .host
        .session_state(&caller, &SessionTarget::from(&child_a))
        .unwrap();
    assert_eq!(state_a_after.data.scheduling, Scheduling::Auto);
    assert!(state_a_after.data.pause_reasons.is_empty());

    let state_b_after = f
        .host
        .session_state(&caller, &SessionTarget::from(&child_b))
        .unwrap();
    assert_eq!(state_b_after.data.scheduling, Scheduling::Paused);
    assert_eq!(state_b_after.data.pause_reasons, [PauseReason::Explicit]);

    let child_a_second = f.next(&child_a).await;

    // Individual resume on a ParentPaused child works even while parent is paused.
    f.host
        .session_pause(
            &caller,
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: parent.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    assert_eq!(
        f.host
            .session_state(&caller, &SessionTarget::from(&child_a))
            .unwrap()
            .data
            .pause_reasons,
        [PauseReason::ParentPaused]
    );
    let child_a_unpaused = f
        .host
        .session_resume(
            &caller,
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: child_a.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    assert_eq!(child_a_unpaused.result.scheduling, Scheduling::Auto);
    assert!(child_a_unpaused.result.pause_reasons.is_empty());

    child_a_second.complete("child_a second done");
    child_b_call.complete("child_b done");
    root.complete("parent done");
    cancel_session(&f.host, &caller, &parent, false);
}
