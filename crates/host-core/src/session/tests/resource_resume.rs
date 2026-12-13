//! Real Session owners, Runtime and journal. Only resource faults/model output
//! are injected fixtures, so attempt counts can prove there is no retry loop.
use super::*;

const RESOURCE_FAULTS: [FaultKind; 3] = [
    FaultKind::SessionConfigInvalid,
    FaultKind::SessionConfigConflict,
    FaultKind::SessionResourceMissing,
];

struct FailingResources {
    resources: Resources,
    failure: Mutex<Option<FaultKind>>,
    attempts: AtomicUsize,
}
impl ResourceResolver for FailingResources {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.resources.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some(kind) = *self.failure.lock().unwrap() {
                return Err(Fault::new(kind, format!("fixture preparation {attempt}")));
            }
            self.resources.resolve(config).await
        })
    }
}

struct RecoveryFixture {
    _directory: tempfile::TempDir,
    session: Arc<SessionController>,
    connection: crate::ConnectionHandle,
    resources: Arc<FailingResources>,
    model: Arc<FixtureModel>,
    store: Option<SessionStore>,
}
impl RecoveryFixture {
    fn new(mode: StorageMode, failure: FaultKind) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let host_id = HostId::new().unwrap();
        let incarnation = HostIncarnation::new().unwrap();
        let agent_id = AgentId::new().unwrap();
        let id = SessionId::new().unwrap();
        let access = ConnectionRegistry::new(host_id.clone(), incarnation.clone());
        let connection = access.connect().unwrap();
        let model = model(vec![final_events("repaired")]);
        let resources = Arc::new(FailingResources {
            resources: Resources {
                model: model.clone(),
                tools: ToolSet::default(),
            },
            failure: Mutex::new(Some(failure)),
            attempts: AtomicUsize::new(0),
        });
        let config = SessionConfig {
            instructions: String::new(),
            model: "test/model".parse().unwrap(),
            ..Default::default()
        };
        let store = (mode == StorageMode::Persistent).then(|| {
            let root = DataRoot::acquire(directory.path()).unwrap();
            let host = root.host(host_id.clone());
            host.save_host(&HostRecord::new(host_id.clone(), (), 0))
                .unwrap();
            let agent = host.agent(agent_id.clone(), mode);
            agent
                .save(&AgentRecord::new(
                    agent_id.clone(),
                    host_id.clone(),
                    AgentData {
                        configuration: crate::storage::AgentConfiguration::Inline {
                            name: "resource recovery fixture".into(),
                            config: AgentConfig::default(),
                        },
                        mode,
                        config_revision: 0,
                        default_session_id: None,
                    },
                ))
                .unwrap();
            agent.session(id.clone(), mode).unwrap()
        });
        let enabled = Arc::new(AtomicBool::new(true));
        let session = if let Some(store) = &store {
            let record = SessionRecord::new(
                id,
                agent_id,
                SessionData {
                    tree_parent: None,
                    forked_from: None,
                    inherited_history_len: 0,
                    created_at: minicore_host_protocol::Timestamp::now(),
                    last_activity_at: minicore_host_protocol::Timestamp::now(),
                    title: None,
                    first_user_preview: None,
                    last_outcome: None,
                    mode,
                    agent_config_revision: 0,
                    config_revision: 0,
                    effective_config: config,
                    prompt_inheritance: Default::default(),
                    parent: None,
                    delegation_root: None,
                    closed: None,
                    external_session: None,
                    external_context: None,
                },
            );
            store.create(&record).unwrap();
            SessionController::from_record(
                record,
                store.clone(),
                host_id,
                incarnation,
                access,
                resources.clone(),
                enabled,
                false,
            )
        } else {
            SessionController::new(
                id,
                agent_id,
                host_id,
                incarnation,
                config,
                access,
                resources.clone(),
                Arc::new(MemoryHistory::default()),
                Vec::new(),
                enabled,
            )
        };
        Self {
            _directory: directory,
            session,
            connection,
            resources,
            model,
            store,
        }
    }
    fn send(&self) -> MessageId {
        let message_id = MessageId::new().unwrap();
        self.session
            .send(
                &self.connection.caller(),
                MessageInput {
                    message_id: message_id.clone(),
                    mode: MessageMode::FollowUp,
                    text: "accepted once".into(),
                    in_reply_to: None,
                },
            )
            .unwrap();
        message_id
    }
    async fn settled(&self) {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.session.wait_quiescent_owned(),
        )
        .await
        .expect("Session work did not settle");
    }
    fn assert_queued(&self, id: &MessageId, attempts: usize) {
        let state = self.session.state.lock().unwrap();
        assert!(state.runner.active.is_none());
        assert!(state.runner.completed.is_empty());
        assert_eq!(state.inbox.user.next_turn().len(), 1);
        assert_eq!(&state.inbox.user.next_turn()[0].message.message_id, id);
        assert!(state.transcript.runtime_items.is_empty());
        assert_eq!(self.resources.attempts.load(Ordering::SeqCst), attempts);
        assert_eq!(self.model.calls.load(Ordering::SeqCst), 0);
    }
    fn assert_completed(&self, id: &MessageId, attempts: usize) {
        let state = self.session.state.lock().unwrap();
        assert!(state.lifecycle.block_reason.is_none());
        assert!(state.inbox.user.next_turn().is_empty());
        assert_eq!(state.runner.completed.len(), 1);
        assert_eq!(state.inbox.messages.len(), 1);
        assert_eq!(&state.inbox.messages[0].input.message_id, id);
        assert!(matches!(
            state.inbox.messages[0].binding,
            MessageBinding::Bound { .. }
        ));
        assert_eq!(
            state.runner.completed.values().next().unwrap().info.outcome,
            Some(TurnOutcome::Completed)
        );
        assert_eq!(self.resources.attempts.load(Ordering::SeqCst), attempts);
        assert_eq!(self.model.calls.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn memory_metadata_does_not_need_a_current_or_retained_executor() {
    assert!(tokio::runtime::Handle::try_current().is_err());
    let fixture = RecoveryFixture::new(StorageMode::Memory, FaultKind::SessionResourceMissing);
    let caller = fixture.connection.caller();
    assert!(fixture.session.executor().is_none());
    let role = Role {
        instructions: "updated without an executor".into(),
        ..Default::default()
    };
    let agent = crate::agent::AgentOwner::new(
        fixture.session.agent_id.clone(),
        fixture.session.host_id.clone(),
        fixture.session.incarnation.clone(),
        "synchronous metadata fixture".into(),
        AgentConfig::default(),
        fixture.session.access.clone(),
        fixture.resources.clone(),
    );
    let patch = AgentConfigPatch {
        role: Some(role),
        ..Default::default()
    };
    let updated = agent.update(&caller, 0, &patch).unwrap();
    assert_eq!(updated.config_revision, 1);
    assert_eq!(updated.config.role, patch.role.unwrap());
    agent.set_default(&caller, None).unwrap();
    assert!(agent.info(&caller).unwrap().default_session_id.is_none());
}

#[tokio::test]
async fn session_update_keeps_authority_revision_and_lifecycle_refusals() {
    let fixture = RecoveryFixture::new(StorageMode::Persistent, FaultKind::SessionResourceMissing);
    let observer = fixture.session.access.connect().unwrap();
    let request = || SessionUpdateRequest {
        target: fixture.session.session_ref(),
        operation_id: OperationId::new().unwrap(),
        expected_config_revision: 0,
        changes: SessionUpdateChanges {
            config: SessionConfigPatch {
                instructions: Some("fixture instructions".into()),
                ..Default::default()
            },
            ..Default::default()
        },
    };
    assert_eq!(
        fixture
            .session
            .update_control(&observer.caller(), request())
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessReadOnly),
    );
    let caller = fixture.connection.caller();
    let mut stale = request();
    stale.expected_config_revision = 1;
    assert_eq!(
        fixture
            .session
            .update_control(&caller, stale)
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionConfigConflict),
    );
    fixture.session.state.lock().unwrap().lifecycle.lifecycle = SessionLifecycle::Closed;
    assert_eq!(
        fixture
            .session
            .update_control(&caller, request())
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionLifecycleClosed),
    );
}

async fn commit_control(
    fixture: &RecoveryFixture,
    expected: u64,
    config: SessionConfigPatch,
) -> Result<SessionInfo, Fault> {
    let caller = fixture.connection.caller();
    fixture
        .session
        .update_control(
            &caller,
            SessionUpdateRequest {
                target: fixture.session.session_ref(),
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: expected,
                changes: SessionUpdateChanges {
                    config,
                    ..Default::default()
                },
            },
        )
        .await?;
    fixture.settled().await;
    fixture.session.info(&caller)
}

async fn resume_reprepares(mode: StorageMode) {
    for kind in RESOURCE_FAULTS {
        let fixture = RecoveryFixture::new(mode, kind);
        let id = fixture.send();
        fixture.settled().await;
        fixture.assert_queued(&id, 1);
        fixture
            .session
            .resume(&fixture.connection.caller())
            .unwrap();
        fixture.settled().await;
        fixture.assert_queued(&id, 2);
        let fault = fixture
            .session
            .state
            .lock()
            .unwrap()
            .lifecycle
            .block_reason
            .clone()
            .unwrap();
        assert_eq!(fault.kind(), Some(kind));
        assert_eq!(fault.message(), "fixture preparation 2");
        // Repairing a dependency is not an implicit retry. The next explicit
        // resume owns exactly one new preparation of the original input.
        *fixture.resources.failure.lock().unwrap() = None;
        fixture.assert_queued(&id, 2);
        fixture
            .session
            .resume(&fixture.connection.caller())
            .unwrap();
        fixture.settled().await;
        fixture.assert_completed(&id, 3);
        assert_eq!(
            fixture
                .session
                .info(&fixture.connection.caller())
                .unwrap()
                .config_revision,
            0
        );
    }
}

async fn update_releases_only_resource_block(mode: StorageMode) {
    for kind in RESOURCE_FAULTS {
        let fixture = RecoveryFixture::new(mode, kind);
        let caller = fixture.connection.caller();
        let id = fixture.send();
        fixture.settled().await;
        fixture.assert_queued(&id, 1);
        fixture.session.pause(&caller).unwrap();
        *fixture.resources.failure.lock().unwrap() = None;
        let original = fixture.session.info(&caller).unwrap();
        // A rejected stale update never clears the startup fault.
        assert_eq!(
            commit_control(
                &fixture,
                9,
                SessionConfigPatch {
                    role: Some(original.config.role.clone()),
                    ..Default::default()
                }
            )
            .await
            .unwrap_err()
            .kind(),
            Some(FaultKind::SessionConfigConflict)
        );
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
            Some(kind)
        );
        let mut config = original.config.clone();
        config.role.instructions = "repaired role".into();
        let updated = commit_control(
            &fixture,
            0,
            SessionConfigPatch {
                role: Some(config.role.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(updated.config_revision, 1);
        assert_eq!(updated.config, config);
        {
            let state = fixture.session.state.lock().unwrap();
            assert!(
                state.lifecycle.block_reason.is_none(),
                "successful {mode:?} update kept {kind:?}"
            );
            assert!(
                state.lifecycle.paused,
                "configuration update must not undo explicit pause"
            );
        }
        fixture.assert_queued(&id, 1);
        if let Some(store) = &fixture.store {
            let record = store.load().unwrap();
            assert_eq!(record.data.config_revision, 1);
            assert_eq!(record.data.effective_config, updated.config);
        }
        fixture.session.resume(&caller).unwrap();
        fixture.settled().await;
        fixture.assert_completed(&id, 2);
    }
}

async fn updates_keep_history_blocks(mode: StorageMode) {
    for kind in [
        FaultKind::SessionHistoryLoadFailed,
        FaultKind::SessionHistoryWriteFailed,
    ] {
        let fixture = RecoveryFixture::new(mode, kind);
        let caller = fixture.connection.caller();
        // Isolated existing-hard-block fixture; no save work or damaged
        // bytes are fabricated. Existing storage tests cover reconciliation.
        fixture.session.state.lock().unwrap().lifecycle.block_reason =
            Some(Fault::new(kind, "history remains blocked"));
        let info = fixture.session.info(&caller).unwrap();
        commit_control(
            &fixture,
            0,
            SessionConfigPatch {
                role: Some(info.config.role),
                ..Default::default()
            },
        )
        .await
        .unwrap();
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
            Some(kind)
        );
        assert_eq!(fixture.resources.attempts.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn resource_resume_memory() {
    resume_reprepares(StorageMode::Memory).await;
}
#[tokio::test]
async fn resource_resume_persistent() {
    resume_reprepares(StorageMode::Persistent).await;
}
#[tokio::test]
async fn resource_patch_memory() {
    update_releases_only_resource_block(StorageMode::Memory).await;
}
#[tokio::test]
async fn resource_patch_persistent() {
    update_releases_only_resource_block(StorageMode::Persistent).await;
}
#[tokio::test]
async fn resource_updates_keep_history_blocks_memory() {
    updates_keep_history_blocks(StorageMode::Memory).await;
}
#[tokio::test]
async fn resource_updates_keep_history_blocks_persistent() {
    updates_keep_history_blocks(StorageMode::Persistent).await;
}

struct GatedPreparation {
    resources: Arc<Resources>,
    entered: Semaphore,
    release: Semaphore,
}
impl ResourceResolver for GatedPreparation {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.resources.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            self.resources.resolve(config).await
        })
    }
}

#[tokio::test]
async fn real_host_revision_conflict_clears_after_session_update() {
    use crate::{Host, HostConfig, PreparedHostConfiguration};
    let model = model(vec![final_events("new Host revision")]);
    let resources = Arc::new(Resources {
        model: model.clone(),
        tools: ToolSet::default(),
    });
    let gate = Arc::new(GatedPreparation {
        resources: resources.clone(),
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let host = Host::memory(gate.clone()).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "configuration race fixture".into(),
                mode: StorageMode::Memory,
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
    let id = MessageId::new().unwrap();
    host.send(
        &caller,
        SendMessage::new(
            MessageInput {
                message_id: id.clone(),
                mode: MessageMode::FollowUp,
                text: "retain through Host reload".into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
    gate.entered.acquire().await.unwrap().forget();
    host.reload_configuration(
        &caller,
        0,
        PreparedHostConfiguration::new(
            HostConfig {
                name: "new Host revision".into(),
                ..Default::default()
            },
            resources,
            vec![],
            None,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    gate.release.add_permits(1);
    let mut states = host.session_states(&caller, &target).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let state = states.snapshot().unwrap().data;
            if let Some(block) = state.block_reason {
                assert_eq!(
                    block.fault.unwrap().kind(),
                    Some(FaultKind::SessionConfigConflict)
                );
                assert_eq!(state.next_turn[0].message_id, id);
                assert!(!state.owned_work.preparing);
                break;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(model.calls.load(Ordering::SeqCst), 0);
    host.session_update(
        &caller,
        SessionUpdateRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
            expected_config_revision: 0,
            changes: SessionUpdateChanges {
                config: SessionConfigPatch {
                    role: Some(host.session_info(&caller, &target).unwrap().config.role),
                    ..Default::default()
                },
                ..Default::default()
            },
        },
    )
    .await
    .unwrap();
    let session = host.session(&caller, &target).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(turn) = session.turns(&caller).unwrap().first() {
                let result = session.wait_turn(&caller, &turn.id).await.unwrap();
                assert_eq!(result.info.outcome, Some(TurnOutcome::Completed));
                assert_eq!(result.info.config_revision, 1);
                break;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(
        session
            .state
            .lock()
            .unwrap()
            .transcript
            .records
            .as_ref()
            .unwrap()
            .iter()
            .any(|row| {
                matches!(&row.entry, HistoryEntry::Input { message_id, .. } if message_id == &id)
            })
    );
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cancelled_session_update_still_commits_memory_and_disk_consistently() {
    let fixture = RecoveryFixture::new(StorageMode::Persistent, FaultKind::SessionResourceMissing);
    *fixture.resources.failure.lock().unwrap() = None;
    let gate = Arc::new(metadata::MetadataSaveGate {
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    fixture.session.state.lock().unwrap().metadata.save_gate = Some(gate.clone());

    let caller = fixture.connection.caller();
    let req = SessionUpdateRequest {
        target: fixture.session.session_ref(),
        operation_id: OperationId::new().unwrap(),
        expected_config_revision: 0,
        changes: SessionUpdateChanges {
            title: NullablePatch::Set("persisted despite caller cancel".into()),
            config: SessionConfigPatch {
                instructions: Some("updated instructions".into()),
                ..Default::default()
            },
        },
    };
    {
        let update_fut = fixture.session.update_control(&caller, req);
        tokio::pin!(update_fut);
        // Poll until the owner task enters the gated disk write, then drop the caller future.
        tokio::select! {
            _ = &mut update_fut => panic!("update must block on save gate"),
            _ = gate.entered.acquire() => {}
        }
    }
    assert!(
        !fixture.session.is_quiescent_owned(),
        "cancelled caller must leave accepted metadata save owned and tracked"
    );
    gate.release.add_permits(1);
    fixture.settled().await;

    let mem = fixture.session.info(&caller).unwrap();
    let disk = fixture.store.as_ref().unwrap().load().unwrap();
    assert_eq!(mem.config_revision, 1);
    assert_eq!(disk.data.config_revision, 1);
    assert_eq!(
        mem.title.as_deref(),
        Some("persisted despite caller cancel")
    );
    assert_eq!(
        disk.data.title.as_deref(),
        Some("persisted despite caller cancel")
    );
    assert_eq!(mem.config.instructions, "updated instructions");
    assert_eq!(
        disk.data.effective_config.instructions,
        "updated instructions"
    );
}

#[tokio::test]
async fn cancelled_agent_update_commits_without_overwriting_concurrent_stop() {
    let dir = tempfile::tempdir().unwrap();
    let host_id = HostId::new().unwrap();
    let incarnation = HostIncarnation::new().unwrap();
    let agent_id = AgentId::new().unwrap();
    let root = DataRoot::acquire(dir.path()).unwrap();
    let host_store = root.host(host_id.clone());
    host_store
        .save_host(&HostRecord::new(host_id.clone(), (), 0))
        .unwrap();
    let agent_store = host_store.agent(agent_id.clone(), StorageMode::Persistent);
    let mut cfg = AgentConfig::default();
    cfg.session_defaults.model = "test/model".parse().unwrap();
    let record = AgentRecord::new(
        agent_id.clone(),
        host_id.clone(),
        AgentData {
            configuration: crate::storage::AgentConfiguration::Inline {
                name: "original agent".into(),
                config: cfg.clone(),
            },
            mode: StorageMode::Persistent,
            config_revision: 0,
            default_session_id: None,
        },
    );
    agent_store.save(&record).unwrap();

    let access = ConnectionRegistry::new(host_id.clone(), incarnation.clone());
    let conn = access.connect().unwrap();
    let caller = conn.caller();
    let resources = Arc::new(Resources {
        model: model(vec![]),
        tools: ToolSet::default(),
    });
    let agent = crate::agent::AgentOwner::from_record(
        record,
        ("original agent".into(), cfg),
        agent_store.clone(),
        incarnation,
        access,
        resources,
    );
    let gate = Arc::new(crate::agent::AgentMetadataSaveGate {
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    agent.set_metadata_save_gate_for_test(Some(gate.clone()));

    let req = AgentUpdateRequest {
        target: AgentRef {
            host_id: host_id.clone(),
            agent_id: agent_id.clone(),
        },
        operation_id: OperationId::new().unwrap(),
        expected_config_revision: 0,
        changes: AgentUpdateChanges {
            name: Some("renamed despite cancel".into()),
            config: AgentConfigPatch {
                instructions: Some("agent instructions persisted".into()),
                ..Default::default()
            },
        },
    };
    {
        let fut = agent.update_control(&caller, req);
        tokio::pin!(fut);
        tokio::select! {
            _ = &mut fut => panic!("agent update must block on save gate"),
            _ = gate.entered.acquire() => {}
        }
    }
    assert!(
        !agent.shutdown_status_owned().quiescent,
        "Agent must remain non-quiescent while owned metadata save is running"
    );
    agent
        .set_enabled(&caller, false, Some(OperationId::new().unwrap()))
        .unwrap();
    assert_eq!(
        agent.info(&caller).unwrap().lifecycle,
        AgentLifecycle::Stopping
    );
    gate.release.add_permits(1);
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while agent.info(&caller).unwrap().lifecycle != AgentLifecycle::Stopped {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let mem = agent.info(&caller).unwrap();
    let disk = agent_store.load_record().unwrap();
    assert_eq!(mem.config_revision, 1);
    assert_eq!(disk.data.config_revision, 1);
    assert_eq!(mem.name, "renamed despite cancel");
    assert_eq!(mem.config.instructions, "agent instructions persisted");
    assert!(!agent.enabled.load(Ordering::SeqCst));
    match disk.data.configuration {
        crate::storage::AgentConfiguration::Inline { name, config } => {
            assert_eq!(name, "renamed despite cancel");
            assert_eq!(config.instructions, "agent instructions persisted");
        }
        other => panic!("unexpected agent configuration: {other:?}"),
    }
    agent
        .set_enabled(&caller, true, Some(OperationId::new().unwrap()))
        .unwrap();
    assert_eq!(
        agent.info(&caller).unwrap().lifecycle,
        AgentLifecycle::Active
    );
    assert!(agent.enabled.load(Ordering::SeqCst));
}
