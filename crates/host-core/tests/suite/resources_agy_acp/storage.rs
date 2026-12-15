use super::*;
use std::sync::Arc;

pub(super) struct Fixture {
    _root: tempfile::TempDir,
    pub(super) data: PathBuf,
    pub(super) workspace: PathBuf,
    pub(super) profile: PathBuf,
    pub(super) command: PathBuf,
    pub(super) log: PathBuf,
    resume_fault: PathBuf,
}

impl Fixture {
    pub(super) fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("workspace");
        let profile = root.path().join("agy-profile");
        fs::create_dir_all(&workspace).unwrap();
        fs::create_dir_all(&profile).unwrap();
        Self {
            data: root.path().join("host-data"),
            command: write_mock_agy(root.path()),
            log: root.path().join("acp.jsonl"),
            resume_fault: root.path().join("resume-fault"),
            workspace,
            profile,
            _root: root,
        }
    }

    pub(super) async fn open(&self) -> Arc<Host> {
        let builder = HostResourceBuilder::builtins().unwrap();
        Host::open_configured(
            &self.data,
            agy_host_config(&self.workspace),
            |config| async {
                builder
                    .prepare_with_credentials(config, empty_credentials())
                    .await
                    .map_err(|error| Fault::new(FaultKind::HostConfigInvalid, error.to_string()))
            },
        )
        .await
        .unwrap()
    }

    async fn create(&self, host: &Arc<Host>, caller: &CallerContext) -> SessionRef {
        let mut config = agy_agent_config(
            &self.workspace,
            &self.command,
            &self.profile,
            "agy/gemini-4-hydrogen",
            &self.log,
        );
        config.external_agent.as_mut().unwrap().env.insert(
            "MOCK_AGY_RESUME_FAULT_FILE".into(),
            self.resume_fault.display().to_string(),
        );
        let created = host
            .create_agent_async(
                caller,
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: "persistent ACP".into(),
                    mode: StorageMode::Persistent,
                    config,
                    default_session: None,
                    initial_message: None,
                },
            )
            .await
            .unwrap();
        SessionRef {
            agent_id: created.agent_id.unwrap(),
            session_id: created.session_id.unwrap(),
        }
    }

    pub(super) fn session_path(&self, target: &SessionRef) -> PathBuf {
        self.data.join("sessions").join(target.session_id.as_str())
    }
}

pub(super) async fn stop(host: &Arc<Host>, caller: &CallerContext) {
    let mut events = host
        .events_subscribe(
            caller,
            SubscribeRequest {
                scope: SubscriptionScope::Host {
                    host_id: host.info(caller).unwrap().host_id,
                },
                categories: [EventCategory::State].into_iter().collect(),
            },
        )
        .unwrap();
    host.shutdown(
        caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while host.info(caller).unwrap().lifecycle != HostLifecycle::Stopped {
            events.recv().await.unwrap();
        }
    })
    .await
    .unwrap();
}

pub(super) async fn turn(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
    text: &str,
    count: usize,
) -> Vec<HistoryRecordData> {
    let mut states = host.session_states(caller, target).unwrap();
    host.send(
        caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: text.into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let rows = crate::support::all_history(host, caller, target)
                .await
                .unwrap();
            if states.snapshot().unwrap().data.active_turn_id.is_none()
                && rows
                    .iter()
                    .filter(|row| matches!(row.item, HistoryItemData::TurnFinished { .. }))
                    .count()
                    >= count
            {
                return rows;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn agy_storage_reuses_host_history_and_keeps_memory_sessions_off_disk() {
    let fixture = Fixture::new();
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let persistent = fixture.create(&host, &caller).await;
    let saved = turn(&host, &caller, &persistent, "PERSISTENT_CONTEXT", 1).await;
    let memory = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: AgentRef {
                    host_id: host.info(&caller).unwrap().host_id,
                    agent_id: persistent.agent_id.clone(),
                },
                mode: Some(StorageMode::Memory),
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let memory = SessionRef {
        agent_id: persistent.agent_id.clone(),
        session_id: memory.session_id.unwrap(),
    };
    turn(&host, &caller, &memory, "MEMORY_BODY_MUST_NOT_BE_SAVED", 1).await;
    turn(&host, &caller, &memory, "MEMORY_FOLLOWUP", 2).await;
    assert!(!fixture.session_path(&memory).exists());
    assert!(
        fixture
            .session_path(&persistent)
            .join("history.jsonl")
            .is_file()
    );
    stop(&host, &caller).await;
    let record: Value = serde_json::from_slice(
        &fs::read(fixture.session_path(&persistent).join("session.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        record["data"]["external_session"]["session_id"],
        "acp-sess-1"
    );
    let usage = fs::read_to_string(fixture.data.join("usage/index.json")).unwrap();
    assert!(!usage.contains("MEMORY_BODY_MUST_NOT_BE_SAVED"));
    assert!(!usage.contains("MEMORY_FOLLOWUP"));

    let reopened = fixture.open().await;
    let connection = reopened.connect().unwrap();
    let caller = connection.caller();
    assert!(reopened.session_info(&caller, &memory).is_err());
    let restored = crate::support::all_history(&reopened, &caller, &persistent)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&restored).unwrap(),
        serde_json::to_value(&saved).unwrap()
    );
    let next = turn(&reopened, &caller, &persistent, "AFTER_HOST_RESTART", 2).await;
    assert_eq!(
        serde_json::to_value(&next[..saved.len()]).unwrap(),
        serde_json::to_value(&saved).unwrap()
    );
    assert!(
        matches!(&next.last().unwrap().item, HistoryItemData::TurnFinished { terminal } if terminal.outcome == TurnOutcome::Completed)
    );
    let events = read_log_events(&fixture.log);
    assert_eq!(
        events
            .iter()
            .filter(|event| event["event"] == "session/new")
            .count(),
        2
    );
    let resumed: Vec<_> = events
        .iter()
        .filter(|event| event["event"] == "session/resume")
        .collect();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0]["sessionId"], "acp-sess-1");
    stop(&reopened, &caller).await;
}

#[tokio::test]
async fn agy_resume_failure_preserves_reference_and_fails_without_new_session() {
    for (mode, expected) in [
        ("missing", "Resource not found"),
        ("wrong_id", "different conversation"),
    ] {
        let fixture = Fixture::new();
        let host = fixture.open().await;
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let target = fixture.create(&host, &caller).await;
        let saved = turn(&host, &caller, &target, "KEEP_CONTEXT", 1).await;
        stop(&host, &caller).await;
        fs::write(&fixture.resume_fault, mode).unwrap();

        let reopened = fixture.open().await;
        let connection = reopened.connect().unwrap();
        let caller = connection.caller();
        let next = turn(
            &reopened,
            &caller,
            &target,
            "MUST_NOT_RUN_WITH_EMPTY_CONTEXT",
            2,
        )
        .await;
        assert_eq!(
            serde_json::to_value(&next[..saved.len()]).unwrap(),
            serde_json::to_value(&saved).unwrap()
        );
        assert!(
            matches!(&next.last().unwrap().item, HistoryItemData::TurnFinished { terminal } if terminal.outcome == TurnOutcome::Failed && terminal.reason.as_deref().is_some_and(|reason| reason.contains(expected)))
        );
        stop(&reopened, &caller).await;
        let events = read_log_events(&fixture.log);
        assert_eq!(
            events
                .iter()
                .filter(|event| event["event"] == "session/new")
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| event["event"] == "session/resume")
                .count(),
            1
        );
        assert!(
            !events.iter().any(|event| event["event"] == "session/prompt"
                && event["text"] == "MUST_NOT_RUN_WITH_EMPTY_CONTEXT")
        );
        let record: Value = serde_json::from_slice(
            &fs::read(fixture.session_path(&target).join("session.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            record["data"]["external_session"]["session_id"],
            "acp-sess-1"
        );
    }
}
