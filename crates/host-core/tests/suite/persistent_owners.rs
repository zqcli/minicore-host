//! Real temporary files, production owners and real Runtime. The model is an
//! explicitly scripted in-process fixture, not a live provider or TUI test.
use crate::support::persistent as model_fixture;
use crate::support::session_update;
use futures_util::stream;
use minicore_host_core::storage::testing::read_history_text;
use minicore_host_core::storage::*;
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_runtime::model::{
    Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelRequest,
    ModelStartFuture, ModelStream, ReasoningPreference as RuntimeReasoning,
};
use model_fixture::{Resources, config, input, resources, settings};
use session_update::commit_session_config;
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{Arc, Mutex},
};

fn seed(path: &Path) -> (HostId, AgentId, Vec<SessionId>) {
    let root = DataRoot::acquire(path).unwrap();
    let host_id = HostId::new().unwrap();
    let host = root.host(host_id.clone());
    host.save_host(&HostRecord::new(
        host_id.clone(),
        HostConfig::from(settings("saved name")),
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
                configuration: minicore_host_core::storage::AgentConfiguration::Inline {
                    name: "saved Agent".into(),
                    config: config(),
                },
                mode: StorageMode::Persistent,
                config_revision: 7,
                default_session_id: None,
            },
        ))
        .unwrap();
    let mut ids = Vec::new();
    for _ in 0..2 {
        let id = SessionId::new().unwrap();
        agent
            .session(id.clone(), StorageMode::Persistent)
            .unwrap()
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
                    agent_config_revision: 7,
                    config_revision: 4,
                    prompt_inheritance: Default::default(),
                    effective_config: SessionConfig::from_agent(
                        &config(),
                        &SessionOverrides::default(),
                    )
                    .unwrap(),
                    parent: None,
                    delegation_root: None,
                    closed: None,
                    external_session: None,
                    external_context: None,
                },
            ))
            .unwrap();
        ids.push(id);
    }
    let mut record = agent.load().unwrap();
    record.data.default_session_id = Some(ids[0].clone());
    agent.save(&record).unwrap();
    (host_id, agent_id, ids)
}
async fn completed(host: &Host, caller: &CallerContext, target: &SessionRef) -> TurnResult {
    let mut states = host.session_states(caller, target).unwrap();
    let turn_id = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let state = states.snapshot().unwrap().data;
            if state.active_turn_id.is_none()
                && state.next_turn.is_empty()
                && state.next_step.is_empty()
                && let Some(last) = state.last_result
            {
                return last.turn_id;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let snap = host
        .turn_result_snapshot(caller, target, &turn_id)
        .await
        .unwrap();
    let state = snap.info().cloned().unwrap();
    let load_id = snap.load_id().cloned().unwrap();
    let config = snap.config().cloned().unwrap();
    TurnResult {
        info: TurnInfo {
            id: snap.turn_id,
            session_id: snap.session.session_id,
            load_id,
            state: state.state,
            config_revision: state.config_revision,
            config,
            outcome: state.outcome,
            requests: state.requests,
            tool_rounds: state.tool_rounds,
            phase: state.phase,
            model_retry: state.model_retry,
            model_attempts: state.model_attempts,
            fault: state.fault,
            cleanup_faults: state.cleanup_faults,
            context_used_tokens: state.context_used_tokens,
            context_window_tokens: state.context_window_tokens,
        },
    }
}
async fn commit_agent_config(
    host: &Host,
    caller: &CallerContext,
    target: &AgentRef,
    expected_revision: u64,
    patch: &AgentConfigPatch,
) -> Result<AgentInfo, Fault> {
    host.agent_update(
        caller,
        AgentUpdateRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
            expected_config_revision: expected_revision,
            changes: AgentUpdateChanges {
                config: patch.clone(),
                ..Default::default()
            },
        },
    )
    .await?;
    host.agent_info(caller, target)
}
fn pause_session(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<SessionControlReceipt, Fault> {
    host.session_pause(
        caller,
        SessionControlRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
}
fn resume_session(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<SessionControlReceipt, Fault> {
    host.session_resume(
        caller,
        SessionControlRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
}
fn load_session(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<SessionControlReceipt, Fault> {
    host.session_load(
        caller,
        SessionControlRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
}
fn unload_session(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<SessionControlReceipt, Fault> {
    host.session_unload(
        caller,
        SessionControlRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
}
fn close_session(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<SessionCloseReceipt, Fault> {
    host.session_close(
        caller,
        SessionCloseRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
}
fn stop_agent(
    host: &Host,
    caller: &CallerContext,
    target: &AgentRef,
) -> Result<AgentStopReceipt, Fault> {
    host.agent_stop(
        caller,
        AgentStopRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
}
fn start_agent(
    host: &Host,
    caller: &CallerContext,
    target: &AgentRef,
) -> Result<AgentStartReceipt, Fault> {
    host.agent_start(
        caller,
        AgentStartRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
}
async fn set_default_session(
    host: &Host,
    caller: &CallerContext,
    target: &AgentRef,
    session_id: Option<SessionId>,
) -> Result<AgentSetDefaultSessionReceipt, Fault> {
    host.agent_set_default_session(
        caller,
        AgentSetDefaultSessionRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
            session_id,
        },
    )
    .await
}
#[tokio::test]
async fn stable_identity_exclusive_root_and_no_implicit_object_creation() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, _) = resources();
    let host = Host::open_persistent(directory.path(), settings("first"), Arc::clone(&resources))
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let info = host.info(&connection.caller()).unwrap();
    assert!(host.agents(&connection.caller()).unwrap().is_empty());
    assert!(!directory.path().join("agents").exists());
    assert!(
        Host::open_persistent(directory.path(), settings("second"), Arc::clone(&resources))
            .await
            .is_err()
    );
    drop(connection);
    drop(host);
    let host = Host::open_persistent(directory.path(), settings("ignored"), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let next = host.info(&connection.caller()).unwrap();
    assert_eq!(info.host_id, next.host_id);
    assert_ne!(info.host_incarnation, next.host_incarnation);
    assert_eq!(host.info(&connection.caller()).unwrap().name, "first");
}
#[tokio::test]
async fn discovers_metadata_lazily_and_runs_persistent_history_through_runtime() {
    let directory = tempfile::tempdir().unwrap();
    let (host_id, agent_id, ids) = seed(directory.path());
    let (resources, seen) = resources();
    let host = Host::open_persistent(directory.path(), settings("ignored"), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(host.info(&caller).unwrap().host_id, host_id);
    let target = SessionRef {
        agent_id: agent_id.clone(),
        session_id: ids[0].clone(),
    };
    assert_eq!(
        host.session_info(&caller, &target).unwrap().config_revision,
        4
    );
    assert_eq!(
        host.session_state(&caller, &target).unwrap().data.residency,
        Residency::Unloaded
    );
    assert!(seen.lock().unwrap().is_empty());
    host.send(&caller, SendMessage::new(input("new work"), target.clone()))
        .unwrap();
    let result = completed(&host, &caller, &target).await;
    assert_eq!(result.info.outcome, Some(TurnOutcome::Completed));
    let history = read_history_text(
        directory
            .path()
            .join("sessions")
            .join(ids[0].as_str())
            .join("history.jsonl"),
    )
    .unwrap();
    assert!(history.contains("new work"));
    assert!(history.contains("fixture response"));
    assert!(history.contains("turn_finished"));
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert!(
        crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap()
            .iter()
            .any(|row| matches!(row.item, HistoryItemData::Assistant { .. }))
    );
}
#[tokio::test]
async fn corrupt_history_blocks_only_that_session_and_preserves_the_file() {
    let directory = tempfile::tempdir().unwrap();
    let (_, agent_id, ids) = seed(directory.path());
    let bad = directory
        .path()
        .join("sessions")
        .join(ids[0].as_str())
        .join("history.jsonl");
    std::fs::write(&bad, b"{broken").unwrap();
    let (resources, seen) = resources();
    let host = Host::open_persistent(directory.path(), settings("ignored"), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let broken = SessionRef {
        agent_id: agent_id.clone(),
        session_id: ids[0].clone(),
    };
    let good = SessionRef {
        agent_id,
        session_id: ids[1].clone(),
    };
    host.send(
        &caller,
        SendMessage::new(input("kept queued"), broken.clone()),
    )
    .unwrap();
    host.send(&caller, SendMessage::new(input("healthy"), good.clone()))
        .unwrap();
    completed(&host, &caller, &good).await;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if host
                .session_state(&caller, &broken)
                .unwrap()
                .data
                .block_reason
                .is_some()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let state = host.session_state(&caller, &broken).unwrap().data;
    assert_eq!(
        state.block_reason.unwrap().fault.unwrap().kind(),
        Some(FaultKind::SessionHistoryLoadFailed)
    );
    assert_eq!(state.next_turn.len(), 1);
    assert!(state.active_turn_id.is_none());
    assert_eq!(std::fs::read(&bad).unwrap(), b"{broken");
    assert_eq!(seen.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn damaged_default_metadata_does_not_hide_healthy_sibling() {
    let directory = tempfile::tempdir().unwrap();
    let (host_id, agent_id, ids) = seed(directory.path());
    let bad = directory
        .path()
        .join("sessions")
        .join(ids[0].as_str())
        .join("session.json");
    let mut damaged: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&bad).unwrap()).unwrap();
    damaged["data"]["effective_config"] = serde_json::json!({});
    let damaged = serde_json::to_vec(&damaged).unwrap();
    std::fs::write(&bad, &damaged).unwrap();
    let (resources, _) = resources();
    let host = Host::open_persistent(directory.path(), settings("ignored"), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let agent = AgentRef {
        host_id,
        agent_id: agent_id.clone(),
    };
    assert!(host.agent_load_failures(&caller).unwrap().is_empty());
    assert_eq!(
        host.agent_info(&caller, &agent)
            .unwrap()
            .default_session_id
            .as_ref(),
        Some(&ids[0])
    );
    let failures = host.session_load_failures(&caller, &agent).unwrap();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].session_id, ids[0]);
    assert_eq!(
        commit_agent_config(
            &host,
            &caller,
            &agent,
            7,
            &AgentConfigPatch {
                role: Some(Role {
                    name: "blocked update".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }
        )
        .await
        .unwrap_err()
        .kind(),
        Some(FaultKind::AgentDefaultSessionUnavailable)
    );
    assert_eq!(
        read_agent(&agent_path(directory.path(), &agent_id))
            .data
            .default_session_id,
        Some(ids[0].clone())
    );
    assert_eq!(
        host.send(
            &caller,
            SendMessage::new(
                input("no redirect"),
                MessageTarget::AgentDefault {
                    host_id: agent.host_id,
                    agent_id: agent_id.clone()
                }
            )
        )
        .unwrap_err()
        .kind(),
        Some(FaultKind::AgentDefaultSessionUnavailable)
    );
    let good = SessionRef {
        agent_id,
        session_id: ids[1].clone(),
    };
    host.send(&caller, SendMessage::new(input("healthy"), good.clone()))
        .unwrap();
    completed(&host, &caller, &good).await;
    assert_eq!(std::fs::read(&bad).unwrap(), damaged);
}
#[tokio::test]
async fn unsupported_host_settings_are_not_replaced_with_defaults() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, _) = resources();
    let host = Host::open_persistent(directory.path(), settings("first"), Arc::clone(&resources))
        .await
        .unwrap();
    drop(host);
    let path = directory.path().join("host.json");
    let mut record: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    record["data"]["config"]["unknown_field"] = true.into();
    let original = serde_json::to_vec(&record).unwrap();
    std::fs::write(&path, &original).unwrap();
    assert!(
        Host::open_persistent(directory.path(), settings("replacement"), resources)
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), original);
}
fn create_request(mode: StorageMode) -> AgentCreate {
    AgentCreate {
        operation_id: OperationId::new().unwrap(),
        name: "created Agent".into(),
        mode,
        config: config(),
        default_session: None,
        initial_message: None,
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn persistent_creation_modes_reopen_and_real_partial_input_failure() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, _) = resources();
    let host = Host::open_persistent(directory.path(), settings("test"), Arc::clone(&resources))
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut request = create_request(StorageMode::Persistent);
    request.initial_message = Some(input(""));
    let created = host.create_agent_async(&caller, request).await.unwrap();
    created.validate_call_return().unwrap();
    assert!(created.result.steps.agent.succeeded());
    assert!(created.result.steps.session.succeeded());
    assert!(matches!(
        created.result.steps.message,
        Some(CreateStep::Failed { .. })
    ));
    let target = AgentRef {
        host_id: created.host_id.clone(),
        agent_id: created.agent_id.clone().unwrap(),
    };
    let persistent = SessionRef {
        agent_id: target.agent_id.clone(),
        session_id: created.session_id.unwrap(),
    };
    let memory = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: target.clone(),
                mode: Some(StorageMode::Memory),
                overrides: None,
                initial_message: Some(input("memory work")),
            },
        )
        .await
        .unwrap();
    memory.validate_call_return().unwrap();
    let memory_target = SessionRef {
        agent_id: target.agent_id.clone(),
        session_id: memory.session_id.unwrap(),
    };
    completed(&host, &caller, &memory_target).await;
    assert!(
        !directory
            .path()
            .join("sessions")
            .join(memory_target.session_id.as_str())
            .exists()
    );
    let transient = host
        .create_agent_async(&caller, create_request(StorageMode::Memory))
        .await
        .unwrap();
    assert!(
        !directory
            .path()
            .join("agents")
            .join(transient.agent_id.as_ref().unwrap().as_str())
            .exists()
    );
    assert!(
        host.create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: AgentRef {
                    host_id: created.host_id,
                    agent_id: transient.agent_id.unwrap()
                },
                mode: Some(StorageMode::Persistent),
                overrides: None,
                initial_message: None
            }
        )
        .await
        .is_err()
    );
    host.send(
        &caller,
        SendMessage::new(input("persistent work"), persistent.clone()),
    )
    .unwrap();
    completed(&host, &caller, &persistent).await;
    drop(connection);
    drop(host);
    wait_for_root_release(directory.path()).await;
    let reopened = Host::open_persistent(directory.path(), settings("ignored"), resources)
        .await
        .unwrap();
    let connection = reopened.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(reopened.agents(&caller).unwrap().len(), 1);
    assert_eq!(reopened.sessions(&caller, &target).unwrap().len(), 1);
    assert_eq!(
        reopened
            .agent_info(&caller, &target)
            .unwrap()
            .default_session_id,
        Some(persistent.session_id.clone())
    );
    assert!(
        reopened
            .session_state(&caller, &persistent)
            .unwrap()
            .data
            .active_turn_id
            .is_none()
    );
    host_send_and_check_reopened(&reopened, &caller, &persistent).await;
}
async fn host_send_and_check_reopened(host: &Host, caller: &CallerContext, target: &SessionRef) {
    host.send(
        caller,
        SendMessage::new(input("next incarnation"), target.clone()),
    )
    .unwrap();
    let result = completed(host, caller, target).await;
    assert_eq!(result.info.outcome, Some(TurnOutcome::Completed));
    assert_eq!(
        crate::support::all_history(host, caller, target)
            .await
            .unwrap()
            .iter()
            .filter(|row| matches!(row.item, HistoryItemData::User { .. }))
            .count(),
        2
    );
}
struct GatedValidationFixture {
    inner: Arc<dyn ResourceResolver>,
    count: std::sync::atomic::AtomicUsize,
    entered: tokio::sync::Notify,
    released: (Mutex<bool>, std::sync::Condvar),
}
impl GatedValidationFixture {
    fn release(&self) {
        *self.released.0.lock().unwrap() = true;
        self.released.1.notify_all();
    }
}
impl ResourceResolver for GatedValidationFixture {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        if self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1 {
            self.entered.notify_one();
            let mut released = self.released.0.lock().unwrap();
            while !*released {
                released = self.released.1.wait(released).unwrap();
            }
        }
        self.inner.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        self.inner.resolve(config)
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accepted_creation_survives_waiter_abort_and_connection_revocation() {
    let directory = tempfile::tempdir().unwrap();
    let (inner, _) = resources();
    let gate = Arc::new(GatedValidationFixture {
        inner,
        count: std::sync::atomic::AtomicUsize::new(0),
        entered: tokio::sync::Notify::new(),
        released: (Mutex::new(false), std::sync::Condvar::new()),
    });
    let host = Host::open_persistent(directory.path(), settings("test"), gate.clone())
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut request = create_request(StorageMode::Persistent);
    request.initial_message = Some(input("owned work"));
    let owner = Arc::clone(&host);
    let task_caller = caller.clone();
    let waiting =
        tokio::spawn(async move { owner.create_agent_async(&task_caller, request).await });
    gate.entered.notified().await;
    let agent_id = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(agent) = host.agents(&caller).unwrap().into_iter().next() {
                break agent.id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    waiting.abort();
    connection.close();
    gate.release();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let host_id = host.info(&caller).unwrap().host_id;
    let agent = AgentRef {
        host_id,
        agent_id: agent_id.clone(),
    };
    let session_id = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Ok(sessions) = host.sessions(&caller, &agent)
                && let Some(session) = sessions.into_iter().next()
            {
                break session.id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let target = SessionRef {
        agent_id,
        session_id,
    };
    assert_eq!(
        completed(&host, &caller, &target).await.info.outcome,
        Some(TurnOutcome::Completed)
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_session_real_file_failure_keeps_published_agent_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let (inner, _) = resources();
    let gate = Arc::new(GatedValidationFixture {
        inner,
        count: std::sync::atomic::AtomicUsize::new(0),
        entered: tokio::sync::Notify::new(),
        released: (Mutex::new(false), std::sync::Condvar::new()),
    });
    let host = Host::open_persistent(directory.path(), settings("test"), gate.clone())
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut request = create_request(StorageMode::Persistent);
    request.initial_message = Some(input("not delivered"));
    let owner = Arc::clone(&host);
    let task_caller = caller.clone();
    let waiting =
        tokio::spawn(async move { owner.create_agent_async(&task_caller, request).await });
    gate.entered.notified().await;
    let agent_id = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(agent) = host.agents(&caller).unwrap().into_iter().next() {
                break agent.id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    std::fs::write(directory.path().join("sessions"), b"not a directory").unwrap();
    gate.release();
    let receipt = waiting.await.unwrap().unwrap();
    receipt.validate_call_return().unwrap();
    assert_eq!(receipt.agent_id.as_ref(), Some(&agent_id));
    assert!(receipt.session_id.is_none());
    assert!(matches!(
        receipt.result.steps.session,
        CreateStep::Failed { .. }
    ));
    assert_eq!(
        receipt.result.steps.message,
        Some(CreateStep::NotAttempted {})
    );
    assert!(receipt.message_id.is_some());
    assert!(receipt.result.accepted.is_none());
    assert!(
        directory
            .path()
            .join("agents")
            .join(format!("{}.json", agent_id.as_str()))
            .exists()
    );
}

#[tokio::test]
async fn review_resume_validates_history_without_new_input() {
    let directory = tempfile::tempdir().unwrap();
    let (_, agent_id, ids) = seed(directory.path());
    let bad = directory
        .path()
        .join("sessions")
        .join(ids[0].as_str())
        .join("history.jsonl");
    std::fs::write(&bad, b"{broken").unwrap();
    let (resources, seen) = resources();
    let host = Host::open_persistent(directory.path(), settings("ignored"), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = SessionRef {
        agent_id,
        session_id: ids[0].clone(),
    };
    pause_session(&host, &caller, &target).unwrap();
    let result = resume_session(&host, &caller, &target);
    wait_state(&host, &caller, &target, |state| !state.owned_work.preparing).await;
    let state = host.session_state(&caller, &target).unwrap();
    assert!(seen.lock().unwrap().is_empty());

    assert!(
        result.is_err() || state.data.block_reason.is_some(),
        "resume succeeded without loading or validating corrupted history"
    );
    assert_eq!(state.data.scheduling, Scheduling::Paused);
}

struct ReviewGateModel {
    descriptor: ModelDescriptor,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Semaphore>,
    finished: Arc<std::sync::atomic::AtomicBool>,
}
impl Model for ReviewGateModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn start<'a>(&'a self, _: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        Box::pin(async move {
            self.entered.notify_one();
            self.release.acquire().await.unwrap().forget();
            self.finished
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(Box::pin(stream::iter([
                Ok(ModelEvent::text_delta("gate fixture finished")),
                Ok(ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                }),
            ])) as ModelStream)
        })
    }
}
#[tokio::test]
async fn review_root_guard_outlives_active_memory_session() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let directory = tempfile::tempdir().unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let finished = Arc::new(AtomicBool::new(false));
    let resources: Arc<dyn ResourceResolver> = Arc::new(Resources {
        model: Arc::new(ReviewGateModel {
            descriptor: ModelDescriptor::new(
                "test/model".parse().unwrap(),
                128_000,
                BTreeSet::from([RuntimeReasoning::Auto]),
                true,
            )
            .unwrap(),
            entered: entered.clone(),
            release: release.clone(),
            finished: finished.clone(),
        }),
    });
    let host = Host::open_persistent(directory.path(), settings("first"), resources.clone())
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let receipt = host
        .create_agent_async(
            &connection.caller(),
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "memory".into(),
                mode: StorageMode::Memory,
                config: config(),
                default_session: None,
                initial_message: Some(input("keep working")),
            },
        )
        .await
        .unwrap();
    assert!(receipt.session_id.is_some());
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    assert!(!finished.load(Ordering::SeqCst));
    drop(connection);
    drop(host);
    let second = Host::open_persistent(directory.path(), settings("second"), resources).await;
    eprintln!(
        "second Host opened with old memory model still running: {}",
        second.is_ok()
    );
    release.add_permits(1);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !finished.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        second.is_err(),
        "root ownership ended before accepted memory execution ended"
    );
}

async fn wait_state(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
    predicate: impl Fn(&SessionStateData) -> bool,
) -> SessionStateData {
    let mut changes = host.session_states(caller, target).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let state = changes.snapshot().unwrap().data;
            if predicate(&state) {
                return state;
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .unwrap()
}
fn agent_path(directory: &Path, agent: &AgentId) -> std::path::PathBuf {
    directory.join("agents").join(format!("{agent}.json"))
}
fn session_path(directory: &Path, target: &SessionRef) -> std::path::PathBuf {
    directory.join("sessions").join(target.session_id.as_str())
}
fn read_agent(path: &Path) -> AgentRecord {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}
fn saved_config(record: &AgentRecord) -> &AgentConfig {
    match &record.data.configuration {
        minicore_host_core::storage::AgentConfiguration::Inline { config, .. } => config,
        _ => panic!("dynamic Agent expected"),
    }
}
fn read_session(path: &Path) -> SessionRecord {
    serde_json::from_slice(&std::fs::read(path.join("session.json")).unwrap()).unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_config_versions_defaults_and_reload_preserve_real_history() {
    let directory = tempfile::tempdir().unwrap();
    let (host_id, agent_id, ids) = seed(directory.path());
    let (resources, _) = resources();
    let host = Host::open_persistent(
        directory.path(),
        settings("ignored"),
        Arc::clone(&resources),
    )
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let agent = AgentRef {
        host_id,
        agent_id: agent_id.clone(),
    };
    let target = SessionRef {
        agent_id: agent_id.clone(),
        session_id: ids[0].clone(),
    };
    let role = Role {
        name: "updated".into(),
        description: String::new(),
        instructions: "next session default".into(),
    };
    let updated = commit_agent_config(
        &host,
        &caller,
        &agent,
        7,
        &AgentConfigPatch {
            role: Some(role.clone()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(updated.config_revision, 8);
    assert_eq!(
        saved_config(&read_agent(&agent_path(directory.path(), &agent_id))).role,
        role
    );
    assert_ne!(
        host.session_info(&caller, &target).unwrap().config.role,
        role
    );
    let created = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: agent.clone(),
                mode: None,
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let new_target = SessionRef {
        agent_id: agent_id.clone(),
        session_id: created.session_id.unwrap(),
    };
    let info = host.session_info(&caller, &new_target).unwrap();
    assert_eq!(info.config.role, role);
    assert_eq!(info.agent_config_revision, 8);
    let updated = commit_session_config(
        &host,
        &caller,
        &target,
        4,
        &SessionConfigPatch {
            role: Some(role.clone()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(updated.config_revision, 5);
    assert_eq!(
        read_session(&session_path(directory.path(), &target))
            .data
            .effective_config
            .role,
        role
    );
    host.send(
        &caller,
        SendMessage::new(input("before unload"), target.clone()),
    )
    .unwrap();
    completed(&host, &caller, &target).await;
    unload_session(&host, &caller, &target).unwrap();
    load_session(&host, &caller, &target).unwrap();
    wait_state(&host, &caller, &target, |state| {
        state.residency == Residency::Loaded && !state.owned_work.preparing
    })
    .await;
    assert_eq!(
        crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap()
            .iter()
            .filter(|row| matches!(row.item, HistoryItemData::User { .. }))
            .count(),
        1
    );
    host.send(
        &caller,
        SendMessage::new(input("after reload"), target.clone()),
    )
    .unwrap();
    wait_state(&host, &caller, &target, |state| {
        state.last_result.is_some()
            && state.active_turn_id.is_none()
            && state.next_turn.is_empty()
            && !state.owned_work.preparing
    })
    .await;
    assert_eq!(
        crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap()
            .iter()
            .filter(|row| matches!(row.item, HistoryItemData::User { .. }))
            .count(),
        2
    );
    drop(connection);
    drop(host);
    wait_for_root_release(directory.path()).await;
    let reopened = Host::open_persistent(directory.path(), settings("ignored"), resources)
        .await
        .unwrap();
    let connection = reopened.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(
        reopened
            .agent_info(&caller, &agent)
            .unwrap()
            .config_revision,
        8
    );
    assert_eq!(
        reopened
            .session_info(&caller, &target)
            .unwrap()
            .config_revision,
        5
    );
    assert!(
        reopened
            .session_state(&caller, &target)
            .unwrap()
            .data
            .active_turn_id
            .is_none()
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metadata_write_failure_retains_old_config_and_surfaces_fault() {
    let directory = tempfile::tempdir().unwrap();
    let (_, agent_id, ids) = seed(directory.path());
    let (resources, _) = resources();
    let host = Host::open_persistent(directory.path(), settings("ignored"), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = SessionRef {
        agent_id,
        session_id: ids[0].clone(),
    };
    let path = session_path(directory.path(), &target);
    let original = host.session_info(&caller, &target).unwrap();
    std::fs::rename(
        path.join("session.json"),
        path.parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("original.json"),
    )
    .unwrap();
    std::fs::create_dir(path.join("session.json")).unwrap();
    let role = Role {
        name: "candidate".into(),
        description: String::new(),
        instructions: "new role".into(),
    };
    assert!(
        commit_session_config(
            &host,
            &caller,
            &target,
            4,
            &SessionConfigPatch {
                role: Some(role.clone()),
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    assert_eq!(
        host.session_info(&caller, &target).unwrap().config,
        original.config
    );
    assert_eq!(
        host.session_info(&caller, &target).unwrap().config_revision,
        4
    );
    assert!(
        commit_session_config(
            &host,
            &caller,
            &target,
            4,
            &SessionConfigPatch {
                role: Some(Role::default()),
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    std::fs::remove_dir(path.join("session.json")).unwrap();
    std::fs::rename(
        path.parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("original.json"),
        path.join("session.json"),
    )
    .unwrap();
    assert_eq!(
        host.session_info(&caller, &target).unwrap().config_revision,
        4
    );
    let updated = commit_session_config(
        &host,
        &caller,
        &target,
        4,
        &SessionConfigPatch {
            role: Some(role),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(updated.config_revision, 5);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_persists_default_clear_before_closed_and_survives_restart() {
    let directory = tempfile::tempdir().unwrap();
    let (host_id, agent_id, ids) = seed(directory.path());
    let (resources, _) = resources();
    let host = Host::open_persistent(
        directory.path(),
        settings("ignored"),
        Arc::clone(&resources),
    )
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let agent = AgentRef {
        host_id,
        agent_id: agent_id.clone(),
    };
    let target = SessionRef {
        agent_id: agent_id.clone(),
        session_id: ids[0].clone(),
    };
    close_session(&host, &caller, &target).unwrap();
    assert!(
        host.send(&caller, SendMessage::new(input("rejected"), target.clone()))
            .is_err()
    );
    wait_state(&host, &caller, &target, |state| {
        state.lifecycle == SessionLifecycle::Closed
    })
    .await;
    assert_eq!(
        read_agent(&agent_path(directory.path(), &agent_id))
            .data
            .default_session_id,
        None
    );
    assert!(
        read_session(&session_path(directory.path(), &target))
            .data
            .closed
            .is_some()
    );
    assert!(
        session_path(directory.path(), &target)
            .join("history.jsonl")
            .exists()
    );
    assert!(
        set_default_session(&host, &caller, &agent, Some(target.session_id.clone()))
            .await
            .is_err()
    );
    drop(connection);
    drop(host);
    // The direct close owner may still be releasing its last stack-local lease.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Ok(root) = DataRoot::acquire(directory.path()) {
                drop(root);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let reopened = Host::open_persistent(directory.path(), settings("ignored"), resources)
        .await
        .unwrap();
    let connection = reopened.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(
        reopened
            .session_state(&caller, &target)
            .unwrap()
            .data
            .lifecycle,
        SessionLifecycle::Closed
    );
    assert_eq!(
        reopened
            .agent_info(&caller, &agent)
            .unwrap()
            .default_session_id,
        None
    );
    assert_eq!(
        resume_session(&reopened, &caller, &target)
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionLifecycleClosed)
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_default_clear_keeps_session_closing_and_preserves_unclosed_record() {
    let directory = tempfile::tempdir().unwrap();
    let (host_id, agent_id, ids) = seed(directory.path());
    let (resources, _) = resources();
    let host = Host::open_persistent(directory.path(), settings("ignored"), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let agent = AgentRef {
        host_id,
        agent_id: agent_id.clone(),
    };
    let target = SessionRef {
        agent_id: agent_id.clone(),
        session_id: ids[0].clone(),
    };
    let path = agent_path(directory.path(), &agent_id);
    std::fs::rename(
        &path,
        path.parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("original.json"),
    )
    .unwrap();
    std::fs::create_dir(&path).unwrap();
    close_session(&host, &caller, &target).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match host.session_delete(
                &caller,
                SessionDeleteRequest {
                    target: target.clone(),
                    operation_id: OperationId::new().unwrap(),
                    close: true,
                },
            ) {
                Ok(_) => break,
                Err(fault) if fault.kind() == Some(FaultKind::SessionBusy) => {
                    tokio::task::yield_now().await;
                }
                Err(fault) => panic!("unexpected session_delete failure: {fault:?}"),
            }
        }
    })
    .await
    .unwrap();
    let state = wait_state(&host, &caller, &target, |state| {
        state
            .deletion
            .as_ref()
            .is_some_and(|d| matches!(d.data, DataDeletion::Failed { .. }))
    })
    .await;
    assert_eq!(state.lifecycle, SessionLifecycle::Closing);
    assert!(
        read_session(&session_path(directory.path(), &target))
            .data
            .closed
            .is_none()
    );
    assert_eq!(
        host.agent_info(&caller, &agent).unwrap().default_session_id,
        Some(ids[0].clone())
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_default_is_runtime_only_and_never_recreated_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, _) = resources();
    let host = Host::open_persistent(directory.path(), settings("test"), Arc::clone(&resources))
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut request = create_request(StorageMode::Persistent);
    request.default_session = Some(SessionOptions {
        mode: Some(StorageMode::Memory),
        overrides: None,
    });
    let receipt = host.create_agent_async(&caller, request).await.unwrap();
    receipt.validate_call_return().unwrap();
    let agent_id = receipt.agent_id.unwrap();
    assert_eq!(
        read_agent(&agent_path(directory.path(), &agent_id))
            .data
            .default_session_id,
        None
    );
    assert!(!directory.path().join("sessions").exists());
    drop(connection);
    drop(host);
    let reopened = Host::open_persistent(directory.path(), settings("ignored"), resources)
        .await
        .unwrap();
    let connection = reopened.connect().unwrap();
    let caller = connection.caller();
    let agent = AgentRef {
        host_id: receipt.host_id,
        agent_id,
    };
    assert!(reopened.sessions(&caller, &agent).unwrap().is_empty());
    assert_eq!(
        reopened
            .agent_info(&caller, &agent)
            .unwrap()
            .default_session_id,
        None
    );
}

#[tokio::test]
async fn review_check_closed_session_cannot_reopen_or_write() {
    let directory = tempfile::tempdir().unwrap();
    let (host_id, agent_id, ids) = seed(directory.path());
    {
        let root = DataRoot::acquire(directory.path()).unwrap();
        let store = root
            .host(host_id)
            .agent(agent_id.clone(), StorageMode::Persistent)
            .session(ids[0].clone(), StorageMode::Persistent)
            .unwrap();
        let mut record = store.load().unwrap();
        record.data.closed = Some(SessionClosure {
            reason: "finished ownership".into(),
        });
        store.save(&record).unwrap();
    }
    let path = directory
        .path()
        .join("sessions")
        .join(ids[0].as_str())
        .join("history.jsonl");
    let original = std::fs::read(&path).unwrap();
    let (resources, seen) = resources();
    let host = Host::open_persistent(directory.path(), settings("ignored"), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = SessionRef {
        agent_id,
        session_id: ids[0].clone(),
    };
    assert_eq!(
        host.session_state(&caller, &target).unwrap().data.lifecycle,
        SessionLifecycle::Closed
    );
    assert_eq!(
        resume_session(&host, &caller, &target).unwrap_err().kind(),
        Some(FaultKind::SessionLifecycleClosed)
    );
    assert_eq!(
        host.send(&caller, SendMessage::new(input("do not execute"), target))
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionLifecycleClosed)
    );
    assert!(seen.lock().unwrap().is_empty());
    assert_eq!(std::fs::read(&path).unwrap(), original);
}

fn review_gate_resources() -> (
    Arc<dyn ResourceResolver>,
    Arc<tokio::sync::Notify>,
    Arc<tokio::sync::Semaphore>,
) {
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let resources: Arc<dyn ResourceResolver> = Arc::new(Resources {
        model: Arc::new(ReviewGateModel {
            descriptor: ModelDescriptor::new(
                "test/model".parse().unwrap(),
                128_000,
                BTreeSet::from([RuntimeReasoning::Auto]),
                true,
            )
            .unwrap(),
            entered: entered.clone(),
            release: release.clone(),
            finished: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }),
    });
    (resources, entered, release)
}

#[tokio::test]
async fn review_check_active_persistent_session_retains_root_guard() {
    let directory = tempfile::tempdir().unwrap();
    let (_, agent_id, ids) = seed(directory.path());
    let (resources, entered, release) = review_gate_resources();
    let host = Host::open_persistent(directory.path(), settings("first"), resources.clone())
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let target = SessionRef {
        agent_id,
        session_id: ids[0].clone(),
    };
    host.send(
        &connection.caller(),
        SendMessage::new(input("keep working"), target),
    )
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    drop(connection);
    drop(host);
    assert!(
        Host::open_persistent(directory.path(), settings("second"), resources)
            .await
            .is_err()
    );
    release.add_permits(1);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Ok(root) = DataRoot::acquire(directory.path()) {
                drop(root);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn review_check_real_save_failure_preserves_completed_outcome() {
    let directory = tempfile::tempdir().unwrap();
    let (_, agent_id, ids) = seed(directory.path());
    let path = directory
        .path()
        .join("sessions")
        .join(ids[0].as_str())
        .join("history.jsonl");
    let (resources, entered, release) = review_gate_resources();
    let host = Host::open_persistent(directory.path(), settings("first"), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = SessionRef {
        agent_id,
        session_id: ids[0].clone(),
    };
    host.send(
        &caller,
        SendMessage::new(input("keep completed"), target.clone()),
    )
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let turn_id = host
        .session_state(&caller, &target)
        .unwrap()
        .data
        .active_turn_id
        .unwrap();
    std::fs::rename(&path, path.with_extension("jsonl.saved")).unwrap();
    std::fs::write(&path, b"").unwrap();
    release.add_permits(1);
    let blocked = wait_state(&host, &caller, &target, |state| {
        state.active_turn_id.is_none()
            && state.block_reason.as_ref().is_some_and(|b| {
                b.fault
                    .as_ref()
                    .is_some_and(|f| f.kind() == Some(FaultKind::SessionHistoryWriteFailed))
            })
    })
    .await;
    assert_eq!(
        blocked.block_reason.unwrap().fault.unwrap().kind(),
        Some(FaultKind::SessionHistoryWriteFailed)
    );
    let snap = host
        .turn_result_snapshot(&caller, &target, &turn_id)
        .await
        .unwrap();
    let info = snap.info().cloned().unwrap();
    assert_eq!(info.state, TurnState::Finished);
    assert_eq!(info.outcome, Some(TurnOutcome::Completed));
    assert!(info.fault.is_none());
    assert_eq!(std::fs::read(&path).unwrap(), b"");
    assert!(unload_session(&host, &caller, &target).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"");
    assert!(
        crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap()
            .iter()
            .any(|row| matches!(row.item, HistoryItemData::Assistant { .. }))
    );
}

#[tokio::test]
async fn review_check_restart_uses_saved_context_with_fresh_turn_and_load() {
    let directory = tempfile::tempdir().unwrap();
    let (_, agent_id, ids) = seed(directory.path());
    let target = SessionRef {
        agent_id,
        session_id: ids[0].clone(),
    };
    let (r1, _) = resources();
    let host = Host::open_persistent(directory.path(), settings("first"), r1)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let old_host = host.info(&caller).unwrap();
    host.send(
        &caller,
        SendMessage::new(input("old unique prompt"), target.clone()),
    )
    .unwrap();
    let old = completed(&host, &caller, &target).await;
    drop(caller);
    drop(connection);
    drop(host);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Ok(root) = DataRoot::acquire(directory.path()) {
                drop(root);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let (r2, seen) = resources();
    let host = Host::open_persistent(directory.path(), settings("ignored"), r2)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(host.info(&caller).unwrap().host_id, old_host.host_id);
    assert_ne!(
        host.info(&caller).unwrap().host_incarnation,
        old_host.host_incarnation
    );
    assert!(
        host.session_state(&caller, &target)
            .unwrap()
            .data
            .active_turn_id
            .is_none()
    );
    host.send(
        &caller,
        SendMessage::new(input("new unique prompt"), target.clone()),
    )
    .unwrap();
    let new = completed(&host, &caller, &target).await;
    assert_ne!(new.info.id, old.info.id);
    assert_ne!(new.info.load_id, old.info.load_id);
    let requests = seen.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let serialized = serde_json::to_string(&requests[0]).unwrap();
    assert!(serialized.contains("old unique prompt"));
    assert!(serialized.contains("new unique prompt"));
    assert!(serialized.contains("fixture response"));
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsafe_session_directory_blocks_startup_without_guessing_ownership() {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    let (_, _, ids) = seed(directory.path());
    let bad = directory.path().join("sessions").join(ids[0].as_str());
    let before = std::fs::read(directory.path().join("host.json")).unwrap();
    let metadata = std::fs::read(bad.join("session.json")).unwrap();
    std::fs::set_permissions(&bad, std::fs::Permissions::from_mode(0o777)).unwrap();
    let (resources, _) = resources();
    assert!(
        Host::open_persistent(directory.path(), settings("ignored"), resources)
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read(directory.path().join("host.json")).unwrap(),
        before
    );
    assert_eq!(std::fs::read(bad.join("session.json")).unwrap(), metadata);
}

#[test]
fn later_pause_wins_over_accepted_resume_history_load() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let (_, agent_id, ids) = seed(directory.path());
        let (resources, seen) = resources();
        let host = Host::open_persistent(directory.path(), settings("test"), resources)
            .await
            .unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let target = SessionRef {
            agent_id,
            session_id: ids[0].clone(),
        };
        let (release, held) = std::sync::mpsc::channel::<()>();
        let (entered, entering) = tokio::sync::oneshot::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            let _ = entered.send(());
            let _ = held.recv();
        });
        entering.await.unwrap();
        pause_session(&host, &caller, &target).unwrap();
        resume_session(&host, &caller, &target).unwrap();
        wait_state(&host, &caller, &target, |state| state.owned_work.preparing).await;
        pause_session(&host, &caller, &target).unwrap();
        host.send(
            &caller,
            SendMessage::new(input("stay queued after later pause"), target.clone()),
        )
        .unwrap();
        release.send(()).unwrap();
        blocker.await.unwrap();
        let loaded = wait_state(&host, &caller, &target, |state| !state.owned_work.preparing).await;
        assert_eq!(loaded.residency, Residency::Loaded);
        assert_eq!(loaded.scheduling, Scheduling::Paused);
        assert_eq!(loaded.next_turn.len(), 1);
        assert!(seen.lock().unwrap().is_empty());
        resume_session(&host, &caller, &target).unwrap();
        assert_eq!(
            completed(&host, &caller, &target).await.info.outcome,
            Some(TurnOutcome::Completed)
        );
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_create_reused_operation_does_not_mix_owner_or_message() {
    let directory = tempfile::tempdir().unwrap();
    let (inner, _) = resources();
    let gate = Arc::new(GatedValidationFixture {
        inner,
        count: std::sync::atomic::AtomicUsize::new(0),
        entered: tokio::sync::Notify::new(),
        released: (Mutex::new(false), std::sync::Condvar::new()),
    });
    let host = Host::open_persistent(directory.path(), settings("test"), gate.clone())
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut first = create_request(StorageMode::Persistent);
    first.initial_message = Some(input("first independent invocation"));
    let operation = first.operation_id.clone();
    let first_message = first.initial_message.as_ref().unwrap().message_id.clone();
    let owner = host.clone();
    let first_caller = caller.clone();
    let waiting = tokio::spawn(async move { owner.create_agent_async(&first_caller, first).await });
    gate.entered.notified().await;
    let first_agent = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(agent) = host.agents(&caller).unwrap().into_iter().next() {
                break agent.id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut second = create_request(StorageMode::Persistent);
    second.operation_id = operation.clone();
    second.initial_message = Some(input("second independent invocation"));
    let second_receipt = host.create_agent_async(&caller, second).await.unwrap();
    gate.release();
    let first_receipt = waiting.await.unwrap().unwrap();
    first_receipt.validate_call_return().unwrap();
    second_receipt.validate_call_return().unwrap();
    assert_ne!(first_agent, second_receipt.agent_id.clone().unwrap());
    assert_eq!(
        first_receipt.agent_id.as_ref(),
        Some(&first_agent),
        "first creation returned second invocation's Agent"
    );
    assert_eq!(
        first_receipt.message_id.as_ref(),
        Some(&first_message),
        "first creation returned second invocation's MessageId"
    );
    let target = SessionRef {
        agent_id: first_receipt.agent_id.unwrap(),
        session_id: first_receipt.session_id.unwrap(),
    };
    assert!(
        host.session_info(&caller, &target).is_ok(),
        "receipt must contain a valid direct-owner pair"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_create_check_direct_session_survives_abandoned_waiter() {
    let directory = tempfile::tempdir().unwrap();
    let (host_id, agent_id, seeded) = seed(directory.path());
    let (inner, _) = resources();
    let gate = Arc::new(GatedValidationFixture {
        inner,
        count: std::sync::atomic::AtomicUsize::new(1),
        entered: tokio::sync::Notify::new(),
        released: (Mutex::new(false), std::sync::Condvar::new()),
    });
    let host = Host::open_persistent(directory.path(), settings("test"), gate.clone())
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = AgentRef { host_id, agent_id };
    let operation = OperationId::new().unwrap();
    let request = SessionCreate {
        operation_id: operation.clone(),
        target: target.clone(),
        mode: None,
        overrides: None,
        initial_message: Some(input("standalone owned creation")),
    };
    let owner = host.clone();
    let child_caller = caller.clone();
    let waiting =
        tokio::spawn(async move { owner.create_session_async(&child_caller, request).await });
    gate.entered.notified().await;
    waiting.abort();
    connection.close();
    gate.release();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let session_id = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(session) = host
                .sessions(&caller, &target)
                .unwrap()
                .into_iter()
                .find(|session| !seeded.contains(&session.id))
            {
                break session.id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let created = SessionRef {
        agent_id: target.agent_id,
        session_id,
    };
    assert_eq!(
        completed(&host, &caller, &created).await.info.outcome,
        Some(TurnOutcome::Completed)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_create_check_stop_waits_for_accepted_creation() {
    let directory = tempfile::tempdir().unwrap();
    let (inner, seen) = resources();
    let gate = Arc::new(GatedValidationFixture {
        inner,
        count: std::sync::atomic::AtomicUsize::new(0),
        entered: tokio::sync::Notify::new(),
        released: (Mutex::new(false), std::sync::Condvar::new()),
    });
    let host = Host::open_persistent(directory.path(), settings("test"), gate.clone())
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut request = create_request(StorageMode::Persistent);
    request.initial_message = Some(input("must be refused after stop"));
    let owner = host.clone();
    let child_caller = caller.clone();
    let waiting =
        tokio::spawn(async move { owner.create_agent_async(&child_caller, request).await });
    gate.entered.notified().await;
    let host_id = host.info(&caller).unwrap().host_id;
    let agent_id = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(agent) = host.agents(&caller).unwrap().into_iter().next() {
                break agent.id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let target = AgentRef { host_id, agent_id };
    let stop = stop_agent(&host, &caller, &target);
    let during = host.agent_info(&caller, &target).unwrap().lifecycle;
    let early_start = start_agent(&host, &caller, &target);
    gate.release();
    stop.unwrap();
    assert_eq!(during, AgentLifecycle::Stopping);
    assert!(early_start.is_err());
    let receipt = waiting.await.unwrap().unwrap();
    receipt.validate_call_return().unwrap();
    assert!(receipt.result.steps.agent.succeeded());
    assert!(receipt.result.steps.session.succeeded());
    assert!(matches!(
        receipt.result.steps.message,
        Some(CreateStep::Failed { .. })
    ));
    assert!(receipt.result.accepted.is_none());
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while host.agent_info(&caller, &target).unwrap().lifecycle != AgentLifecycle::Stopped {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(seen.lock().unwrap().is_empty());
    let created = SessionRef {
        agent_id: target.agent_id.clone(),
        session_id: receipt.session_id.unwrap(),
    };
    assert!(
        host.session_state(&caller, &created)
            .unwrap()
            .data
            .next_turn
            .is_empty()
    );
    start_agent(&host, &caller, &target).unwrap();
    host.send(
        &caller,
        SendMessage::new(input("new explicit input after start"), created.clone()),
    )
    .unwrap();
    assert_eq!(
        completed(&host, &caller, &created).await.info.outcome,
        Some(TurnOutcome::Completed)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_create_check_selected_config_version_is_not_reread() {
    let directory = tempfile::tempdir().unwrap();
    let (host_id, agent_id, _) = seed(directory.path());
    let (inner, _) = resources();
    let gate = Arc::new(GatedValidationFixture {
        inner,
        count: std::sync::atomic::AtomicUsize::new(1),
        entered: tokio::sync::Notify::new(),
        released: (Mutex::new(false), std::sync::Condvar::new()),
    });
    let host = Host::open_persistent(directory.path(), settings("test"), gate.clone())
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = AgentRef { host_id, agent_id };
    let selected = host.agent_info(&caller, &target).unwrap();
    let request = SessionCreate {
        operation_id: OperationId::new().unwrap(),
        target: target.clone(),
        mode: None,
        overrides: None,
        initial_message: None,
    };
    let owner = host.clone();
    let child_caller = caller.clone();
    let waiting =
        tokio::spawn(async move { owner.create_session_async(&child_caller, request).await });
    gate.entered.notified().await;
    let next = Role {
        instructions: "future version eight".into(),
        ..Default::default()
    };
    let update = commit_agent_config(
        &host,
        &caller,
        &target,
        7,
        &AgentConfigPatch {
            role: Some(next),
            instructions: None,
            session_defaults: None,
            ..Default::default()
        },
    )
    .await;
    gate.release();
    assert_eq!(update.unwrap().config_revision, 8);
    let receipt = waiting.await.unwrap().unwrap();
    let first = SessionRef {
        agent_id: target.agent_id.clone(),
        session_id: receipt.session_id.unwrap(),
    };
    let first_info = host.session_info(&caller, &first).unwrap();
    assert_eq!(first_info.config.role, selected.config.role);
    assert_eq!(first_info.agent_config_revision, 7);
    let new = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: target.clone(),
                mode: None,
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let second = SessionRef {
        agent_id: target.agent_id,
        session_id: new.session_id.unwrap(),
    };
    assert_eq!(
        host.session_info(&caller, &second)
            .unwrap()
            .config
            .role
            .instructions,
        "future version eight"
    );
    assert_eq!(
        host.session_info(&caller, &second)
            .unwrap()
            .agent_config_revision,
        8
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_create_check_distinct_invocations_keep_actual_ownership() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, _) = resources();
    let host = Host::open_persistent(directory.path(), settings("test"), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut tasks = Vec::new();
    for i in 0..16 {
        let mut request = create_request(StorageMode::Persistent);
        request.initial_message = Some(input(&format!("independent request {i}")));
        let operation = request.operation_id.clone();
        let message = request.initial_message.as_ref().unwrap().message_id.clone();
        let owner = host.clone();
        let child_caller = caller.clone();
        tasks.push(tokio::spawn(async move {
            (
                operation,
                message,
                owner
                    .create_agent_async(&child_caller, request)
                    .await
                    .unwrap(),
            )
        }));
    }
    let mut agents = BTreeSet::new();
    for task in tasks {
        let (operation, message, receipt) = task.await.unwrap();
        receipt.validate_call_return().unwrap();
        assert_eq!(receipt.operation_id, operation);
        assert_eq!(receipt.message_id.as_ref(), Some(&message));
        let target = SessionRef {
            agent_id: receipt.agent_id.unwrap(),
            session_id: receipt.session_id.unwrap(),
        };
        assert!(agents.insert(target.agent_id.clone()));
        assert_eq!(
            host.session_info(&caller, &target).unwrap().agent_id,
            target.agent_id
        );
        assert_eq!(
            completed(&host, &caller, &target).await.info.outcome,
            Some(TurnOutcome::Completed)
        );
    }
    assert_eq!(agents.len(), 16);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_create_reused_session_operation_keeps_actual_message() {
    let directory = tempfile::tempdir().unwrap();
    let (host_id, agent_id, _) = seed(directory.path());
    let (inner, _) = resources();
    let gate = Arc::new(GatedValidationFixture {
        inner,
        count: std::sync::atomic::AtomicUsize::new(1),
        entered: tokio::sync::Notify::new(),
        released: (Mutex::new(false), std::sync::Condvar::new()),
    });
    let host = Host::open_persistent(directory.path(), settings("test"), gate.clone())
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = AgentRef { host_id, agent_id };
    let operation = OperationId::new().unwrap();
    let first_input = input("first Session creation");
    let first_message = first_input.message_id.clone();
    let first = SessionCreate {
        operation_id: operation.clone(),
        target: target.clone(),
        mode: None,
        overrides: None,
        initial_message: Some(first_input),
    };
    let owner = host.clone();
    let child_caller = caller.clone();
    let waiting =
        tokio::spawn(async move { owner.create_session_async(&child_caller, first).await });
    gate.entered.notified().await;
    let second = SessionCreate {
        operation_id: operation.clone(),
        target: target.clone(),
        mode: None,
        overrides: None,
        initial_message: Some(input("second Session creation")),
    };
    let second_receipt = host.create_session_async(&caller, second).await.unwrap();
    gate.release();
    let first_receipt = waiting.await.unwrap().unwrap();
    first_receipt.validate_call_return().unwrap();
    second_receipt.validate_call_return().unwrap();

    assert_ne!(first_receipt.session_id, second_receipt.session_id);
    let created = SessionRef {
        agent_id: first_receipt.agent_id,
        session_id: first_receipt.session_id.unwrap(),
    };
    assert_eq!(
        completed(&host, &caller, &created).await.info.outcome,
        Some(TurnOutcome::Completed)
    );
    let created_history = serde_json::to_string(
        &crate::support::all_history(&host, &caller, &created)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(created_history.contains("first Session creation"));
    assert_eq!(
        first_receipt.message_id.as_ref(),
        Some(&first_message),
        "receipt claimed acceptance of the other invocation's MessageId"
    );
}

#[tokio::test]
async fn review_fix_check_async_memory_children_keep_and_release_root() {
    for mode in [StorageMode::Memory, StorageMode::Persistent] {
        let directory = tempfile::tempdir().unwrap();
        let (resources, entered, release) = review_gate_resources();
        let host = Host::open_persistent(directory.path(), settings("first"), resources.clone())
            .await
            .unwrap();
        let connection = host.connect().unwrap();
        let mut request = create_request(mode);
        request.default_session = Some(SessionOptions {
            mode: Some(StorageMode::Memory),
            overrides: None,
        });
        request.initial_message = Some(input("active memory work"));
        host.create_agent_async(&connection.caller(), request)
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        drop(connection);
        drop(host);
        assert!(
            Host::open_persistent(directory.path(), settings("second"), resources)
                .await
                .is_err(),
            "active memory child of {mode:?} Agent released root"
        );
        release.add_permits(1);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Ok(root) = DataRoot::acquire(directory.path()) {
                    drop(root);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn awaited_creation_retires_its_owner_before_immediate_root_reopen() {
    for (agent_mode, session_mode) in [
        (StorageMode::Memory, StorageMode::Memory),
        (StorageMode::Persistent, StorageMode::Memory),
        (StorageMode::Persistent, StorageMode::Persistent),
    ] {
        for _ in 0..24 {
            let directory = tempfile::tempdir().unwrap();
            let (resources, _) = resources();
            let host =
                Host::open_persistent(directory.path(), settings("first"), resources.clone())
                    .await
                    .unwrap();
            let connection = host.connect().unwrap();
            let mut request = create_request(agent_mode);
            request.default_session = Some(SessionOptions {
                mode: Some(session_mode),
                overrides: None,
            });
            let receipt = host
                .create_agent_async(&connection.caller(), request)
                .await
                .unwrap();
            receipt.validate_call_return().unwrap();
            assert!(receipt.result.steps.session.succeeded());
            drop(connection);
            drop(host);
            // No retry, sleep, or scheduling yield hides task retirement. No
            // Runtime was started, so only this creation could retain a lease.
            let reopened = Host::open_persistent(directory.path(), settings("second"), resources)
                .await
                .unwrap();
            let connection = reopened.connect().unwrap();
            assert_eq!(
                reopened.info(&connection.caller()).unwrap().host_id,
                receipt.host_id
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn committed_metadata_survives_restart_after_owner_retirement() {
    for _ in 0..24 {
        let directory = tempfile::tempdir().unwrap();
        let (host_id, agent_id, ids) = seed(directory.path());
        let (resources, _) = resources();
        let host = Host::open_persistent(directory.path(), settings("first"), resources.clone())
            .await
            .unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let agent = AgentRef {
            host_id,
            agent_id: agent_id.clone(),
        };
        let target = SessionRef {
            agent_id,
            session_id: ids[0].clone(),
        };
        let patch_agent = AgentConfigPatch {
            role: Some(Role {
                name: "confirmed Agent".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let patch_session = SessionConfigPatch {
            role: Some(Role {
                name: "confirmed Session".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let (agent_result, session_result) = tokio::join!(
            commit_agent_config(&host, &caller, &agent, 7, &patch_agent),
            commit_session_config(&host, &caller, &target, 4, &patch_session)
        );
        assert_eq!(agent_result.unwrap().config_revision, 8);
        assert_eq!(session_result.unwrap().config_revision, 5);
        drop(connection);
        drop(host);
        // Public metadata state reports the committed record, not task retirement.
        wait_for_root_release(directory.path()).await;
        let reopened = Host::open_persistent(directory.path(), settings("second"), resources)
            .await
            .unwrap();
        let connection = reopened.connect().unwrap();
        assert_eq!(
            reopened
                .agent_info(&connection.caller(), &agent)
                .unwrap()
                .config_revision,
            8
        );
        assert_eq!(
            reopened
                .session_info(&connection.caller(), &target)
                .unwrap()
                .config_revision,
            5
        );
    }
}

// Public completed Turn snapshots are execution facts, not a Host shutdown or
// task-join barrier. Before restart tests, observe the actual lease releasing;
// unexpected storage errors fail immediately, and no elapsed-time sleep is used.
async fn wait_for_root_release(path: &Path) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match DataRoot::acquire(path) {
                Ok(root) => {
                    drop(root);
                    return;
                }
                Err(StorageError::RootInUse) => tokio::task::yield_now().await,
                Err(error) => panic!("unexpected root acquisition failure: {error}"),
            }
        }
    })
    .await
    .expect("all old owner work must eventually release the root");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_meta_start_does_not_activate_unfinished_creation() {
    let directory = tempfile::tempdir().unwrap();
    let (inner, _) = resources();
    let gate = Arc::new(GatedValidationFixture {
        inner,
        count: std::sync::atomic::AtomicUsize::new(0),
        entered: tokio::sync::Notify::new(),
        released: (Mutex::new(false), std::sync::Condvar::new()),
    });
    let host = Host::open_persistent(directory.path(), settings("creating fence"), gate.clone())
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let request = create_request(StorageMode::Persistent);
    let task_host = Arc::clone(&host);
    let task_caller = caller.clone();
    let create =
        tokio::spawn(async move { task_host.create_agent_async(&task_caller, request).await });
    gate.entered.notified().await;
    let host_id = host.info(&caller).unwrap().host_id;
    let agent_id = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(agent) = host.agents(&caller).unwrap().into_iter().next() {
                break agent.id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let agent = AgentRef { host_id, agent_id };
    assert_eq!(
        host.agent_info(&caller, &agent).unwrap().lifecycle,
        AgentLifecycle::Creating
    );
    let result = start_agent(&host, &caller, &agent);
    let after_start = host.agent_info(&caller, &agent).unwrap().lifecycle;
    let updated = host
        .agent_update(
            &caller,
            AgentUpdateRequest {
                target: agent.clone(),
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: 0,
                changes: AgentUpdateChanges {
                    config: AgentConfigPatch {
                        role: Some(Role {
                            name: "update before initial create completed".into(),
                            ..Role::default()
                        }),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            },
        )
        .await;
    gate.release();
    create.await.unwrap().unwrap();
    assert_eq!(after_start, AgentLifecycle::Creating);
    assert!(updated.is_err());
    assert!(
        result.is_err(),
        "start cannot publish Active while initial creation still owns unfinished work"
    );
}

#[test]
fn review_meta_check_pending_load_close_owns_root_until_closed() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let (_, agent_id, ids) = seed(directory.path());
        let target = SessionRef {
            agent_id,
            session_id: ids[0].clone(),
        };
        let (resources, seen) = resources();
        let host = Host::open_persistent(
            directory.path(),
            settings("load close root"),
            Arc::clone(&resources),
        )
        .await
        .unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let (entered, entering) = tokio::sync::oneshot::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            let _ = entered.send(());
            let _ = held.recv();
        });
        entering.await.unwrap();
        load_session(&host, &caller, &target).unwrap();
        wait_state(&host, &caller, &target, |state| state.owned_work.preparing).await;
        close_session(&host, &caller, &target).unwrap();
        assert_eq!(
            host.session_state(&caller, &target).unwrap().data.lifecycle,
            SessionLifecycle::Closing
        );
        drop(connection);
        drop(host);
        assert!(DataRoot::acquire(directory.path()).is_err());
        release.send(()).unwrap();
        blocker.await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Ok(root) = DataRoot::acquire(directory.path()) {
                    drop(root);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            read_session(&session_path(directory.path(), &target))
                .data
                .closed
                .is_some()
        );
        assert!(
            read_agent(&agent_path(directory.path(), &target.agent_id))
                .data
                .default_session_id
                .is_none()
        );
        assert!(seen.lock().unwrap().is_empty());
        let reopened = Host::open_persistent(directory.path(), settings("reopen"), resources)
            .await
            .unwrap();
        let connection = reopened.connect().unwrap();
        assert_eq!(
            reopened
                .session_state(&connection.caller(), &target)
                .unwrap()
                .data
                .lifecycle,
            SessionLifecycle::Closed
        );
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_meta_check_confirmed_update_does_not_rebind_active_turn() {
    let directory = tempfile::tempdir().unwrap();
    let (_, agent_id, ids) = seed(directory.path());
    let target = SessionRef {
        agent_id,
        session_id: ids[0].clone(),
    };
    let (resources, entered, release) = review_gate_resources();
    let host = Host::open_persistent(directory.path(), settings("turn binding"), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut events = host
        .events_subscribe(
            &caller,
            SubscribeRequest {
                scope: SubscriptionScope::Session {
                    agent_id: target.agent_id.clone(),
                    session_id: target.session_id.clone(),
                },
                categories: std::collections::BTreeSet::from([EventCategory::State]),
            },
        )
        .unwrap();
    host.send(
        &caller,
        SendMessage::new(input("bound before save"), target.clone()),
    )
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let first_id = host
        .session_state(&caller, &target)
        .unwrap()
        .data
        .active_turn_id
        .unwrap();
    let first_rev = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match events.recv().await.unwrap().expect("live subscription") {
                ObservationNotification::Event(ev) => {
                    if let ObservationEvent::State(StateEvent::Turn { source, data }) = ev.event
                        && source.turn_id == first_id
                    {
                        break data.config_revision;
                    }
                }
                ObservationNotification::ResyncRequired(_) => {}
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(first_rev, 4);
    let updated = commit_session_config(
        &host,
        &caller,
        &target,
        4,
        &SessionConfigPatch {
            role: Some(Role {
                name: "next turn config".into(),
                ..Role::default()
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(updated.config_revision, 5);
    host.send(
        &caller,
        SendMessage::new(input("bound after save"), target.clone()),
    )
    .unwrap();
    release.add_permits(1);
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let first_snap = crate::support::wait_turn(&host, &caller, &target, &first_id)
        .await
        .unwrap();
    assert_eq!(first_snap.info().unwrap().config_revision, 4);
    assert_eq!(
        first_snap.info().unwrap().outcome,
        Some(TurnOutcome::Completed)
    );
    let second_id = host
        .session_state(&caller, &target)
        .unwrap()
        .data
        .active_turn_id
        .unwrap();
    assert_ne!(second_id, first_id);
    release.add_permits(1);
    let second_snap = crate::support::wait_turn(&host, &caller, &target, &second_id)
        .await
        .unwrap();
    let second_info = second_snap.info().cloned().unwrap();
    assert_eq!(second_info.config_revision, 5);
    assert_eq!(second_info.outcome, Some(TurnOutcome::Completed));
    assert_eq!(
        read_session(&session_path(directory.path(), &target))
            .data
            .config_revision,
        5
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_lifecycle_check_child_notify_leaves_no_owner_cycle() {
    // Exercise every Session construction route wired to the parent's token:
    // M/M, P/M, P/P, and persistent discovery.
    for case in 0..4 {
        let directory = tempfile::tempdir().unwrap();
        let seeded = (case == 3).then(|| seed(directory.path()));
        let (resources, entered, release) = review_gate_resources();
        let host = Host::open_persistent(directory.path(), settings("notify ownership"), resources)
            .await
            .unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let (agent, target) = if let Some((host_id, agent_id, sessions)) = seeded {
            (
                AgentRef {
                    host_id,
                    agent_id: agent_id.clone(),
                },
                SessionRef {
                    agent_id,
                    session_id: sessions[0].clone(),
                },
            )
        } else {
            let mut request = create_request(if case == 0 {
                StorageMode::Memory
            } else {
                StorageMode::Persistent
            });
            request.default_session = Some(SessionOptions {
                mode: Some(if case == 2 {
                    StorageMode::Persistent
                } else {
                    StorageMode::Memory
                }),
                overrides: None,
            });
            let receipt = host.create_agent_async(&caller, request).await.unwrap();
            let agent_id = receipt.agent_id.unwrap();
            (
                AgentRef {
                    host_id: receipt.host_id,
                    agent_id: agent_id.clone(),
                },
                SessionRef {
                    agent_id,
                    session_id: receipt.session_id.unwrap(),
                },
            )
        };
        host.send(
            &caller,
            SendMessage::new(input("stop and release real work"), target.clone()),
        )
        .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        stop_agent(&host, &caller, &agent).unwrap();
        release.add_permits(1);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if host.agent_info(&caller, &agent).unwrap().lifecycle == AgentLifecycle::Stopped {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the child completion must settle the direct Agent's stop");
        assert_eq!(
            host.session_state(&caller, &target).unwrap().data.lifecycle,
            SessionLifecycle::Open
        );
        drop(connection);
        drop(host);
        wait_for_root_release(directory.path()).await;
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_parent_child_metadata_updates_keep_confirmed_records() {
    for _ in 0..24 {
        let directory = tempfile::tempdir().unwrap();
        let (host_id, agent_id, ids) = seed(directory.path());
        let (resources, _) = resources();
        let host = Host::open_persistent(directory.path(), settings("first"), resources.clone())
            .await
            .unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let agent = AgentRef {
            host_id,
            agent_id: agent_id.clone(),
        };
        let target = SessionRef {
            agent_id,
            session_id: ids[0].clone(),
        };
        let patch_agent = AgentConfigPatch {
            role: Some(Role {
                name: "confirmed Agent".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let patch_session = SessionConfigPatch {
            role: Some(Role {
                name: "confirmed Session".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let (agent_result, session_result) = tokio::join!(
            commit_agent_config(&host, &caller, &agent, 7, &patch_agent),
            commit_session_config(&host, &caller, &target, 4, &patch_session)
        );
        assert_eq!(agent_result.unwrap().config_revision, 8);
        assert_eq!(session_result.unwrap().config_revision, 5);
        drop(connection);
        drop(host);
        // Public metadata state reports the committed record, not task retirement.
        wait_for_root_release(directory.path()).await;
        let reopened = Host::open_persistent(directory.path(), settings("second"), resources)
            .await
            .unwrap();
        let connection = reopened.connect().unwrap();
        assert_eq!(
            reopened
                .agent_info(&connection.caller(), &agent)
                .unwrap()
                .config_revision,
            8
        );
        assert_eq!(
            reopened
                .session_info(&connection.caller(), &target)
                .unwrap()
                .config_revision,
            5
        );
    }
}

#[test]
fn canonical_loading_receipts_survive_connection_end_and_later_pause() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let (_, agent_id, ids) = seed(directory.path());
        let (resources, seen) = resources();
        let host = Host::open_persistent(directory.path(), settings("canonical load"), resources)
            .await
            .unwrap();
        let operator = host.connect().unwrap();
        let observer = host.connect().unwrap();
        let caller = operator.caller();
        let target = SessionRef {
            agent_id,
            session_id: ids[0].clone(),
        };
        let (release, held) = std::sync::mpsc::channel::<()>();
        let (entered, entering) = tokio::sync::oneshot::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            let _ = entered.send(());
            let _ = held.recv();
        });
        entering.await.unwrap();
        pause_session(&host, &caller, &target).unwrap();
        let load = load_session(&host, &caller, &target).unwrap();
        let resume = resume_session(&host, &caller, &target).unwrap();
        assert_eq!(load.result.residency, Residency::Loading);
        assert_eq!(resume.result.residency, Residency::Loading);
        assert_eq!(resume.result.scheduling, Scheduling::Paused);
        assert_eq!(resume.result.pause_reasons, [PauseReason::Explicit]);
        pause_session(&host, &caller, &target).unwrap();
        operator.close();
        release.send(()).unwrap();
        blocker.await.unwrap();
        let state = wait_state(&host, &observer.caller(), &target, |state| {
            !state.owned_work.preparing
        })
        .await;
        assert_eq!(state.residency, Residency::Loaded);
        assert_eq!(state.scheduling, Scheduling::Paused);
        assert!(seen.lock().unwrap().is_empty());
    });
}

#[tokio::test]
async fn canonical_close_keeps_formed_closing_fact_after_persistent_completion() {
    let directory = tempfile::tempdir().unwrap();
    let (_, agent_id, ids) = seed(directory.path());
    let (resources, _) = resources();
    let host = Host::open_persistent(directory.path(), settings("canonical close"), resources)
        .await
        .unwrap();
    let operator = host.connect().unwrap();
    let caller = operator.caller();
    let target = SessionRef {
        agent_id,
        session_id: ids[0].clone(),
    };
    let receipt = close_session(&host, &caller, &target).unwrap();
    assert_eq!(receipt.result.lifecycle, SessionCloseLifecycle::Closing);
    let state = wait_state(&host, &caller, &target, |state| {
        state.lifecycle == SessionLifecycle::Closed
    })
    .await;
    assert!(state.controller_revision > receipt.result.controller_revision);
    let again = close_session(&host, &caller, &target).unwrap();
    assert_eq!(again.result.lifecycle, SessionCloseLifecycle::Closed);
}

#[test]
fn canonical_resume_during_automatic_history_validation_returns_loading_then_continues() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let (_, agent_id, ids) = seed(directory.path());
        let (resources, seen) = resources();
        let host = Host::open_persistent(directory.path(), settings("automatic load"), resources)
            .await
            .unwrap();
        let operator = host.connect().unwrap();
        let caller = operator.caller();
        let target = SessionRef {
            agent_id,
            session_id: ids[0].clone(),
        };
        let (release, held) = std::sync::mpsc::channel::<()>();
        let (entered, entering) = tokio::sync::oneshot::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            let _ = entered.send(());
            let _ = held.recv();
        });
        entering.await.unwrap();
        host.send(
            &caller,
            SendMessage::new(input("accepted before automatic load"), target.clone()),
        )
        .unwrap();
        wait_state(&host, &caller, &target, |state| {
            state.residency == Residency::Loading
        })
        .await;
        pause_session(&host, &caller, &target).unwrap();
        let resume = resume_session(&host, &caller, &target).unwrap();
        assert_eq!(resume.result.residency, Residency::Loading);
        assert_eq!(resume.result.scheduling, Scheduling::Paused);
        release.send(()).unwrap();
        blocker.await.unwrap();
        assert_eq!(
            completed(&host, &caller, &target).await.info.outcome,
            Some(TurnOutcome::Completed)
        );
        assert_eq!(seen.lock().unwrap().len(), 1);
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn main_session_unified_status_and_last_outcome_persist_across_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let (host_id, agent_id, ids) = seed(directory.path());
    let agent_ref = AgentRef {
        host_id,
        agent_id: agent_id.clone(),
    };
    let target = SessionRef {
        agent_id,
        session_id: ids[0].clone(),
    };

    // 1. Open Host, verify fresh main Session is `idle` with no `last_outcome`.
    let (res1, _) = resources();
    let host = Host::open_persistent(directory.path(), settings("unified status"), res1)
        .await
        .unwrap();
    let operator = host.connect().unwrap();
    let caller = operator.caller();

    let initial = host
        .session_states(&caller, &target)
        .unwrap()
        .snapshot()
        .unwrap()
        .data;
    assert_eq!(initial.status, SessionStatus::Idle);
    assert_eq!(initial.last_outcome, None);

    // 2. Run a real Turn on the main Session; verify `idle` + `last_outcome: Some(Completed)`.
    host.send(
        &caller,
        SendMessage::new(input("hello unified lifecycle"), target.clone()),
    )
    .unwrap();
    let turn = completed(&host, &caller, &target).await;
    assert_eq!(turn.info.outcome, Some(TurnOutcome::Completed));

    let after_turn = wait_state(&host, &caller, &target, |state| {
        state.status == SessionStatus::Idle && state.last_outcome == Some(TurnOutcome::Completed)
    })
    .await;
    assert_eq!(after_turn.status, SessionStatus::Idle);
    assert_eq!(after_turn.last_outcome, Some(TurnOutcome::Completed));

    let listed = host
        .sessions(&caller, &agent_ref)
        .unwrap()
        .into_iter()
        .find(|s| s.id == target.session_id)
        .expect("session in catalog");
    assert_eq!(listed.status, SessionStatus::Idle);
    assert_eq!(listed.last_outcome, Some(TurnOutcome::Completed));

    // Pause / resume reflects authoritative `Paused` -> `Idle` while retaining `last_outcome`.
    pause_session(&host, &caller, &target).unwrap();
    let paused = wait_state(&host, &caller, &target, |state| {
        state.status == SessionStatus::Paused
    })
    .await;
    assert_eq!(paused.last_outcome, Some(TurnOutcome::Completed));

    resume_session(&host, &caller, &target).unwrap();
    let resumed = wait_state(&host, &caller, &target, |state| {
        state.status == SessionStatus::Idle
    })
    .await;
    assert_eq!(resumed.last_outcome, Some(TurnOutcome::Completed));

    // Verify durable `session.json` recorded `last_outcome`.
    let saved = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let record = read_session(&session_path(directory.path(), &target));
            if record.data.last_outcome == Some(TurnOutcome::Completed) {
                return record;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(saved.data.last_outcome, Some(TurnOutcome::Completed));

    drop(operator);
    drop(host);
    wait_for_root_release(directory.path()).await;

    // 3. Reopen Host from disk and verify both catalog & state restore `idle` + `Completed`.
    let (res2, _) = resources();
    let host2 = Host::open_persistent(directory.path(), settings("reopen"), res2)
        .await
        .unwrap();
    let operator2 = host2.connect().unwrap();
    let caller2 = operator2.caller();

    let catalog = host2
        .sessions(&caller2, &agent_ref)
        .unwrap()
        .into_iter()
        .find(|s| s.id == target.session_id)
        .expect("reopened session in catalog");
    assert_eq!(catalog.status, SessionStatus::Idle);
    assert_eq!(catalog.last_outcome, Some(TurnOutcome::Completed));

    let reopened = host2
        .session_states(&caller2, &target)
        .unwrap()
        .snapshot()
        .unwrap()
        .data;
    assert_eq!(reopened.status, SessionStatus::Idle);
    assert_eq!(reopened.last_outcome, Some(TurnOutcome::Completed));

    // 4. Close the main Session and verify authoritative `Closed` status.
    close_session(&host2, &caller2, &target).unwrap();
    let closed = wait_state(&host2, &caller2, &target, |state| {
        state.status == SessionStatus::Closed
    })
    .await;
    assert_eq!(closed.lifecycle, SessionLifecycle::Closed);
    assert_eq!(closed.last_outcome, Some(TurnOutcome::Completed));

    drop(operator2);
    drop(host2);
}
