//! Real temporary files, production owners and real Runtime. The model is an
//! explicitly scripted in-process fixture, not a live provider or TUI test.
use crate::support::persistent as model_fixture;
use minicore_host_core::storage::testing::read_history_bytes;
use minicore_host_core::storage::*;
use minicore_host_core::*;
use minicore_host_protocol::*;
use model_fixture::{config, input, resources, settings};
use std::sync::Arc;

async fn fixture() -> (tempfile::TempDir, Arc<Host>, ConnectionHandle) {
    let dir = tempfile::tempdir().unwrap();
    let (resources, _) = resources();
    let host = Host::open_persistent(dir.path(), settings("deletion fixture"), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    (dir, host, connection)
}
async fn create(
    host: &Arc<Host>,
    caller: &CallerContext,
    mode: StorageMode,
) -> (AgentRef, SessionRef, AgentCreateReceipt) {
    let receipt = host
        .create_agent_async(
            caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "owned deletion fixture".into(),
                mode,
                config: config(),
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let agent = AgentRef {
        host_id: receipt.host_id.clone(),
        agent_id: receipt.agent_id.clone().unwrap(),
    };
    let session = SessionRef {
        agent_id: agent.agent_id.clone(),
        session_id: receipt.session_id.clone().unwrap(),
    };
    (agent, session, receipt)
}
async fn until(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(std::time::Duration::from_secs(8), async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn path(dir: &std::path::Path, target: &SessionRef) -> std::path::PathBuf {
    dir.join("sessions").join(target.session_id.as_str())
}
fn delete(target: &SessionRef, close: bool) -> SessionDeleteRequest {
    SessionDeleteRequest {
        binding: BindingExpectation::Current {},
        target: target.session_id.clone().into(),
        operation_id: OperationId::new().unwrap(),
        close,
    }
}
fn cascade(target: &AgentRef, ids: Vec<SessionId>, close: bool) -> AgentDeleteRequest {
    AgentDeleteRequest {
        target: target.clone(),
        operation_id: OperationId::new().unwrap(),
        scope: AgentDeleteScope::Sessions {
            session_ids: ids,
            close,
        },
    }
}
async fn deleted(host: &Host, caller: &CallerContext, target: &SessionRef) {
    until(|| matches!(host.session_info(caller,&SessionTarget::from(target)),Err(error) if error.kind()==Some(FaultKind::AgentSessionNotFound))).await;
}
async fn closed(host: &Host, caller: &CallerContext, target: &SessionRef) {
    host.session_close(
        caller,
        SessionCloseRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    until(|| {
        host.session_state(caller, &SessionTarget::from(target))
            .unwrap()
            .data
            .lifecycle
            == SessionLifecycle::Closed
    })
    .await;
    // The Session can publish closed before its real Agent close worker exits.
    tokio::task::yield_now().await;
}
#[tokio::test]
async fn defaults_reject_open_sessions_active_agents_and_retained_children() {
    let (dir, host, connection) = fixture().await;
    let caller = connection.caller();
    let (agent, session, _) = create(&host, &caller, StorageMode::Persistent).await;
    assert_eq!(
        host.session_delete(&caller, delete(&session, false))
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionDeleteInvalid)
    );
    let empty = || AgentDeleteRequest {
        target: agent.clone(),
        operation_id: OperationId::new().unwrap(),
        scope: AgentDeleteScope::Empty {},
    };
    assert_eq!(
        host.agent_delete(&caller, empty()).unwrap_err().kind(),
        Some(FaultKind::AgentDeleteInvalid)
    );
    host.agent_stop(
        &caller,
        AgentStopRequest {
            target: agent.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    until(|| host.agent_info(&caller, &agent).unwrap().lifecycle == AgentLifecycle::Stopped).await;
    assert_eq!(
        host.agent_delete(&caller, empty()).unwrap_err().kind(),
        Some(FaultKind::AgentDeleteInvalid)
    );
    assert!(path(dir.path(), &session).join("session.json").exists());
    host.session_delete(&caller, delete(&session, true))
        .unwrap();
    deleted(&host, &caller, &session).await;
    host.agent_delete(&caller, empty()).unwrap();
    until(|| host.agent_info(&caller, &agent).is_err()).await;
    assert!(
        !dir.path()
            .join("agents")
            .join(agent.agent_id.as_str())
            .exists()
    );
}
#[tokio::test]
async fn closed_session_deletion_preserves_another_session() {
    let (dir, host, connection) = fixture().await;
    let caller = connection.caller();
    let (agent, session, _) = create(&host, &caller, StorageMode::Persistent).await;
    let next = host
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
    let other = SessionRef {
        agent_id: agent.agent_id.clone(),
        session_id: next.session_id.unwrap(),
    };
    let old_close = SessionCloseRequest {
        binding: BindingExpectation::Current {},
        target: session.session_id.clone().into(),
        operation_id: OperationId::new().unwrap(),
    };
    host.session_close(&caller, old_close).unwrap();
    until(|| {
        host.session_state(&caller, &SessionTarget::from(&session))
            .unwrap()
            .data
            .lifecycle
            == SessionLifecycle::Closed
    })
    .await;
    let request = delete(&session, false);
    // The close worker and deletion share the Agent admission boundary.
    let receipt = loop {
        match host.session_delete(&caller, request.clone()) {
            Ok(r) => break r,
            Err(e) if e.kind() == Some(FaultKind::SessionBusy) => tokio::task::yield_now().await,
            Err(e) => panic!("{e:?}"),
        }
    };
    assert_eq!(receipt.result.lifecycle, SessionCloseLifecycle::Closed);
    deleted(&host, &caller, &session).await;
    assert!(
        host.session_info(&caller, &SessionTarget::from(&other))
            .is_ok()
    );
    assert!(!path(dir.path(), &session).exists());
    assert!(path(dir.path(), &other).exists());
    let record: AgentRecord = serde_json::from_slice(
        &std::fs::read(
            dir.path()
                .join("agents")
                .join(format!("{}.json", agent.agent_id.as_str())),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(record.id, agent.agent_id);
    let sessions = host.sessions(&caller, &agent).unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].id, other.session_id);
}
#[tokio::test]
async fn explicit_cascade_matches_direct_owner_and_never_deletes_independent_artifacts() {
    let (dir, host, connection) = fixture().await;
    let caller = connection.caller();
    let (agent, session, _) = create(&host, &caller, StorageMode::Persistent).await;
    let (other_agent, other, _) = create(&host, &caller, StorageMode::Persistent).await;
    let artifact = dir.path().join("independent-workspace-output");
    std::fs::write(&artifact, b"keep me").unwrap();
    for ids in [
        vec![other.session_id.clone()],
        vec![session.session_id.clone(), other.session_id.clone()],
    ] {
        assert_eq!(
            host.agent_delete(&caller, cascade(&agent, ids, true))
                .unwrap_err()
                .kind(),
            Some(FaultKind::AgentDeleteInvalid)
        );
    }
    assert_eq!(
        host.session_state(&caller, &SessionTarget::from(&session))
            .unwrap()
            .data
            .lifecycle,
        SessionLifecycle::Open
    );
    let receipt = host
        .agent_delete(
            &caller,
            cascade(&agent, vec![session.session_id.clone()], true),
        )
        .unwrap();
    assert_eq!(receipt.result.lifecycle, AgentDeleteLifecycle::Retiring);
    until(|| host.agent_info(&caller, &agent).is_err()).await;
    assert_eq!(std::fs::read(&artifact).unwrap(), b"keep me");
    assert!(path(dir.path(), &other).exists());
    assert!(host.agent_info(&caller, &other_agent).is_ok());
}
#[tokio::test]
async fn unknown_nested_artifact_blocks_removal_and_reports_real_partial_cascade() {
    let (dir, host, connection) = fixture().await;
    let caller = connection.caller();
    let (agent, first, _) = create(&host, &caller, StorageMode::Persistent).await;
    let second = host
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
    let second = SessionRef {
        agent_id: agent.agent_id.clone(),
        session_id: second.session_id.unwrap(),
    };
    let mut sessions = [first, second];
    sessions.sort_by(|a, b| a.session_id.cmp(&b.session_id));
    let artifact = path(dir.path(), &sessions[1]).join("unowned-workspace-file");
    std::fs::write(&artifact, b"untouched").unwrap();
    let request = cascade(
        &agent,
        sessions.iter().map(|s| s.session_id.clone()).collect(),
        true,
    );
    host.agent_delete(&caller, request).unwrap();
    until(|| {
        host.agent_info(&caller, &agent)
            .unwrap()
            .deletion
            .as_ref()
            .is_some_and(|d| matches!(d.data, DataDeletion::Failed { .. }))
    })
    .await;
    let progress = host.agent_info(&caller, &agent).unwrap().deletion.unwrap();
    assert_eq!(progress.sessions[0].result.data, DataDeletion::Deleted {});
    assert!(matches!(
        progress.sessions[1].result.data,
        DataDeletion::Failed { .. }
    ));
    assert!(!path(dir.path(), &sessions[0]).exists());
    assert_eq!(std::fs::read(&artifact).unwrap(), b"untouched");
    assert!(
        host.session_info(&caller, &SessionTarget::from(&sessions[1]))
            .is_ok()
    );
    assert_eq!(
        host.agent_start(
            &caller,
            AgentStartRequest {
                target: agent.clone(),
                operation_id: OperationId::new().unwrap()
            }
        )
        .unwrap_err()
        .kind(),
        Some(FaultKind::AgentLifecycleUnavailable)
    );
}
#[tokio::test]
async fn reused_operation_is_correlation_and_missing_objects_are_not_success() {
    let (_dir, host, connection) = fixture().await;
    let caller = connection.caller();
    let (_, first, _) = create(&host, &caller, StorageMode::Persistent).await;
    let (_, second, _) = create(&host, &caller, StorageMode::Persistent).await;
    let mut request = delete(&first, true);
    host.session_delete(&caller, request.clone()).unwrap();
    request.target = (&second).into();
    host.session_delete(&caller, request.clone()).unwrap();
    deleted(&host, &caller, &first).await;
    deleted(&host, &caller, &second).await;
    request.target = first.into();
    assert_eq!(
        host.session_delete(&caller, request).unwrap_err().kind(),
        Some(FaultKind::AgentSessionNotFound)
    );
}
#[tokio::test]
async fn memory_removal_is_reclamation_and_cannot_be_deleted_again() {
    let (dir, host, connection) = fixture().await;
    let caller = connection.caller();
    let (agent, _, _) = create(&host, &caller, StorageMode::Persistent).await;
    let child = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: agent.clone(),
                mode: Some(StorageMode::Memory),
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let target = SessionRef {
        agent_id: agent.agent_id.clone(),
        session_id: child.session_id.unwrap(),
    };
    assert!(!path(dir.path(), &target).exists());
    host.session_delete(&caller, delete(&target, true)).unwrap();
    deleted(&host, &caller, &target).await;
    assert_eq!(
        host.session_delete(&caller, delete(&target, true))
            .unwrap_err()
            .kind(),
        Some(FaultKind::AgentSessionNotFound)
    );
    let (memory, target, _) = create(&host, &caller, StorageMode::Memory).await;
    host.agent_delete(&caller, cascade(&memory, vec![target.session_id], true))
        .unwrap();
    until(|| host.agent_info(&caller, &memory).is_err()).await;
}
#[tokio::test]
async fn ordinary_close_and_stop_keep_files_until_explicit_deletion() {
    let (dir, host, connection) = fixture().await;
    let caller = connection.caller();
    let (agent, target, _) = create(&host, &caller, StorageMode::Persistent).await;
    host.send(
        &caller,
        SendMessage::new(input("ordinary retained history"), target.clone()),
    )
    .unwrap();
    crate::support::settled_turn_infos(&host, &caller, &target, 1).await;
    closed(&host, &caller, &target).await;
    host.agent_stop(
        &caller,
        AgentStopRequest {
            target: agent.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    until(|| host.agent_info(&caller, &agent).unwrap().lifecycle == AgentLifecycle::Stopped).await;
    // Business close/stop leaves the persistent controller's journal lease alive.
    // The stopped Agent is quiescent, so inspect the actual bytes without retiring it.
    let history = read_history_bytes(path(dir.path(), &target).join("history.jsonl")).unwrap();
    assert!(
        String::from_utf8(history)
            .unwrap()
            .contains("ordinary retained history")
    );
    assert!(path(dir.path(), &target).join("session.json").exists());
}

#[tokio::test]
async fn failed_delete_retains_real_error_and_releases_locator_at_controlled_shutdown() {
    let (dir, host, connection) = fixture().await;
    let caller = connection.caller();
    let (_, target, _) = create(&host, &caller, StorageMode::Persistent).await;
    let artifact = path(dir.path(), &target).join("separate-artifact");
    std::fs::write(&artifact, b"keep").unwrap();
    host.session_delete(&caller, delete(&target, true)).unwrap();
    until(|| {
        host.session_state(&caller, &SessionTarget::from(&target))
            .unwrap()
            .data
            .deletion
            .is_some_and(|d| matches!(d.data, DataDeletion::Failed { .. }))
    })
    .await;
    assert_eq!(
        host.session_state(&caller, &SessionTarget::from(&target))
            .unwrap()
            .data
            .lifecycle,
        SessionLifecycle::Closed
    );
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
    until(|| host.info(&caller).unwrap().lifecycle == HostLifecycle::Stopped).await;
    assert_eq!(std::fs::read(&artifact).unwrap(), b"keep");
    let (resources, _) = resources();
    let reopened = Host::open_persistent(
        dir.path(),
        settings("reopen after failed delete"),
        resources,
    )
    .await
    .unwrap();
    let next = reopened.connect().unwrap();
    assert_eq!(
        reopened
            .session_state(&next.caller(), &SessionTarget::from(&target))
            .unwrap()
            .data
            .lifecycle,
        SessionLifecycle::Closed
    );
}

struct PendingPreparation {
    inner: Arc<dyn ResourceResolver>,
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}
impl ResourceResolver for PendingPreparation {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.inner.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            self.inner.resolve(config).await
        })
    }
}
#[tokio::test]
async fn deletion_cancels_unfinished_preparation_without_starting_runtime_or_reopening_input() {
    let dir = tempfile::tempdir().unwrap();
    let (inner, seen) = resources();
    let resources = Arc::new(PendingPreparation {
        inner,
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let host = Host::open_persistent(
        dir.path(),
        settings("pending preparation"),
        resources.clone(),
    )
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let (_, target, _) = create(&host, &caller, StorageMode::Persistent).await;
    host.send(
        &caller,
        SendMessage::new(input("accepted before delete"), target.clone()),
    )
    .unwrap();
    resources.entered.acquire().await.unwrap().forget();
    assert!(
        host.session_state(&caller, &SessionTarget::from(&target))
            .unwrap()
            .data
            .owned_work
            .preparing
    );
    host.session_delete(&caller, delete(&target, true)).unwrap();
    deleted(&host, &caller, &target).await;
    assert!(seen.lock().unwrap().is_empty());
    assert_eq!(resources.release.available_permits(), 0);
    assert!(!path(dir.path(), &target).exists());
}

#[tokio::test]
async fn committed_metadata_updates_persist_when_subsequent_delete_fails() {
    let (dir, host, connection) = fixture().await;
    let caller = connection.caller();
    let (agent, target, _) = create(&host, &caller, StorageMode::Persistent).await;
    let updated = host
        .agent_update(
            &caller,
            AgentUpdateRequest {
                target: agent.clone(),
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: 0,
                changes: AgentUpdateChanges {
                    name: Some("updated before delete".into()),
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(
        updated.result,
        MetadataUpdateResult::Committed { config_revision: 1 }
    );
    let artifact = path(dir.path(), &target).join("independent");
    std::fs::write(&artifact, b"keep").unwrap();
    let update = host
        .session_update(
            &caller,
            SessionUpdateRequest {
                binding: BindingExpectation::Current {},
                target: target.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: 0,
                changes: SessionUpdateChanges {
                    reset_remote: false,
                    title: NullablePatch::Set("accepted before close".into()),
                    config: Default::default(),
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(
        update.result,
        MetadataUpdateResult::Committed { config_revision: 1 }
    );
    host.session_delete(&caller, delete(&target, true)).unwrap();
    until(|| {
        host.session_state(&caller, &SessionTarget::from(&target))
            .unwrap()
            .data
            .deletion
            .is_some_and(|d| matches!(d.data, DataDeletion::Failed { .. }))
    })
    .await;
    let saved: SessionRecord = serde_json::from_slice(
        &std::fs::read(path(dir.path(), &target).join("session.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(saved.data.title.as_deref(), Some("accepted before close"));
    assert!(saved.data.closed.is_some());
    assert_eq!(saved.data.config_revision, 1);
    assert_eq!(std::fs::read(&artifact).unwrap(), b"keep");
}
