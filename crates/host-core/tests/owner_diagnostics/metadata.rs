//! Actual Agent metadata writes, owned waits and explicit reconciliation.
use super::support::*;
use minicore_host_core::storage::AgentRecord;
use minicore_host_core::*;
use minicore_host_protocol::*;
use std::{path::Path, sync::Arc, time::Duration};
use tracing::instrument::WithSubscriber;

fn update(target: AgentRef, operation_id: OperationId) -> AgentUpdateRequest {
    AgentUpdateRequest {
        target,
        operation_id,
        expected_config_revision: 0,
        changes: AgentUpdateChanges {
            name: Some("private updated Agent name".into()),
            ..Default::default()
        },
    }
}
fn read_agent(path: &Path, agent: &AgentRef) -> AgentRecord {
    serde_json::from_slice(
        &std::fs::read(
            path.join("agents")
                .join(format!("{}.json", agent.agent_id.as_str())),
        )
        .unwrap(),
    )
    .unwrap()
}
fn saved_name(record: AgentRecord) -> String {
    match record.data.configuration {
        minicore_host_core::storage::AgentConfiguration::Inline { name, .. } => name,
        _ => panic!("dynamic Agent expected"),
    }
}
async fn create(host: &Arc<Host>, caller: &CallerContext) -> (AgentRef, SessionRef) {
    let result = host
        .create_agent_async(caller, request(StorageMode::Persistent))
        .await
        .unwrap();
    let agent = AgentRef {
        host_id: result.host_id,
        agent_id: result.agent_id.unwrap(),
    };
    let session = SessionRef {
        agent_id: agent.agent_id.clone(),
        session_id: result.session_id.unwrap(),
    };
    (agent, session)
}

#[tokio::test]
async fn failed_record_save_retains_original_operation_and_revision() {
    let (file, dispatch, guard) = logging();
    let directory = tempfile::tempdir().unwrap();
    let (agent, operation, fault) = async {
        let host = Host::open_persistent(directory.path(), settings(), resources())
            .await
            .unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let (agent, _) = create(&host, &caller).await;
        let path = directory
            .path()
            .join("agents")
            .join(format!("{}.json", agent.agent_id));
        // A real directory at the record file path rejects the production store read/write.
        std::fs::rename(path.clone(), directory.path().join("original-agent.json")).unwrap();
        std::fs::create_dir(path.clone()).unwrap();
        let operation = OperationId::new().unwrap();
        let fault = host
            .agent_update(&caller, update(agent.clone(), operation.clone()))
            .await
            .unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::HostStorageUnavailable));
        let info = host.agent_info(&caller, &agent).unwrap();
        assert_eq!(info.name, "private Agent name");
        assert_eq!(info.config_revision, 0);
        (agent, operation, fault)
    }
    .with_subscriber(dispatch)
    .await;
    let rows = records(&file, guard);
    assert!(
        !rows
            .iter()
            .any(|row| row.to_string().contains("private updated Agent name"))
    );
    let correlated: Vec<_> = rows
        .iter()
        .filter(|row| row["operation_id"] == operation.as_str())
        .collect();
    let errors: Vec<_> = correlated
        .iter()
        .filter(|row| row["level"] == "ERROR")
        .collect();
    assert_eq!(errors.len(), 1, "{rows:?}");
    let failed = errors[0];
    assert_eq!(failed["event"], "agent.metadata_save_failed");
    assert_eq!(failed["fault_code"], fault.code());
    assert_eq!(failed["fault_type"], fault.type_name());
    assert!(failed.get("diagnostic_id").is_none());
    assert_eq!(failed["attributes"]["phase"], "failed");
    assert_eq!(failed["attributes"]["config_revision"], 0);
    assert!(failed["attributes"].get("persistence").is_none());
    for row in correlated {
        assert_eq!(row["host_id"], agent.host_id.as_str());
        assert_eq!(row["agent_id"], agent.agent_id.as_str());
        assert_eq!(row["attributes"]["mode"], "persistent");
        assert!(row.get("session_id").is_none());
    }
}

#[tokio::test]
async fn default_clear_failure_has_one_agent_error_with_original_close_operation() {
    let (file, dispatch, guard) = logging();
    let directory = tempfile::tempdir().unwrap();
    let (operation, session, fault) = async {
        let host = Host::open_persistent(directory.path(), settings(), resources())
            .await
            .unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let (agent, session) = create(&host, &caller).await;
        let path = directory
            .path()
            .join("agents")
            .join(format!("{}.json", agent.agent_id));
        std::fs::rename(path.clone(), directory.path().join("original-agent.json")).unwrap();
        std::fs::create_dir(path.clone()).unwrap();
        let operation = OperationId::new().unwrap();
        host.session_close(
            &caller,
            SessionCloseRequest {
                target: session.clone(),
                operation_id: operation.clone(),
            },
        )
        .unwrap();
        host.shutdown(
            &caller,
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Force,
            },
        )
        .unwrap();
        let fault = until(|| host.info(&caller).unwrap().shutdown_fault).await;
        assert_eq!(fault.kind(), Some(FaultKind::HostStorageUnavailable));
        assert_eq!(
            host.session_state(&caller, &session)
                .unwrap()
                .data
                .lifecycle,
            SessionLifecycle::Closing
        );
        (operation, session, fault)
    }
    .with_subscriber(dispatch)
    .await;
    let rows = records(&file, guard);
    let errors: Vec<_> = rows.iter().filter(|row| row["level"] == "ERROR").collect();
    assert_eq!(errors.len(), 1, "{rows:?}");
    assert_eq!(errors[0]["event"], "agent.metadata_save_failed");
    assert_eq!(errors[0]["scope"], "AGENT");
    assert_eq!(errors[0]["operation_id"], operation.as_str());
    assert_eq!(errors[0]["session_id"], session.session_id.as_str());
    assert_eq!(errors[0]["fault_code"], fault.code());
}

#[tokio::test]
async fn uninstalled_or_closed_logging_does_not_change_confirmed_metadata() {
    for closed in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let dispatch = if closed {
            let (_file, dispatch, guard) = logging();
            assert_eq!(
                guard.shutdown(Duration::from_secs(2)),
                minicore_host_runtime::diagnostics::ShutdownOutcome::Flushed
            );
            dispatch
        } else {
            tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default())
        };
        async {
            let host = Host::open_persistent(directory.path(), settings(), resources())
                .await
                .unwrap();
            let connection = host.connect().unwrap();
            let caller = connection.caller();
            let (agent, _) = create(&host, &caller).await;
            let receipt = host
                .agent_update(&caller, update(agent.clone(), OperationId::new().unwrap()))
                .await
                .unwrap();
            assert_eq!(
                receipt.result,
                MetadataUpdateResult::Committed { config_revision: 1 }
            );
            assert_eq!(host.agent_info(&caller, &agent).unwrap().config_revision, 1);
            assert_eq!(
                saved_name(read_agent(directory.path(), &agent)),
                "private updated Agent name"
            );
            shutdown(&host, &caller).await;
        }
        .with_subscriber(dispatch)
        .await;
    }
}

#[tokio::test]
async fn unavailable_metadata_resource_is_one_warning_without_a_save_or_new_revision() {
    let (file, dispatch, guard) = logging();
    let (agent, operation, fault, committed) = async {
        let host = Host::memory(resources()).unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let created = host
            .create_agent_async(&caller, request(StorageMode::Memory))
            .await
            .unwrap();
        let agent = AgentRef {
            host_id: created.host_id,
            agent_id: created.agent_id.unwrap(),
        };
        let before = host.agent_info(&caller, &agent).unwrap();
        let mut candidate = before.config.session_defaults.clone();
        candidate.model = "missing/model".parse().unwrap();
        let operation = OperationId::new().unwrap();
        let fault = host
            .agent_update(
                &caller,
                AgentUpdateRequest {
                    target: agent.clone(),
                    operation_id: operation.clone(),
                    expected_config_revision: 0,
                    changes: AgentUpdateChanges {
                        config: AgentConfigPatch {
                            session_defaults: Some(candidate),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                },
            )
            .await
            .unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::SessionResourceMissing));
        let after = host.agent_info(&caller, &agent).unwrap();
        assert_eq!(after.config, before.config);
        assert_eq!(after.config_revision, before.config_revision);
        let committed = OperationId::new().unwrap();
        let receipt = host
            .agent_update(&caller, update(agent.clone(), committed.clone()))
            .await
            .unwrap();
        assert_eq!(
            receipt.result,
            MetadataUpdateResult::Committed { config_revision: 1 }
        );
        shutdown(&host, &caller).await;
        (agent, operation, fault, committed)
    }
    .with_subscriber(dispatch)
    .await;
    let rows = records(&file, guard);
    let matching: Vec<_> = rows
        .iter()
        .filter(|row| row["operation_id"] == operation.as_str())
        .collect();
    assert_eq!(matching.len(), 1, "{rows:?}");
    let row = matching[0];
    assert_eq!(row["level"], "WARN");
    assert_eq!(row["event"], "agent.resources_refused");
    assert_eq!(row["agent_id"], agent.agent_id.as_str());
    assert_eq!(row["attributes"]["mode"], "memory");
    assert_eq!(row["attributes"]["phase"], "resources");
    assert_eq!(row["fault_code"], fault.code());
    assert_eq!(row["fault_type"], fault.type_name());
    assert_eq!(row["diagnostic_id"], "original-resource-diagnostic");
    assert!(!rows.iter().any(|row| row["level"] == "ERROR"));
    let committed: Vec<_> = rows
        .iter()
        .filter(|row| row["operation_id"] == committed.as_str())
        .collect();
    assert_eq!(committed.len(), 1);
    assert_eq!(committed[0]["event"], "agent.metadata_committed");
    assert_eq!(committed[0]["attributes"]["mode"], "memory");
    assert_eq!(committed[0]["attributes"]["config_revision"], 1);
    assert_eq!(committed[0]["attributes"]["persistence"], "not_applicable");
}

#[tokio::test]
async fn session_and_agent_delete_keep_original_operation_on_default_save_failure() {
    for cascade in [false, true] {
        let (file, dispatch, guard) = logging();
        let directory = tempfile::tempdir().unwrap();
        let (operation, session, fault) = async {
            let host = Host::open_persistent(directory.path(), settings(), resources())
                .await
                .unwrap();
            let connection = host.connect().unwrap();
            let caller = connection.caller();
            let (agent, session) = create(&host, &caller).await;
            let path = directory
                .path()
                .join("agents")
                .join(format!("{}.json", agent.agent_id));
            std::fs::rename(path.clone(), directory.path().join("original-agent.json")).unwrap();
            std::fs::create_dir(path.clone()).unwrap();
            let operation = OperationId::new().unwrap();
            if cascade {
                host.agent_delete(
                    &caller,
                    AgentDeleteRequest {
                        target: agent.clone(),
                        operation_id: operation.clone(),
                        scope: AgentDeleteScope::Sessions {
                            session_ids: vec![session.session_id.clone()],
                            close: true,
                        },
                    },
                )
                .unwrap();
            } else {
                host.session_delete(
                    &caller,
                    SessionDeleteRequest {
                        target: session.clone(),
                        operation_id: operation.clone(),
                        close: true,
                    },
                )
                .unwrap();
            }
            let fault = until(|| {
                if cascade {
                    host.agent_info(&caller, &agent)
                        .unwrap()
                        .deletion
                        .and_then(|deletion| match deletion.data {
                            DataDeletion::Failed { error } => Some(error),
                            _ => None,
                        })
                } else {
                    host.session_state(&caller, &session)
                        .unwrap()
                        .data
                        .deletion
                        .and_then(|deletion| match deletion.data {
                            DataDeletion::Failed { error } => Some(error),
                            _ => None,
                        })
                }
            })
            .await;
            assert_eq!(fault.kind(), Some(FaultKind::HostStorageUnavailable));
            assert_eq!(
                host.session_state(&caller, &session)
                    .unwrap()
                    .data
                    .lifecycle,
                SessionLifecycle::Closing
            );
            assert!(
                directory
                    .path()
                    .join("sessions")
                    .join(session.session_id.as_str())
                    .join("session.json")
                    .exists()
            );
            // This failed deletion retains its real partial state. No automatic
            // reconcile or shutdown retry is added merely to finish the fixture.
            (operation, session, fault)
        }
        .with_subscriber(dispatch)
        .await;
        let rows = records(&file, guard);
        let errors: Vec<_> = rows.iter().filter(|row| row["level"] == "ERROR").collect();
        assert_eq!(errors.len(), 1, "{rows:?}");
        assert_eq!(errors[0]["event"], "agent.metadata_save_failed");
        assert_eq!(errors[0]["operation_id"], operation.as_str());
        assert_eq!(errors[0]["session_id"], session.session_id.as_str());
        assert_eq!(errors[0]["fault_code"], fault.code());
        assert!(
            !rows
                .iter()
                .any(|row| row["event"] == "agent.metadata_committed")
        );
    }
}
