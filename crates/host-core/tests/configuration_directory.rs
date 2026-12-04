//! Actual directory files, native owners and persistence. The model is an
//! explicitly scripted fixture; no provider, UI or external service is exercised.
#[path = "../../../tests/support/session_update.rs"]
mod session_update;
use futures_util::stream;
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{
        Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelRequest,
        ModelStartFuture, ModelStream, ReasoningPreference as RuntimeReasoning,
    },
    prompt::DefaultPromptProvider,
    tools::ToolSet,
};
use serde_json::json;
use session_update::commit_session_config;
use std::{
    collections::BTreeSet,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

struct FixtureModel {
    descriptor: ModelDescriptor,
    calls: Arc<AtomicUsize>,
}
impl Model for FixtureModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn start<'a>(&'a self, _: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(Box::pin(stream::iter([
                Ok(ModelEvent::text_delta("directory fixture result")),
                Ok(ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                }),
            ])) as ModelStream)
        })
    }
}
struct FixtureResources {
    model: Arc<dyn Model>,
}
impl ResourceResolver for FixtureResources {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        if config.model.as_str() == "test/model" {
            Ok(())
        } else {
            Err(Fault::new(
                FaultKind::SessionResourceMissing,
                "fixture model missing",
            ))
        }
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            self.validate(config)?;
            Ok(BoundResources {
                execution: ExecutionConfig::new(
                    self.model.clone(),
                    RuntimeReasoning::Auto,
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
struct FixturePreparer {
    resources: Arc<dyn ResourceResolver>,
    gate: Mutex<Option<Arc<PreparationGate>>>,
}
struct PreparationGate {
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}
impl HostConfigurationPreparer for FixturePreparer {
    fn prepare(&self, config: HostConfig) -> HostConfigurationFuture<'_> {
        let gate = self.gate.lock().unwrap().take();
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.entered.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
            }
            let key = config
                .remote
                .access_key_env
                .as_ref()
                .map(|name| format!("fixture-key-{name}"));
            PreparedHostConfiguration::new(config, self.resources.clone(), vec![], key)
        })
    }
}
struct Fixture {
    _root: tempfile::TempDir,
    config: PathBuf,
    data: PathBuf,
    preparer: Arc<FixturePreparer>,
    calls: Arc<AtomicUsize>,
}
impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("config");
        let data = root.path().join("data");
        std::fs::create_dir_all(config.join("roles")).unwrap();
        std::fs::create_dir_all(config.join("agents")).unwrap();
        std::fs::write(
            config.join("roles/writer.json"),
            serde_json::to_vec(&Role {
                name: "Role display name".into(),
                description: "fixture".into(),
                instructions: "role text".into(),
            })
            .unwrap(),
        )
        .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let resources = Arc::new(FixtureResources {
            model: Arc::new(FixtureModel {
                descriptor: ModelDescriptor::new(
                    "test/model".parse().unwrap(),
                    128_000,
                    BTreeSet::from([RuntimeReasoning::Auto]),
                    true,
                )
                .unwrap(),
                calls: calls.clone(),
            }),
        });
        let fixture = Self {
            _root: root,
            config,
            data,
            preparer: Arc::new(FixturePreparer {
                resources,
                gate: Mutex::new(None),
            }),
            calls,
        };
        fixture.host(&HostConfig::default());
        fixture
    }
    fn host(&self, config: &HostConfig) {
        let mut value = serde_json::to_value(config).unwrap();
        value.as_object_mut().unwrap().remove("prompts");
        std::fs::write(
            self.config.join("host.json"),
            serde_json::to_vec(&value).unwrap(),
        )
        .unwrap();
    }
    fn agent(&self, file: &str, key: &str, name: &str, instructions: &str) {
        let defaults = SessionDefaults {
            model: "test/model".parse().unwrap(),
            ..SessionDefaults::default()
        };
        std::fs::write(self.config.join("agents").join(file), serde_json::to_vec(&json!({
            "key":key,"name":name,"role":"writer","instructions":instructions,"session_defaults":defaults,
        })).unwrap()).unwrap();
    }
    async fn open(&self) -> Arc<Host> {
        Host::open_directory_configured(&self.data, &self.config, |config| async move {
            self.preparer
                .prepare(config)
                .await
                .map(|prepared| prepared.with_preparer(self.preparer.clone()))
        })
        .await
        .unwrap()
    }
}
fn operation() -> OperationId {
    OperationId::new().unwrap()
}
fn target(host: &Host, caller: &CallerContext, key: &str) -> AgentRef {
    host.agents(caller)
        .unwrap()
        .into_iter()
        .find_map(|agent| {
            let target = AgentRef {
                host_id: agent.host_id,
                agent_id: agent.id,
            };
            (host
                .agent_info(caller, &target)
                .unwrap()
                .configuration_source
                .as_ref()
                .is_some_and(|source| source.key == key))
            .then_some(target)
        })
        .unwrap()
}
fn default_session(host: &Host, caller: &CallerContext, target: &AgentRef) -> SessionRef {
    SessionRef {
        agent_id: target.agent_id.clone(),
        session_id: host
            .agent_info(caller, target)
            .unwrap()
            .default_session_id
            .unwrap(),
    }
}
async fn terminal(
    host: &Host,
    caller: &CallerContext,
    operation: &OperationId,
) -> HostReloadResult {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Receipt::HostReload(receipt) = host.receipt_get(caller, operation).unwrap()
                && !matches!(
                    receipt.result,
                    HostReloadResult::Preparing { .. } | HostReloadResult::Applying { .. }
                )
            {
                return receipt.result;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}
async fn reload(host: &Arc<Host>, caller: &CallerContext) -> HostReloadResult {
    let receipt = host
        .reload(
            caller,
            HostReloadRequest {
                operation_id: operation(),
                expected_revision: host.config_get(caller).unwrap().config_revision,
            },
        )
        .unwrap();
    terminal(host, caller, &receipt.operation_id).await
}
async fn stop(host: &Arc<Host>, caller: &CallerContext) {
    host.shutdown(
        caller,
        HostShutdownRequest {
            operation_id: operation(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while host.info(caller).unwrap().lifecycle != HostLifecycle::Stopped {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn directory_restart_preserves_identity_history_and_session_instructions() {
    let fixture = Fixture::new();
    fixture.agent(
        "one.json",
        "first",
        "same display name",
        "first instructions",
    );
    fixture.agent(
        "two.json",
        "second",
        "same display name",
        "second instructions",
    );
    std::fs::write(
        fixture.config.join("tui.json"),
        "invalid frontend JSON ignored by Host",
    )
    .unwrap();
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let old_host = host.info(&caller).unwrap();
    let agent = target(&host, &caller, "first");
    let session = default_session(&host, &caller, &agent);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    assert_eq!(host.agents(&caller).unwrap().len(), 2);
    host.send(
        &caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: "preserve this history".into(),
                in_reply_to: None,
            },
            session.clone(),
        ),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(turn) = host.turns(&caller, &session).unwrap().last() {
                let result = host.wait_turn(&caller, &session, &turn.id).await.unwrap();
                assert_eq!(result.info.persistence, PersistenceState::Persisted);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let history_path = fixture
        .data
        .join("sessions")
        .join(session.session_id.as_str())
        .join("history.jsonl");
    stop(&host, &caller).await;
    drop(connection);
    drop(host);
    let history = std::fs::read(&history_path).unwrap();
    std::fs::rename(
        fixture.config.join("agents/one.json"),
        fixture.config.join("agents/renamed.json"),
    )
    .unwrap();
    fixture.agent(
        "renamed.json",
        "first",
        "renamed display name",
        "new instructions",
    );
    fixture.host(&HostConfig {
        name: "from files on restart".into(),
        logging: LogSettings {
            level: LogLevel::Debug,
            ..LogSettings::default()
        },
        ..HostConfig::default()
    });
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(host.info(&caller).unwrap().host_id, old_host.host_id);
    assert_ne!(
        host.info(&caller).unwrap().host_incarnation,
        old_host.host_incarnation
    );
    assert_eq!(
        host.config_get(&caller).unwrap().config.name,
        "from files on restart"
    );
    assert_eq!(target(&host, &caller, "first"), agent);
    assert_eq!(default_session(&host, &caller, &agent), session);
    assert_eq!(
        host.agent_info(&caller, &agent)
            .unwrap()
            .config
            .instructions,
        "new instructions"
    );
    assert_eq!(
        host.session_info(&caller, &session)
            .unwrap()
            .config
            .instructions,
        "first instructions"
    );
    let created = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: operation(),
                target: agent.clone(),
                mode: None,
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let new_session = SessionRef {
        agent_id: agent.agent_id,
        session_id: created.session_id.unwrap(),
    };
    assert_eq!(
        host.session_info(&caller, &new_session)
            .unwrap()
            .config
            .instructions,
        "new instructions"
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    stop(&host, &caller).await;
    drop(connection);
    drop(host);
    assert_eq!(std::fs::read(&history_path).unwrap(), history);
}

#[tokio::test]
async fn file_sources_are_required_and_explicit_deletion_preserves_dynamic_agents() {
    let fixture = Fixture::new();
    fixture.agent("writer.json", "writer", "Writer", "file instructions");
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let agent = target(&host, &caller, "writer");
    let session = default_session(&host, &caller, &agent);
    assert_eq!(
        host.update_agent_async(
            &caller,
            &agent,
            0,
            &AgentConfigPatch {
                instructions: Some("RPC overwrite".into()),
                ..Default::default()
            }
        )
        .await
        .unwrap_err()
        .kind(),
        Some(FaultKind::AgentConfigConflict)
    );
    assert_eq!(
        host.agent_delete(
            &caller,
            &agent,
            AgentDeleteRequest {
                operation_id: operation(),
                scope: AgentDeleteScope::default(),
            }
        )
        .unwrap_err()
        .kind(),
        Some(FaultKind::AgentDeleteInvalid)
    );
    commit_session_config(
        &host,
        &caller,
        &session,
        0,
        &SessionConfigPatch {
            instructions: Some("Session override".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let copied = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: operation(),
                name: "dynamic copy".into(),
                mode: StorageMode::Persistent,
                config: host.agent_info(&caller, &agent).unwrap().config,
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let copy = AgentRef {
        host_id: agent.host_id.clone(),
        agent_id: copied.agent_id.unwrap(),
    };
    assert!(
        host.agent_info(&caller, &copy)
            .unwrap()
            .configuration_source
            .is_none()
    );
    let paths = [
        fixture.data.join("host.json"),
        fixture
            .data
            .join("agents")
            .join(format!("{}.json", agent.agent_id)),
        fixture
            .data
            .join("sessions")
            .join(session.session_id.as_str())
            .join("session.json"),
    ];
    let before: Vec<_> = paths
        .iter()
        .map(|path| std::fs::read(path).unwrap())
        .collect();
    let original = host.agent_info(&caller, &agent).unwrap();
    std::fs::remove_file(fixture.config.join("agents/writer.json")).unwrap();
    assert!(matches!(
        reload(&host, &caller).await,
        HostReloadResult::Failed { .. }
    ));
    let actual = host.agent_info(&caller, &agent).unwrap();
    assert_eq!(actual.config, original.config);
    assert_eq!(actual.config_revision, original.config_revision);
    assert_eq!(
        actual.configuration_source,
        Some(AgentConfigurationSource {
            key: "writer".into()
        })
    );
    for (path, bytes) in paths.iter().zip(&before) {
        assert_eq!(&std::fs::read(path).unwrap(), bytes);
    }
    stop(&host, &caller).await;
    drop(connection);
    drop(host);
    let result = Host::open_directory_configured(&fixture.data, &fixture.config, |config| async {
        fixture.preparer.prepare(config).await
    })
    .await;
    assert!(matches!(result, Err(ref fault) if fault.to_string().contains("writer")));
    for (path, bytes) in paths.iter().zip(&before) {
        assert_eq!(&std::fs::read(path).unwrap(), bytes);
    }

    // Restoring the declaration with the same key restores its association,
    // never by guessing a default from the independent Session override.
    fixture.agent("renamed.json", "writer", "Returned writer", "new defaults");
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(target(&host, &caller, "writer"), agent);
    assert_eq!(default_session(&host, &caller, &agent), session);
    assert_eq!(
        host.session_info(&caller, &session)
            .unwrap()
            .config
            .instructions,
        "Session override"
    );
    assert_eq!(
        host.agent_info(&caller, &agent)
            .unwrap()
            .config
            .instructions,
        "new defaults"
    );
    assert!(
        host.agent_info(&caller, &copy)
            .unwrap()
            .configuration_source
            .is_none()
    );
    std::fs::remove_file(fixture.config.join("agents/renamed.json")).unwrap();
    host.agent_delete(
        &caller,
        &agent,
        AgentDeleteRequest {
            operation_id: operation(),
            scope: AgentDeleteScope::Sessions {
                session_ids: vec![session.session_id.clone()],
                close: true,
            },
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while host
            .agents(&caller)
            .unwrap()
            .iter()
            .any(|item| item.id == agent.agent_id)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        reload(&host, &caller).await,
        HostReloadResult::Applied { .. }
    ));
    assert_eq!(host.agents(&caller).unwrap().len(), 1);
    assert!(host.agent_info(&caller, &copy).is_ok());
    stop(&host, &caller).await;
}

#[tokio::test]
async fn complete_validation_and_restart_stop_before_any_agent_change() {
    let fixture = Fixture::new();
    fixture.agent("writer.json", "writer", "Before", "old");
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let agent = target(&host, &caller, "writer");
    fixture.agent("writer.json", "writer", "After", "new");
    fixture.host(&HostConfig {
        name: "must wait".into(),
        ..HostConfig::default()
    });
    std::fs::write(fixture.config.join("agents/broken.json"), "{ broken").unwrap();
    assert!(matches!(
        reload(&host, &caller).await,
        HostReloadResult::Failed {
            config_revision: 0,
            ..
        }
    ));
    assert_eq!(host.agent_info(&caller, &agent).unwrap().name, "Before");
    std::fs::remove_file(fixture.config.join("agents/broken.json")).unwrap();
    let path = fixture.config.join("agents/writer.json");
    let valid = std::fs::read(&path).unwrap();
    let mut invalid: serde_json::Value = serde_json::from_slice(&valid).unwrap();
    invalid["session_defaults"]["model"] = json!("missing/model");
    std::fs::write(&path, serde_json::to_vec(&invalid).unwrap()).unwrap();
    assert!(matches!(
        reload(&host, &caller).await,
        HostReloadResult::Failed {
            config_revision: 0,
            ..
        }
    ));
    std::fs::write(&path, valid).unwrap();
    fixture.host(&HostConfig {
        name: "must wait".into(),
        logging: LogSettings {
            level: LogLevel::Debug,
            ..LogSettings::default()
        },
        ..HostConfig::default()
    });
    assert!(matches!(
        reload(&host, &caller).await,
        HostReloadResult::RestartRequired {
            config_revision: 0,
            ..
        }
    ));
    assert_eq!(
        host.config_get(&caller).unwrap().config,
        HostConfig::default()
    );
    assert_eq!(host.agent_info(&caller, &agent).unwrap().name, "Before");
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    stop(&host, &caller).await;
}

#[tokio::test]
async fn real_agent_save_failure_reports_partial_host_and_sibling_commits() {
    let fixture = Fixture::new();
    fixture.agent("a.json", "a", "A", "old");
    fixture.agent("b.json", "b", "B", "old");
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let a = target(&host, &caller, "a");
    let b = target(&host, &caller, "b");
    fixture.agent("a.json", "a", "A updated", "new");
    fixture.agent("b.json", "b", "B unsaved", "new");
    fixture.host(&HostConfig {
        name: "Host committed".into(),
        ..HostConfig::default()
    });
    let broken = fixture
        .data
        .join("agents")
        .join(format!("{}.json", b.agent_id.as_str()));
    std::fs::rename(&broken, broken.with_extension("saved")).unwrap();
    std::fs::create_dir(&broken).unwrap();
    let result = reload(&host, &caller).await;
    let HostReloadResult::PartiallyApplied {
        config_revision,
        agents,
        session_error,
    } = result
    else {
        panic!("expected real partial result")
    };
    assert_eq!(config_revision, 1);
    assert_eq!(session_error, None);
    assert!(matches!(&agents[0], AgentConfigurationResult::Updated { key, .. } if key == "a"));
    assert!(
        matches!(&agents[1], AgentConfigurationResult::Failed { key, agent_id: Some(id), .. } if key == "b" && id == &b.agent_id)
    );
    assert_eq!(
        host.config_get(&caller).unwrap().config.name,
        "Host committed"
    );
    assert_eq!(host.agent_info(&caller, &a).unwrap().name, "A updated");
    assert_eq!(host.agent_info(&caller, &b).unwrap().name, "B");
    // Repair only the deliberately injected test obstruction, then use the
    // explicit existing reconciliation entry for that exact pending save.
    std::fs::remove_dir(&broken).unwrap();
    std::fs::rename(broken.with_extension("saved"), &broken).unwrap();
    host.reconcile_agent_record(&caller, &b).await.unwrap();
    stop(&host, &caller).await;
}

#[tokio::test]
async fn reload_reports_session_model_save_failure_at_the_published_host_revision() {
    let fixture = Fixture::new();
    fixture.agent("main.json", "main", "Main", "instructions");
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let session = default_session(&host, &caller, &target(&host, &caller, "main"));
    let path = fixture.config.join("host.json");
    let mut config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    config["providers"] = json!({"fixture": {
        "baseurl": "https://example.invalid/v1", "api": "responses", "api_key": "$TEST_KEY"
    }});
    config["models"] = json!([{
        "name": "fixture/fallback", "provider": "fixture", "model": "fallback",
        "context_window": 128000, "reasoning": ["auto"], "supports_tools": true
    }]);
    std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    let record = fixture
        .data
        .join("sessions")
        .join(session.session_id.as_str())
        .join("session.json");
    let backup = record.with_extension("backup");
    std::fs::rename(&record, &backup).unwrap();
    std::fs::create_dir(&record).unwrap();

    let HostReloadResult::PartiallyApplied {
        config_revision,
        agents,
        session_error: Some(error),
    } = reload(&host, &caller).await
    else {
        panic!("expected the actual Session save fault");
    };
    assert_eq!(config_revision, 1);
    assert!(
        matches!(&agents[..], [AgentConfigurationResult::Unchanged { key, .. }] if key == "main")
    );
    assert_eq!(error.kind(), Some(FaultKind::SessionHistoryWriteFailed));
    assert_eq!(
        host.config_get(&caller).unwrap().config_revision,
        config_revision
    );
    assert_eq!(
        host.session_info(&caller, &session)
            .unwrap()
            .config
            .model
            .as_str(),
        "test/model"
    );

    std::fs::remove_dir(&record).unwrap();
    std::fs::rename(&backup, &record).unwrap();
    let repaired = host
        .reconcile_session_record(&caller, &session)
        .await
        .unwrap();
    assert_eq!(repaired.config.model.as_str(), "fixture/fallback");
    stop(&host, &caller).await;
}

#[tokio::test]
async fn key_rotation_does_not_cancel_new_configured_agent_creation() {
    let fixture = Fixture::new();
    fixture.host(&HostConfig {
        remote: RemoteSettings {
            access_key_env: Some("OLD".into()),
            listen: None,
        },
        ..HostConfig::default()
    });
    let host = fixture.open().await;
    let old = host.connect_network("fixture-key-OLD").unwrap();
    let observer = host.connect().unwrap();
    fixture.agent(
        "new.json",
        "new",
        "Created after rotation",
        "new instructions",
    );
    fixture.host(&HostConfig {
        remote: RemoteSettings {
            access_key_env: Some("NEW".into()),
            listen: None,
        },
        ..HostConfig::default()
    });
    let accepted = host
        .reload(
            &old.caller(),
            HostReloadRequest {
                operation_id: operation(),
                expected_revision: 0,
            },
        )
        .unwrap();
    let result = terminal(&host, &observer.caller(), &accepted.operation_id).await;
    let HostReloadResult::Applied { agents, .. } = result else {
        panic!("expected applied directory")
    };
    assert!(
        matches!(&agents[0], AgentConfigurationResult::Created { receipt, .. } if receipt.result.steps.session.succeeded() && receipt.message_id.is_none() && receipt.operation_id != accepted.operation_id)
    );
    assert!(host.info(&old.caller()).is_err());
    let new = host.connect_network("fixture-key-NEW").unwrap();
    let agent = target(&host, &new.caller(), "new");
    assert!(
        host.agent_info(&new.caller(), &agent)
            .unwrap()
            .configuration_source
            .is_some()
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    stop(&host, &new.caller()).await;
}

#[tokio::test]
async fn accepted_directory_work_finishes_existing_and_new_agents_during_shutdown() {
    for strategy in [HostShutdownStrategy::Graceful, HostShutdownStrategy::Force] {
        let fixture = Fixture::new();
        fixture.agent("existing.json", "existing", "Before", "old");
        let host = fixture.open().await;
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let existing = target(&host, &caller, "existing");
        fixture.agent("existing.json", "existing", "After", "new");
        fixture.agent("new.json", "new", "Created while stopping", "new");
        let gate = Arc::new(PreparationGate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        });
        *fixture.preparer.gate.lock().unwrap() = Some(gate.clone());
        let accepted = host
            .reload(
                &caller,
                HostReloadRequest {
                    operation_id: operation(),
                    expected_revision: 0,
                },
            )
            .unwrap();
        gate.entered.acquire().await.unwrap().forget();
        host.shutdown(
            &caller,
            HostShutdownRequest {
                operation_id: operation(),
                strategy,
            },
        )
        .unwrap();
        assert!(minicore_host_storage::DataRoot::acquire(&fixture.data).is_err());
        let ordinary = host
            .create_agent_async(
                &caller,
                AgentCreate {
                    operation_id: operation(),
                    name: "too late".into(),
                    mode: StorageMode::Memory,
                    config: host.agent_info(&caller, &existing).unwrap().config,
                    default_session: None,
                    initial_message: None,
                },
            )
            .await;
        assert_eq!(
            ordinary.unwrap_err().kind(),
            Some(FaultKind::HostLifecycleUnavailable)
        );
        gate.release.add_permits(1);
        let result = terminal(&host, &caller, &accepted.operation_id).await;
        let HostReloadResult::Applied { agents, .. } = result else {
            panic!("accepted directory work must finish through shutdown")
        };
        assert!(matches!(
            &agents[0],
            AgentConfigurationResult::Updated { .. }
        ));
        assert!(
            matches!(&agents[1], AgentConfigurationResult::Created { receipt, .. } if receipt.result.steps.session.succeeded())
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            while host.info(&caller).unwrap().lifecycle != HostLifecycle::Stopped {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
        drop(connection);
        drop(host);
        let reopened = fixture.open().await;
        let connection = reopened.connect().unwrap();
        let caller = connection.caller();
        assert_eq!(target(&reopened, &caller, "existing"), existing);
        assert_eq!(
            reopened.agent_info(&caller, &existing).unwrap().name,
            "After"
        );
        let created = target(&reopened, &caller, "new");
        default_session(&reopened, &caller, &created);
        assert_eq!(reopened.agents(&caller).unwrap().len(), 2);
        stop(&reopened, &caller).await;
    }
}

#[tokio::test]
async fn reference_only_restart_ignores_json_formatting_and_role_changes_only_new_sessions() {
    let fixture = Fixture::new();
    fixture.agent(
        "one.json",
        "first",
        "private Agent display",
        "private Agent instructions",
    );
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let agent = target(&host, &caller, "first");
    let session = default_session(&host, &caller, &agent);
    let initial_host = host.config_get(&caller).unwrap();
    let initial_agent = host.agent_info(&caller, &agent).unwrap();
    let host_path = fixture.data.join("host.json");
    let agent_path = fixture
        .data
        .join("agents")
        .join(format!("{}.json", agent.agent_id));
    let host_record: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&host_path).unwrap()).unwrap();
    let agent_record: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&agent_path).unwrap()).unwrap();
    assert_eq!(host_record["schema_version"], 3);
    assert_eq!(host_record["data"]["configuration"]["source"], "file");
    assert!(host_record["data"]["configuration"].get("config").is_none());
    assert_eq!(agent_record["data"]["configuration"]["key"], "first");
    for text in [
        "private Agent display",
        "private Agent instructions",
        "role text",
        "test/model",
    ] {
        assert!(!agent_record.to_string().contains(text));
    }
    stop(&host, &caller).await;
    drop(connection);
    drop(host);
    // Re-encode as sorted JSON rather than the native struct's field order.
    for path in [
        fixture.config.join("host.json"),
        fixture.config.join("agents/one.json"),
        fixture.config.join("roles/writer.json"),
    ] {
        let value: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        std::fs::write(path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
    }
    let prompt_dir = fixture.config.join("prompt");
    std::fs::create_dir(&prompt_dir).unwrap();
    let prompt_path = prompt_dir.join("writer.md");
    std::fs::write(&prompt_path, "role text").unwrap();
    let role_path = fixture.config.join("roles/writer.json");
    let mut role: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&role_path).unwrap()).unwrap();
    role.as_object_mut().unwrap().remove("instructions");
    role["instructions_file"] = serde_json::json!("prompt/writer.md");
    std::fs::write(role_path, serde_json::to_vec(&role).unwrap()).unwrap();
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(target(&host, &caller, "first"), agent);
    assert_eq!(
        host.config_get(&caller).unwrap().config_revision,
        initial_host.config_revision
    );
    assert_eq!(
        host.agent_info(&caller, &agent).unwrap().config_revision,
        initial_agent.config_revision
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&std::fs::read(&agent_path).unwrap()).unwrap(),
        agent_record
    );
    stop(&host, &caller).await;
    drop(connection);
    drop(host);
    std::fs::write(prompt_path, "updated shared Role").unwrap();
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(
        host.agent_info(&caller, &agent).unwrap().config_revision,
        initial_agent.config_revision + 1
    );
    assert_eq!(
        host.session_info(&caller, &session)
            .unwrap()
            .config
            .role
            .instructions,
        "role text"
    );
    let created = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: operation(),
                target: agent.clone(),
                mode: None,
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let next = SessionRef {
        agent_id: agent.agent_id,
        session_id: created.session_id.unwrap(),
    };
    assert_eq!(
        host.session_info(&caller, &next)
            .unwrap()
            .config
            .role
            .instructions,
        "updated shared Role"
    );
    stop(&host, &caller).await;
}

#[tokio::test]
async fn constructors_reject_persisted_source_changes_without_rewriting_identity() {
    let fixture = Fixture::new();
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    stop(&host, &connection.caller()).await;
    drop(connection);
    drop(host);
    let path = fixture.data.join("host.json");
    let before = std::fs::read(&path).unwrap();
    assert!(
        Host::open_configured(&fixture.data, HostConfig::default(), |config| fixture
            .preparer
            .prepare(config))
        .await
        .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
    let inline_root = fixture._root.path().join("inline-data");
    let host = Host::open_configured(&inline_root, HostConfig::default(), |config| {
        fixture.preparer.prepare(config)
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    stop(&host, &connection.caller()).await;
    drop(connection);
    drop(host);
    let path = inline_root.join("host.json");
    let before = std::fs::read(&path).unwrap();
    assert!(
        Host::open_directory_configured(&inline_root, &fixture.config, |config| fixture
            .preparer
            .prepare(config))
        .await
        .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[tokio::test]
async fn stale_session_model_falls_back_to_default_on_reopen_while_valid_and_closed_sessions_stay_intact()
 {
    struct CatalogResources {
        configured: BTreeSet<ModelRef>,
        model: Arc<dyn Model>,
    }
    impl ResourceResolver for CatalogResources {
        fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
            if self.configured.contains(&config.model) {
                Ok(())
            } else {
                Err(Fault::new(
                    FaultKind::SessionResourceMissing,
                    format!("model {} is not configured", config.model),
                ))
            }
        }
        fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
            Box::pin(async move {
                self.validate(config)?;
                Ok(BoundResources {
                    execution: ExecutionConfig::new(
                        self.model.clone(),
                        RuntimeReasoning::Auto,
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

    let root = tempfile::tempdir().unwrap();
    let cfg_dir = root.path().join("config");
    let data_dir = root.path().join("data");
    std::fs::create_dir_all(cfg_dir.join("roles")).unwrap();
    std::fs::create_dir_all(cfg_dir.join("agents")).unwrap();
    std::fs::write(
        cfg_dir.join("roles/coding.json"),
        serde_json::to_string_pretty(&json!({
            "name": "Coding",
            "description": "Test role",
            "instructions": "test"
        }))
        .unwrap(),
    )
    .unwrap();

    let write_files =
        |default_model: Option<&str>, models: &[(&str, &str, &[&str])], agent_model: &str| {
            let model_entries: Vec<_> = models
                .iter()
                .map(|(name, provider, reasoning)| {
                    json!({
                        "name": name,
                        "provider": provider,
                        "model": name,
                        "context_window": 128000,
                        "reasoning": reasoning,
                        "supports_tools": true
                    })
                })
                .collect();
            let mut host_json = json!({
                "name": "Fallback Host",
                "providers": {
                    "resp": {
                        "baseurl": "https://example.invalid/v1",
                        "api": "responses",
                        "api_key": "$TEST_KEY"
                    },
                    "chat": {
                        "baseurl": "https://example.invalid/v1",
                        "api": "chat_completions",
                        "api_key": "$TEST_KEY"
                    }
                },
                "models": model_entries,
                "tools": [],
                "workspace_roots": [],
                "remote": { "listen": null, "access_key_env": null },
                "logging": { "level": "info", "output": { "kind": "stderr" } }
            });
            if let Some(dm) = default_model {
                host_json["default_model"] = json!(dm);
            }
            std::fs::write(
                cfg_dir.join("host.json"),
                serde_json::to_string_pretty(&host_json).unwrap(),
            )
            .unwrap();
            std::fs::write(
                cfg_dir.join("agents/main.json"),
                serde_json::to_string_pretty(&json!({
                    "key": "main",
                    "name": "Main",
                    "role": "coding",
                    "session_defaults": SessionDefaults {
                        model: agent_model.parse().unwrap(),
                        ..SessionDefaults::default()
                    }
                }))
                .unwrap(),
            )
            .unwrap();
        };

    let calls = Arc::new(AtomicUsize::new(0));
    let open_host = |calls: Arc<AtomicUsize>| {
        let data = data_dir.clone();
        let cfg = cfg_dir.clone();
        async move {
            Host::open_directory_configured(&data, &cfg, move |host_config| async move {
                let configured: BTreeSet<ModelRef> =
                    host_config.models.iter().map(|m| m.model.clone()).collect();
                let model: Arc<dyn Model> = Arc::new(FixtureModel {
                    descriptor: ModelDescriptor::new(
                        "chat/new-default".parse().unwrap(),
                        128_000,
                        BTreeSet::from([RuntimeReasoning::Auto, RuntimeReasoning::High]),
                        true,
                    )
                    .unwrap(),
                    calls,
                });
                let resources: Arc<dyn ResourceResolver> =
                    Arc::new(CatalogResources { configured, model });
                PreparedHostConfiguration::new(host_config, resources, vec![], None)
            })
            .await
            .unwrap()
        }
    };

    // Phase 1: old-model + kept-model both exist.
    write_files(
        Some("resp/old-model"),
        &[
            ("resp/old-model", "resp", &["auto", "ultra"]),
            ("resp/kept-model", "resp", &["auto", "high"]),
        ],
        "resp/old-model",
    );
    let host = open_host(calls.clone()).await;
    let conn = host.connect().unwrap();
    let caller = conn.caller();
    let agent = target(&host, &caller, "main");
    let stale_open = SessionRef {
        agent_id: agent.agent_id.clone(),
        session_id: host
            .agent_info(&caller, &agent)
            .unwrap()
            .default_session_id
            .unwrap(),
    };
    commit_session_config(
        &host,
        &caller,
        &stale_open,
        0,
        &SessionConfigPatch {
            reasoning: Some(ReasoningPreference::Ultra),
            web_search: Some(WebSearchMode::Live),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let kept_open = SessionRef {
        agent_id: agent.agent_id.clone(),
        session_id: host
            .create_session_async(
                &caller,
                SessionCreate {
                    operation_id: operation(),
                    target: agent.clone(),
                    mode: None,
                    overrides: Some(SessionOverrides(SessionConfigPatch {
                        model: Some("resp/kept-model".parse().unwrap()),
                        ..Default::default()
                    })),
                    initial_message: None,
                },
            )
            .await
            .unwrap()
            .session_id
            .unwrap(),
    };
    let closed_stale = SessionRef {
        agent_id: agent.agent_id.clone(),
        session_id: host
            .create_session_async(
                &caller,
                SessionCreate {
                    operation_id: operation(),
                    target: agent.clone(),
                    mode: None,
                    overrides: None,
                    initial_message: None,
                },
            )
            .await
            .unwrap()
            .session_id
            .unwrap(),
    };
    host.close_session(&caller, &closed_stale).unwrap();
    stop(&host, &caller).await;
    drop(conn);
    drop(host);

    // Phase 2: rename resp/old-model -> chat/new-default; keep resp/kept-model.
    write_files(
        Some("chat/new-default"),
        &[
            ("resp/kept-model", "resp", &["auto", "high"]),
            ("chat/new-default", "chat", &["auto", "high"]),
        ],
        "chat/new-default",
    );
    let host = open_host(calls.clone()).await;
    let conn = host.connect().unwrap();
    let caller = conn.caller();

    // Stale open session automatically fell back to chat/new-default, downgraded
    // unsupported Ultra reasoning -> Auto, and cleared web_search for ChatCompletions.
    let stale_info = host.session_info(&caller, &stale_open).unwrap();
    assert_eq!(stale_info.config.model.as_str(), "chat/new-default");
    assert_eq!(stale_info.config.reasoning, ReasoningPreference::Auto);
    assert_eq!(stale_info.config.web_search, None);

    // Valid open session kept its original model untouched.
    let kept_info = host.session_info(&caller, &kept_open).unwrap();
    assert_eq!(kept_info.config.model.as_str(), "resp/kept-model");

    // Closed historical session was NOT rewritten.
    let closed_info = host.session_info(&caller, &closed_stale).unwrap();
    assert_eq!(closed_info.config.model.as_str(), "resp/old-model");

    stop(&host, &caller).await;
}
