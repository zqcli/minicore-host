//! Scheduling gates around real Host acceptance, storage, publication and exit.
use super::*;
use crate::{CallerContext, Host};
use std::time::Duration;
use tokio::sync::Semaphore;
pub(crate) struct SaveGate {
    pub(crate) entered: Semaphore,
    pub(crate) release: Semaphore,
}
struct UnusedResources;
impl ResourceResolver for UnusedResources {
    fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
        Ok(())
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async {
            Err(Fault::new(
                FaultKind::SessionResourceMissing,
                "fixture has no model",
            ))
        })
    }
}
pub(super) fn config(name: &str) -> HostConfig {
    HostConfig {
        name: name.into(),
        remote: RemoteSettings {
            listen: None,
            access_key_env: Some("TASK023_PRIVATE_FIXTURE_KEY".into()),
        },
        ..Default::default()
    }
}
pub(super) fn prepared(config: HostConfig, key: &str) -> PreparedHostConfiguration {
    PreparedHostConfiguration::new(config, Arc::new(UnusedResources), vec![], Some(key.into()))
        .unwrap()
}
pub(super) fn gate(host: &Host) -> Arc<SaveGate> {
    let gate = Arc::new(SaveGate {
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    *host.configuration.save_gate.lock().unwrap() = Some(gate.clone());
    gate
}
pub(super) async fn stopped(host: &Host, caller: &CallerContext) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let info = host.info(caller).unwrap();
            if info.lifecycle == HostLifecycle::Stopped {
                return;
            }
            assert!(info.shutdown_fault.is_none(), "{info:?}");
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_configuration_save_survives_waiter_drop_disconnect_and_force_shutdown() {
    let directory = tempfile::tempdir().unwrap();
    let host = Host::open_configured(directory.path(), config("old"), |config| async move {
        Ok(prepared(config, "old-key"))
    })
    .await
    .unwrap();
    let original = host.connect().unwrap();
    let old_network = host.connect_network("old-key").unwrap();
    let observer = host.connect().unwrap();
    let gate = gate(&host);
    let task = {
        let host = host.clone();
        let caller = original.caller();
        tokio::spawn(async move {
            host.reload_configuration(&caller, 0, prepared(config("new"), "new-key"))
                .await
        })
    };
    gate.entered.acquire().await.unwrap().forget();
    // Real accepted owner work continues after both the wait and caller end.
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    original.close();
    let operator = host.connect().unwrap();
    let caller = operator.caller();
    assert!(operator.initial_info().can_operate);
    assert_eq!(host.configuration.snapshot().config.name, "old");
    assert_eq!(host.config_get(&caller).unwrap().config_revision, 0);
    let stored: serde_json::Value =
        serde_json::from_slice(&std::fs::read(directory.path().join("host.json")).unwrap())
            .unwrap();
    assert_eq!(stored["data"]["configuration"]["config"]["name"], "old");
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
    assert_eq!(
        host.info(&caller).unwrap().lifecycle,
        HostLifecycle::Stopping
    );
    assert!(host.info(&old_network.caller()).is_ok());
    gate.release.add_permits(1);
    stopped(&host, &caller).await;
    assert_eq!(
        host.config_get(&observer.caller()).unwrap().config_revision,
        1
    );
    assert_eq!(host.configuration.snapshot().config.name, "new");
    assert_eq!(host.config_get(&caller).unwrap().config_revision, 1);
    let stored: serde_json::Value =
        serde_json::from_slice(&std::fs::read(directory.path().join("host.json")).unwrap())
            .unwrap();
    assert_eq!(stored["data"]["configuration"]["config"]["name"], "new");
    assert_eq!(stored["data"]["config_revision"], 1);
    assert!(host.info(&old_network.caller()).is_err());
    assert!(host.info(&caller).is_ok());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn competing_prepared_reloads_cannot_overwrite_the_reserved_version_or_key() {
    let directory = tempfile::tempdir().unwrap();
    let host = Host::open_configured(directory.path(), config("old"), |config| async move {
        Ok(prepared(config, "old-key"))
    })
    .await
    .unwrap();
    let operator = host.connect().unwrap();
    let network = host.connect_network("old-key").unwrap();
    let gate = gate(&host);
    let first = {
        let host = host.clone();
        let caller = operator.caller();
        tokio::spawn(async move {
            host.reload_configuration(&caller, 0, prepared(config("first"), "first-key"))
                .await
        })
    };
    gate.entered.acquire().await.unwrap().forget();
    let error = host
        .reload_configuration(
            &operator.caller(),
            0,
            prepared(config("second"), "second-key"),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::HostConfigConflict));
    assert_eq!(host.configuration.snapshot().config.name, "old");
    assert_eq!(
        host.config_get(&operator.caller()).unwrap().config_revision,
        0
    );
    assert!(host.info(&network.caller()).is_ok());
    gate.release.add_permits(1);
    first.await.unwrap().unwrap();
    assert_eq!(host.configuration.snapshot().config.name, "first");
    assert!(host.connect_network("first-key").is_ok());
    assert!(host.connect_network("second-key").is_err());
}
#[tokio::test]
async fn actual_host_record_failure_keeps_live_configuration_and_key_and_blocks_false_shutdown() {
    let directory = tempfile::tempdir().unwrap();
    let host = Host::open_configured(directory.path(), config("old"), |config| async move {
        Ok(prepared(config, "old-key"))
    })
    .await
    .unwrap();
    let operator = host.connect().unwrap();
    let caller = operator.caller();
    let network = host.connect_network("old-key").unwrap();
    let path = directory.path().join("host.json");
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    let error = host
        .reload_configuration(&caller, 0, prepared(config("new"), "new-key"))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::HostStorageUnavailable));
    assert_eq!(host.config_get(&caller).unwrap().config_revision, 0);
    assert_eq!(host.configuration.snapshot().config.name, "old");
    assert_eq!(host.config_get(&caller).unwrap().config_revision, 0);
    assert!(host.info(&network.caller()).is_ok());
    assert!(host.connect_network("new-key").is_err());
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let info = host.info(&caller).unwrap();
            if info.shutdown_fault.is_some() {
                assert_eq!(info.lifecycle, HostLifecycle::Stopping);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn prepared_reload_preserves_session_model_when_removed_from_catalog() {
    let directory = tempfile::tempdir().unwrap();
    let host = Host::open_configured(directory.path(), config("old"), |config| async move {
        Ok(prepared(config, "old-key"))
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "reload fixture".into(),
                mode: StorageMode::Persistent,
                config: AgentConfig::default(),
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let session = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    let mut candidate = config("published");
    candidate.providers.insert(
        "fixture".into(),
        ProviderSettings {
            baseurl: "https://example.invalid/v1".into(),
            api: ProviderApi::Responses,
            api_key_env: "TEST_KEY".into(),
            stream: None,
            request_timeout_ms: None,
            network: None,
            headers: Vec::new(),
        },
    );
    candidate.models.push(ModelSettings {
        model: "fixture/fallback".parse().unwrap(),
        provider: "fixture".into(),
        provider_model: "fallback".into(),
        stream: None,
        context_window: 128_000,
        supported_reasoning: vec![ReasoningPreference::Auto],
        default_reasoning: None,
        supports_tools: true,
        web_search: None,
    });
    let record = directory
        .path()
        .join("sessions")
        .join(session.session_id.as_str())
        .join("session.json");
    let backup = record.with_extension("backup");
    std::fs::rename(&record, &backup).unwrap();
    std::fs::create_dir(&record).unwrap();
    let result = host
        .reload_configuration(&caller, 0, prepared(candidate, "new-key"))
        .await;
    let HostReloadResult::Applied {
        config_revision: 1,
        agents,
    } = result.unwrap()
    else {
        panic!("expected reload to succeed without mutating Sessions");
    };
    assert!(agents.is_empty());
    assert_eq!(host.configuration.snapshot().config.name, "published");
    assert_eq!(host.config_get(&caller).unwrap().config_revision, 1);
    assert_eq!(
        host.session_info(&caller, &session)
            .unwrap()
            .config
            .model
            .as_str(),
        "default"
    );
    std::fs::remove_dir(&record).unwrap();
    std::fs::rename(&backup, &record).unwrap();
    assert_eq!(
        host.session_info(&caller, &session)
            .unwrap()
            .config
            .model
            .as_str(),
        "default"
    );
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
    stopped(&host, &caller).await;
}

struct GatedPreparationResources {
    gate: Arc<SaveGate>,
    execution: minicore_host_runtime::ExecutionConfig,
}
impl ResourceResolver for GatedPreparationResources {
    fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
        Ok(())
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            self.gate.entered.add_permits(1);
            self.gate.release.acquire().await.unwrap().forget();
            Ok(BoundResources {
                execution: self.execution.clone(),
                options: minicore_host_runtime::ExecutionOptions::default(),
            })
        })
    }
}
#[tokio::test]
async fn turn_preparation_from_an_old_host_revision_never_consumes_the_input() {
    use minicore_host_provider::{OpenAiChatConfig, OpenAiChatModel, SecretApiKey};
    use minicore_host_runtime::{
        ExecutionConfig,
        model::{ModelDescriptor, ReasoningPreference as RuntimeReasoning},
        prompt::DefaultPromptProvider,
        tools::ToolSet,
    };
    let gate = Arc::new(SaveGate {
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let descriptor = ModelDescriptor::new(
        "default".parse().unwrap(),
        100_000,
        std::collections::BTreeSet::from([RuntimeReasoning::Auto]),
        true,
    )
    .unwrap();
    // Real provider client; a correct rejected preparation never calls it.
    let model = OpenAiChatModel::new(
        OpenAiChatConfig::new(
            "http://127.0.0.1:1/v1/chat/completions",
            "fixture",
            descriptor,
        ),
        SecretApiKey::new("fixture-only-key").unwrap(),
    )
    .unwrap();
    let execution = ExecutionConfig::new(
        Arc::new(model),
        RuntimeReasoning::Auto,
        ToolSet::default(),
        None,
        Arc::new(DefaultPromptProvider::new(None)),
    )
    .unwrap();
    let candidate = PreparedHostConfiguration::new(
        config("old"),
        Arc::new(GatedPreparationResources {
            gate: gate.clone(),
            execution,
        }),
        vec![],
        Some("old-key".into()),
    )
    .unwrap();
    let host = Host::memory_configured(candidate).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "gate fixture".into(),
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
                text: "do not consume".into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
    gate.entered.acquire().await.unwrap().forget();
    host.reload_configuration(&caller, 0, prepared(config("new"), "old-key"))
        .await
        .unwrap();
    gate.release.add_permits(1);
    let mut states = host.session_states(&caller, &target).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = states.snapshot().unwrap();
            if state.data.block_reason.is_some() {
                assert_eq!(state.data.next_turn[0].message_id, id);
                assert!(!state.data.owned_work.preparing);
                break;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let owner = host.session(&caller, &target).unwrap();
    assert!(owner.turns(&caller).unwrap().is_empty());
    assert!(owner.history(&caller).unwrap().is_empty());
}

fn network_config() -> HostConfig {
    let mut cfg = config("network");
    let http = serde_json::json!({"api":"responses", "baseurl":"https://example.invalid/v1", "api_key_env":"FIXTURE_KEY"});
    cfg.providers = serde_json::from_value(serde_json::json!({
        "a":http, "b":http, "external":{"api":"agy"}
    }))
    .unwrap();
    cfg.network.insert("corp".into(), NetworkProfile::default());
    cfg
}

#[tokio::test]
async fn replay_uses_latest_http_overrides_after_save_and_preserves_same_name_selection() {
    let cfg = network_config();
    let host = Host::memory_configured(prepared(cfg.clone(), "old-key")).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let select = |provider: Option<&str>, network: &str| {
        host.network_select(
            &caller,
            NetworkSelectRequest {
                provider: provider.map(str::to_owned),
                network: Some(network.into()),
            },
        )
    };
    let fault = select(Some("external"), DIRECT_NETWORK).unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
    select(None, DIRECT_NETWORK).unwrap();
    assert_eq!(host.config_state().provider_network_overrides.len(), 2);
    assert_eq!(
        host.provider_list(&caller).unwrap()[0]
            .active_network
            .as_deref(),
        Some(DIRECT_NETWORK)
    );
    let gate = gate(&host);
    let task = {
        let host = host.clone();
        let caller = caller.clone();
        let mut next = cfg;
        next.providers
            .insert("b".into(), next.providers["external"].clone());
        tokio::spawn(async move {
            host.reload_configuration(&caller, 0, prepared(next, "new-key"))
                .await
        })
    };
    gate.entered.acquire().await.unwrap().forget();
    select(Some("a"), "corp").unwrap();
    gate.release.add_permits(1);
    task.await.unwrap().unwrap();
    assert_eq!(host.config_get(&caller).unwrap().config_revision, 1);
    assert_eq!(
        host.config_state().provider_network_overrides,
        BTreeMap::from([("a".into(), "corp".into())])
    );
}

async fn reject_override_replay(host: &Arc<Host>, caller: &CallerContext) {
    struct RejectReplay;
    impl ResourceResolver for RejectReplay {
        fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
            UnusedResources.validate(config)
        }
        fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
            UnusedResources.resolve(config)
        }
        fn validate_network_overrides(
            &self,
            providers: &BTreeMap<String, String>,
        ) -> Result<(), Fault> {
            assert_eq!(providers, &BTreeMap::from([("a".into(), "corp".into())]));
            Err(invalid("override replay rejected"))
        }
    }
    let mut cfg = network_config();
    host.network_select(
        caller,
        NetworkSelectRequest {
            provider: None,
            network: Some("corp".into()),
        },
    )
    .unwrap();
    let previous = host.config_get(caller).unwrap();
    cfg.providers.remove("b");
    let mut candidate = prepared(cfg, "new-key");
    candidate.resources = Arc::new(RejectReplay);
    let error = host
        .reload_configuration(caller, 0, candidate)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::HostConfigInvalid));
    assert_eq!(host.config_get(caller).unwrap(), previous);
    assert!(host.connect_network("old-key").is_ok());
    assert!(host.config_state().save_fault.is_none());
}

async fn shutdown_cleanly(host: &Arc<Host>, caller: &CallerContext) {
    host.shutdown(
        caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
    stopped(host, caller).await;
}

async fn retry_reload_and_stop(host: &Arc<Host>, caller: &CallerContext) {
    let result = host
        .reload_configuration(caller, 0, prepared(network_config(), "new-key"))
        .await
        .unwrap();
    assert!(matches!(result, HostReloadResult::Applied { .. }));
    assert_eq!(host.config_get(caller).unwrap().config_revision, 1);
    shutdown_cleanly(host, caller).await;
}

#[tokio::test]
async fn failed_override_replay_does_not_publish_filtered_state() {
    let host = Host::memory_configured(prepared(network_config(), "old-key")).unwrap();
    let connection = host.connect().unwrap();
    reject_override_replay(&host, &connection.caller()).await;
    retry_reload_and_stop(&host, &connection.caller()).await;
}

#[tokio::test]
async fn persistent_override_rejection_precedes_save_and_allows_retry() {
    let directory = tempfile::tempdir().unwrap();
    let open = || {
        Host::open_configured(directory.path(), network_config(), |cfg| async move {
            Ok(prepared(cfg, "old-key"))
        })
    };
    {
        let host = open().await.unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        reject_override_replay(&host, &caller).await;
        let record: crate::storage::HostRecord<HostConfig> =
            serde_json::from_slice(&std::fs::read(directory.path().join("host.json")).unwrap())
                .unwrap();
        assert_eq!(record.data.config_revision, 0);
        shutdown_cleanly(&host, &caller).await;
    }
    let host = open().await.unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(host.config_get(&caller).unwrap().config_revision, 0);
    assert_eq!(host.configuration.snapshot().config, network_config());
    reject_override_replay(&host, &caller).await;
    retry_reload_and_stop(&host, &caller).await;
}

#[derive(Default)]
struct ResolverProbe {
    reject_corp: bool,
    applied: Mutex<Vec<BTreeMap<String, String>>>,
    closed: Mutex<Vec<SessionId>>,
}

impl ResourceResolver for ResolverProbe {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        UnusedResources.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        UnusedResources.resolve(config)
    }
    fn validate_network_overrides(
        &self,
        providers: &BTreeMap<String, String>,
    ) -> Result<(), Fault> {
        if self.reject_corp && providers.values().any(|name| name == "corp") {
            return Err(invalid("candidate rejects corp"));
        }
        Ok(())
    }
    fn apply_network_overrides(&self, providers: BTreeMap<String, String>) {
        self.applied.lock().unwrap().push(providers);
    }
    fn close_external_session(&self, id: &SessionId) {
        self.closed.lock().unwrap().push(id.clone());
    }
}

impl ResolverProbe {
    fn candidate(self: &Arc<Self>, cfg: HostConfig) -> PreparedHostConfiguration {
        PreparedHostConfiguration::new(cfg, self.clone(), vec![], Some("test-key".into())).unwrap()
    }
}

fn select_all(host: &Host, caller: &CallerContext, network: &str) {
    host.network_select(
        caller,
        NetworkSelectRequest {
            provider: None,
            network: Some(network.into()),
        },
    )
    .unwrap();
}

async fn race_replay_with_selection(after_save: bool) {
    let directory = tempfile::tempdir().unwrap();
    let open = || {
        Host::open_configured(directory.path(), network_config(), |cfg| async move {
            Ok(prepared(cfg, "old-key"))
        })
    };
    let revision = u64::from(after_save);
    {
        let host = open().await.unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        select_all(&host, &caller, DIRECT_NETWORK);
        let probe = Arc::new(ResolverProbe {
            reject_corp: true,
            ..Default::default()
        });
        let next = probe.candidate(network_config());
        let barrier = Arc::new(SaveGate {
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        });
        let slot = if after_save {
            &host.configuration.publish_gate
        } else {
            &host.configuration.save_gate
        };
        *slot.lock().unwrap() = Some(barrier.clone());
        let task = {
            let host = host.clone();
            let caller = caller.clone();
            tokio::spawn(async move { host.reload_configuration(&caller, 0, next).await })
        };
        barrier.entered.acquire().await.unwrap().forget();
        assert!(probe.applied.lock().unwrap().is_empty());
        select_all(&host, &caller, "corp");
        barrier.release.add_permits(1);
        let result = task.await.unwrap();
        let expected = if after_save {
            assert!(matches!(result.unwrap(), HostReloadResult::Applied { .. }));
            assert_eq!(
                probe.applied.lock().unwrap().as_slice(),
                &[BTreeMap::from([
                    ("a".into(), DIRECT_NETWORK.into()),
                    ("b".into(), DIRECT_NETWORK.into())
                ])]
            );
            DIRECT_NETWORK
        } else {
            assert_eq!(
                result.unwrap_err().kind(),
                Some(FaultKind::HostConfigInvalid)
            );
            assert!(probe.applied.lock().unwrap().is_empty());
            "corp"
        };
        let description = host.config_get(&caller).unwrap();
        assert_eq!(description.config_revision, revision);
        for provider in &description.providers[..2] {
            assert_eq!(provider.active_network.as_deref(), Some(expected));
        }
        assert!(host.config_state().save_fault.is_none());
        let disk: crate::storage::HostRecord<HostConfig> =
            serde_json::from_slice(&std::fs::read(directory.path().join("host.json")).unwrap())
                .unwrap();
        assert_eq!(disk.data.config_revision, revision);
        shutdown_cleanly(&host, &caller).await;
    }
    let host = open().await.unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(host.config_get(&caller).unwrap().config_revision, revision);
    let result = host
        .reload_configuration(&caller, revision, prepared(network_config(), "new-key"))
        .await
        .unwrap();
    assert!(matches!(result, HostReloadResult::Applied { .. }));
    shutdown_cleanly(&host, &caller).await;
}

#[tokio::test]
async fn concurrent_selection_rejected_before_save_keeps_old_record() {
    race_replay_with_selection(false).await;
}

#[tokio::test]
async fn concurrent_selection_rejected_after_save_publishes_validated_overrides() {
    race_replay_with_selection(true).await;
}

#[tokio::test]
async fn reused_resolver_is_unchanged_during_save_and_on_real_save_failure() {
    let directory = tempfile::tempdir().unwrap();
    let probe = Arc::new(ResolverProbe::default());
    let host = Host::open_configured(directory.path(), network_config(), |cfg| async {
        Ok(probe.candidate(cfg))
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    select_all(&host, &caller, "corp");
    let expected = BTreeMap::from([("a".into(), "corp".into()), ("b".into(), "corp".into())]);
    let mut cfg = network_config();
    cfg.providers.remove("b");
    let next = probe.candidate(cfg);
    let barrier = gate(&host);
    let task = {
        let host = host.clone();
        let caller = caller.clone();
        tokio::spawn(async move { host.reload_configuration(&caller, 0, next).await })
    };
    barrier.entered.acquire().await.unwrap().forget();
    assert_eq!(
        probe.applied.lock().unwrap().as_slice(),
        std::slice::from_ref(&expected)
    );
    let path = directory.path().join("host.json");
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    barrier.release.add_permits(1);
    assert_eq!(
        task.await.unwrap().unwrap_err().kind(),
        Some(FaultKind::HostStorageUnavailable)
    );
    assert_eq!(
        probe.applied.lock().unwrap().as_slice(),
        std::slice::from_ref(&expected)
    );
    assert_eq!(host.config_state().provider_network_overrides, expected);
    assert_eq!(host.config_get(&caller).unwrap().config_revision, 0);
}

#[tokio::test]
async fn reused_resolver_gets_one_session_close_across_three_reloads() {
    let directory = tempfile::tempdir().unwrap();
    let probe = Arc::new(ResolverProbe::default());
    let host = Host::open_configured(directory.path(), network_config(), |cfg| async {
        Ok(probe.candidate(cfg))
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    for revision in 0..3 {
        let result = host
            .reload_configuration(&caller, revision, probe.candidate(network_config()))
            .await
            .unwrap();
        assert!(matches!(result, HostReloadResult::Applied { .. }));
    }
    assert_eq!(host.configuration.close_routes.resolver_count(), 1);
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "owner".into(),
                mode: StorageMode::Persistent,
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
    let session = host.session(&caller, &target).unwrap();
    host.session_close(
        &caller,
        SessionCloseRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    session.join_close_owned().await.unwrap();
    assert_eq!(
        probe.closed.lock().unwrap().as_slice(),
        &[target.session_id]
    );
    shutdown_cleanly(&host, &caller).await;
}
