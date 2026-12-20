//! Explicit scheduling test doubles around real configuration owner and storage.
use super::{tests::*, *};
use crate::Host;
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::sync::Semaphore;

#[path = "../../../../tests/support/config_file.rs"]
mod config_file;

struct TestPreparer {
    gate: Option<Arc<SaveGate>>,
    calls: AtomicUsize,
}
impl HostConfigurationPreparer for TestPreparer {
    fn prepare(&self, mut candidate: HostConfig) -> HostConfigurationFuture<'_> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(gate) = &self.gate {
                gate.entered.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
            }
            if candidate.name == "prepare failure" {
                return Err(invalid("explicit preparation test failure"));
            }
            if candidate.name == "changed by preparer" {
                candidate.name = "wrong candidate".into();
            }
            Ok(prepared(candidate, "new-key"))
        })
    }
}
fn preparer(gate: Option<Arc<SaveGate>>) -> Arc<TestPreparer> {
    Arc::new(TestPreparer {
        gate,
        calls: AtomicUsize::new(0),
    })
}
fn preparation_gate() -> Arc<SaveGate> {
    Arc::new(SaveGate {
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    })
}
/// Explicit unit fixture binds a real empty directory to an isolated owner.
/// Production startup is exercised separately through open_directory_configured.
pub(super) fn bind_directory(host: &Host) -> tempfile::TempDir {
    let directory = tempfile::tempdir().unwrap();
    host.configuration_directory
        .set(directory.path().to_path_buf())
        .unwrap();
    write_candidate(host, &host.configuration.snapshot().config);
    directory
}
pub(super) fn write_candidate(host: &Host, candidate: &HostConfig) {
    let directory = host
        .configuration_directory
        .get()
        .expect("test directory bound");
    config_file::write_host(directory, candidate);
}
fn request(
    host: &Host,
    candidate: HostConfig,
    expected_revision: ConfigRevision,
) -> HostReloadRequest {
    write_candidate(host, &candidate);
    HostReloadRequest {
        operation_id: OperationId::new().unwrap(),
        expected_revision,
    }
}

#[tokio::test]
async fn directory_reload_capability_matches_admission() {
    for directory in [false, true] {
        for has_preparer in [false, true] {
            let mut candidate = prepared(config("old"), "old-key");
            if has_preparer {
                candidate = candidate.with_preparer(preparer(None));
            }
            let host = Host::memory_configured(candidate).unwrap();
            let _dir = directory.then(|| bind_directory(&host));
            let connection = host.connect().unwrap();
            let caller = connection.caller();
            let available = host
                .info(&caller)
                .unwrap()
                .capabilities
                .configuration_reload;
            assert_eq!(available, directory && has_preparer);
            let result = host
                .reload(
                    &caller,
                    HostReloadRequest {
                        operation_id: OperationId::new().unwrap(),
                        expected_revision: 0,
                    },
                )
                .await;
            if available {
                assert!(matches!(result.unwrap(), HostReloadResult::Applied { .. }));
            } else {
                assert_eq!(
                    result.unwrap_err().kind(),
                    Some(FaultKind::HostMethodUnavailable)
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn canonical_reload_owns_preparation_save_and_force_cleanup_after_waiter_disconnect() {
    let directory = tempfile::tempdir().unwrap();
    let prepare_gate = preparation_gate();
    let prep = preparer(Some(prepare_gate.clone()));
    let configuration_directory = tempfile::tempdir().unwrap();
    let mut host_json = serde_json::to_value(config("old")).unwrap();
    host_json.as_object_mut().unwrap().remove("prompts");
    std::fs::write(
        configuration_directory.path().join("host.json"),
        serde_json::to_vec(&host_json).unwrap(),
    )
    .unwrap();
    let host = Host::open_directory_configured(
        directory.path(),
        configuration_directory.path(),
        |value| async { Ok(prepared(value, "old-key").with_preparer(prep.clone())) },
    )
    .await
    .unwrap();
    let original = host.connect_network("old-key").unwrap();
    let old_reader = host.connect_network("old-key").unwrap();
    let observer = host.connect().unwrap();
    let save_gate = gate(&host);
    let request = request(&host, config("new"), 0);
    // The client wait is independently cancellable while Host::reload owns completion.
    let waiter = {
        let host = host.clone();
        let caller = original.caller();
        tokio::spawn(async move { host.reload(&caller, request).await })
    };
    prepare_gate.entered.acquire().await.unwrap().forget();
    assert!(host.configuration.status().0);
    waiter.abort();
    assert!(waiter.await.unwrap_err().is_cancelled());
    original.close();
    let operator = host.connect().unwrap();
    assert!(operator.initial_info().can_operate);
    host.shutdown(
        &operator.caller(),
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
    assert_eq!(
        host.info(&observer.caller()).unwrap().lifecycle,
        HostLifecycle::Stopping
    );
    assert_eq!(host.configuration.snapshot().config.name, "old");
    prepare_gate.release.add_permits(1);
    save_gate.entered.acquire().await.unwrap().forget();
    assert!(host.info(&old_reader.caller()).is_ok());
    assert_eq!(
        host.info(&operator.caller()).unwrap().lifecycle,
        HostLifecycle::Stopping
    );
    save_gate.release.add_permits(1);
    stopped(&host, &operator.caller()).await;
    assert_eq!(
        host.config_get(&observer.caller()).unwrap().config_revision,
        1
    );
    assert_eq!(host.configuration.snapshot().config.name, "new");
    assert!(host.info(&old_reader.caller()).is_err());
    assert!(host.info(&observer.caller()).is_ok());
    let stored: serde_json::Value =
        serde_json::from_slice(&std::fs::read(directory.path().join("host.json")).unwrap())
            .unwrap();
    assert_eq!(stored["data"]["configuration"]["source"], "file");
    assert_eq!(
        stored["data"]["configuration"]["fingerprint"],
        crate::storage::configuration_fingerprint(&config("new")).unwrap()
    );
    assert!(stored["data"]["configuration"].get("config").is_none());
    assert_eq!(stored["data"]["config_revision"], 1);
    // The initialization-only assembler is released at the actual stop barrier.
    assert!(host.configuration.state.lock().unwrap().preparer.is_none());
}

#[tokio::test]
async fn canonical_preparation_failures_remain_queryable_after_later_success() {
    let prep = preparer(None);
    let host =
        Host::memory_configured(prepared(config("old"), "old-key").with_preparer(prep.clone()))
            .unwrap();
    let _configuration_directory = bind_directory(&host);
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let network = host.connect_network("old-key").unwrap();
    for name in ["prepare failure", "changed by preparer", ""] {
        let request = request(&host, config(name), 0);
        let failed = host.reload(&caller, request).await.unwrap();
        assert!(
            matches!(failed, HostReloadResult::Failed { config_revision: 0, ref error } if error.kind() == Some(FaultKind::HostConfigInvalid))
        );
        assert_eq!(host.configuration.snapshot().config.name, "old");
        assert!(host.info(&network.caller()).is_ok());
    }
    let request = request(&host, config("new"), 0);
    assert_eq!(
        host.reload(&caller, request).await.unwrap(),
        HostReloadResult::Applied {
            config_revision: 1,
            agents: Vec::new()
        }
    );
    assert_eq!(prep.calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn canonical_reload_rejects_before_acceptance_and_never_rebinds_old_authority() {
    let prepare_gate = preparation_gate();
    let prep = preparer(Some(prepare_gate.clone()));
    let host =
        Host::memory_configured(prepared(config("old"), "old-key").with_preparer(prep.clone()))
            .unwrap();
    let _configuration_directory = bind_directory(&host);
    let original = host.connect().unwrap();
    let reader = host.connect().unwrap();
    for (caller, revision, kind) in [
        (reader.caller(), 0, FaultKind::HostAccessReadOnly),
        (original.caller(), 1, FaultKind::HostConfigConflict),
    ] {
        let request = request(&host, config("new"), revision);
        assert_eq!(
            host.reload(&caller, request).await.unwrap_err().kind(),
            Some(kind)
        );
    }
    assert_eq!(prep.calls.load(Ordering::SeqCst), 0);
    let first_req = request(&host, config("first"), 0);
    let accepted = {
        let host = host.clone();
        let caller = original.caller();
        tokio::spawn(async move { host.reload(&caller, first_req).await })
    };
    prepare_gate.entered.acquire().await.unwrap().forget();
    let contender = request(&host, config("competing"), 0);
    assert_eq!(
        host.reload(&original.caller(), contender)
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostConfigConflict)
    );
    let old_caller = original.caller();
    original.close();
    let next = host.connect().unwrap();
    assert!(next.initial_info().can_operate);
    assert!(
        host.reload(&old_caller, request(&host, config("old connection"), 0))
            .await
            .is_err()
    );
    host.shutdown(
        &next.caller(),
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
    assert_eq!(
        host.reload(&next.caller(), request(&host, config("too late"), 0))
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostLifecycleUnavailable)
    );
    prepare_gate.release.add_permits(1);
    stopped(&host, &next.caller()).await;
    assert_eq!(
        accepted.await.unwrap().unwrap(),
        HostReloadResult::Applied {
            config_revision: 1,
            agents: Vec::new()
        }
    );
    assert_eq!(prep.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn canonical_mixed_restart_rejects_every_change_but_unchanged_restart_fields_do_not_block() {
    let prep = preparer(None);
    let mut initial = config("old");
    initial.remote.listen = Some("127.0.0.1:4321".parse().unwrap());
    initial.logging.level = LogLevel::Debug;
    let host =
        Host::memory_configured(prepared(initial.clone(), "old-key").with_preparer(prep.clone()))
            .unwrap();
    let _configuration_directory = bind_directory(&host);
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let network = host.connect_network("old-key").unwrap();
    let mut mixed = initial.clone();
    mixed.name = "new".into();
    mixed.remote.listen = Some("127.0.0.1:4322".parse().unwrap());
    mixed.logging.level = LogLevel::Trace;
    let result = host
        .reload(&caller, request(&host, mixed, 0))
        .await
        .unwrap();
    assert_eq!(
        result,
        HostReloadResult::RestartRequired {
            config_revision: 0,
            fields: vec![RestartField::RemoteListen, RestartField::Logging]
        }
    );
    assert_eq!(host.configuration.snapshot().config, initial);
    assert!(host.info(&network.caller()).is_ok());
    assert_eq!(prep.calls.load(Ordering::SeqCst), 1);
    initial.name = "valid hot change".into();
    let hot = request(&host, initial.clone(), 0);
    assert_eq!(
        host.reload(&caller, hot).await.unwrap(),
        HostReloadResult::Applied {
            config_revision: 1,
            agents: Vec::new()
        }
    );
    assert_eq!(host.configuration.snapshot().config, initial);
    assert!(host.info(&network.caller()).is_err());
}

#[tokio::test]
async fn canonical_actual_save_failure_retains_failed_facts_and_original_live_key() {
    let directory = tempfile::tempdir().unwrap();
    let prep = preparer(None);
    let configuration_directory = tempfile::tempdir().unwrap();
    let mut host_json = serde_json::to_value(config("old")).unwrap();
    host_json.as_object_mut().unwrap().remove("prompts");
    std::fs::write(
        configuration_directory.path().join("host.json"),
        serde_json::to_vec(&host_json).unwrap(),
    )
    .unwrap();
    let host = Host::open_directory_configured(
        directory.path(),
        configuration_directory.path(),
        |value| async { Ok(prepared(value, "old-key").with_preparer(prep)) },
    )
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let network = host.connect_network("old-key").unwrap();
    let path = directory.path().join("host.json");
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    let failed = host
        .reload(&caller, request(&host, config("new"), 0))
        .await
        .unwrap();
    assert!(
        matches!(failed, HostReloadResult::Failed { config_revision: 0, ref error } if error.kind() == Some(FaultKind::HostStorageUnavailable))
    );
    assert_eq!(host.configuration.snapshot().config.name, "old");
    assert!(host.info(&network.caller()).is_ok());
    assert!(host.connect_network("new-key").is_err());
    assert_eq!(
        host.reload(&caller, request(&host, config("no implicit retry"), 0))
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostConfigConflict)
    );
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
            if let Some(fault) = info.shutdown_fault {
                assert_eq!(fault.kind(), Some(FaultKind::HostStorageUnavailable));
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
async fn canonical_key_rotation_keeps_local_calls_and_duplicate_ids_are_not_replays() {
    let prep = preparer(None);
    let host =
        Host::memory_configured(prepared(config("old"), "old-key").with_preparer(prep.clone()))
            .unwrap();
    let _configuration_directory = bind_directory(&host);
    let original = host.connect_network("old-key").unwrap();
    let local_reader = host.connect().unwrap();
    let request = request(&host, config("first"), 0);
    let operation = request.operation_id.clone();
    assert_eq!(
        host.reload(&original.caller(), request).await.unwrap(),
        HostReloadResult::Applied {
            config_revision: 1,
            agents: Vec::new()
        }
    );
    assert!(host.info(&original.caller()).is_err());
    let new_connection = host.connect_network("new-key").unwrap();
    assert!(new_connection.initial_info().can_operate);
    write_candidate(&host, &config("second"));
    let second = host
        .reload(
            &new_connection.caller(),
            HostReloadRequest {
                operation_id: operation.clone(),
                expected_revision: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        second,
        HostReloadResult::Applied {
            config_revision: 2,
            agents: Vec::new()
        }
    );
    assert_eq!(
        host.config_get(&local_reader.caller())
            .unwrap()
            .config_revision,
        2
    );
    assert_eq!(host.configuration.snapshot().config.name, "second");
    assert_eq!(prep.calls.load(Ordering::SeqCst), 2);
    // Same actual key in the second publication did not revoke the connection.
    assert!(host.info(&new_connection.caller()).is_ok());
}

struct CleanupGate {
    entered: Semaphore,
    released: std::sync::Mutex<bool>,
    wake: std::sync::Condvar,
}
/// A failed assertion must still release the synchronous resource destructor
/// before this test's runtime waits for its accepted configuration work.
struct CleanupRelease(Arc<CleanupGate>);
impl Drop for CleanupRelease {
    fn drop(&mut self) {
        *self.0.released.lock().unwrap() = true;
        self.0.wake.notify_all();
    }
}
struct CleanupResources(Arc<CleanupGate>);
impl ResourceResolver for CleanupResources {
    fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
        Ok(())
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async { Err(invalid("cleanup fixture does not execute Turns")) })
    }
}
impl Drop for CleanupResources {
    fn drop(&mut self) {
        self.0.entered.add_permits(1);
        let mut released = self.0.released.lock().unwrap();
        while !*released {
            released = self.0.wake.wait(released).unwrap();
        }
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn canonical_publication_and_force_wait_for_real_resource_drop_outside_locks() {
    let cleanup = Arc::new(CleanupGate {
        entered: Semaphore::new(0),
        released: std::sync::Mutex::new(false),
        wake: std::sync::Condvar::new(),
    });
    let initial = PreparedHostConfiguration::new(
        config("old"),
        Arc::new(CleanupResources(cleanup.clone())),
        vec![],
        Some("old-key".into()),
    )
    .unwrap()
    .with_preparer(preparer(None));
    let host = Host::memory_configured(initial).unwrap();
    let release = CleanupRelease(cleanup.clone());
    let _configuration_directory = bind_directory(&host);
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let req = request(&host, config("new"), 0);
    let waiter = {
        let host = host.clone();
        let caller = caller.clone();
        tokio::spawn(async move { host.reload(&caller, req).await })
    };
    tokio::time::timeout(Duration::from_secs(5), cleanup.entered.acquire())
        .await
        .expect("resource cleanup must start after publication")
        .unwrap()
        .forget();
    assert_eq!(host.config_get(&caller).unwrap().config_revision, 1);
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
    drop(release);
    stopped(&host, &caller).await;
    assert_eq!(
        waiter.await.unwrap().unwrap(),
        HostReloadResult::Applied {
            config_revision: 1,
            agents: Vec::new()
        }
    );
}

#[tokio::test]
async fn unassembled_host_does_not_claim_reload_is_available() {
    let host = Host::memory_configured(prepared(config("old"), "old-key")).unwrap();
    let _configuration_directory = bind_directory(&host);
    let connection = host.connect().unwrap();
    let request = request(&host, config("new"), 0);
    assert_eq!(
        host.reload(&connection.caller(), request)
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostMethodUnavailable)
    );
}

struct ReplacingPreparer {
    calls: AtomicUsize,
    replacement: Arc<TestPreparer>,
}
impl HostConfigurationPreparer for ReplacingPreparer {
    fn prepare(&self, config: HostConfig) -> HostConfigurationFuture<'_> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(prepared(config, "new-key").with_preparer(self.replacement.clone()))
        })
    }
}
#[tokio::test]
async fn reload_candidates_cannot_replace_the_initial_application_preparer() {
    let replacement = preparer(None);
    let original = Arc::new(ReplacingPreparer {
        calls: AtomicUsize::new(0),
        replacement: replacement.clone(),
    });
    let host =
        Host::memory_configured(prepared(config("old"), "old-key").with_preparer(original.clone()))
            .unwrap();
    let _configuration_directory = bind_directory(&host);
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    for revision in 0..2 {
        assert_eq!(
            host.reload(&caller, request(&host, config("new"), revision))
                .await
                .unwrap(),
            HostReloadResult::Applied {
                config_revision: revision + 1,
                agents: Vec::new()
            }
        );
    }
    assert_eq!(original.calls.load(Ordering::SeqCst), 2);
    assert_eq!(replacement.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn published_close_route_survives_dropped_resources_without_a_builder_copy() {
    use crate::extensions::{
        ExtensionPackage, ExtensionRegistry, ExternalAgentCapabilities, ExternalAgentDriver,
        ExternalConfigChangeEffect, ExternalDriverResolveRequest, ExternalSessionKey,
        PackageRegistrar,
    };
    use crate::runtime_resources::HostResourceBuilder;
    use crate::{
        ExternalAgentCompactionRequest, ExternalAgentCompactionResult, ExternalAgentRunner,
        ExternalAgentTurnRequest, ExternalTurnSettlement, RemoteContinuityEvidence,
    };
    use futures_util::future::BoxFuture;
    use minicore_host_runtime::model::{ModelDescriptor, ModelUsageSource};
    use std::path::PathBuf;

    struct Package(Arc<TrackingDriver>);
    impl ExtensionPackage for Package {
        fn id(&self) -> ExtensionId {
            "mock".parse().unwrap()
        }
        fn register(&self, registrar: &mut PackageRegistrar) -> Result<(), Fault> {
            registrar.register_driver(self.0.clone())
        }
    }
    struct TrackingDriver {
        id: ExternalAgentId,
        closes: std::sync::Mutex<Vec<ExternalSessionKey>>,
        shutdowns: AtomicUsize,
    }
    struct DoneRunner(ModelDescriptor, ExternalSessionKey);
    impl ExternalAgentRunner for DoneRunner {
        fn descriptor(&self) -> &ModelDescriptor {
            &self.0
        }
        fn usage_source(&self) -> Option<&ModelUsageSource> {
            None
        }
        fn run_turn(&self, req: ExternalAgentTurnRequest) -> BoxFuture<'_, ExternalTurnSettlement> {
            Box::pin(async move {
                assert_eq!(req.session_id, self.1.session_id);
                assert_eq!(req.remote_generation, self.1.remote_generation);
                req.sink.mark_business_input_dispatched();
                assert!(req.sink.try_complete_turn().await.unwrap().is_none());
                ExternalTurnSettlement {
                    result: Ok(()),
                    delivery: RemoteDeliveryState::Delivered,
                    continuity: RemoteContinuityEvidence::Confirmed {
                        reference: ExternalSessionRef {
                            external_agent: AgentSource::External(self.1.driver_id.clone()),
                            session_id: "remote-reuse".into(),
                            resume_domain: None,
                        },
                        capability: ExternalResumeCapability::Durable,
                    },
                }
            })
        }
    }
    impl ExternalAgentDriver for TrackingDriver {
        fn id(&self) -> &ExternalAgentId {
            &self.id
        }
        fn capabilities(&self) -> ExternalAgentCapabilities {
            ExternalAgentCapabilities {
                resume_capability: ExternalResumeCapability::Durable,
                ..Default::default()
            }
        }
        fn normalize_config(
            &self,
            raw: Option<&ExternalAgentConfig>,
        ) -> Result<Option<ExternalAgentConfig>, Fault> {
            Ok(raw.cloned())
        }
        fn classify_config_change(
            &self,
            _: Option<&ExternalAgentConfig>,
            _: Option<&ExternalAgentConfig>,
        ) -> ExternalConfigChangeEffect {
            ExternalConfigChangeEffect::PreserveRemote
        }
        fn resolve_turn(
            &self,
            req: ExternalDriverResolveRequest,
        ) -> BoxFuture<'_, Result<Arc<dyn ExternalAgentRunner>, Fault>> {
            Box::pin(async move {
                Ok(Arc::new(DoneRunner(req.descriptor, req.key)) as Arc<dyn ExternalAgentRunner>)
            })
        }
        fn compact_session(
            &self,
            _: ExternalAgentCompactionRequest,
            _: PathBuf,
            _: String,
            _: String,
        ) -> BoxFuture<'_, Result<ExternalAgentCompactionResult, Fault>> {
            Box::pin(async {
                Ok(ExternalAgentCompactionResult {
                    outcome: CompactionOutcome::Unchanged {},
                    context: None,
                    usage: None,
                    usage_source: None,
                })
            })
        }
        fn close_session(&self, key: &ExternalSessionKey) {
            self.closes.lock().unwrap().push(key.clone());
        }
        fn shutdown(&self) -> BoxFuture<'_, Result<(), Fault>> {
            self.shutdowns.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    let id: ExternalAgentId = "mock".parse().unwrap();
    let make_driver = || {
        Arc::new(TrackingDriver {
            id: id.clone(),
            closes: std::sync::Mutex::new(Vec::new()),
            shutdowns: AtomicUsize::new(0),
        })
    };
    let mut cfg = HostConfig {
        name: "mock".into(),
        ..Default::default()
    };
    cfg.providers.insert(
        "mock".into(),
        ProviderSettings {
            baseurl: String::new(),
            api: ProviderApi::External(id.clone()),
            api_key_env: String::new(),
            stream: None,
            request_timeout_ms: None,
            network: None,
            headers: Vec::new(),
        },
    );
    cfg.models.push(ModelSettings {
        model: "mock/model".parse().unwrap(),
        provider: "mock".into(),
        provider_model: "model".into(),
        stream: None,
        context_window: 8192,
        supported_reasoning: vec![ReasoningPreference::Auto],
        default_reasoning: None,
        supports_tools: false,
        web_search: None,
    });

    let driver_a = make_driver();
    let mut registry_a = ExtensionRegistry::default();
    registry_a
        .register_package(&Package(driver_a.clone()))
        .unwrap();
    let builder_a = HostResourceBuilder::new(registry_a.clone());
    let host = Host::memory_configured(builder_a.prepare(cfg.clone()).await.unwrap()).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();

    let mut agent_cfg = AgentConfig {
        source: AgentSource::External(id.clone()),
        ..AgentConfig::default()
    };
    agent_cfg.session_defaults.model = "mock/model".parse().unwrap();
    agent_cfg.session_defaults.execution.compaction.enabled = false;
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "reuse".into(),
                mode: StorageMode::Memory,
                config: agent_cfg,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let target = SessionTarget::from(created.session_id.unwrap());
    host.send(
        &caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: "bind".into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut states = host.session_states(&caller, &target).unwrap();
        loop {
            let state = host.session_state(&caller, &target).unwrap().data;
            if state.last_outcome == Some(TurnOutcome::Completed) {
                break;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();

    // The first Turn allocates a remote generation during preparation.
    let key = ExternalSessionKey {
        host_incarnation: created.host_incarnation,
        driver_id: driver_a.id.clone(),
        session_id: target.session_id.clone(),
        remote_generation: host.session(&caller, &target).unwrap().remote_generation(),
    };
    assert_eq!(key.remote_generation, 1);

    // Only the Host owns a Published dispatch route. Keep the builder alive
    // and reload to a different resolver while the first generation is idle.
    assert!(host.configuration.close_routes.tracks(&key));
    assert!(!registry_a.direct_session_routes().tracks(&key));
    let driver_b = make_driver();
    let mut registry_b = ExtensionRegistry::default();
    registry_b
        .register_package(&Package(driver_b.clone()))
        .unwrap();
    let builder_b = HostResourceBuilder::new(registry_b.clone())
        .with_environment_exclusions(host.tool_environment_exclusions());
    let next_b = builder_b.prepare(cfg.clone()).await.unwrap();
    let direct = crate::configuration::OwnerResources::Direct(next_b.resources.clone());
    let direct_driver = make_driver();
    let driver: Arc<dyn ExternalAgentDriver> = direct_driver.clone();
    let routes = registry_b.direct_session_routes();
    let direct_key = ExternalSessionKey {
        host_incarnation: HostIncarnation::new().unwrap(),
        ..key.clone()
    };
    let newer = ExternalSessionKey {
        remote_generation: key.remote_generation + 1,
        ..direct_key.clone()
    };
    routes
        .commit_session(&driver, direct_key.clone(), routes.id())
        .unwrap();
    routes
        .commit_session(&driver, newer.clone(), routes.id())
        .unwrap();
    assert_eq!(
        routes
            .commit_session(&driver, key.clone(), routes.id())
            .err()
            .unwrap()
            .kind(),
        Some(FaultKind::SessionConfigConflict)
    );
    assert!(matches!(
        host.reload_configuration(&caller, 0, next_b).await.unwrap(),
        HostReloadResult::Applied { .. }
    ));

    assert!(driver_a.closes.lock().unwrap().is_empty());
    let mut states = host.session_states(&caller, &target).unwrap();
    host.session_close(
        &caller,
        SessionCloseRequest {
            target: target.clone(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match host.session_state(&caller, &target) {
                Err(fault) if fault.kind() == Some(FaultKind::AgentSessionNotFound) => {
                    break;
                }
                Ok(_) => {
                    if states.changed().await.is_err() {
                        tokio::task::yield_now().await;
                    }
                }
                Err(fault) => panic!("unexpected session_state error: {fault:?}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(*driver_a.closes.lock().unwrap(), vec![key.clone()]);
    assert!(!host.configuration.close_routes.tracks(&key));
    assert!(!registry_a.direct_session_routes().tracks(&key));

    // Published close does not invoke the Direct table, even on a live resolver.
    // Direct cleanup is generation-specific and idempotent.
    assert!(routes.tracks(&direct_key));
    assert!(routes.tracks(&newer));
    assert!(direct_driver.closes.lock().unwrap().is_empty());
    direct.close_external_session_generation(&direct_key.session_id, direct_key.remote_generation);
    direct.close_external_session_generation(&direct_key.session_id, direct_key.remote_generation);
    assert!(!routes.tracks(&direct_key));
    assert!(routes.tracks(&newer));
    direct.close_external_session(&direct_key.session_id);
    assert!(!routes.tracks(&newer));
    assert_eq!(
        *direct_driver.closes.lock().unwrap(),
        vec![direct_key, newer]
    );

    // Reload back to original builder_a; no stale Session entry or duplicate close remains.
    let next_a = builder_a.prepare(cfg).await.unwrap();
    assert!(matches!(
        host.reload_configuration(&caller, 1, next_a).await.unwrap(),
        HostReloadResult::Applied { .. }
    ));
    assert!(driver_b.closes.lock().unwrap().is_empty());
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Graceful,
        },
    )
    .unwrap();
    stopped(&host, &caller).await;
    assert_eq!(*driver_a.closes.lock().unwrap(), vec![key.clone()]);
    assert_eq!(driver_a.shutdowns.load(Ordering::SeqCst), 1);
    assert_eq!(driver_b.shutdowns.load(Ordering::SeqCst), 1);
}
