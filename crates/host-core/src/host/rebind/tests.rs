use super::*;
use crate::{ModelSettings, ProviderApi, ProviderSettings, ResourceFuture};
use std::sync::atomic::{AtomicBool, Ordering};

// Inject only at the durability boundary of the selected Session. A real save
// precedes the uncertain reply for the published branch; the other branch
// leaves the real source record intact for reconciliation.
static SYNC_FAILURES: Mutex<BTreeMap<SessionId, bool>> = Mutex::new(BTreeMap::new());

pub(super) async fn inject_sync_failure(
    id: &SessionId,
    persist: impl Future<Output = Result<(), DiskWriteError>>,
) -> Result<(), DiskWriteError> {
    let published = SYNC_FAILURES.lock().unwrap().remove(id);
    if published != Some(false) {
        persist.await?;
    }
    if published.is_some() {
        return Err(DiskWriteError::UncertainSync(Fault::new(
            FaultKind::SessionHistoryWriteFailed,
            "injected directory sync failure",
        )));
    }
    Ok(())
}

#[test]
fn native_disclosure_requires_a_proven_common_provider() {
    let mut config = HostConfig::default();
    for name in ["one", "two"] {
        config.providers.insert(
            name.into(),
            ProviderSettings {
                api: ProviderApi::Responses,
                baseurl: "https://example.invalid/v1".into(),
                api_key_env: String::new(),
                stream: None,
                request_timeout_ms: None,
                network: None,
                headers: vec![],
            },
        );
    }
    let model = |name: &str| format!("alias/{name}").parse::<ModelRef>().unwrap();
    for (name, provider) in [("a", "one"), ("b", "one"), ("c", "two"), ("d", "missing")] {
        config.models.push(ModelSettings {
            model: model(name),
            provider: provider.into(),
            provider_model: name.into(),
            stream: None,
            context_window: 8192,
            supported_reasoning: vec![ReasoningPreference::Auto],
            default_reasoning: None,
            supports_tools: true,
            web_search: None,
        });
    }
    assert!(same_native_provider(&config, &model("a"), &model("b")));
    for other in ["c", "d", "unknown"] {
        assert!(!same_native_provider(&config, &model("a"), &model(other)));
        assert!(!same_native_provider(&config, &model(other), &model("a")));
    }
    assert!(!same_native_provider(&config, &model("d"), &model("d")));
}

#[derive(Default)]
struct Resolver {
    panic_on_cleanup: bool,
    closed: AtomicBool,
    invalidated: AtomicBool,
}
impl ResourceResolver for Resolver {
    fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
        Ok(())
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        unreachable!("no model needed for rebinding")
    }
    fn close_external_session_generation(&self, _: &SessionId, _: u64) {
        self.closed.store(true, Ordering::SeqCst);
        assert!(!self.panic_on_cleanup, "injected remote close panic");
    }
    fn invalidate_session_prefix(&self, _: &SessionId) {
        self.invalidated.store(true, Ordering::SeqCst);
        assert!(!self.panic_on_cleanup, "injected prefix invalidation panic");
    }
}

async fn fixture(
    resources: Arc<Resolver>,
) -> (
    tempfile::TempDir,
    Arc<Host>,
    ConnectionHandle,
    SessionRebindRequest,
) {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::open_persistent(
        dir.path(),
        HostSettings {
            name: "rebind".into(),
        },
        resources,
    )
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let create = |name: &str| {
        let mut config = AgentConfig::default();
        config.session_defaults.model = "test/model".parse().unwrap();
        config.instructions = name.into();
        host.create_agent_async(
            &caller,
            AgentCreate {
                name: name.into(),
                mode: StorageMode::Persistent,
                config,
                operation_id: OperationId::new().unwrap(),
                initial_message: None,
            },
        )
    };
    let a = create("source").await.unwrap();
    let b = create("destination").await.unwrap();
    let target = SessionTarget::from(a.session_id.unwrap());
    let preview = host
        .session_rebind_preview(
            &caller,
            SessionRebindPreviewRequest {
                target: target.clone(),
                target_agent_id: b.agent_id.unwrap(),
                overrides: Default::default(),
            },
        )
        .await
        .unwrap();
    assert!(
        preview.cross_backend_disclosure,
        "unresolved native provider"
    );
    let request = SessionRebindRequest {
        target,
        operation_id: OperationId::new().unwrap(),
        target_agent_id: preview.target_agent_id,
        binding: BindingExpectation::Revision {
            binding_revision: preview.binding_revision,
        },
        expected_host_incarnation: preview.host_incarnation,
        expected_host_config_revision: preview.host_config_revision,
        expected_session_config_revision: preview.session_config_revision,
        expected_target_agent_config_revision: preview.target_agent_config_revision,
        expected_route_generation: preview.route_generation,
        expected_history_position: preview.history_position,
        overrides: preview.overrides,
    };
    (dir, host, connection, request)
}

fn assert_published(
    dir: &tempfile::TempDir,
    host: &Host,
    caller: &CallerContext,
    target: &SessionTarget,
    expected: &AgentId,
) {
    let record: crate::storage::SessionRecord = serde_json::from_slice(
        &std::fs::read(
            dir.path()
                .join("sessions")
                .join(target.session_id.as_str())
                .join("session.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let info = host.session_info(caller, target).unwrap();
    let state = host.session_state(caller, target).unwrap().data;
    assert_eq!(&info.agent_id, expected);
    assert_eq!(record.agent_id, info.agent_id);
    assert_eq!(record.data.effective_config, info.config);
    assert_eq!(record.data.config_revision, info.config_revision);
    assert_eq!(record.data.binding_revision, info.binding_revision);
    assert_eq!(state.binding_revision, info.binding_revision);
    assert!(info.pending_reconcile_operation_id.is_none());
    assert!(state.pending_reconcile_operation_id.is_none());
    let catalog = host.list_agents(caller, &Default::default()).unwrap();
    let actual: Vec<_> = catalog
        .items
        .iter()
        .flat_map(|agent| {
            agent
                .sessions
                .iter()
                .filter(|session| session.id == target.session_id)
                .map(|session| (&agent.id, &session.agent_id, session.binding_revision))
        })
        .collect();
    assert_eq!(actual, [(expected, expected, info.binding_revision)]);
}

#[tokio::test]
async fn confirmed_rebind_survives_panicking_cleanup_callbacks() {
    let resolver = Arc::new(Resolver {
        panic_on_cleanup: true,
        ..Default::default()
    });
    let (dir, host, connection, request) = fixture(resolver.clone()).await;
    let caller = connection.caller();
    let target = request.target.clone();
    let expected = request.target_agent_id.clone();
    let receipt = host.session_rebind(&caller, request).await.unwrap();
    assert!(resolver.closed.load(Ordering::SeqCst));
    assert!(resolver.invalidated.load(Ordering::SeqCst));
    assert_eq!(receipt.result.binding_revision, 1);
    assert_published(&dir, &host, &caller, &target, &expected);
    host.lookup_session(&target.session_id)
        .unwrap()
        .check_binding_owned(BindingExpectation::Current {})
        .unwrap();
}

#[tokio::test]
async fn reconnect_discovers_pending_rebind_and_reconciles_either_disk_outcome() {
    for published in [false, true] {
        let (dir, host, connection, request) = fixture(Arc::new(Resolver::default())).await;
        let target = request.target.clone();
        let expected = if published {
            request.target_agent_id.clone()
        } else {
            host.session_info(&connection.caller(), &target)
                .unwrap()
                .agent_id
        };
        let original = request.operation_id.clone();
        SYNC_FAILURES
            .lock()
            .unwrap()
            .insert(target.session_id.clone(), published);
        let error = host
            .session_rebind(&connection.caller(), request)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), Some(FaultKind::SessionReconcileRequired));
        drop(connection);
        let next = host.connect().unwrap();
        let caller = next.caller();
        let info = host.session_info(&caller, &target).unwrap();
        let state = host.session_state(&caller, &target).unwrap().data;
        let discovered = info.pending_reconcile_operation_id.unwrap();
        assert_eq!(discovered, original);
        assert_eq!(
            state.pending_reconcile_operation_id.as_ref(),
            Some(&discovered)
        );
        let result = host
            .session_reconcile(
                &caller,
                SessionReconcileRequest {
                    host_incarnation: host.info(&caller).unwrap().host_incarnation,
                    target: target.clone(),
                    operation_id: OperationId::new().unwrap(),
                    reconcile_operation_id: discovered,
                },
            )
            .await
            .unwrap()
            .result;
        assert_eq!(result.resolved_agent_id, expected);
        assert_eq!(result.binding_revision, u64::from(published));
        assert_published(&dir, &host, &caller, &target, &expected);
        host.lookup_session(&target.session_id)
            .unwrap()
            .check_binding_owned(BindingExpectation::Current {})
            .unwrap();
    }
}
