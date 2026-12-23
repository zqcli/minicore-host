use super::*;
use crate::DIRECT_NETWORK;
use minicore_host_protocol::{ReasoningPreference, ToolBinding, WorkspaceRef};
use minicore_host_provider::{OpenAiChatConfig, OpenAiChatModel, SecretApiKey};
use minicore_host_runtime::model::{ModelDescriptor, ModelLimits, ModelMessage, ModelRequest};
use minicore_host_runtime::tools::ToolSpec;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Default)]
struct SchemaOnly(AtomicUsize);
impl crate::extensions::ExtensionPackage for Arc<SchemaOnly> {
    fn id(&self) -> minicore_host_protocol::ExtensionId {
        "fixture".parse().unwrap()
    }
    fn register(&self, registrar: &mut crate::extensions::PackageRegistrar) -> Result<(), Fault> {
        registrar.register_tool_provider(self.clone())
    }
}
impl crate::extensions::ToolProvider for SchemaOnly {
    fn extension_id(&self) -> &str {
        "fixture"
    }
    fn specs(&self) -> Vec<ToolSpec> {
        vec![
            ToolSpec::new(
                "extension_echo".parse().unwrap(),
                "Fixture echo",
                serde_json::json!({"type":"object"}),
            )
            .unwrap(),
        ]
    }
    fn bind(
        &self,
        _: &crate::ToolId,
        _: crate::extensions::ToolBindContext,
    ) -> Result<Arc<dyn minicore_host_runtime::tools::Tool>, Fault> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(session_invalid("compaction must not bind tools"))
    }
}

#[tokio::test]
async fn production_compaction_resolver_normalizes_tools_and_rejects_invalid_selections() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = SessionConfig {
        workspace: Some(WorkspaceRef {
            path: directory.path().to_str().unwrap().into(),
        }),
        ..SessionConfig::default()
    };
    let descriptor = ModelDescriptor::new(
        config.model.clone(),
        128_000,
        [ReasoningPreference::Auto].into(),
        true,
    )
    .unwrap();
    // Production provider; resolution must not issue any HTTP requests.
    let model = OpenAiChatModel::new(
        OpenAiChatConfig::new("http://127.0.0.1:1", "fixture", descriptor),
        SecretApiKey::new("fixture-only").unwrap(),
    )
    .unwrap();
    let sorted = [
        "apply_patch",
        "bash",
        "edit",
        "extension_echo",
        "read",
        "write",
    ];
    let provider = Arc::new(SchemaOnly::default());
    let mut extensions = ExtensionRegistry::default();
    extensions.register_package(&provider).unwrap();
    let models = Arc::new(crate::runtime_resources::model::ModelCatalog::new(
        [(config.model.clone(), PreparedModel::Chat(Arc::new(model)))].into(),
    ));
    let resources = Arc::new(ProductionResources {
        replay_origins: Default::default(),
        workspaces: Arc::default(),
        models,
        http_model_providers: [(config.model.clone(), "p".into())].into(),
        default_networks: [(config.model.clone(), DIRECT_NETWORK.to_owned())].into(),
        networks: [(
            DIRECT_NETWORK.to_owned(),
            Ok(OutboundTransport::direct().unwrap()),
        )]
        .into(),
        network_overrides: Mutex::new(BTreeMap::new()),
        model_variants: Mutex::new(BTreeMap::new()),
        scopes: TeamManager::new(),
        enabled: sorted.iter().map(|name| (*name).into()).collect(),
        prompts: Arc::default(),
        model_retries: 1,
        extensions: Arc::new(extensions),
        team_tails: TeamTailRegistry::default(),
        session_prefixes: SessionPrefixCache::default(),
    });
    let mut expected = None;
    assert!(
        resources
            .resolve(&config)
            .await
            .unwrap()
            .execution
            .tools()
            .specs()
            .is_empty()
    );
    for explicit in [false, true] {
        let mut selection = config.clone();
        if explicit {
            selection.tools.push(ToolBinding {
                name: "find_history".into(),
            });
        }
        let bound = resources
            .clone()
            .resolve_for_compaction(selection)
            .await
            .unwrap();
        assert_eq!(bound.tools, [crate::history_tool::find_history_tool_spec()]);
    }
    for names in [
        sorted,
        [
            "read",
            "write",
            "apply_patch",
            "edit",
            "bash",
            "extension_echo",
        ],
        [
            "extension_echo",
            "write",
            "read",
            "edit",
            "bash",
            "apply_patch",
        ],
    ] {
        config.tools = names
            .iter()
            .map(|name| ToolBinding {
                name: (*name).into(),
            })
            .collect();
        let bound = resources
            .clone()
            .resolve_for_compaction(config.clone())
            .await
            .unwrap();
        assert_eq!(
            bound
                .tools
                .iter()
                .map(|spec| spec.name().as_str())
                .collect::<Vec<_>>(),
            [
                "apply_patch",
                "bash",
                "edit",
                "extension_echo",
                "find_history",
                "read",
                "write"
            ]
        );
        if let Some(expected) = &expected {
            assert_eq!(
                &bound.tools, expected,
                "same complete schemas regardless of selection order"
            );
        } else {
            expected = Some(bound.tools.clone());
        }
        ModelRequest::new(
            vec![ModelMessage::User("fixture".into())],
            bound.tools,
            ModelLimits::default(),
            bound.reasoning,
        )
        .unwrap();
    }
    assert_eq!(provider.0.load(Ordering::SeqCst), 0);
    config.tools.push(config.tools[0].clone());
    let error = resources
        .clone()
        .resolve_for_compaction(config.clone())
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), Some(FaultKind::SessionConfigInvalid));
    config.tools = vec![ToolBinding {
        name: "unknown_tool".into(),
    }];
    let error = resources
        .clone()
        .resolve_for_compaction(config.clone())
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), Some(FaultKind::SessionResourceMissing));

    let mut resources = Arc::into_inner(resources).unwrap();
    config.source = AgentSource::External("unregistered".parse().unwrap());
    let error = resources.validate(&config).unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionResourceMissing));
    assert!(error.message().contains("not registered"));
    config.source = AgentSource::Native;
    config.tools[0].name = "apply_patch".into();
    resources.validate(&config).unwrap();

    let workspace = config.workspace.take();
    let error = resources.validate(&config).unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionConfigInvalid));
    assert!(error.message().contains("workspace"));

    config.workspace = workspace;
    resources.enabled.remove("apply_patch");
    let error = resources.validate(&config).unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionResourceMissing));
    assert!(error.message().contains("apply_patch"));
}

#[tokio::test]
async fn production_resolver_supports_multi_provider_concurrent_networks_and_runtime_overrides() {
    let model_a1: ModelRef = "provider_a/m1".parse().unwrap();
    let model_a2: ModelRef = "provider_a/m2".parse().unwrap();
    let model_b1: ModelRef = "provider_b/m1".parse().unwrap();

    let make_model = |m: &ModelRef| {
        let descriptor =
            ModelDescriptor::new(m.clone(), 128_000, [ReasoningPreference::Auto].into(), true)
                .unwrap();
        PreparedModel::Chat(Arc::new(
            OpenAiChatModel::new(
                OpenAiChatConfig::new("http://127.0.0.1:1", m.as_str(), descriptor),
                SecretApiKey::new("fixture-only").unwrap(),
            )
            .unwrap(),
        ))
    };
    let proxy_a = OutboundTransport::new(minicore_host_provider::OutboundConfig {
        proxy: Some("http://127.0.0.1:8080".into()),
        no_proxy: None,
        ca_pem: None,
        connect_timeout: Duration::from_secs(5),
        system_certs: true,
    })
    .unwrap();
    let proxy_b = OutboundTransport::new(minicore_host_provider::OutboundConfig {
        proxy: Some("http://127.0.0.1:8081".into()),
        no_proxy: None,
        ca_pem: None,
        connect_timeout: Duration::from_secs(5),
        system_certs: true,
    })
    .unwrap();
    let models = Arc::new(crate::runtime_resources::model::ModelCatalog::new(
        [
            (model_a1.clone(), make_model(&model_a1)),
            (model_a2.clone(), make_model(&model_a2)),
            (model_b1.clone(), make_model(&model_b1)),
        ]
        .into(),
    ));
    let resources = Arc::new(ProductionResources {
        replay_origins: Default::default(),
        workspaces: Arc::default(),
        models,
        http_model_providers: [
            (model_a1.clone(), "provider_a".into()),
            (model_a2.clone(), "provider_a".into()),
            (model_b1.clone(), "provider_b".into()),
        ]
        .into(),
        default_networks: [
            (model_a1.clone(), "proxy_a".to_owned()),
            (model_a2.clone(), "proxy_a".to_owned()),
            (model_b1.clone(), "proxy_b".to_owned()),
        ]
        .into(),
        networks: [
            (
                DIRECT_NETWORK.to_owned(),
                Ok(OutboundTransport::direct().unwrap()),
            ),
            ("proxy_a".to_owned(), Ok(proxy_a)),
            ("proxy_b".to_owned(), Ok(proxy_b)),
            (
                "broken_env".to_owned(),
                Err(Fault::new(
                    FaultKind::HostConfigInvalid,
                    "network broken_env proxy: environment variable BROKEN_PROXY is unavailable",
                )),
            ),
        ]
        .into(),
        network_overrides: Mutex::new(BTreeMap::new()),
        model_variants: Mutex::new(BTreeMap::new()),
        scopes: TeamManager::new(),
        enabled: Default::default(),
        prompts: Arc::default(),
        model_retries: 1,
        extensions: Arc::default(),
        team_tails: TeamTailRegistry::default(),
        session_prefixes: SessionPrefixCache::default(),
    });

    let session_a1 = SessionConfig {
        model: model_a1.clone(),
        ..SessionConfig::default()
    };
    let session_a2 = SessionConfig {
        model: model_a2.clone(),
        ..SessionConfig::default()
    };
    let session_b1 = SessionConfig {
        model: model_b1.clone(),
        ..SessionConfig::default()
    };

    // 1. Default state: concurrent sessions across different providers use their own base transports.
    let (res_a, res_b) = tokio::join!(
        resources.clone().resolve_for_compaction(session_a1.clone()),
        resources.clone().resolve_for_compaction(session_b1.clone()),
    );
    res_a.unwrap();
    res_b.unwrap();
    assert!(resources.model_variants.lock().unwrap().is_empty());

    // 2. Overriding provider_a to "direct" affects ALL models under provider_a (a1 & a2),
    //    while provider_b continues using its own "proxy_b" concurrently with zero variant!
    let overrides = [("provider_a".into(), DIRECT_NETWORK.into())].into();
    resources.validate_network_overrides(&overrides).unwrap();
    assert!(resources.network_overrides.lock().unwrap().is_empty());
    resources.apply_network_overrides(overrides);
    let (res_a1, res_a2, res_b1) = tokio::join!(
        resources.clone().resolve_for_compaction(session_a1.clone()),
        resources.clone().resolve_for_compaction(session_a2.clone()),
        resources.clone().resolve_for_compaction(session_b1.clone()),
    );
    res_a1.unwrap();
    res_a2.unwrap();
    res_b1.unwrap();
    let variants = resources.model_variants.lock().unwrap();
    assert!(variants.contains_key(&(model_a1.clone(), DIRECT_NETWORK.to_owned())));
    assert!(variants.contains_key(&(model_a2.clone(), DIRECT_NETWORK.to_owned())));
    assert!(!variants.contains_key(&(model_b1.clone(), DIRECT_NETWORK.to_owned())));
    drop(variants);

    // 3. Unknown or broken profiles are rejected immediately when selecting overrides.
    let err = resources
        .validate_network_overrides(&[("provider_a".into(), "does_not_exist".into())].into())
        .unwrap_err();
    assert_eq!(err.kind(), Some(FaultKind::HostConfigInvalid));
    let err = resources
        .validate_network_overrides(&[("provider_a".into(), "broken_env".into())].into())
        .unwrap_err();
    assert_eq!(err.kind(), Some(FaultKind::HostConfigInvalid));
}

#[test]
fn builtin_tool_schemas_are_flat_objects() {
    let mut specs = crate::local_tools::local_tool_specs().to_vec();
    specs.push(crate::team::agent_tool_spec());
    specs.push(crate::history_tool::find_history_tool_spec());
    for spec in specs {
        let schema = spec.input_schema();
        assert_eq!(
            schema.get("type").and_then(serde_json::Value::as_str),
            Some("object"),
            "tool `{}` schema must be an object",
            spec.name()
        );
        for forbidden in ["oneOf", "anyOf", "allOf", "$defs"] {
            assert!(
                schema.get(forbidden).is_none(),
                "tool `{}` schema must not have top-level `{forbidden}`",
                spec.name()
            );
        }
    }
}
