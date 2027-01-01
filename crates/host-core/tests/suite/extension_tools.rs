//! One independent tool package, exercised through both production Turn adapters.
use crate::support::owners;
use crate::support::resources::*;
use futures_util::future::BoxFuture;
use minicore_host_core::{extensions::*, runtime_resources::HostResourceBuilder, *};
use minicore_host_protocol::*;
use minicore_host_runtime::{
    model::{ModelDescriptor, ModelUsageSource},
    tools::{
        Tool, ToolContext, ToolExecutionOutcome, ToolFuture, ToolInvocation, ToolOutput,
        ToolResultOutcome, ToolSpec,
    },
};
use serde_json::json;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

const NAME: &str = "extension_echo";

#[path = "extension_model.rs"]
mod extension_model;

struct Package<F>(&'static str, F);
impl<F: Fn(&mut PackageRegistrar) -> Result<(), Fault>> ExtensionPackage for Package<F> {
    fn id(&self) -> ExtensionId {
        self.0.parse().unwrap()
    }
    fn register(&self, registrar: &mut PackageRegistrar) -> Result<(), Fault> {
        (self.1)(registrar)
    }
}
fn package(
    id: &'static str,
    register: impl Fn(&mut PackageRegistrar) -> Result<(), Fault>,
) -> impl ExtensionPackage {
    Package(id, register)
}

#[derive(Clone)]
struct Echo {
    extension_id: &'static str,
    spec: ToolSpec,
    decision: ToolcallGateDecision,
    trace: Option<tokio::sync::mpsc::UnboundedSender<&'static str>>,
    gates: Arc<AtomicUsize>,
    executions: Arc<AtomicUsize>,
}
impl Echo {
    fn new(extension_id: &'static str, name: &str, decision: ToolcallGateDecision) -> Arc<Self> {
        Arc::new(Self {
            extension_id,
            spec: ToolSpec::new(
                name.parse().unwrap(),
                "Fixture echo",
                json!({"type":"object"}),
            )
            .unwrap(),
            decision,
            trace: None,
            gates: Arc::default(),
            executions: Arc::default(),
        })
    }
}
impl ToolProvider for Echo {
    fn extension_id(&self) -> &str {
        self.extension_id
    }
    fn specs(&self) -> Vec<ToolSpec> {
        vec![self.spec.clone()]
    }
    fn bind(&self, id: &ToolId, ctx: ToolBindContext) -> Result<Arc<dyn Tool>, Fault> {
        assert_eq!(id.extension_id, self.extension_id);
        assert_eq!(&id.name, self.spec.name());
        assert!(ctx.diagnostics.turn_id.is_some());
        assert!(!ctx.cancel.is_cancelled());
        Ok(Arc::new(self.clone()))
    }
}
impl Tool for Echo {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    fn execute<'a>(&'a self, _: ToolInvocation, _: ToolContext) -> ToolFuture<'a> {
        if let Some(tx) = &self.trace {
            tx.send("tool").unwrap();
        }
        self.executions.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(ToolExecutionOutcome::Completed(
                ToolOutput::new("echoed").unwrap(),
            ))
        })
    }
}
impl BeforeToolcallHook for Echo {
    fn meta(&self) -> HookMeta<'_> {
        HookMeta {
            priority: 0,
            extension_id: self.extension_id,
            hook_id: "gate",
        }
    }
    fn before_toolcall<'a>(
        &'a self,
        ctx: &'a ToolcallHookContext,
    ) -> HookFuture<'a, ToolcallGateDecision> {
        assert_eq!(ctx.tool_name, NAME);
        if let Some(tx) = &self.trace {
            tx.send("gate").unwrap();
        }
        self.gates.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { self.decision.clone() })
    }
}

#[test]
fn rejects_impersonation_duplicates_and_conflicts_atomically() {
    let mut registry = ExtensionRegistry::default();
    let echo = |id, name: &str| Echo::new(id, name, ToolcallGateDecision::Allow);
    let original = package("fixture", |r| {
        r.register_tool_provider(echo("fixture", NAME))?;
        r.register_before_toolcall(echo("fixture", NAME))
    });
    registry.register_package(&original).unwrap();
    let baseline = registry.package_descriptions();
    for err in [
        registry.register_package(&original),
        registry.register_package(&package("other", |r| {
            r.register_tool_provider(echo("other", "read"))
        })),
        registry.register_package(&package("other", |r| {
            r.register_tool_provider(echo("other", "find_history"))
        })),
        registry.register_package(&package("other", |r| {
            r.register_tool_provider(echo("other", NAME))
        })),
        registry.register_package(&package("other", |r| {
            r.register_tool_provider(echo("fixture", "new_tool"))
        })),
        registry.register_package(&package("other", |r| {
            r.register_tool_provider(echo("other", "new_tool"))?;
            let _ = r.register_before_toolcall(echo("fixture", NAME));
            Ok(())
        })),
        registry.register_package(&package("other", |r| {
            r.register_driver(Arc::new(MockDriver::new("mock".parse().unwrap())))
        })),
    ] {
        assert_eq!(err.unwrap_err().kind(), Some(FaultKind::HostConfigInvalid));
    }
    assert_eq!(registry.package_descriptions(), baseline);
    let hooks = HookRegistry::new()
        .with_before_toolcall(echo("other", NAME))
        .unwrap()
        .with_before_toolcall(echo("fixture", NAME))
        .unwrap();
    assert_eq!(
        registry.merge_hooks(Arc::new(hooks)).unwrap_err().kind(),
        Some(FaultKind::HostConfigInvalid)
    );
    registry
        .register_package(&package("other", |r| {
            r.register_tool_provider(echo("other", "new_tool"))?;
            r.register_before_toolcall(echo("other", NAME))
        }))
        .unwrap();
}

struct Trace(tokio::sync::mpsc::UnboundedSender<&'static str>);
impl BeforePromptHook for Trace {
    fn meta(&self) -> HookMeta<'_> {
        HookMeta {
            priority: 0,
            extension_id: "prompt",
            hook_id: "prepare",
        }
    }
    fn before_prompt<'a>(
        &'a self,
        _: &'a PromptHookContext,
    ) -> HookFuture<'a, Result<Option<String>, String>> {
        self.0.send("prompt").unwrap();
        Box::pin(async { Ok(Some("added by package".into())) })
    }
}
impl ObserveHook for Trace {
    fn meta(&self) -> HookMeta<'_> {
        HookMeta {
            priority: 0,
            extension_id: "observer",
            hook_id: "finished",
        }
    }
    fn points(&self) -> &'static [HookPoint] {
        &[HookPoint::ToolcallFinished]
    }
    fn on_event<'a>(&'a self, _: &'a ObserveHookContext) -> HookFuture<'a, ()> {
        self.0.send("observer").unwrap();
        Box::pin(async {})
    }
}

#[tokio::test]
async fn four_packages_compose_and_are_discovered_in_id_order() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let traced = |id| {
        let mut echo = Echo::new(id, NAME, ToolcallGateDecision::Allow);
        Arc::make_mut(&mut echo).trace = Some(tx.clone());
        echo
    };
    let builder = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(package("tool", |r| {
            r.register_tool_provider(traced("tool"))
        }))
        .unwrap()
        .with_extension(package("gate", |r| {
            r.register_before_toolcall(traced("gate"))
        }))
        .unwrap()
        .with_extension(package("observer", |r| {
            r.register_observe(Arc::new(Trace(tx.clone())))
        }))
        .unwrap()
        .with_extension(package("prompt", |r| {
            r.register_before_prompt(Arc::new(Trace(tx.clone())))
        }))
        .unwrap()
        .with_hooks(Arc::default())
        .unwrap();
    let server = Server::start(vec![
        (tool_answer("echo-call", NAME, json!({})), None),
        (answer("done"), None),
    ])
    .await;
    let mut cfg = config(&server.endpoint);
    cfg.tools = selection(&[NAME]);
    let prepared = prepare(&builder, cfg)
        .await
        .with_hooks(Arc::default())
        .unwrap();
    let host = Host::memory_configured(prepared).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let snapshot = host.extensions(&caller).unwrap();
    assert!(snapshot.packages.iter().all(|p| p.external_agent.is_none()));
    let packages = &snapshot.packages;
    assert_eq!(
        packages.iter().map(|p| p.id.as_str()).collect::<Vec<_>>(),
        ["gate", "observer", "prompt", "tool"]
    );
    assert!(packages.iter().all(|p| p.external_agent.is_none()
        && p.enabled
        && p.health == ExtensionHealthState::Ready
        && p.kind == ExtensionKind::Builtin));
    assert_eq!(packages[0].hook_points, ["toolcall.before"]);
    assert_eq!(packages[1].hook_points, ["toolcall.finished"]);
    assert_eq!(packages[2].hook_points, ["prompt.before"]);
    assert_eq!(packages[3].tools, [NAME]);
    let mut creation = request(selection(&[NAME]), None);
    creation.config.session_defaults.execution.approval = ApprovalMode::Auto;
    let created = host.create_agent_async(&caller, creation).await.unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    send(&host, &caller, &target, "echo");
    assert_eq!(
        settled(&host, &caller, &target, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );
    for expected in ["prompt", "gate", "tool", "observer"] {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .unwrap(),
            Some(expected)
        );
    }
}

struct MockDriver {
    id: ExternalAgentId,
    views: Option<tokio::sync::mpsc::UnboundedSender<ToolEnvironmentExclusions>>,
}
impl MockDriver {
    fn new(id: ExternalAgentId) -> Self {
        Self { id, views: None }
    }
}
struct MockRunner(ModelDescriptor, Option<ExternalAgentId>);
impl ExternalAgentDriver for MockDriver {
    fn id(&self) -> &ExternalAgentId {
        &self.id
    }
    fn capabilities(&self) -> ExternalAgentCapabilities {
        ExternalAgentCapabilities {
            compaction: self.views.is_some(),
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
            let specs = req.tool_specs;
            assert_eq!(specs.len(), 2);
            assert_eq!(specs[1].name().as_str(), "find_history");
            assert_eq!(specs[0].name().as_str(), NAME);
            let remote = self.views.as_ref().map(|views| {
                views.send(req.environment_exclusions).unwrap();
                self.id.clone()
            });
            Ok(Arc::new(MockRunner(req.descriptor, remote)) as Arc<dyn ExternalAgentRunner>)
        })
    }
    fn compact_session(
        &self,
        req: ExternalAgentCompactionRequest,
        _: PathBuf,
        _: String,
        _: String,
    ) -> BoxFuture<'_, Result<ExternalAgentCompactionResult, Fault>> {
        Box::pin(async move {
            self.views
                .as_ref()
                .expect("unexpected compaction")
                .send(req.environment_exclusions)
                .unwrap();
            Ok(ExternalAgentCompactionResult {
                outcome: CompactionOutcome::Unchanged {},
                context: None,
                usage: None,
                usage_source: None,
            })
        })
    }
    fn close_session(&self, _: &ExternalSessionKey) {}
    fn shutdown(&self) -> BoxFuture<'_, Result<(), Fault>> {
        Box::pin(async { Ok(()) })
    }
}
impl ExternalAgentRunner for MockRunner {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.0
    }
    fn usage_source(&self) -> Option<&ModelUsageSource> {
        None
    }
    fn run_turn(&self, req: ExternalAgentTurnRequest) -> BoxFuture<'_, ExternalTurnSettlement> {
        Box::pin(async move {
            let continuity = match &self.1 {
                Some(id) => RemoteContinuityEvidence::Confirmed {
                    reference: ExternalSessionRef {
                        external_agent: AgentSource::External(id.clone()),
                        session_id: "mock-session".into(),
                        resume_domain: None,
                    },
                    capability: ExternalResumeCapability::Durable,
                },
                None => RemoteContinuityEvidence::None,
            };
            req.sink.mark_business_input_dispatched();
            let result = async {
                req.sink
                    .execute_host_tool(NAME, json!({}), req.cancellation)
                    .await?;
                assert!(req.sink.try_complete_turn().await?.is_none());
                Ok(())
            }
            .await;
            ExternalTurnSettlement {
                result,
                delivery: RemoteDeliveryState::Delivered,
                continuity,
            }
        })
    }
}

async fn exercise(
    external: bool,
    mode: ApprovalMode,
    gate: ToolcallGateDecision,
    approval: Option<ApprovalDecision>,
    allowed: bool,
) {
    let tool = Echo::new("fixture", NAME, gate);
    let mut registry = ExtensionRegistry::default();
    let mut creation = request(selection(&[NAME]), None);
    creation.config.session_defaults.execution.approval = mode;
    let mut server = None;
    let mut cfg = if external {
        let id: ExternalAgentId = "mock".parse().unwrap();
        registry
            .register_package(&package("mock", |r| {
                r.register_driver(Arc::new(MockDriver::new(id.clone())))
            }))
            .unwrap();
        creation.config.source = AgentSource::External(id.clone());
        let mut cfg = config("");
        let provider = cfg.providers.get_mut("fixture").unwrap();
        provider.api = ProviderApi::External(id);
        provider.api_key_env.clear();
        cfg
    } else {
        let fixture = Server::start(vec![
            (tool_answer("echo-call", NAME, json!({})), None),
            (answer("done"), None),
        ])
        .await;
        let cfg = config(&fixture.endpoint);
        server = Some(fixture);
        cfg
    };
    cfg.tools = selection(&[NAME]);
    let builder = HostResourceBuilder::new(registry)
        .with_extension(package("fixture", |r| {
            r.register_tool_provider(tool.clone())?;
            r.register_before_toolcall(tool.clone())
        }))
        .unwrap();
    let candidate = if external {
        builder.prepare(cfg).await.unwrap()
    } else {
        prepare(&builder, cfg).await
    };
    let host = Host::memory_configured(candidate).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let created = host.create_agent_async(&caller, creation).await.unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    send(&host, &caller, &target, "echo");
    if let Some(server) = &mut server {
        assert_eq!(server.request().await["tools"][0]["function"]["name"], NAME);
    }
    if let Some(decision) = approval {
        let mut changes = host
            .session_states(&caller, &SessionTarget::from(&target))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let snapshot = host
                    .session_state(&caller, &SessionTarget::from(&target))
                    .unwrap();
                if let Some(waiting) = snapshot.data.pending_interactions.first() {
                    assert_eq!(waiting.name, NAME);
                    assert_eq!(tool.executions.load(Ordering::SeqCst), 0);
                    host.answer_interaction(
                        &caller,
                        InteractionAnswerRequest {
                            binding: BindingExpectation::Current {},
                            target: target.session_id.clone().into(),
                            operation_id: OperationId::new().unwrap(),
                            interaction_id: waiting.interaction_id.clone(),
                            decision,
                        },
                    )
                    .unwrap();
                    break;
                }
                changes.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
    }
    let turns = settled(&host, &caller, &target, 1).await;
    assert_eq!(turns[0].outcome, Some(TurnOutcome::Completed));
    assert_eq!(tool.gates.load(Ordering::SeqCst), 1);
    assert_eq!(tool.executions.load(Ordering::SeqCst), usize::from(allowed));
    let history = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    let outcome = history.iter().find_map(|row| match &row.item {
        HistoryItemData::ToolResult { result, .. } => Some(result.outcome),
        _ => None,
    });
    assert_eq!(
        outcome,
        Some(if allowed {
            ToolResultOutcome::Success
        } else {
            ToolResultOutcome::Denied
        })
    );
}

#[tokio::test]
async fn native_and_mcp_share_policy_hook_and_approval() {
    use ToolcallGateDecision::*;
    for external in [false, true] {
        exercise(external, ApprovalMode::Auto, Allow, None, true).await;
        exercise(
            external,
            ApprovalMode::Auto,
            Deny {
                reason: "gate denied".into(),
            },
            None,
            false,
        )
        .await;
        exercise(
            external,
            ApprovalMode::Ask,
            Allow,
            Some(ApprovalDecision::Deny),
            false,
        )
        .await;
        exercise(
            external,
            ApprovalMode::Auto,
            RequireApproval {
                prompt: "confirm echo".into(),
                risk: ApprovalRisk::Medium,
            },
            Some(ApprovalDecision::AllowOnce),
            true,
        )
        .await;
    }
}

// Exercise the actual host.json parser, publication path and persistent Agent.
struct Directory {
    root: tempfile::TempDir,
    file: serde_json::Value,
    extensions: serde_json::Value,
}
impl Directory {
    fn new(server: Option<&Server>, tools: &[&str]) -> Self {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("config");
        std::fs::create_dir_all(config.join("roles")).unwrap();
        std::fs::create_dir(config.join("agents")).unwrap();
        std::fs::write(
            config.join("roles/test.json"),
            serde_json::to_vec(&Role::default()).unwrap(),
        )
        .unwrap();
        let provider = match server {
            Some(server) => {
                json!({"api":"chat_completions","baseurl":baseurl(&server.endpoint),"api_key":"synthetic-fixture"})
            }
            None => json!({"api":"mock"}),
        };
        let mut agent = json!({"key":"worker", "name":"Test", "role":"test",
            "session_defaults":{"model":"test/model", "tools":selection(tools),"execution":{"approval":"auto"}}});
        if server.is_none() {
            agent["source"] = json!("mock");
        }
        std::fs::write(config.join("agents/test.json"), agent.to_string()).unwrap();
        let file = json!({"name":"Test", "logging": LogSettings::default(), "tools":selection(tools),
            "providers":{"fixture":provider},"models":[{"name":"test/model","provider":"fixture",
            "model":"fixture","context_window":128000,"reasoning":["auto"],"supports_tools":true}]});
        Self {
            root,
            file,
            extensions: json!({}),
        }
    }
    fn save(&self) {
        std::fs::write(
            self.root.path().join("config/extensions.json"),
            json!({"extensions": self.extensions}).to_string(),
        )
        .unwrap();
        std::fs::write(
            self.root.path().join("config/host.json"),
            self.file.to_string(),
        )
        .unwrap();
    }
    async fn open(&self, builder: &HostResourceBuilder) -> Arc<Host> {
        self.save();
        Host::open_directory_configured(
            self.root.path().join("data"),
            self.root.path().join("config"),
            |cfg| builder.prepare(cfg),
        )
        .await
        .unwrap()
    }
    async fn reload(&self, host: &Arc<Host>, caller: &CallerContext) -> HostReloadResult {
        self.save();
        host.reload(
            caller,
            HostReloadRequest {
                operation_id: OperationId::new().unwrap(),
                expected_revision: host.config_get(caller).unwrap().config_revision,
            },
        )
        .await
        .unwrap()
    }
    async fn apply(&self, host: &Arc<Host>, caller: &CallerContext) {
        let result = self.reload(host, caller).await;
        assert!(
            matches!(result, HostReloadResult::Applied { .. }),
            "{result:?}"
        );
    }
}
fn only_target(host: &Host, caller: &CallerContext) -> SessionRef {
    let [agent]: [AgentSummary; 1] = host.agents(caller).unwrap().try_into().unwrap();
    let [session]: [SessionSummary; 1] = agent.sessions.try_into().unwrap();
    SessionRef {
        agent_id: agent.id,
        session_id: session.id,
    }
}
async fn stop_fixture(host: &Arc<Host>, caller: &CallerContext) {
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
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn hot_toggle_removes_only_the_disabled_packages_tools_and_gates() {
    let a = Echo::new(
        "alpha",
        "alpha_echo",
        ToolcallGateDecision::Deny {
            reason: "blocked".into(),
        },
    );
    let b = Echo::new("beta", NAME, ToolcallGateDecision::Allow);
    let builder = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(package("alpha", |r| {
            r.register_tool_provider(a.clone())?;
            r.register_before_toolcall(a.clone())
        }))
        .unwrap()
        .with_extension(package("beta", |r| r.register_tool_provider(b.clone())))
        .unwrap();
    let mut server = Server::start(
        (1..=3)
            .flat_map(|n| {
                [
                    (tool_answer(&format!("call-{n}"), NAME, json!({})), None),
                    (answer("done"), None),
                ]
            })
            .collect(),
    )
    .await;
    let mut dir = Directory::new(Some(&server), &[NAME, "alpha_echo"]);
    let host = dir.open(&builder).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    for (n, enabled) in [(1, true), (2, false), (3, true)] {
        if n > 1 {
            dir.extensions = json!({"alpha":{"enabled":enabled,"backend":{}}});
            dir.apply(&host, &caller).await;
        }
        let packages = host.extensions(&caller).unwrap().packages;
        assert_eq!(packages[0].enabled, enabled);
        assert_eq!(
            packages[0].health,
            if enabled {
                ExtensionHealthState::Ready
            } else {
                ExtensionHealthState::Disabled
            }
        );
        assert_eq!(packages[1].health, ExtensionHealthState::Ready);
        send(&host, &caller, &target, "echo");
        let model_request = server.request().await;
        assert_eq!(
            model_request["tools"].as_array().unwrap().len(),
            if enabled { 3 } else { 2 }
        );
        server.request().await;
        assert_eq!(
            settled(&host, &caller, &target, n).await[n - 1].outcome,
            Some(TurnOutcome::Completed)
        );
        assert_eq!(a.gates.load(Ordering::SeqCst), if n == 3 { 2 } else { 1 });
        assert_eq!(b.executions.load(Ordering::SeqCst), usize::from(n >= 2));
    }
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn invalid_grants_and_missing_required_gate_reject_the_entire_reload() {
    let builder = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(package("fixture", |r| {
            r.register_tool_provider(Echo::new("fixture", NAME, ToolcallGateDecision::Allow))
        }))
        .unwrap();
    let server = Server::start(vec![]).await;
    let mut dir = Directory::new(Some(&server), &[NAME]);
    let host = dir.open(&builder).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let initial = host.extensions(&caller).unwrap();
    for extensions in [
        json!({"fixture":{"enabled":false,"backend":{"required":{"tools":[NAME]}}}}),
        json!({"fixture":{"backend":{"required":{"hooks_before_toolcall":["missing"]}}}}),
        json!({"fixture":{"backend":{"grants":{}}}}),
        json!({"typo":{"enabled":false,"backend":{}}}),
        json!({"fixture":{"ui":{}}}),
        json!({"panel":{"depends_on":["unknown"]}}),
        json!({"panel":{"depends_on":["fixture"]},"fixture":{"enabled":false,"backend":{}}}),
    ] {
        dir.extensions = extensions;
        let HostReloadResult::Failed { error, .. } = dir.reload(&host, &caller).await else {
            panic!("invalid extension was published")
        };
        assert_eq!(error.kind(), Some(FaultKind::HostConfigInvalid));
        assert_eq!(host.extensions(&caller).unwrap(), initial);
    }
    dir.extensions =
        json!({"panel":{"ui":{},"depends_on":["fixture"]},"second":{"depends_on":["panel"]}});
    dir.apply(&host, &caller).await;
    assert_eq!(host.extensions(&caller).unwrap().packages, initial.packages);
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn external_turn_and_compaction_keep_live_host_exclusions() {
    let (tx, mut views) = tokio::sync::mpsc::unbounded_channel();
    let builder = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(package("mock", |r| {
            r.register_driver(Arc::new(MockDriver {
                id: "mock".parse().unwrap(),
                views: Some(tx.clone()),
            }))
        }))
        .unwrap()
        .with_extension(package("fixture", |r| {
            r.register_tool_provider(Echo::new("fixture", NAME, ToolcallGateDecision::Allow))
        }))
        .unwrap();
    let mut dir = Directory::new(None, &[NAME]);
    dir.file["network"] = json!({"unused":{"proxy":"$FIXTURE_OLD"}});
    let host = dir.open(&builder).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    send(&host, &caller, &target, "first");
    assert_eq!(
        settled(&host, &caller, &target, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );
    let turn = views.try_recv().unwrap();
    assert_eq!(turn.names(), ["FIXTURE_OLD"]);
    host.session_compact(
        &caller,
        CompactRequest {
            binding: BindingExpectation::Current {},
            target: target.into(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    let compact = tokio::time::timeout(Duration::from_secs(5), views.recv())
        .await
        .unwrap()
        .unwrap();
    dir.file["network"] = json!({"unused":{"proxy":"$FIXTURE_NEW"}});
    dir.apply(&host, &caller).await;
    for view in [turn, compact] {
        assert_eq!(view.names(), ["FIXTURE_NEW", "FIXTURE_OLD"]);
    }
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn dormant_external_agent_preserves_history_and_recovers_on_reenable() {
    let builder = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(package("mock", |r| {
            r.register_driver(Arc::new(MockDriver::new("mock".parse().unwrap())))
        }))
        .unwrap()
        .with_extension(package("fixture", |r| {
            r.register_tool_provider(Echo::new("fixture", NAME, ToolcallGateDecision::Allow))
        }))
        .unwrap();
    let mut dir = Directory::new(None, &[NAME]);
    let host = dir.open(&builder).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    send(&host, &caller, &target, "first");
    assert_eq!(
        settled(&host, &caller, &target, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );
    let history = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    dir.extensions = json!({"mock":{"enabled":false,"backend":{}}});
    dir.apply(&host, &caller).await;
    assert!(
        host.extensions(&caller)
            .unwrap()
            .packages
            .iter()
            .all(|p| p.external_agent.is_none())
    );
    let error = host
        .send(
            &caller,
            SendMessage::new(
                MessageInput {
                    message_id: MessageId::new().unwrap(),
                    mode: MessageMode::FollowUp,
                    text: "blocked".into(),
                    in_reply_to: None,
                },
                target.clone(),
            ),
        )
        .unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionResourceMissing));
    let after = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(after).unwrap(),
        serde_json::to_value(history).unwrap()
    );
    dir.extensions = json!({"mock":{"enabled":true,"backend":{"required":{"driver":true}}}});
    dir.apply(&host, &caller).await;
    send(&host, &caller, &target, "second");
    let turns = settled(&host, &caller, &target, 2).await;
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[1].outcome, Some(TurnOutcome::Completed));
    stop_fixture(&host, &caller).await;
}

fn command_request(extension: &str, command: &str) -> ExtensionCallRequest {
    ExtensionCallRequest {
        operation_id: OperationId::new().unwrap(),
        expected_revision: None,
        expected_session_revision: None,
        extension_id: extension.parse().unwrap(),
        command: command.into(),
        args: None,
        session: None,
    }
}

struct StaticCommands(&'static str);
impl CommandProvider for StaticCommands {
    fn extension_id(&self) -> &str {
        "demo"
    }
    fn commands(&self) -> Vec<ExtensionCommandDescription> {
        vec![ExtensionCommandDescription {
            name: self.0.into(),
            description: "Show items".into(),
            scope: ExtensionCommandScope::Host,
        }]
    }
    fn call(&self, ctx: CommandContext) -> BoxFuture<'_, Result<CommandOutput, Fault>> {
        Box::pin(async move {
            assert!(ctx.session.is_none());
            Ok(CommandOutput {
                data: json!({"count":1}),
            })
        })
    }
}

#[test]
fn command_registration_is_atomic_and_names_are_package_scoped() {
    let mut registry = ExtensionRegistry::default();
    for name in ["", "-prefix", "Upper", "dot.name", "list"] {
        let failed = registry.register_package(&package("demo", |r| {
            r.register_command_provider(Arc::new(StaticCommands("list")))?;
            let _ = r.register_command_provider(Arc::new(StaticCommands(name)));
            Ok(())
        }));
        assert!(failed.is_err());
        assert!(registry.package_descriptions().is_empty());
    }
    assert!(
        registry
            .register_package(&package("other", |r| {
                r.register_command_provider(Arc::new(StaticCommands("list")))
            }))
            .is_err()
    );
}

#[tokio::test]
async fn host_commands_reject_session_context_without_resolving_it() {
    let builder = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(package("demo", |r| {
            r.register_command_provider(Arc::new(StaticCommands("list")))
        }))
        .unwrap();
    let host =
        Host::memory_configured(builder.prepare(HostConfig::default()).await.unwrap()).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    assert!(host.agent_infos(&caller).unwrap().is_empty());
    assert!(host.model_list(&caller).unwrap().is_empty());
    let snapshot = host.extensions(&caller).unwrap();
    assert_eq!(snapshot.packages[0].commands[0].name, "list");
    let mut request = command_request("demo", "list");
    request.expected_revision = Some(snapshot.config_revision + 1);
    let fault = host.extension_call(&caller, request).await.unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::HostConfigConflict));
    let result = host
        .extension_call(&caller, command_request("demo", "list"))
        .await
        .unwrap();
    assert_eq!(result.data, json!({"count":1}));
    let mut request = command_request("demo", "list");
    request.session = Some(ExtensionCallSession {
        binding: BindingExpectation::Current {},
        session_id: SessionId::new().unwrap(),
    });
    let error = host
        .extension_call(&caller, request.clone())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionInputInvalid));
    request.session = None;
    request.expected_session_revision = Some(1);
    let error = host.extension_call(&caller, request).await.unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionInputInvalid));
    stop_fixture(&host, &caller).await;
}

const PROCESS_FIXTURE: &str = r#"
import json, sys
def log(event):
    with open(sys.argv[1], 'a', newline='\n') as out:
        print(event, file=out)
for line in sys.stdin:
    request = json.loads(line)
    method = request['method']
    if method == 'ext.shutdown':
        assert sys.stdin.read() == ''
        log('shutdown')
        break
    p = request['params']
    if method == 'ext.initialize':
        assert p['settings'] == {'mode':'fixture'}
        assert 'turn.task_message_id' in p['host_capabilities']
        assert set(p['grants']) == {'tools','hooks.before_toolcall','hooks.observe','commands'}
        result = dict(ext_protocol_version=4,
            commands=[dict(name='show',description='Show session',scope='session')],
            tools=[dict(name='extension_echo',description='echo',input_schema={'type':'object'})],
            hooks=[dict(hook_id='policy',point='toolcall.before'),dict(hook_id='audit',point='toolcall.finished'),
                   dict(hook_id='other',point='toolcall.before',scope={'session':sys.argv[2]}),
                   dict(hook_id='done',point='turn.finished')])
    elif method == 'command.call':
        assert p['command'] == 'show' and 'cancel' not in p
        assert p['session']['session']['agent_id'] and 'agent_id' not in p['session']
        assert 'action' not in p and 'revision_token' not in p and 'cursor' not in p
        result = dict(data=p['session']['session'])
    elif method == 'hook.before_toolcall':
        assert p['hook_id'] == 'policy'
        identity = {key:p[key] for key in ['host_id','agent_id','session_id','turn_id']}
        if 'task_message_id' in p:
            identity['task_message_id'] = p['task_message_id']
        assert all(identity.values())
        result = dict(decision='deny', reason='blocked') if p['arguments'].get('block') else dict(decision='allow')
        log(result['decision'])
    elif method == 'hook.observe':
        assert 'payload' not in p
        log(p['outcome'] if p['point']=='turn.finished' else 'observe')
        result = {}
    else:
        assert method == 'tools.call' and not p['arguments'].get('block')
        assert p['context'] == identity
        log('execute:' + identity['task_message_id'] if 'task_message_id' in identity else 'execute')
        result = dict(status='completed',output='echo from python')
    print(json.dumps(dict(jsonrpc='2.0',id=request['id'],result=result)))
"#;

async fn wait_for_event(path: &std::path::Path, event: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if std::fs::read_to_string(path).is_ok_and(|log| log.lines().any(|line| line == event))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn process_fixture(log: &std::path::Path) -> serde_json::Value {
    json!({"python":{"backend":{
        "kind":"process", "settings":{"mode":"fixture"},
        "grants":{"tools":true,"hooks_before_toolcall":true,"hooks_observe":true,"commands":true},
        "required":{"tools":[NAME],"hooks_before_toolcall":["policy"],"hooks_observe":["audit"],"commands":["show"]},
        "process":{"command":"python3","args":["-u","-c",PROCESS_FIXTURE,log,SessionId::new().unwrap()]}
    }}})
}

#[tokio::test]
async fn process_tool_and_gate_share_only_the_current_native_or_external_task() {
    for external in [false, true] {
        let server = if external {
            None
        } else {
            let replies = (0..2)
                .flat_map(|n| {
                    [
                        (tool_answer(&format!("echo-{n}"), NAME, json!({})), None),
                        (answer("done"), None),
                    ]
                })
                .collect();
            Some(Server::start(replies).await)
        };
        let mut dir = Directory::new(server.as_ref(), &[NAME]);
        let log = dir.root.path().join("events");
        dir.extensions = process_fixture(&log);
        let builder = HostResourceBuilder::builtins()
            .unwrap()
            .with_extension(package("mock", |r| {
                r.register_driver(Arc::new(MockDriver::new("mock".parse().unwrap())))
            }))
            .unwrap();
        let host = dir.open(&builder).await;
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let target = only_target(&host, &caller);
        let task = host
            .session_delegate(
                &caller,
                SessionDelegateRequest {
                    target: (&target).into(),
                    binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                    message_id: None,
                    text: "echo".into(),
                    model: None,
                    reasoning: None,
                    allow_delegation: None,
                },
            )
            .unwrap()
            .result
            .task_message_id;
        assert_eq!(
            settled(&host, &caller, &target, 1).await[0].outcome,
            Some(TurnOutcome::Completed)
        );
        send(&host, &caller, &target, "echo");
        assert_eq!(
            settled(&host, &caller, &target, 2).await[1].outcome,
            Some(TurnOutcome::Completed)
        );
        let events = std::fs::read_to_string(log).unwrap();
        let executions: Vec<_> = events
            .lines()
            .filter(|line| line.starts_with("execute"))
            .collect();
        assert_eq!(executions, [format!("execute:{task}"), "execute".into()]);
        stop_fixture(&host, &caller).await;
    }
}

#[tokio::test]
async fn process_tool_gate_and_observer_follow_real_directory_reload() {
    let server = Server::start(vec![
        (tool_answer("allowed", NAME, json!({"block":false})), None),
        (tool_answer("denied", NAME, json!({"block":true})), None),
        (answer("done"), None),
    ])
    .await;
    let mut dir = Directory::new(Some(&server), &[NAME]);
    let log = dir.root.path().join("events");
    let builder = HostResourceBuilder::builtins().unwrap();
    dir.extensions = process_fixture(&log);
    let host = dir.open(&builder).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    let package = host.extensions(&caller).unwrap().packages.remove(0);
    assert_eq!(package.kind, ExtensionKind::Process);
    assert_eq!(package.tools, [NAME]);
    assert_eq!(package.commands[0].name, "show");
    let mut req = command_request("python", "show");
    let error = host.extension_call(&caller, req.clone()).await.unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionResourceMissing));
    let revision = host
        .session_info(&caller, &SessionTarget::from(&target))
        .unwrap()
        .config_revision;
    req.session = Some(ExtensionCallSession {
        session_id: target.session_id.clone(),
        binding: BindingExpectation::Current {},
    });
    req.expected_session_revision = Some(revision + 1);
    let error = host.extension_call(&caller, req.clone()).await.unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionConfigConflict));
    req.expected_session_revision = Some(revision);
    let result = host.extension_call(&caller, req).await.unwrap();
    assert_eq!(result.data, json!(target));
    send(&host, &caller, &target, "echo");
    assert_eq!(
        settled(&host, &caller, &target, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );
    let history = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    let outcomes: Vec<_> = history
        .iter()
        .filter_map(|r| match &r.item {
            HistoryItemData::ToolResult { result, .. } => Some(result.outcome),
            _ => None,
        })
        .collect();
    assert_eq!(
        outcomes,
        [ToolResultOutcome::Success, ToolResultOutcome::Denied]
    );
    wait_for_event(&log, "observe").await;
    wait_for_event(&log, "completed").await;
    let narrowed = dir.root.path().join("narrowed");
    dir.extensions["python"]["backend"]["process"]["args"][3] = json!(narrowed);
    dir.extensions["python"]["backend"]["required"]["hooks_before_toolcall"] = json!(["other"]);
    assert!(matches!(
        dir.reload(&host, &caller).await,
        HostReloadResult::Failed { .. }
    ));
    assert_eq!(std::fs::read_to_string(narrowed).unwrap(), "shutdown\n");
    dir.extensions["python"]["backend"]["required"]["hooks_before_toolcall"] = json!(["policy"]);
    let rejected_log = dir.root.path().join("rejected");
    dir.extensions["python"]["backend"]["process"]["args"][3] = json!(rejected_log);
    dir.extensions["python"]["backend"]["required"]["hooks_before_prompt"] = json!(["missing"]);
    assert!(matches!(
        dir.reload(&host, &caller).await,
        HostReloadResult::Failed { .. }
    ));
    assert_eq!(
        std::fs::read_to_string(&rejected_log)
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        ["shutdown"]
    );
    assert_eq!(
        host.extensions(&caller).unwrap().packages[0].health,
        ExtensionHealthState::Ready
    );
    dir.extensions = json!({"python":{"backend":{"kind":"process"},"enabled":false}});
    dir.apply(&host, &caller).await;
    assert!(
        host.extensions(&caller).unwrap().packages[0]
            .commands
            .is_empty()
    );
    let error = host
        .extension_call(&caller, command_request("python", "show"))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::HostMethodUnavailable));
    let tools = host
        .tool_list_for_session(&caller, &SessionTarget::from(&target))
        .unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].name().as_str(), "find_history");
    assert_eq!(
        host.extensions(&caller).unwrap().packages[0].health,
        ExtensionHealthState::Disabled
    );
    wait_for_event(&log, "shutdown").await;
    let events = std::fs::read_to_string(log).unwrap();
    assert_eq!(
        events
            .lines()
            .filter(|line| *line != "observe")
            .collect::<Vec<_>>(),
        ["allow", "execute", "deny", "completed", "shutdown"]
    );
    stop_fixture(&host, &caller).await;
}

// Each declaration starts its own interpreter. No ACP or MCP dependencies.
const ECOSYSTEM: &str = r#"
import json, os, sys
mode = sys.argv[1]
if mode == 'environment':
    assert os.environ['HOST_ENV_PROBE'] == '1' and 'EXTRA_SECRET' not in os.environ
previous = None
compactions = iter(['compacted','unchanged','failed','cancelled','invalid'])
steer = False
def log(*parts):
    with open(sys.argv[2], 'a', newline='\n') as out: print(*parts, file=out)
def write(**frame):
    print(json.dumps(dict(jsonrpc='2.0', **frame)))
def business_frames():
    # Config inspection remains available even while a Turn or compaction is gated.
    for line in sys.stdin:
        frame = json.loads(line)
        if frame.get('method') != 'driver.config.inspect':
            yield frame
            continue
        p = frame['params']
        if p['mode'] == 'validate':
            result = dict(normalized_config=p.get('external_agent'))
        else:
            assert p['mode'] == 'runtime'
            result = dict(recovery_scope='fixture')
        write(id=frame['id'],result=result)
frames = business_frames()
def read():
    global steer
    while True:
        frame = next(frames)
        if frame.get('method') != 'driver.turn.steer_available': return frame
        assert frame['params'] == {'callback_token':token}
        steer = True
def callback(method, token, bad=False, **params):
    write(method='turn.'+method, id=method, params=dict(callback_token=token, **params))
    if mode == 'nested' and method == 'execute_host_tool':
        for expected, result in [('hook.before_toolcall', dict(decision='allow')),
                                 ('tools.call', dict(status='completed',output='python echo'))]:
            request = read()
            assert request['method'] == expected
            write(id=request['id'], result=result)
    reply = read()
    assert reply['id'] == method and reply['jsonrpc'] == '2.0'
    if bad:
        assert reply['error']['code'] == -32602 and 'result' not in reply
    else:
        return reply['result']
for frame in frames:
    method, p = frame['method'], frame['params']
    if method == 'ext.shutdown': break
    if mode == 'queued': assert method != 'driver.turn.steer_available'
    if mode == 'busy' and method == '$/cancelRequest': continue
    if method in ('driver.session.close','driver.turn.start','driver.session.compact'):
        assert isinstance(p['remote_generation'], int) and p['remote_generation'] >= 0
    if mode == 'close' and method in ('driver.session.close','driver.turn.start','driver.session.compact'):
        log(method,p['session_id'])
    if method in ('driver.session.close','driver.turn.steer_available'): continue
    if method == 'ext.initialize':
        plugin = p['extension_id']
        if mode == 'ordered':
            log(plugin)
        assert p['ext_protocol_version'] == 4
        result = dict(ext_protocol_version=4)
        if plugin == 'mock':
            result['driver'] = dict(system_prompt_append=True,compaction=mode in ('compact','busy','close'),
                approval=mode in ('approval','disconnect','steer','budget'),dynamic_prompt_fragments=mode=='prompt')
            result['driver'].update(resume_capability='durable',strict_recovery=True)
            if mode != 'unscoped':
                result['driver']['resume_domain'] = 'other' if mode == 'other' else 'fixture'
            if mode == 'close' and len(sys.argv) > 3:
                result['driver']['resume_domain'] = sys.argv[3]
            if mode in ('prompt','required'):
                result['hooks'] = [dict(hook_id='fragment',point='prompt.before',required=True)]
            if mode == 'disconnect':
                result['commands'] = [dict(name='exit',description='Exit',scope='host')]
        if plugin == 'echo' or mode in ('nested','busy'):
            result['tools'] = [dict(name='extension_echo',description='echo',input_schema={'type':'object'})]
        if plugin == 'policy' or mode == 'nested':
            result['hooks'] = [dict(hook_id='check',point='toolcall.before',priority=10)]
        elif plugin == 'panel':
            result['commands'] = [dict(name='show',description='Show list',scope='host')]
    elif method == 'hook.before_prompt':
        result = dict(fragment='current prompt')
    elif method == 'driver.session.compact':
        assert mode != 'busy'
        assert p['expected_recovery_scope'] == 'fixture'
        assert p['remote_session_id'] == 'remote-1'
        if mode == 'close':
            log('compact_occupying')
            cancel = read()
            assert cancel['method'] == '$/cancelRequest' and cancel['params']['id'] == frame['id']
            result = dict(outcome='cancelled')
        else:
            outcome = next(compactions)
            if outcome == 'cancelled':
                with open(sys.argv[2],'w') as f: print('ready',file=f)
                cancel = read()
                assert cancel['method'] == '$/cancelRequest' and cancel['params']['id'] == frame['id']
            result = dict(outcome=outcome,usage=dict(input_tokens=17))
            if outcome in ('compacted','invalid'):
                result.update(compaction=dict(compaction_id='checkpoint'),context=dict(used_tokens=12))
                if outcome == 'invalid': result['outcome'] = 'unchanged'
    elif method == 'tools.call':
        assert plugin == 'echo' and 'callback_token' not in p and p['call_id'].startswith('hc_')
        assert not p['arguments']['block']
        result = dict(status='completed',output='python echo')
    elif method == 'hook.before_toolcall':
        assert plugin == 'policy' and p['tool_call_id'].startswith('hc_')
        result = dict(decision='deny',reason='blocked') if p['arguments']['block'] else dict(decision='allow')
    elif method == 'command.call':
        assert plugin == 'panel' and p['command'] == 'show'
        assert 'session' not in p and 'workspace_root' not in p
        assert 'revision_token' not in p and 'cursor' not in p
        result = dict(data='available')
    else:
        assert method == 'driver.turn.start' and plugin == 'mock'
        token = p['callback_token']
        steer = False
        assert p['expected_recovery_scope'] == 'fixture'
        if mode in ('other','unscoped'):
            assert p['resume_remote_session_id'] is None and 'first' in p['input_messages'][0]['content']
        assert token != previous and p['input_messages'][0]['content'] and p['session_id'] and p['turn_id']
        assert isinstance(p['system_prompt_append'],str) and p['host_tool_specs'][0]['name'] == 'extension_echo'
        assert p['approval_mode'] == ('ask' if mode == 'budget' else 'auto')
        assert p['prompt_fragments'] == (['current prompt'] if mode == 'prompt' else [])
        resume = p['resume_remote_session_id']
        if mode == 'close':
            assert resume == ('remote-1' if p.get('external_agent') == {'profile':'changed'} else None)
        elif mode not in ('queued','busy'):
            assert resume == ('remote-1' if previous is not None or mode == 'next' else None)
        if resume is None:
            callback('remote_creation',token,action='begin')
            callback('remote_creation',token,action='bind',remote_session_id='remote-1')
        else:
            assert resume == 'remote-1'
        callback('dispatched',token)
        if mode == 'budget':
            assert callback('request_approval',token,call_id='a',tool_name='peer',
                prompt='Confirm',risk='medium') == {'approved':True}
        if mode == 'deltas':
            for step in ('first','second'):
                callback('delta',token,channel='text',delta=step)
                log(step)
                signal = next(frames) if step == 'first' else read()
                if step == 'first':
                    assert signal['method'] == 'driver.turn.steer_available'
                    assert callback('claim_steering',token)['steering'] == 'continue'
                else:
                    assert signal['method'] == '$/cancelRequest' and signal['params']['id'] == frame['id']
                    log('cancelled')
            write(id=frame['id'],result=dict(delivery='delivered', continuity_confirmed=False))
            continue
        if mode == 'queued':
            if previous is None:
                with open(sys.argv[2],'w') as f: print('holding',file=f)
            if not steer:
                signal = next(frames)
                assert signal['method'] == 'driver.turn.steer_available' and signal['params'] == {'callback_token':token}
            if previous is None:
                callback('execute_host_tool','forged',bad=True,name='extension_echo',arguments={'block':False})
                callback('claim_steering','forged',bad=True)
            assert callback('claim_steering',token)['steering'] == 'continue'
        if mode == 'busy' and previous is not None:
            write(method='turn.execute_host_tool',id='hold',params=dict(
                callback_token=token,name='extension_echo',arguments={'block':False}))
            request = read()
            assert request['method'] == 'tools.call'
            with open(sys.argv[2],'w') as f: print('busy',file=f)
            assert read()['method'] == '$/cancelRequest'
            write(id=request['id'],result=dict(status='failed',output='cancelled'))
            write(id=frame['id'],result=dict(delivery='delivered', continuity_confirmed=False))
            continue
        if mode in ('hang','next'):
            # The old process holds this lock until exit. Its successor must acquire
            # it immediately, without a POSIX-only PID probe or waiting out a race.
            import sqlite3
            lifecycle_lock = sqlite3.connect(sys.argv[2] + '.db', timeout=0)
            lifecycle_lock.execute('BEGIN EXCLUSIVE')
        if mode == 'hang':
            callback('observed_tool_start',token,call_id='unfinished',name='peer',arguments={})
            with open(sys.argv[2],'w') as f: print('ready',file=f)
            cancel = read()
            assert cancel['method'] == '$/cancelRequest' and cancel['params']['id'] == frame['id']
            log('cancelled')
            assert not sys.stdin.read()
            break
        if mode in ('approval','disconnect','steer'):
            args = dict(tool_name='observed',prompt='Confirm external tool',risk='medium')
            callback('request_approval',token,bad=True,call_id='hc_0',**args)
            if mode == 'disconnect':
                write(method='turn.request_approval',id='exit',params=dict(callback_token=token,call_id='a',**args))
                assert read()['method'] == 'command.call'
                sys.exit(0)
            if mode == 'steer':
                callback('observed_tool_start',token,call_id='live',name='peer',arguments={})
            assert callback('request_approval',token,call_id='a',**args) == {'approved':True}
            if mode == 'approval':
                assert callback('request_approval',token,call_id='b',**args) == {'approved':False}
            else:
                assert callback('claim_steering',token) == {'steering':None}
                assert not callback('try_complete',token)['completed']
                callback('observed_tool_finish',token,call_id='live',outcome='success',output='ok')
                callback('delta',token,channel='text',delta='before steer')
                callback('wave_finish',token)
                if not steer:
                    signal = next(frames)
                    assert signal['method'] == 'driver.turn.steer_available' and signal['params'] == {'callback_token':token}
                claimed = callback('claim_steering',token)
                assert claimed == {'steering': 'continue'}
        if mode == 'security':
            callback('execute_host_tool',previous or 'forged',bad=True,name='extension_echo',arguments={'block':False})
            callback('request_approval',token,bad=True,call_id='a',tool_name='peer',prompt='prompt',risk='medium')
        elif mode == 'close':
            if 'hold' in p['input_messages'][0]['content']:
                # This sibling pins the retiring generation until it receives
                # the first Session's close on this same connection.
                log('holding')
                close = read()
                assert close['method'] == 'driver.session.close' and isinstance(close['params']['remote_generation'],int)
                log('closed',close['params']['session_id'])
            elif 'occupy' in p['input_messages'][0]['content']:
                log('occupying')
                cancel = read()
                assert cancel['method'] == '$/cancelRequest'
                write(id=frame['id'],result=dict(delivery='delivered', continuity_confirmed=False))
                continue
        elif mode not in ('queued','busy'):
            callback('observed_tool_start',token,call_id='a',name='observed',arguments={})
            if mode == 'plain':
                callback('context_usage',token,used_tokens=100,window_tokens=200)
                callback('external_compaction',token)
                callback('context_usage',token,used_tokens=7,model='forged')
                callback('title',token,title='External title')
                for key in ('a','hc_0',''):
                    callback('observed_tool_start',token,bad=True,call_id=key,name='observed',arguments={})
                callback('observed_tool_start',token,call_id='b',name='second',arguments={})
                callback('observed_tool_output',token,call_id='b',stream='stdout',chunk='running')
                callback('observed_tool_finish',token,call_id='b',outcome='success',output='second')
                callback('observed_tool_finish',token,bad=True,call_id='b',outcome='success',output='again')
                callback('observed_tool_output',token,bad=True,call_id='b',stream='stdout',chunk='late')
            callback('observed_tool_finish',token,call_id='a',outcome='success',output='peer')
            if mode == 'nested':
                callback('delta',token,channel='text',delta='before tool')
            tool = callback('execute_host_tool',token,name='extension_echo',arguments={'block':False})
            assert tool == dict(outcome='success',output='python echo')
            if mode == 'mixed':
                blocked = callback('execute_host_tool',token,name='extension_echo',arguments={'block':True})
                assert blocked['outcome'] == 'denied'
        write(method='turn.delta',params=dict(callback_token=token,channel='text',delta='streamed'))
        callback('wave_finish',token,usage=dict(output_tokens=3))
        if mode == 'mixed':
            continuation = callback('try_complete',token)
            assert not continuation['completed'] and 'continue' in continuation['steering']
            callback('delta',token,channel='text',delta='continued')
            callback('wave_finish',token)
        assert callback('try_complete',token)['completed']
        if mode == 'security':
            callback('remote_creation',token,bad=True,action='bind',remote_session_id='tampered')
        previous = token
        result = dict(delivery='delivered', continuity_confirmed=True, remote_session_id='remote-1')
    write(id=frame['id'],result=result)
"#;

fn driver_directory(mode: &str) -> Directory {
    let mut dir = Directory::new(None, &[NAME]);
    let process =
        json!({"command":"python3","args":["-u","-c",ECOSYSTEM,mode],"max_concurrency":4});
    dir.extensions = json!({
        "mock":{"backend":{"kind":"process","process":process,"grants":{"driver":true},"required":{"driver":true}}},
        "echo":{"backend":{"kind":"process","process":process,"grants":{"tools":true},"required":{"tools":[NAME]}}}
    });
    let backend = &mut dir.extensions["mock"]["backend"];
    if matches!(mode, "approval" | "steer" | "disconnect" | "budget") {
        backend["grants"]["driver_approval"] = json!(true);
    }
    if mode == "disconnect" {
        backend["grants"]["commands"] = json!(true);
    }
    if matches!(mode, "prompt" | "required") {
        backend["grants"]["hooks_before_prompt"] = json!(true);
    }
    if matches!(mode, "hang" | "compact" | "queued" | "busy" | "deltas") {
        backend["process"]["args"]
            .as_array_mut()
            .unwrap()
            .push(json!(dir.root.path().join("signal")));
    }
    if mode == "mixed" {
        dir.extensions["policy"] = json!({"backend":{"kind":"process","process":process,
            "grants":{"hooks_before_toolcall":true},"required":{"hooks_before_toolcall":["check"]}}});
        dir.extensions["panel"] = json!({"backend":{"kind":"process","process":process,
            "grants":{"commands":true},"required":{"commands":["show"]}}});
    }
    dir
}

#[tokio::test]
async fn processes_start_by_dependency_level_then_id() {
    let mut dir = driver_directory("ordered");
    let log = dir.root.path().join("order");
    dir.extensions["echo"]["depends_on"] = json!(["mock"]);
    dir.extensions["zulu"] = json!({"backend":{"kind":"process","process":dir.extensions["mock"]["backend"]["process"]}});
    for entry in dir.extensions.as_object_mut().unwrap().values_mut() {
        entry["backend"]["process"]["args"]
            .as_array_mut()
            .unwrap()
            .push(json!(log));
    }
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    assert_eq!(
        std::fs::read_to_string(log)
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        ["mock", "zulu", "echo"]
    );
    stop_fixture(&host, &connection.caller()).await;
}

#[tokio::test]
async fn first_process_launch_excludes_embedding_credentials() {
    if std::env::var_os("HOST_ENV_PROBE").is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "extension_tools::first_process_launch_excludes_embedding_credentials",
            ])
            .env("HOST_ENV_PROBE", "1")
            .env("EXTRA_SECRET", "synthetic")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    assert!(std::env::var_os("EXTRA_SECRET").is_some());
    let builder = HostResourceBuilder::builtins()
        .unwrap()
        .with_excluded_env_names(["EXTRA_SECRET".into()]);
    let dir = driver_directory("environment");
    let host = dir.open(&builder).await;
    let connection = host.connect().unwrap();
    stop_fixture(&host, &connection.caller()).await;

    let initial = HostResourceBuilder::builtins().unwrap();
    let mut config = HostConfig::default();
    config.remote.access_key_env = Some("EXTRA_SECRET".into());
    let host = Host::memory_configured(initial.prepare(config).await.unwrap()).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let fresh = HostResourceBuilder::builtins()
        .unwrap()
        .with_excluded_env_names(["EMBEDDER_EXTRA".into()])
        .with_environment_exclusions(host.tool_environment_exclusions());
    let loaded =
        minicore_host_core::config::load_config_directory(dir.root.path().join("config")).unwrap();
    let candidate = fresh.prepare(loaded.host).await.unwrap();
    assert!(matches!(
        host.reload_configuration(&caller, 0, candidate)
            .await
            .unwrap(),
        HostReloadResult::Applied { .. }
    ));
    assert_eq!(
        host.tool_environment_exclusions().names(),
        ["EMBEDDER_EXTRA", "EXTRA_SECRET"]
    );
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn single_slot_driver_calls_own_gate_and_tool_after_committing_delta() {
    let mut dir = driver_directory("nested");
    dir.extensions.as_object_mut().unwrap().remove("echo");
    let mock = &mut dir.extensions["mock"]["backend"];
    mock["process"]["max_concurrency"] = json!(1);
    mock["grants"] = json!({"driver":true,"tools":true,"hooks_before_toolcall":true});
    mock["required"] = json!({"driver":true,"tools":[NAME],"hooks_before_toolcall":["check"]});
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    send(&host, &caller, &target, "nested");
    assert_driver_completed(&host, &caller, &target, 1).await;
    let history = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    let mut rows = history.iter();
    assert!(rows.any(|row| {
        let HistoryItemData::Assistant { response } = &row.item else {
            return false;
        };
        matches!(response.content.as_slice(),
            [minicore_host_runtime::model::AssistantPart::Text(text)] if text.as_ref() == "before tool")
    }));
    assert!(rows.any(|row| matches!(&row.item,
        HistoryItemData::ToolResult { tool_call_id, result, .. }
            if tool_call_id.as_str() == "hc_0" && result.output.content().as_str() == "python echo"
    )));
    stop_fixture(&host, &caller).await;
}

async fn assert_driver_completed(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
    count: usize,
) {
    let turns = settled(host, caller, target, count).await;
    let turn = &turns[count - 1];
    assert_eq!(
        turn.outcome,
        Some(TurnOutcome::Completed),
        "Turn {count}: {:?}",
        turn.fault
    );
}

#[tokio::test]
async fn process_driver_streams_commits_and_resumes_saved_remote_session() {
    let dir = driver_directory("plain");
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    let discovery = host.extensions(&caller).unwrap();
    assert_eq!(
        discovery.packages[1]
            .external_agent
            .as_ref()
            .map(|d| d.id.as_str()),
        Some("mock")
    );
    let mut events = host
        .events_subscribe(
            &caller,
            SubscribeRequest {
                push_kinds: None,
                scope: SubscriptionScope::Session {
                    session_id: target.session_id.clone(),
                },
                categories: [EventCategory::Output].into_iter().collect(),
            },
        )
        .unwrap();
    send(&host, &caller, &target, "first");
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut output = false;
        loop {
            if let ObservationNotification::Event(event) = events.recv().await.unwrap().unwrap() {
                match event.event {
                    ObservationEvent::Activity(ActivityEvent::ToolOutput { source, data }) => {
                        assert_eq!(source.tool_call_id.as_str(), "po_1");
                        assert_eq!(data.text, "running");
                        output = true;
                    }
                    ObservationEvent::Activity(ActivityEvent::ModelOutput { data, .. }) => {
                        assert!(output);
                        assert_eq!(data.text, "streamed");
                        break;
                    }
                    _ => {}
                }
            }
        }
    })
    .await
    .unwrap();
    assert_driver_completed(&host, &caller, &target, 1).await;
    let metadata = dir
        .root
        .path()
        .join("data/sessions")
        .join(target.session_id.as_str())
        .join("session.json");
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(metadata).unwrap()).unwrap();
    assert_eq!(
        saved["data"]["external_continuity"]["reference"]["session_id"],
        "remote-1"
    );
    assert_eq!(
        saved["data"]["external_continuity"]["reference"]["resume_domain"],
        "fixture"
    );
    assert_eq!(
        host.session_info(&caller, &SessionTarget::from(&target))
            .unwrap()
            .title
            .as_deref(),
        Some("External title")
    );
    send(&host, &caller, &target, "second");
    let turns = settled(&host, &caller, &target, 2).await;
    assert_eq!(turns[1].outcome, Some(TurnOutcome::Completed));
    assert_eq!(turns[1].context_used_tokens, Some(7));
    assert_eq!(turns[1].context_window_tokens, None);
    let history = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    let results: Vec<_> = history
        .iter()
        .filter_map(|row| match &row.item {
            HistoryItemData::ToolResult {
                tool_call_id,
                result,
                ..
            } => Some((tool_call_id.as_str(), result.output.content().as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(
        results,
        [
            ("po_1", "second"),
            ("po_0", "peer"),
            ("hc_0", "python echo"),
            ("po_1", "second"),
            ("po_0", "peer"),
            ("hc_0", "python echo")
        ]
    );
    let turns: Vec<_> = history
        .split_inclusive(|row| matches!(row.item, HistoryItemData::TurnFinished { .. }))
        .collect();
    assert_eq!(turns.len(), 2);
    for turn in turns {
        let first_result = turn
            .iter()
            .position(|r| matches!(r.item, HistoryItemData::ToolResult { .. }))
            .unwrap();
        let HistoryItemData::Assistant { response } = &turn[first_result - 1].item else {
            panic!("missing observed tool wave");
        };
        use minicore_host_runtime::model::AssistantPart::ToolCall;
        assert!(
            matches!(response.content.as_slice(), [ToolCall(a), ToolCall(b)]
            if a.tool_call_id().as_str() == "po_0" && b.tool_call_id().as_str() == "po_1")
        );
        let [.., assistant, finished] = turn else {
            panic!("missing final assistant and terminal records");
        };
        assert!(
            matches!(&finished.item, HistoryItemData::TurnFinished { terminal, .. }
            if terminal.outcome == TurnOutcome::Completed)
        );
        let HistoryItemData::Assistant { response } = &assistant.item else {
            panic!("expected assistant before TurnFinished");
        };
        assert_eq!(response.usage.output_tokens(), Some(3));
        assert!(matches!(response.content.as_slice(),
            [minicore_host_runtime::model::AssistantPart::Text(text)] if text.as_ref() == "streamed"));
    }
    stop_fixture(&host, &caller).await;
}

async fn sibling(host: &Arc<Host>, caller: &CallerContext, first: &SessionRef) -> SessionRef {
    let created = host
        .create_session_async(
            caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: AgentRef {
                    host_id: host.info(caller).unwrap().host_id,
                    agent_id: first.agent_id.clone(),
                },
                mode: None,
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    SessionRef {
        agent_id: first.agent_id.clone(),
        session_id: created.session_id.unwrap(),
    }
}

async fn exercise_driver_close(reload: bool) {
    let mut dir = driver_directory("close");
    let old = dir.root.path().join("old");
    let new = dir.root.path().join("new");
    dir.extensions["mock"]["backend"]["process"]["args"]
        .as_array_mut()
        .unwrap()
        .push(json!(old));
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    send(&host, &caller, &target, "first");
    assert_driver_completed(&host, &caller, &target, 1).await;
    let pinned = if reload {
        let other = sibling(&host, &caller, &target).await;
        send(&host, &caller, &other, "hold");
        wait_for_event(&old, "holding").await;
        dir.extensions["mock"]["backend"]["process"]["args"][4] = json!(new);
        dir.apply(&host, &caller).await;
        Some(other)
    } else {
        None
    };
    crate::support::session_update::commit_session_config(
        &host,
        &caller,
        &target,
        host.session_info(&caller, &SessionTarget::from(&target))
            .unwrap()
            .config_revision,
        &SessionConfigPatch {
            external_agent: NullablePatch::Set(
                ExternalAgentConfig::from_json_value(json!({"profile":"changed"})).unwrap(),
            ),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    send(&host, &caller, &target, "second");
    assert_driver_completed(&host, &caller, &target, 2).await;
    let id = &target.session_id;
    if let Some(other) = pinned {
        wait_for_event(&old, &format!("closed {id}")).await;
        assert_driver_completed(&host, &caller, &other, 1).await;
        assert_eq!(
            std::fs::read_to_string(new).unwrap(),
            format!("driver.turn.start {id}\n")
        );
    } else {
        assert_eq!(
            std::fs::read_to_string(old).unwrap(),
            format!("driver.turn.start {id}\ndriver.session.close {id}\ndriver.turn.start {id}\n")
        );
    }
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn invalidated_session_close_precedes_next_turn_on_the_wire() {
    exercise_driver_close(false).await;
}

#[tokio::test]
async fn close_follows_the_bound_process_across_reload() {
    exercise_driver_close(true).await;
}

async fn close_pinned_session_after_reload(fresh_builder: bool) {
    let mut dir = driver_directory("close");
    let old = dir.root.path().join("old");
    let new = dir.root.path().join("new");
    dir.extensions["mock"]["backend"]["process"]["args"]
        .as_array_mut()
        .unwrap()
        .push(json!(old));
    dir.save();
    let mut loaded =
        minicore_host_core::config::load_config_directory(dir.root.path().join("config")).unwrap();
    let builder = HostResourceBuilder::builtins().unwrap();
    let host = Host::memory_configured(builder.prepare(loaded.host).await.unwrap()).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut create = request(selection(&[NAME]), None);
    create.config = loaded.agents.remove(0).config;
    let created = host.create_agent_async(&caller, create).await.unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    send(&host, &caller, &target, "first");
    assert_driver_completed(&host, &caller, &target, 1).await;
    let pinned = sibling(&host, &caller, &target).await;
    send(&host, &caller, &pinned, "hold");
    wait_for_event(&old, "holding").await;

    let args = dir.extensions["mock"]["backend"]["process"]["args"]
        .as_array_mut()
        .unwrap();
    args[4] = json!(new);
    let next_builder = if fresh_builder {
        HostResourceBuilder::builtins()
            .unwrap()
            .with_environment_exclusions(host.tool_environment_exclusions())
    } else {
        args.push(json!("different-domain"));
        builder
    };
    dir.save();
    let config = minicore_host_core::config::load_config_directory(dir.root.path().join("config"))
        .unwrap()
        .host;
    let next = next_builder.prepare(config).await.unwrap();
    assert!(matches!(
        host.reload_configuration(&caller, 0, next).await.unwrap(),
        HostReloadResult::Applied { .. }
    ));
    if !fresh_builder {
        let mut message =
            SendMessage::new(crate::support::persistent::input("full history"), &target);
        message.history_scope = Some(HistoryScope::FullRawRoute);
        let fault = host.send(&caller, message).unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::SessionConfigInvalid));
        assert!(fault.message().contains("/fork"));
    }

    let probe = sibling(&host, &caller, &target).await;
    owners::close_session(&host, &caller, &target).unwrap();
    wait_for_event(&old, &format!("closed {}", target.session_id)).await;
    assert_driver_completed(&host, &caller, &pinned, 1).await;
    // A later start on B fences any close notification queued for B.
    send(&host, &caller, &probe, "probe");
    assert_driver_completed(&host, &caller, &probe, 1).await;
    assert_eq!(
        std::fs::read_to_string(new).unwrap(),
        format!("driver.turn.start {}\n", probe.session_id)
    );
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn rejected_full_replay_does_not_steal_the_previous_process_close_route() {
    close_pinned_session_after_reload(false).await;
}

#[tokio::test]
async fn close_reaches_a_pinned_generation_from_an_independent_builder() {
    close_pinned_session_after_reload(true).await;
}

#[tokio::test]
async fn presend_cancelled_turn_does_not_steal_previous_process_close_route() {
    let mut dir = driver_directory("close");
    let old = dir.root.path().join("old");
    let new = dir.root.path().join("new");
    dir.extensions["mock"]["backend"]["process"]["args"]
        .as_array_mut()
        .unwrap()
        .push(json!(old));
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    send(&host, &caller, &target, "first");
    assert_driver_completed(&host, &caller, &target, 1).await;

    let pinned = sibling(&host, &caller, &target).await;
    send(&host, &caller, &pinned, "hold");
    wait_for_event(&old, "holding").await;

    dir.extensions["mock"]["backend"]["process"]["args"][4] = json!(new);
    dir.extensions["mock"]["backend"]["process"]["max_concurrency"] = json!(1);
    dir.apply(&host, &caller).await;

    let blocker = sibling(&host, &caller, &target).await;
    send(&host, &caller, &blocker, "occupy");
    wait_for_event(&new, "occupying").await;

    send(&host, &caller, &target, "blocked");
    let target_turn_id = tokio::time::timeout(Duration::from_secs(5), async {
        let mut states = host
            .session_states(&caller, &SessionTarget::from(&target))
            .unwrap();
        loop {
            if let Some(active) = host
                .session_context(&caller, &SessionTarget::from(&target))
                .await
                .unwrap()
                .data
                .active_turn
            {
                break active.turn_id;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    host.turn_cancel(
        &caller,
        TurnCancelRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
            turn_id: target_turn_id,
            keep_inbox: false,
        },
    )
    .unwrap();
    let turns = settled(&host, &caller, &target, 2).await;
    assert_eq!(turns[1].outcome, Some(TurnOutcome::Cancelled));

    owners::close_session(&host, &caller, &target).unwrap();
    wait_for_event(&old, &format!("closed {}", target.session_id)).await;
    assert_driver_completed(&host, &caller, &pinned, 1).await;

    let blocker_turn_id = host
        .session_context(&caller, &SessionTarget::from(&blocker))
        .await
        .unwrap()
        .data
        .active_turn
        .expect("blocker active turn")
        .turn_id;
    host.turn_cancel(
        &caller,
        TurnCancelRequest {
            binding: BindingExpectation::Current {},
            target: blocker.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
            turn_id: blocker_turn_id,
            keep_inbox: false,
        },
    )
    .unwrap();
    assert_eq!(
        settled(&host, &caller, &blocker, 1).await[0].outcome,
        Some(TurnOutcome::Cancelled)
    );

    // A later start on B fences any close notification queued for B.
    let probe = sibling(&host, &caller, &blocker).await;
    send(&host, &caller, &probe, "probe");
    assert_driver_completed(&host, &caller, &probe, 1).await;
    let new_log = std::fs::read_to_string(new).unwrap();
    assert!(
        !new_log.contains(&target.session_id.to_string()),
        "gen B unexpectedly received traffic for target: {new_log}"
    );
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn presend_cancelled_compaction_does_not_steal_previous_process_close_route() {
    let mut dir = driver_directory("close");
    let old = dir.root.path().join("old");
    let new = dir.root.path().join("new");
    dir.extensions["mock"]["backend"]["process"]["args"]
        .as_array_mut()
        .unwrap()
        .push(json!(old));
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    send(&host, &caller, &target, "first");
    assert_driver_completed(&host, &caller, &target, 1).await;

    let pinned = sibling(&host, &caller, &target).await;
    send(&host, &caller, &pinned, "hold");
    wait_for_event(&old, "holding").await;

    dir.extensions["mock"]["backend"]["process"]["args"][4] = json!(new);
    dir.extensions["mock"]["backend"]["process"]["max_concurrency"] = json!(1);
    dir.apply(&host, &caller).await;

    let blocker = sibling(&host, &caller, &target).await;
    send(&host, &caller, &blocker, "first");
    assert_driver_completed(&host, &caller, &blocker, 1).await;
    let blocker_op = OperationId::new().unwrap();
    host.session_compact(
        &caller,
        CompactRequest {
            binding: BindingExpectation::Current {},
            target: blocker.session_id.clone().into(),
            operation_id: blocker_op.clone(),
        },
    )
    .unwrap();
    wait_for_event(&new, "compact_occupying").await;

    let target_op = OperationId::new().unwrap();
    host.session_compact(
        &caller,
        CompactRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: target_op.clone(),
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut states = host.session_states(&caller, &SessionTarget::from(&target)).unwrap();
        loop {
            let context = host.session_context(&caller, &SessionTarget::from(&target)).await.unwrap().data;
            if let Some(work) = context.compaction
                && matches!(work.source, CompactionSource::Manual { operation_id: id } if id == target_op)
                && matches!(work.state, CompactionState::Summarizing {})
            {
                break;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    host.session_compact_cancel(
        &caller,
        CompactCancelRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            target_operation_id: target_op.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    let target_result = tokio::time::timeout(Duration::from_secs(5), async {
        let mut states = host.session_states(&caller, &SessionTarget::from(&target)).unwrap();
        loop {
            let context = host.session_context(&caller, &SessionTarget::from(&target)).await.unwrap().data;
            if let Some(work) = context.compaction
                && matches!(work.source, CompactionSource::Manual { operation_id: id } if id == target_op)
                && let CompactionState::Finished { result } = work.state
            {
                break result;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(matches!(target_result, CompactionOutcome::Cancelled {}));

    owners::close_session(&host, &caller, &target).unwrap();
    wait_for_event(&old, &format!("closed {}", target.session_id)).await;
    assert_driver_completed(&host, &caller, &pinned, 1).await;

    host.session_compact_cancel(
        &caller,
        CompactCancelRequest {
            binding: BindingExpectation::Current {},
            target: blocker.session_id.clone().into(),
            target_operation_id: blocker_op.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    let blocker_result = tokio::time::timeout(Duration::from_secs(5), async {
        let mut states = host.session_states(&caller, &SessionTarget::from(&blocker)).unwrap();
        loop {
            let context = host.session_context(&caller, &SessionTarget::from(&blocker)).await.unwrap().data;
            if let Some(work) = context.compaction
                && matches!(work.source, CompactionSource::Manual { operation_id: id } if id == blocker_op)
                && let CompactionState::Finished { result } = work.state
            {
                break result;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(matches!(blocker_result, CompactionOutcome::Cancelled {}));

    let probe = sibling(&host, &caller, &blocker).await;
    send(&host, &caller, &probe, "probe");
    assert_driver_completed(&host, &caller, &probe, 1).await;
    let new_log = std::fs::read_to_string(new).unwrap();
    assert!(
        !new_log.contains(&target.session_id.to_string()),
        "gen B unexpectedly received traffic for target: {new_log}"
    );
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn idle_reload_with_independent_builder_closes_and_shuts_down_old_builtin_driver() {
    exercise_independent_builder_close(false).await;
}

#[tokio::test]
async fn independent_builder_override_still_closes_previous_driver_once() {
    exercise_independent_builder_close(true).await;
}

async fn exercise_independent_builder_close(run_second_turn_on_new_builder: bool) {
    struct TrackingDriver {
        id: ExternalAgentId,
        closes: Arc<std::sync::Mutex<Vec<SessionId>>>,
        shutdowns: Arc<AtomicUsize>,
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
                let result = req
                    .sink
                    .try_complete_turn()
                    .await
                    .map(|next| assert!(next.is_none()));
                ExternalTurnSettlement {
                    result,
                    delivery: RemoteDeliveryState::Delivered,
                    continuity: RemoteContinuityEvidence::Confirmed {
                        reference: ExternalSessionRef {
                            external_agent: AgentSource::External(self.1.driver_id.clone()),
                            session_id: "remote-builder".into(),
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
            self.closes.lock().unwrap().push(key.session_id.clone());
        }
        fn shutdown(&self) -> BoxFuture<'_, Result<(), Fault>> {
            let shutdowns = self.shutdowns.clone();
            Box::pin(async move {
                shutdowns.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }
    }

    let id: ExternalAgentId = "mock".parse().unwrap();
    let make_driver = || {
        Arc::new(TrackingDriver {
            id: id.clone(),
            closes: Arc::default(),
            shutdowns: Arc::default(),
        })
    };
    let make_builder = |driver: Arc<TrackingDriver>| {
        let mut registry = ExtensionRegistry::default();
        registry
            .register_package(&package("mock", |r| r.register_driver(driver.clone())))
            .unwrap();
        HostResourceBuilder::new(registry)
    };
    let mut cfg = config("");
    let provider = cfg.providers.get_mut("fixture").unwrap();
    provider.api = ProviderApi::External(id.clone());
    provider.api_key_env.clear();
    cfg.tools = vec![];

    let old_driver = make_driver();
    let old_builder = make_builder(old_driver.clone());
    let host = Host::memory_configured(old_builder.prepare(cfg.clone()).await.unwrap()).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();

    let mut creation = request(vec![], None);
    creation.config.source = AgentSource::External(id.clone());
    let created = host.create_agent_async(&caller, creation).await.unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    send(&host, &caller, &target, "bind");
    assert_eq!(
        settled(&host, &caller, &target, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );

    // Reload with a fresh independent builder while the old generation is completely idle.
    let new_driver = make_driver();
    let new_builder = make_builder(new_driver.clone())
        .with_environment_exclusions(host.tool_environment_exclusions());
    let next = new_builder.prepare(cfg).await.unwrap();
    assert!(matches!(
        host.reload_configuration(&caller, 0, next).await.unwrap(),
        HostReloadResult::Applied { .. }
    ));
    assert!(old_driver.closes.lock().unwrap().is_empty());
    assert_eq!(old_driver.shutdowns.load(Ordering::SeqCst), 0);

    if run_second_turn_on_new_builder {
        send(&host, &caller, &target, "rebind");
        assert_eq!(
            settled(&host, &caller, &target, 2).await[1].outcome,
            Some(TurnOutcome::Completed)
        );
    }

    let mut states = host
        .session_states(&caller, &SessionTarget::from(&target))
        .unwrap();
    owners::close_session(&host, &caller, &target).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match host.session_state(&caller, &SessionTarget::from(&target)) {
                Err(fault)
                    if matches!(
                        fault.kind(),
                        Some(FaultKind::HostAgentNotFound | FaultKind::AgentSessionNotFound)
                    ) =>
                {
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
    assert_eq!(
        *old_driver.closes.lock().unwrap(),
        vec![target.session_id.clone()]
    );
    let expected_new = if run_second_turn_on_new_builder {
        vec![target.session_id.clone()]
    } else {
        vec![]
    };
    assert_eq!(*new_driver.closes.lock().unwrap(), expected_new);

    stop_fixture(&host, &caller).await;
    assert_eq!(old_driver.shutdowns.load(Ordering::SeqCst), 1);
    assert_eq!(new_driver.shutdowns.load(Ordering::SeqCst), 1);
}

fn steer(host: &Host, caller: &CallerContext, target: &SessionRef) {
    host.send(
        caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::Steer,
                text: "continue".into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
}

#[tokio::test]
async fn queued_turn_keeps_steering_private_until_start_is_written() {
    let mut dir = driver_directory("queued");
    dir.extensions["mock"]["backend"]["process"]["max_concurrency"] = json!(1);
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let first = only_target(&host, &caller);
    let second = sibling(&host, &caller, &first).await;
    send(&host, &caller, &first, "hold");
    wait_for_event(&dir.root.path().join("signal"), "holding").await;
    let mut states = host
        .session_states(&caller, &SessionTarget::from(&second))
        .unwrap();
    send(&host, &caller, &second, "queued");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let context = host
                .session_context(&caller, &SessionTarget::from(&second))
                .await
                .unwrap()
                .data;
            if context.active_turn.is_some() && context.history.is_some_and(|h| h.raw_items > 0) {
                break;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    steer(&host, &caller, &second);
    steer(&host, &caller, &first);
    assert_driver_completed(&host, &caller, &first, 1).await;
    assert_driver_completed(&host, &caller, &second, 1).await;
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn cancelling_compaction_queued_behind_tool_is_confirmed_unsent() {
    let mut dir = driver_directory("busy");
    dir.extensions.as_object_mut().unwrap().remove("echo");
    let mock = &mut dir.extensions["mock"]["backend"];
    mock["process"]["max_concurrency"] = json!(1);
    mock["grants"]["tools"] = json!(true);
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    let other = sibling(&host, &caller, &target).await;
    send(&host, &caller, &target, "bind");
    assert_driver_completed(&host, &caller, &target, 1).await;
    send(&host, &caller, &other, "hold tool");
    wait_for_event(&dir.root.path().join("signal"), "busy").await;
    let id = OperationId::new().unwrap();
    let mut states = host
        .session_states(&caller, &SessionTarget::from(&target))
        .unwrap();
    host.session_compact(
        &caller,
        CompactRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: id.clone(),
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut cancelled = false;
        loop {
            let context = host
                .session_context(&caller, &SessionTarget::from(&target))
                .await
                .unwrap()
                .data;
            if let Some(work) = context.compaction {
                match work.state {
                    CompactionState::Summarizing {} if !cancelled => {
                        host.session_compact_cancel(
                            &caller,
                            CompactCancelRequest {
                                binding: BindingExpectation::Current {},
                                target: target.session_id.clone().into(),
                                target_operation_id: id.clone(),
                                operation_id: OperationId::new().unwrap(),
                            },
                        )
                        .unwrap();
                        cancelled = true;
                        continue;
                    }
                    CompactionState::Finished { result } => {
                        assert!(cancelled);
                        assert_eq!(result, CompactionOutcome::Cancelled {});
                        assert!(work.utility_usage.is_empty());
                        break;
                    }
                    _ => {}
                }
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    host.session_cancel(
        &caller,
        SessionCancelRequest {
            binding: BindingExpectation::Current {},
            target: other.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
            keep_inbox: false,
        },
    )
    .unwrap();
    let turns = settled(&host, &caller, &other, 1).await;
    assert_eq!(turns[0].outcome, Some(TurnOutcome::Cancelled));
    stop_fixture(&host, &caller).await;
}

// These tests drive budget expiry with virtual time. Leave real scheduling
// room for the peer subprocess and its IPC on loaded runners.
const PROCESS_BUDGET_MS: u64 = 5_000;

fn budget_directory(mode: &str) -> Directory {
    let dir = driver_directory(mode);
    let path = dir.root.path().join("config/agents/test.json");
    let mut agent: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    agent["session_defaults"]["execution"] = json!({"model_timeout_ms": PROCESS_BUDGET_MS});
    if mode == "budget" {
        agent["session_defaults"]["execution"]["approval"] = json!("ask");
    }
    std::fs::write(path, agent.to_string()).unwrap();
    dir
}

async fn advance_budget(ms: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(ms)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn peer_and_host_tool_approval_both_pause_the_turn_budget() {
    let dir = budget_directory("budget");
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    let mut states = host
        .session_states(&caller, &SessionTarget::from(&target))
        .unwrap();
    send(&host, &caller, &target, "approve");
    for name in ["peer", NAME] {
        let interaction_id = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let state = states.snapshot().unwrap().data;
                if let Some(pending) = state.pending_interactions.first() {
                    assert_eq!(pending.name, name);
                    break pending.interaction_id.clone();
                }
                states.changed().await.unwrap();
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {name} approval"));
        tokio::task::yield_now().await;
        advance_budget(PROCESS_BUDGET_MS + 400).await;
        host.answer_interaction(
            &caller,
            InteractionAnswerRequest {
                binding: BindingExpectation::Current {},
                target: target.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
                interaction_id,
                decision: ApprovalDecision::AllowOnce,
            },
        )
        .unwrap();
    }
    assert_driver_completed(&host, &caller, &target, 1).await;
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn ordinary_deltas_do_not_restart_the_turn_budget() {
    let dir = budget_directory("deltas");
    let signal = dir.root.path().join("signal");
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    send(&host, &caller, &target, "go");
    wait_for_event(&signal, "first").await;
    let part = PROCESS_BUDGET_MS * 3 / 5;
    advance_budget(part).await;
    steer(&host, &caller, &target);
    wait_for_event(&signal, "second").await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(part)).await;
    // Keep virtual time fixed below a restarted deadline until the peer
    // acknowledges cancellation. A wall-clock watchdog only bounds failures.
    let watchdog = std::time::Instant::now();
    while !std::fs::read_to_string(&signal)
        .unwrap()
        .contains("cancelled")
    {
        assert!(watchdog.elapsed() < Duration::from_secs(5));
        tokio::task::yield_now().await;
    }
    tokio::time::resume();
    let turns = settled(&host, &caller, &target, 1).await;
    assert_eq!(turns[0].outcome, Some(TurnOutcome::Failed));
    assert_eq!(
        turns[0].fault.as_ref().unwrap().message(),
        "extension request timed out"
    );
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn process_external_approval_steering_and_disconnect() {
    for mode in ["approval", "steer", "disconnect"] {
        let dir = driver_directory(mode);
        let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let target = only_target(&host, &caller);
        let mut states = host
            .session_states(&caller, &SessionTarget::from(&target))
            .unwrap();
        send(&host, &caller, &target, "go");
        for decision in [ApprovalDecision::AllowOnce, ApprovalDecision::Deny] {
            let interaction_id = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let state = states.snapshot().unwrap().data;
                    if let Some(pending) = state.pending_interactions.first() {
                        assert!(pending.tool_call_id.as_str().starts_with("permission_"));
                        break pending.interaction_id.clone();
                    }
                    states.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            if mode == "disconnect" {
                host.extension_call(&caller, command_request("mock", "exit"))
                    .await
                    .unwrap_err();
                break;
            }
            if mode == "steer" {
                steer(&host, &caller, &target);
            }
            host.answer_interaction(
                &caller,
                InteractionAnswerRequest {
                    binding: BindingExpectation::Current {},
                    target: target.session_id.clone().into(),
                    operation_id: OperationId::new().unwrap(),
                    interaction_id,
                    decision,
                },
            )
            .unwrap();
            if mode == "steer" {
                break;
            }
        }
        let expected = if mode == "disconnect" {
            TurnOutcome::Failed
        } else {
            TurnOutcome::Completed
        };
        let turns = settled(&host, &caller, &target, 1).await;
        assert_eq!(turns[0].outcome, Some(expected), "{mode}: {turns:?}");
        assert!(
            states
                .snapshot()
                .unwrap()
                .data
                .pending_interactions
                .is_empty()
        );
        stop_fixture(&host, &caller).await;
    }
}

#[tokio::test]
async fn cancelled_process_turn_blocks_next_generation_until_reaped() {
    let mut dir = driver_directory("hang");
    let signal = dir.root.path().join("signal");
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    send(&host, &caller, &target, "first");
    wait_for_event(&signal, "ready").await;
    dir.extensions["mock"]["backend"]["process"]["args"][3] = json!("next");
    dir.apply(&host, &caller).await;
    send(&host, &caller, &target, "next");
    host.session_cancel(
        &caller,
        SessionCancelRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
            keep_inbox: true,
        },
    )
    .unwrap();
    wait_for_event(&signal, "cancelled").await;
    // Strict v4 drivers hold `DRIVER_CANCEL_GRACE` (10s) before reaping a hung process.
    let turns = crate::support::settled_turn_infos_within(
        &host,
        &caller,
        &target,
        2,
        Duration::from_secs(20),
    )
    .await;
    assert_eq!(turns[0].outcome, Some(TurnOutcome::Cancelled));
    assert_eq!(turns[1].outcome, Some(TurnOutcome::Completed));
    let history = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    assert!(history.iter().any(|row| matches!(&row.item,
        HistoryItemData::ToolResult { result, .. } if result.outcome == ToolResultOutcome::Cancelled
    )));
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn process_resume_domain_and_required_prompt_are_generation_bound() {
    let mut dir = driver_directory("prompt");
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    send(&host, &caller, &target, "first");
    let first = &settled(&host, &caller, &target, 1).await[0];
    assert_eq!(
        first.outcome,
        Some(TurnOutcome::Completed),
        "{:?}",
        first.fault
    );
    for (index, mode) in ["required", "other", "unscoped"].into_iter().enumerate() {
        dir.extensions["mock"]["backend"]["process"]["args"][3] = json!(mode);
        dir.apply(&host, &caller).await;
        send(&host, &caller, &target, mode);
        let turns = settled(&host, &caller, &target, index + 2).await;
        let turn = turns.last().unwrap();
        assert_eq!(turn.outcome, Some(TurnOutcome::Failed));
        let fault = turn.fault.as_ref().unwrap();
        assert_eq!(fault.kind(), Some(FaultKind::SessionConfigInvalid));
        if mode == "required" {
            assert!(fault.message().contains("prompt.before"), "{fault:?}");
        } else {
            assert!(fault.message().contains("resume domain"), "{fault:?}");
            // A strict binding cannot cross domains. A fork must bootstrap from history.
            let fork = host
                .session_fork(
                    &caller,
                    &SessionTarget::from(&target),
                    SessionForkRequest {
                        binding: BindingExpectation::Current {},
                        operation_id: OperationId::new().unwrap(),
                        anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(
                            first.id.clone(),
                        )),
                        placement: SessionForkPlacement::Child,
                    },
                )
                .await
                .unwrap()
                .data
                .session;
            send(&host, &caller, &fork, mode);
            assert_driver_completed(&host, &caller, &fork, 1).await;
        }
    }
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn process_compaction_validates_outcomes_and_waits_for_cancel_usage() {
    let dir = driver_directory("compact");
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    send(&host, &caller, &target, "go");
    assert_driver_completed(&host, &caller, &target, 1).await;
    for case in ["compacted", "unchanged", "failed", "cancelled", "invalid"] {
        // A failed or cancelled compaction drops coverage but retains strict identity.
        if matches!(case, "cancelled" | "invalid") {
            assert!(matches!(
                host.session_info(&caller, &SessionTarget::from(&target))
                    .unwrap()
                    .external_continuity,
                ExternalContinuity::None {}
            ));
            send(&host, &caller, &target, "bootstrap");
            let count = if case == "cancelled" { 2 } else { 3 };
            assert_driver_completed(&host, &caller, &target, count).await;
        }
        let operation_id = OperationId::new().unwrap();
        host.session_compact(
            &caller,
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: target.session_id.clone().into(),
                operation_id: operation_id.clone(),
            },
        )
        .unwrap();
        if case == "cancelled" {
            wait_for_event(&dir.root.path().join("signal"), "ready").await;
            host.session_compact_cancel(
                &caller,
                CompactCancelRequest {
                    binding: BindingExpectation::Current {},
                    target: target.session_id.clone().into(),
                    target_operation_id: operation_id.clone(),
                    operation_id: OperationId::new().unwrap(),
                },
            )
            .unwrap();
        }
        let (result, usage, occupancy) = tokio::time::timeout(Duration::from_secs(5), async {
            let mut states = host.session_states(&caller, &SessionTarget::from(&target)).unwrap();
            loop {
                let context = host.session_context(&caller, &SessionTarget::from(&target)).await.unwrap().data;
                if let Some(work) = context.compaction
                    && matches!(work.source, CompactionSource::Manual { operation_id: id } if id == operation_id)
                    && let CompactionState::Finished { result } = work.state
                {
                    break (result, work.utility_usage, context.occupancy);
                }
                states.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        if case == "invalid" {
            assert!(usage.is_empty());
        } else {
            assert_eq!(usage[0].usage.unwrap().input_tokens(), Some(17));
        }
        match (case, result) {
            ("compacted", CompactionOutcome::ExternalCompacted { compaction }) => {
                assert_eq!(compaction.compaction_id, "checkpoint");
                assert_eq!(occupancy.unwrap().used_tokens, Some(12));
            }
            ("unchanged", CompactionOutcome::Unchanged {})
            | ("cancelled", CompactionOutcome::Cancelled {}) => {}
            ("failed" | "invalid", CompactionOutcome::Failed { fault }) => {
                assert_eq!(fault.kind(), Some(FaultKind::SessionCompactionFailed));
            }
            other => panic!("unexpected compaction: {other:?}"),
        }
    }
    stop_fixture(&host, &caller).await;
}

struct Decisions(tokio::sync::mpsc::UnboundedSender<ToolDecisionSource>);
impl ObserveHook for Decisions {
    fn meta(&self) -> HookMeta<'_> {
        HookMeta {
            priority: 0,
            extension_id: "audit",
            hook_id: "decision",
        }
    }
    fn points(&self) -> &'static [HookPoint] {
        &[HookPoint::ToolcallDecided]
    }
    fn on_event<'a>(&'a self, ctx: &'a ObserveHookContext) -> HookFuture<'a, ()> {
        if let ObserveEvent::ToolcallDecided {
            decision_source, ..
        } = ctx.event.as_ref()
        {
            self.0.send(*decision_source).unwrap();
        }
        Box::pin(async {})
    }
}

#[tokio::test]
async fn six_packages_share_driver_gates_approval_observations_and_command() {
    let dir = driver_directory("mixed");
    let gate = Echo::new(
        "rustgate",
        NAME,
        ToolcallGateDecision::RequireApproval {
            prompt: "confirm".into(),
            risk: ApprovalRisk::Medium,
        },
    );
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let builder = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(package("rustgate", |r| {
            r.register_before_toolcall(gate.clone())
        }))
        .unwrap()
        .with_extension(package("audit", |r| {
            r.register_observe(Arc::new(Decisions(tx.clone())))
        }))
        .unwrap();
    let host = dir.open(&builder).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    assert_eq!(host.extensions(&caller).unwrap().packages.len(), 6);
    let mut changes = host
        .session_states(&caller, &SessionTarget::from(&target))
        .unwrap();
    send(&host, &caller, &target, "go");
    let interaction_id = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(pending) = host
                .session_state(&caller, &SessionTarget::from(&target))
                .unwrap()
                .data
                .pending_interactions
                .first()
            {
                assert_eq!(pending.tool_call_id.as_str(), "hc_0");
                break pending.interaction_id.clone();
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let panel = host
        .extension_call(&caller, command_request("panel", "show"))
        .await
        .unwrap();
    assert_eq!(panel.data, json!("available"));
    host.send(
        &caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::Steer,
                text: "continue".into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
    host.answer_interaction(
        &caller,
        InteractionAnswerRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
            interaction_id,
            decision: ApprovalDecision::AllowOnce,
        },
    )
    .unwrap();
    assert_driver_completed(&host, &caller, &target, 1).await;
    assert_eq!(gate.gates.load(Ordering::SeqCst), 2);
    for expected in [ToolDecisionSource::User, ToolDecisionSource::Gate] {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .unwrap(),
            Some(expected)
        );
    }
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn process_driver_rejects_forged_and_revoked_callback_tokens() {
    let dir = driver_directory("security");
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = only_target(&host, &caller);
    for count in 1..=2 {
        send(&host, &caller, &target, "attempt");
        assert_driver_completed(&host, &caller, &target, count).await;
    }
    let history = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    assert!(
        !history
            .iter()
            .any(|row| matches!(row.item, HistoryItemData::ToolResult { .. }))
    );
    stop_fixture(&host, &caller).await;
}
