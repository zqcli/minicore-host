//! One independent tool package, exercised through both production Turn adapters.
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
            r.register_driver(Arc::new(MockDriver("mock".parse().unwrap())))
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

struct MockDriver(ExternalAgentId);
struct MockRunner(ModelDescriptor);
impl ExternalAgentDriver for MockDriver {
    fn id(&self) -> &ExternalAgentId {
        &self.0
    }
    fn capabilities(&self) -> ExternalAgentCapabilities {
        ExternalAgentCapabilities::default()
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
            let specs = (req.mcp_specs_builder)(false);
            assert_eq!(specs.len(), 1);
            assert_eq!(specs[0].name().as_str(), NAME);
            Ok(Arc::new(MockRunner(req.descriptor)) as Arc<dyn ExternalAgentRunner>)
        })
    }
    fn compact_session(
        &self,
        _: ExternalAgentCompactionRequest,
        _: PathBuf,
        _: String,
        _: String,
    ) -> BoxFuture<'_, Result<ExternalAgentCompactionResult, Fault>> {
        panic!("unexpected compaction")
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
    fn run_turn(
        self: Arc<Self>,
        req: ExternalAgentTurnRequest,
    ) -> BoxFuture<'static, Result<(), Fault>> {
        Box::pin(async move {
            req.sink
                .execute_host_tool(NAME, json!({}), req.cancellation)
                .await?;
            assert!(req.sink.try_complete_turn().await?.is_none());
            Ok(())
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
                r.register_driver(Arc::new(MockDriver(id.clone())))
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
        let mut changes = host.session_states(&caller, &target).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let snapshot = host.session_state(&caller, &target).unwrap();
                if let Some(waiting) = snapshot.data.pending_interactions.first() {
                    assert_eq!(waiting.name, NAME);
                    assert_eq!(tool.executions.load(Ordering::SeqCst), 0);
                    host.answer_interaction(
                        &caller,
                        InteractionAnswerRequest {
                            target: target.clone(),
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
            "session_defaults":{"model":"test/model", "tools":selection(tools),"approval":"auto"}});
        if server.is_none() {
            agent["source"] = json!("mock");
        }
        std::fs::write(config.join("agents/test.json"), agent.to_string()).unwrap();
        let file = json!({"name":"Test", "logging": LogSettings::default(), "tools":selection(tools),
            "providers":{"fixture":provider},"models":[{"name":"test/model","provider":"fixture",
            "model":"fixture","context_window":128000,"reasoning":["auto"],"supports_tools":true}]});
        Self { root, file }
    }
    fn save(&self) {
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
fn default_target(host: &Host, caller: &CallerContext) -> SessionRef {
    let [info]: [AgentInfo; 1] = host.agent_infos(caller).unwrap().try_into().unwrap();
    SessionRef {
        agent_id: info.id,
        session_id: info.default_session_id.unwrap(),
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
    let target = default_target(&host, &caller);
    for (n, enabled) in [(1, true), (2, false), (3, true)] {
        if n > 1 {
            dir.file["extensions"] = json!({"alpha":{"enabled":enabled}});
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
            if enabled { 2 } else { 1 }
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
        json!({"fixture":{"enabled":false,"required":{"tools":[NAME]}}}),
        json!({"fixture":{"required":{"hooks_before_toolcall":["missing"]}}}),
        json!({"fixture":{"grants":{}}}),
        json!({"typo":{"enabled":false}}),
    ] {
        dir.file["extensions"] = extensions;
        let HostReloadResult::Failed { error, .. } = dir.reload(&host, &caller).await else {
            panic!("invalid extension was published")
        };
        assert_eq!(error.kind(), Some(FaultKind::HostConfigInvalid));
        assert_eq!(host.extensions(&caller).unwrap(), initial);
    }
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn dormant_external_agent_preserves_history_and_recovers_on_reenable() {
    let builder = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(package("mock", |r| {
            r.register_driver(Arc::new(MockDriver("mock".parse().unwrap())))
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
    let target = default_target(&host, &caller);
    send(&host, &caller, &target, "first");
    assert_eq!(
        settled(&host, &caller, &target, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );
    let history = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    dir.file["extensions"] = json!({"mock":{"enabled":false}});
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
    dir.file["extensions"] = json!({"mock":{"enabled":true,"required":{"driver":true}}});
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
        action: None,
        cursor: None,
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
            requires_session: false,
        }]
    }
    fn call(&self, ctx: CommandContext) -> BoxFuture<'_, Result<CommandOutput, Fault>> {
        Box::pin(async move {
            assert!(ctx.session.is_none());
            Ok(CommandOutput {
                data: json!({"count":1}),
                revision_token: None,
                next_cursor: None,
                actions: vec![],
                raw_view: Some(ctx.args.unwrap_or_else(|| {
                    json!({
                        "kind":"list","title":"Items","items":[{"id":"a","title":"A"}]
                    })
                })),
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
async fn commands_without_agents_or_models_keep_data_on_invalid_views() {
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
    assert!(matches!(result.view, Some(ExtensionView::List { .. })));
    assert_eq!(result.data, json!({"count":1}));
    for invalid in [
        json!({"kind":"unknown"}),
        json!({"kind":"list","title":"x".repeat(131073),"items":[]}),
    ] {
        let mut req = command_request("demo", "list");
        req.args = Some(invalid);
        let result = host.extension_call(&caller, req).await.unwrap();
        assert!(result.view.is_none() && result.view_warning.is_some());
        assert_eq!(result.data, json!({"count":1}));
    }
    stop_fixture(&host, &caller).await;
}

const PROCESS_FIXTURE: &str = r#"
import json, sys
def log(event):
    with open(sys.argv[1], 'a') as out:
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
        assert set(p['grants']) == {'tools','hooks.before_toolcall','hooks.observe','commands'}
        result = dict(ext_protocol_version=1,
            commands=[dict(name='show',description='Show session',requires_session=True)],
            tools=[dict(name='extension_echo',description='echo',input_schema={'type':'object'})],
            hooks=[dict(hook_id='policy',point='toolcall.before'),dict(hook_id='audit',point='toolcall.finished')])
    elif method == 'command.call':
        assert p['command'] == 'show' and 'cancel' not in p
        assert p['session']['session']['agent_id'] == p['session']['agent_id']
        result = dict(data=p['session']['session'], revision_token='v1',
            view=dict(kind='list',title='Sessions',items=[dict(id='one',title='Current',
                actions=[dict(id='open',label='Open',requires_revision_token=True)])]))
    elif method == 'hook.before_toolcall':
        result = dict(decision='deny', reason='blocked') if p['arguments']['block'] else dict(decision='allow')
        log(result['decision'])
    elif method == 'hook.observe':
        assert 'payload' not in p
        log('observe')
        result = {}
    else:
        assert method == 'tools.call' and not p['arguments']['block']
        log('execute')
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
    dir.file["extensions"] = json!({"python":{
        "kind":"process", "settings":{"mode":"fixture"},
        "grants":{"tools":true,"hooks_before_toolcall":true,"hooks_observe":true,"commands":true},
        "required":{"tools":[NAME],"hooks_before_toolcall":["policy"],"hooks_observe":["audit"],"commands":["show"]},
        "process":{"command":"python3","args":["-u","-c",PROCESS_FIXTURE,log]}
    }});
    let host = dir.open(&builder).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = default_target(&host, &caller);
    let package = host.extensions(&caller).unwrap().packages.remove(0);
    assert_eq!(package.kind, ExtensionKind::Process);
    assert_eq!(package.tools, [NAME]);
    assert_eq!(package.commands[0].name, "show");
    let mut req = command_request("python", "show");
    let error = host.extension_call(&caller, req.clone()).await.unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionResourceMissing));
    let revision = host.session_info(&caller, &target).unwrap().config_revision;
    req.session = Some(target.clone());
    req.expected_session_revision = Some(revision + 1);
    let error = host.extension_call(&caller, req.clone()).await.unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionConfigConflict));
    req.expected_session_revision = Some(revision);
    let result = host.extension_call(&caller, req).await.unwrap();
    assert_eq!(result.data, json!(target));
    assert_eq!(result.revision_token.as_deref(), Some("v1"));
    let Some(ExtensionView::List { items, .. }) = result.view else {
        panic!("missing list")
    };
    assert_eq!(items[0].actions[0].id, "open");
    assert!(items[0].actions[0].requires_revision_token);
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
    let rejected_log = dir.root.path().join("rejected");
    dir.file["extensions"]["python"]["process"]["args"][3] = json!(rejected_log);
    dir.file["extensions"]["python"]["required"]["hooks_before_prompt"] = json!(["missing"]);
    assert!(matches!(
        dir.reload(&host, &caller).await,
        HostReloadResult::Failed { .. }
    ));
    assert_eq!(
        std::fs::read_to_string(&rejected_log).unwrap(),
        "shutdown\n"
    );
    assert_eq!(
        host.extensions(&caller).unwrap().packages[0].health,
        ExtensionHealthState::Ready
    );
    dir.file["extensions"] = json!({"python":{"kind":"process","enabled":false}});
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
    assert!(
        host.tool_list_for_session(&caller, &target)
            .unwrap()
            .is_empty()
    );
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
        ["allow", "execute", "deny", "shutdown"]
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
def write(**frame):
    print(json.dumps(dict(jsonrpc='2.0', **frame)))
def callback(method, token, bad=False, **params):
    write(method='turn.'+method, id=method, params=dict(callback_token=token, **params))
    if mode == 'nested' and method == 'execute_host_tool':
        for expected, result in [('hook.before_toolcall', dict(decision='allow')),
                                 ('tools.call', dict(status='completed',output='python echo'))]:
            request = json.loads(sys.stdin.readline())
            assert request['method'] == expected
            write(id=request['id'], result=result)
    reply = json.loads(sys.stdin.readline())
    assert reply['id'] == method and reply['jsonrpc'] == '2.0'
    if bad:
        assert reply['error']['code'] == -32602 and 'result' not in reply
    else:
        return reply['result']
for line in sys.stdin:
    frame = json.loads(line)
    method, p = frame['method'], frame['params']
    if method == 'ext.shutdown': break
    if method == 'driver.session.close': continue
    if method == 'ext.initialize':
        plugin = p['extension_id']
        result = dict(ext_protocol_version=1)
        if plugin == 'mock':
            result.update(supports_driver=True,system_prompt_append=True)
            if mode == 'quota':
                assert 'quota' in p['grants']
                result['supports_quota'] = True
        if plugin == 'echo' or mode == 'nested':
            result['tools'] = [dict(name='extension_echo',description='echo',input_schema={'type':'object'})]
        if plugin == 'policy' or mode == 'nested':
            result['hooks'] = [dict(hook_id='check',point='toolcall.before',priority=10)]
        elif plugin == 'panel':
            result['commands'] = [dict(name='show',description='Show list',requires_session=False)]
    elif method == 'quota.query':
        assert plugin == 'mock' and p['request'] == dict(force=True,profile='account')
        target, = p['targets']
        assert target['source'] == plugin
        bucket = dict(id='daily',name='Daily',remaining_pct=73.5)
        result = dict(profiles=[dict(source=plugin,profile='account',agents=[target['agent_name']],
            status='ok',groups=[dict(name='Shared',buckets=[bucket])])])
    elif method == 'tools.call':
        assert plugin == 'echo' and 'callback_token' not in p and p['call_id'].startswith('hc_')
        assert not p['arguments']['block']
        result = dict(status='completed',output='python echo')
    elif method == 'hook.before_toolcall':
        assert plugin == 'policy' and p['tool_call_id'].startswith('hc_')
        result = dict(decision='deny',reason='blocked') if p['arguments']['block'] else dict(decision='allow')
    elif method == 'command.call':
        assert plugin == 'panel' and p['command'] == 'show'
        result = dict(data='available',view=dict(kind='list',title='Tools',items=[dict(id='echo',title='Echo')]))
    else:
        assert method == 'driver.turn.start' and plugin == 'mock'
        token = p['callback_token']
        assert token != previous and p['input_messages'][0]['content'] and p['session_id'] and p['turn_id']
        assert isinstance(p['system_prompt_append'],str) and p['host_tool_specs'][0]['name'] == 'extension_echo'
        if mode == 'security':
            callback('execute_host_tool',previous or 'forged',bad=True,name='extension_echo',arguments={'block':False})
        else:
            if previous is None:
                assert p['resume_remote_session_id'] is None
                callback('remote_session',token,remote_session_id='remote-1')
            else:
                assert p['resume_remote_session_id'] == 'remote-1'
            callback('observed_tool',token,name='observed',arguments={},outcome='success',output='peer')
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
            callback('remote_session',token,bad=True,remote_session_id='tampered')
        previous = token
        result = {}
    write(id=frame['id'],result=result)
"#;

fn driver_directory(mode: &str) -> Directory {
    let mut dir = Directory::new(None, &[NAME]);
    let process = json!({"command":"python3","args":["-u","-c",ECOSYSTEM,mode]});
    dir.file["extensions"] = json!({
        "mock":{"kind":"process","process":process,"grants":{"driver":true},"required":{"driver":true}},
        "echo":{"kind":"process","process":process,"grants":{"tools":true},"required":{"tools":[NAME]}}
    });
    if mode == "mixed" {
        dir.file["extensions"]["policy"] = json!({"kind":"process","process":process,
            "grants":{"hooks_before_toolcall":true},"required":{"hooks_before_toolcall":["check"]}});
        dir.file["extensions"]["panel"] = json!({"kind":"process","process":process,
            "grants":{"commands":true},"required":{"commands":["show"]}});
    }
    dir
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
}

#[tokio::test]
async fn single_slot_driver_calls_own_gate_and_tool_after_committing_delta() {
    let mut dir = driver_directory("nested");
    dir.file["extensions"]
        .as_object_mut()
        .unwrap()
        .remove("echo");
    let mock = &mut dir.file["extensions"]["mock"];
    mock["process"]["max_concurrency"] = json!(1);
    mock["grants"] = json!({"driver":true,"tools":true,"hooks_before_toolcall":true});
    mock["required"] = json!({"driver":true,"tools":[NAME],"hooks_before_toolcall":["check"]});
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = default_target(&host, &caller);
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
async fn process_quota_is_discovered_and_queried_for_configured_agents() {
    let mut dir = driver_directory("quota");
    dir.file["extensions"]["mock"]["grants"]["quota"] = json!(true);
    dir.file["extensions"]["mock"]["required"]["quota"] = json!(true);
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let discovery = host.extensions(&caller).unwrap();
    assert!(
        discovery
            .packages
            .iter()
            .any(|p| p.id.as_str() == "mock" && p.quota)
    );
    let result = host
        .usage_quota(
            &caller,
            UsageQuotaRequest {
                force: true,
                profile: Some("account".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(result.profiles.len(), 1);
    let row = &result.profiles[0];
    assert_eq!(row.source.as_str(), "mock");
    assert_eq!(row.profile, "account");
    assert_eq!(row.agents, ["Test"]);
    assert_eq!(row.status, QuotaStatus::Ok);
    assert_eq!(row.groups[0].buckets[0].remaining_pct, 73.5);
    stop_fixture(&host, &caller).await;
}

#[tokio::test]
async fn process_driver_streams_commits_and_resumes_saved_remote_session() {
    let dir = driver_directory("plain");
    let host = dir.open(&HostResourceBuilder::builtins().unwrap()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = default_target(&host, &caller);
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
                scope: SubscriptionScope::Session {
                    agent_id: target.agent_id.clone(),
                    session_id: target.session_id.clone(),
                },
                categories: [EventCategory::Output].into_iter().collect(),
            },
        )
        .unwrap();
    send(&host, &caller, &target, "first");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let ObservationNotification::Event(event) = events.recv().await.unwrap().unwrap()
                && let ObservationEvent::Activity(ActivityEvent::ModelOutput { data, .. }) =
                    event.event
            {
                assert_eq!(data.text, "streamed");
                break;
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
    assert_eq!(saved["data"]["external_session"]["session_id"], "remote-1");
    send(&host, &caller, &target, "second");
    assert_driver_completed(&host, &caller, &target, 2).await;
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
            ("po_0", "peer"),
            ("hc_0", "python echo"),
            ("po_0", "peer"),
            ("hc_0", "python echo")
        ]
    );
    let turns: Vec<_> = history
        .split_inclusive(|row| matches!(row.item, HistoryItemData::TurnFinished { .. }))
        .collect();
    assert_eq!(turns.len(), 2);
    for turn in turns {
        let [.., assistant, finished] = turn else {
            panic!("missing final assistant and terminal records");
        };
        assert!(
            matches!(&finished.item, HistoryItemData::TurnFinished { terminal }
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
    let target = default_target(&host, &caller);
    assert_eq!(host.extensions(&caller).unwrap().packages.len(), 6);
    let mut changes = host.session_states(&caller, &target).unwrap();
    send(&host, &caller, &target, "go");
    let interaction_id = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(pending) = host
                .session_state(&caller, &target)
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
    assert!(matches!(panel.view, Some(ExtensionView::List{items,..}) if items[0].id=="echo"));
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
            target: target.clone(),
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
    let target = default_target(&host, &caller);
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
