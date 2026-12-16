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
    let host = Host::memory_configured(prepare(&builder, cfg).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let snapshot = host.extensions(&caller).unwrap();
    assert!(snapshot.external_agents.is_empty());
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
