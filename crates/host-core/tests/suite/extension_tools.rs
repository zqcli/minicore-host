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

struct Package(Arc<Echo>);
impl ExtensionPackage for Package {
    fn register(&self, registry: &mut ExtensionRegistrar) -> Result<(), Fault> {
        registry.register_tool_provider(self.0.clone())?;
        registry.set_hooks(Arc::new(
            HookRegistry::new().with_before_toolcall(self.0.clone())?,
        ));
        Ok(())
    }
}

#[derive(Clone)]
struct Echo {
    extension_id: &'static str,
    spec: ToolSpec,
    decision: ToolcallGateDecision,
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
        self.gates.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { self.decision.clone() })
    }
}

#[test]
fn refuses_reserved_identity_names_and_duplicate_extensions() {
    let mut registry = ExtensionRegistry::default();
    registry
        .register_tool_provider(Echo::new("fixture", NAME, ToolcallGateDecision::Allow))
        .unwrap();
    for (id, name) in [("core", "new_tool"), ("fixture", "read"), ("other", NAME)] {
        let error = registry
            .register_tool_provider(Echo::new(id, name, ToolcallGateDecision::Allow))
            .unwrap_err();
        assert_eq!(error.kind(), Some(FaultKind::HostConfigInvalid));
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
            .register_driver(Arc::new(MockDriver(id.clone())))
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
        .with_extension(Package(tool.clone()))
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
