use super::{
    fault::{command_fault, hook_fault, tool_error},
    protocol::*,
    transport::{ProcessLaunchConfig, ProcessTransport, SHORT_CANCEL_GRACE, fault},
};
use crate::{
    extensions::{
        CommandContext, CommandOutput, CommandProvider, ExtensionHealth, ExtensionInstance,
        ExtensionInstanceId, PackageRegistrar, ToolBindContext, ToolProvider, invalid,
    },
    hooks::*,
};
use futures_util::future::BoxFuture;
use minicore_host_protocol::{ExtensionId, ExtensionKind, Fault};
use minicore_host_runtime::tools::{
    Tool, ToolContext, ToolError, ToolExecutionOutcome, ToolFuture, ToolInvocation, ToolName,
    ToolOutput, ToolSpec,
};
use serde_json::{Value, json, value::RawValue};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;

pub struct ProcessExtensionInstance {
    id: ExtensionInstanceId,
    extension: ExtensionId,
    transport: Arc<ProcessTransport>,
    declarations: InitializeResult,
    observe_payload_granted: bool,
}

impl ProcessExtensionInstance {
    pub async fn launch(
        id: ExtensionInstanceId,
        config: ProcessLaunchConfig,
        excluded_env_names: &[String],
        params: InitializeParams,
    ) -> Result<Self, Fault> {
        let extension = params
            .extension_id
            .parse()
            .map_err(|_| invalid("invalid process extension ID"))?;
        if params.ext_protocol_version != EXT_PROTOCOL_VERSION {
            return Err(invalid("unsupported extension protocol version"));
        }
        if params.instance_id != id.0 {
            return Err(invalid("mismatched process extension instance ID"));
        }
        let transport = Arc::new(ProcessTransport::spawn(
            &config,
            excluded_env_names,
            &params,
        )?);
        let handshake = transport
            .request::<_, Box<RawValue>>(
                "ext.initialize",
                &params,
                None,
                Some(config.startup_timeout),
                SHORT_CANCEL_GRACE,
            )
            .await
            .map_err(fault)
            .and_then(|raw| {
                // Reject old versions before decoding version-specific declarations.
                #[derive(serde::Deserialize)]
                struct Version {
                    ext_protocol_version: u32,
                }
                let version: Version = serde_json::from_str(raw.get())
                    .map_err(|_| fault(transport.invalid_response()))?;
                if version.ext_protocol_version != EXT_PROTOCOL_VERSION {
                    return Err(invalid(format!(
                        "unsupported extension protocol version {}; expected {EXT_PROTOCOL_VERSION}",
                        version.ext_protocol_version
                    )));
                }
                let result = serde_json::from_str(raw.get())
                    .map_err(|_| fault(transport.invalid_response()))?;
                validate(&result, &params.grants)?;
                Ok(result)
            });
        let declarations = match handshake {
            Ok(result) => result,
            Err(error) => {
                transport.shutdown().await?;
                return Err(error);
            }
        };
        Ok(Self {
            id,
            extension,
            transport,
            declarations,
            observe_payload_granted: params.grants.iter().any(|g| g == "hooks.observe.payload"),
        })
    }

    pub fn declarations(&self) -> &InitializeResult {
        &self.declarations
    }

    pub fn tool_provider(&self) -> Arc<ProcessToolProvider> {
        Arc::new(ProcessToolProvider {
            extension: self.extension.clone(),
            specs: self
                .declarations
                .tools
                .iter()
                .map(|spec| (spec.name().clone(), spec.clone()))
                .collect(),
            transport: self.transport.clone(),
        })
    }

    pub fn register_with(
        &self,
        registrar: &mut PackageRegistrar,
        allow_observe_payload: bool,
    ) -> Result<(), Fault> {
        if let Some(driver) = &self.declarations.driver {
            registrar.register_driver(Arc::new(super::driver::ProcessExternalAgentDriver::new(
                &self.extension,
                self.transport.clone(),
                driver,
            )?))?;
        }
        if self.declarations.model_provider.is_some() {
            registrar.register_model_provider(Arc::new(super::model::ProcessModelProvider {
                extension: self.extension.clone(),
                transport: self.transport.clone(),
            }))?;
        }
        if !self.declarations.tools.is_empty() {
            registrar.register_tool_provider(self.tool_provider())?;
        }
        if !self.declarations.commands.is_empty() {
            registrar.register_command_provider(Arc::new(ProcessCommandProvider {
                extension: self.extension.clone(),
                commands: self.declarations.commands.clone(),
                transport: self.transport.clone(),
            }))?;
        }
        for decl in &self.declarations.hooks {
            let hook = self.hook(decl);
            use ProcessHookPoint::*;
            match decl.point {
                BeforePrompt => {
                    registrar.register_before_prompt(Arc::new(ProcessBeforePromptHook(hook)))?
                }
                BeforeToolcall => {
                    registrar.register_before_toolcall(Arc::new(ProcessBeforeToolcallHook(hook)))?
                }
                _ => registrar.register_observe(Arc::new(ProcessObserveHook {
                    hook,
                    allow_payload: allow_observe_payload && self.observe_payload_granted,
                }))?,
            }
        }
        Ok(())
    }

    fn hook(&self, decl: &ProcessHookDecl) -> Hook {
        Hook {
            extension: self.extension.clone(),
            decl: decl.clone(),
            transport: self.transport.clone(),
        }
    }
}

pub(super) fn validate(result: &InitializeResult, grants: &[String]) -> Result<(), Fault> {
    let granted = |key: &str| grants.iter().any(|g| g == key);
    if (!result.tools.is_empty() && !granted("tools"))
        || (!result.commands.is_empty() && !granted("commands"))
        || (result.driver.is_some() && !granted("driver"))
        || (result.driver.as_ref().is_some_and(|d| d.approval) && !granted("driver.approval"))
        || (result.model_provider.is_some() && !granted("model.provider"))
    {
        return Err(invalid("ungranted extension capability"));
    }
    if let Some(domain) = result
        .driver
        .as_ref()
        .and_then(|d| d.resume_domain.as_ref())
        && (domain.trim().is_empty() || domain.len() > 128 || domain.contains(char::is_control))
    {
        return Err(invalid("invalid process driver resume domain"));
    }
    let mut names = BTreeSet::new();
    for tool in &result.tools {
        if CORE_TOOL_NAMES.contains(&tool.name().as_str()) || !names.insert(tool.name()) {
            return Err(invalid("reserved or duplicate process extension tool"));
        }
    }
    let mut hooks = BTreeSet::new();
    for hook in &result.hooks {
        let grant = match hook.point {
            ProcessHookPoint::BeforePrompt => "hooks.before_prompt",
            ProcessHookPoint::BeforeToolcall => "hooks.before_toolcall",
            _ => "hooks.observe",
        };
        if !granted(grant)
            || hook.hook_id.trim().is_empty()
            || hook.hook_id.contains(char::is_control)
            || !hooks.insert((hook.point, &hook.hook_id))
        {
            return Err(invalid(
                "ungranted, invalid or duplicate process extension hook",
            ));
        }
    }
    Ok(())
}

impl ExtensionInstance for ProcessExtensionInstance {
    fn instance_id(&self) -> ExtensionInstanceId {
        self.id
    }
    fn extension_id(&self) -> &ExtensionId {
        &self.extension
    }
    fn kind(&self) -> ExtensionKind {
        ExtensionKind::Process
    }
    fn health(&self) -> ExtensionHealth {
        self.transport.health()
    }
    fn begin_force_shutdown(&self) {
        self.transport.force_stop();
    }
    fn shutdown(&self) -> BoxFuture<'_, Result<(), Fault>> {
        Box::pin(self.transport.shutdown())
    }
}

pub struct ProcessCommandProvider {
    extension: ExtensionId,
    commands: Vec<ProcessCommandDecl>,
    transport: Arc<ProcessTransport>,
}

impl CommandProvider for ProcessCommandProvider {
    fn extension_id(&self) -> &str {
        self.extension.as_str()
    }
    fn commands(&self) -> Vec<ProcessCommandDecl> {
        self.commands.clone()
    }
    fn call(&self, ctx: CommandContext) -> BoxFuture<'_, Result<CommandOutput, Fault>> {
        Box::pin(async move {
            // Dropping an in-flight request signals $/cancelRequest via CancelOnDrop.
            tokio::select! {
                biased;
                _ = ctx.cancel.cancelled() => Err(fault("extension command cancelled; side effects unknown")),
                result = self.transport.short_request("command.call", &ctx, None) =>
                    result.map_err(|error| command_fault(self.extension.as_str(), error)),
            }
        })
    }
}

pub struct ProcessToolProvider {
    extension: ExtensionId,
    specs: BTreeMap<ToolName, ToolSpec>,
    transport: Arc<ProcessTransport>,
}

impl ToolProvider for ProcessToolProvider {
    fn extension_id(&self) -> &str {
        self.extension.as_str()
    }
    fn specs(&self) -> Vec<ToolSpec> {
        self.specs.values().cloned().collect()
    }
    fn bind(&self, id: &ToolId, ctx: ToolBindContext) -> Result<Arc<dyn Tool>, Fault> {
        let spec = self
            .specs
            .get(&id.name)
            .filter(|_| id.extension_id == self.extension_id())
            .ok_or_else(|| invalid("unknown process extension tool"))?;
        let workspace = ctx
            .workspace
            .map(|path| {
                path.into_os_string()
                    .into_string()
                    .map_err(|_| invalid("non-UTF-8 extension workspace"))
            })
            .transpose()?;
        Ok(Arc::new(ProcessTool {
            identity: json!({
                "host_id": ctx.diagnostics.host_id, "agent_id": ctx.diagnostics.agent_id,
                "session_id": ctx.diagnostics.session_id, "turn_id": ctx.diagnostics.turn_id,
            }),
            extension: self.extension.clone(),
            spec: spec.clone(),
            transport: self.transport.clone(),
            workspace,
            cancel: ctx.cancel,
        }))
    }
}

struct ProcessTool {
    identity: Value,
    extension: ExtensionId,
    spec: ToolSpec,
    transport: Arc<ProcessTransport>,
    workspace: Option<String>,
    cancel: CancellationToken,
}

impl Tool for ProcessTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    fn execute<'a>(&'a self, invocation: ToolInvocation, context: ToolContext) -> ToolFuture<'a> {
        Box::pin(async move {
            if context.deadline <= std::time::Instant::now() {
                return Err(ToolError::TimedOut);
            }
            if invocation.tool_name() != self.spec.name() {
                return Err(ToolError::invalid_invocation(
                    "invalid process tool invocation",
                ));
            }
            let params = ToolsCallParams {
                context: self.identity.clone(),
                call_id: invocation.tool_call_id.as_str().to_owned(),
                name: invocation.tool_name.as_str().to_owned(),
                arguments: invocation.arguments(),
                workspace: self.workspace.clone(),
            };
            let output = Some(context.clone());
            let result: ToolsCallResult = tokio::select! {
                biased;
                _ = context.cancellation.cancelled() => return Err(ToolError::Cancelled),
                _ = self.cancel.cancelled() => return Err(ToolError::Cancelled),
                _ = tokio::time::sleep_until(context.deadline.into()) => return Err(ToolError::TimedOut),
                response = self.transport.short_request("tools.call", &params, output) =>
                    response.map_err(|e| tool_error(self.extension.as_str(), e))?,
            };
            let body = ToolOutput::new(result.output)
                .map_err(|_| ToolError::internal(self.transport.invalid_response().to_string()))?;
            Ok(match result.status {
                ToolStatus::Completed => ToolExecutionOutcome::Completed(body),
                ToolStatus::Failed => ToolExecutionOutcome::Failed(body),
            })
        })
    }
}

struct Hook {
    extension: ExtensionId,
    decl: ProcessHookDecl,
    transport: Arc<ProcessTransport>,
}

impl Hook {
    fn meta(&self) -> HookMeta<'_> {
        HookMeta {
            extension_id: self.extension.as_str(),
            hook_id: &self.decl.hook_id,
            priority: self.decl.priority,
        }
    }
    async fn call<R: serde::de::DeserializeOwned>(
        &self,
        method: &'static str,
        params: Value,
        cancel: &CancellationToken,
    ) -> Result<R, String> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("extension hook cancelled".into()),
            result = self.transport.short_request(method, &params, None) =>
                result.map_err(|e| hook_fault(self.extension.as_str(), e)),
        }
    }
}

pub struct ProcessBeforePromptHook(Hook);
impl BeforePromptHook for ProcessBeforePromptHook {
    fn scope(&self) -> HookScope {
        self.0.decl.scope.clone()
    }
    fn meta(&self) -> HookMeta<'_> {
        self.0.meta()
    }
    fn required(&self) -> bool {
        self.0.decl.required
    }
    fn timeout(&self) -> Duration {
        self.0.transport.call_timeout
    }
    fn before_prompt<'a>(
        &'a self,
        ctx: &'a PromptHookContext,
    ) -> HookFuture<'a, Result<Option<String>, String>> {
        Box::pin(async move {
            let params = json!({
                "hook_id": self.0.decl.hook_id, "host_id": ctx.host_id,
                "agent_id": ctx.agent_id, "session_id": ctx.session_id,
                "source": ctx.source, "workspace": ctx.workspace.as_deref().map(|p| p.to_str().ok_or("non-UTF-8 extension workspace")).transpose()?,
            });
            let result: PromptResult = self
                .0
                .call("hook.before_prompt", params, &ctx.cancellation)
                .await?;
            Ok(result.fragment)
        })
    }
}

pub struct ProcessBeforeToolcallHook(Hook);
impl BeforeToolcallHook for ProcessBeforeToolcallHook {
    fn scope(&self) -> HookScope {
        self.0.decl.scope.clone()
    }
    fn meta(&self) -> HookMeta<'_> {
        self.0.meta()
    }
    fn timeout(&self) -> Duration {
        self.0.transport.call_timeout
    }
    fn before_toolcall<'a>(
        &'a self,
        ctx: &'a ToolcallHookContext,
    ) -> HookFuture<'a, ToolcallGateDecision> {
        Box::pin(async move {
            use ToolcallGateDecision::*;
            let workspace = match &ctx.workspace {
                Some(path) => match path.to_str() {
                    Some(path) => Some(path),
                    None => {
                        return Deny {
                            reason: "non-UTF-8 extension workspace".into(),
                        };
                    }
                },
                None => None,
            };
            let params = json!({
                "hook_id": self.0.decl.hook_id, "host_id": ctx.host_id,
                "agent_id": ctx.agent_id, "session_id": ctx.session_id,
                "turn_id": ctx.turn_id, "tool_call_id": ctx.tool_call_id,
                "source": ctx.source, "tool_name": ctx.tool_name,
                "arguments": ctx.arguments, "workspace": workspace,
            });
            match self
                .0
                .call("hook.before_toolcall", params, &ctx.cancellation)
                .await
            {
                Ok(GateResult::Allow {}) => Allow,
                Ok(GateResult::Deny { reason }) if !reason.trim().is_empty() => Deny { reason },
                Ok(GateResult::RequireApproval { prompt, risk }) if !prompt.trim().is_empty() => {
                    RequireApproval { prompt, risk }
                }
                Ok(_) => Deny {
                    reason: self.0.transport.invalid_response().to_string(),
                },
                Err(reason) => Deny { reason },
            }
        })
    }
}

pub struct ProcessObserveHook {
    hook: Hook,
    allow_payload: bool,
}
impl ObserveHook for ProcessObserveHook {
    fn scope(&self) -> HookScope {
        self.hook.decl.scope.clone()
    }
    fn meta(&self) -> HookMeta<'_> {
        self.hook.meta()
    }
    fn points(&self) -> &'static [HookPoint] {
        use ProcessHookPoint::*;
        match self.hook.decl.point {
            SessionCreated => &[HookPoint::SessionCreated],
            ToolcallDecided => &[HookPoint::ToolcallDecided],
            ToolcallFinished => &[HookPoint::ToolcallFinished],
            TurnFinished => &[HookPoint::TurnFinished],
            SessionClosed => &[HookPoint::SessionClosed],
            BeforePrompt | BeforeToolcall => &[],
        }
    }
    fn on_event<'a>(&'a self, ctx: &'a ObserveHookContext) -> HookFuture<'a, ()> {
        Box::pin(async move {
            let params = observe_params(&self.hook.decl.hook_id, ctx, self.allow_payload);
            if let Err(reason) = self
                .hook
                .transport
                .short_request::<_, Value>("hook.observe", &params, None)
                .await
            {
                tracing::warn!(%reason, "process observation failed");
            }
        })
    }
}

fn observe_params(id: &str, ctx: &ObserveHookContext, allow_payload: bool) -> Value {
    use ObserveEvent::*;
    let mut params = json!({"hook_id":id,"point":ctx.point.as_str()});
    params["source"] = match ctx.event.as_ref() {
        SessionCreated { source, .. } | SessionClosed { source, .. } => json!(source),
        TurnFinished { source, data } => {
            params["outcome"] = json!(data.outcome);
            json!(source)
        }
        ToolcallDecided {
            source,
            decision,
            decision_source,
            ..
        } => {
            params["decision"] = json!(match decision {
                ToolcallGateDecision::Allow => "allow",
                ToolcallGateDecision::Deny { .. } => "deny",
                ToolcallGateDecision::RequireApproval { .. } => "require_approval",
            });
            params["decision_source"] = json!(match decision_source {
                ToolDecisionSource::HostPolicy => "host_policy",
                ToolDecisionSource::Gate => "gate",
                ToolDecisionSource::User => "user",
                ToolDecisionSource::InvalidCall => "invalid_call",
                ToolDecisionSource::ExecutionError => "execution_error",
            });
            json!(source)
        }
        ToolFinished { source, data, .. } => {
            params["outcome"] = json!(data.result.outcome);
            if allow_payload {
                // Allowlist aggregate facts only; arbitrary output may contain secrets.
                params["payload"] =
                    json!({"output_bytes":data.result.output.content().as_str().len()});
            }
            json!(source)
        }
    };
    params
}
