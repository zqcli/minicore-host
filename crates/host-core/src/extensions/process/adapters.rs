use super::{
    fault::{command_fault, hook_fault, tool_error},
    protocol::*,
    transport::{ProcessTransport, SHORT_CANCEL_GRACE, fault},
};
use crate::{
    config::{AutomationGrant, ExtensionGrants, ProcessExtensionDeclaration},
    extensions::{
        CommandContext, CommandOutput, CommandProvider, ExtensionHealth, ExtensionInstance,
        ExtensionInstanceId, PackageRegistrar, ToolBindContext, ToolBinder, invalid,
        package::PackageContributions,
    },
    hooks::*,
};
use futures_util::future::BoxFuture;
use minicore_host_protocol::{ExtensionId, Fault};
use minicore_host_runtime::tools::{
    Tool, ToolContext, ToolError, ToolExecutionOutcome, ToolFuture, ToolInvocation, ToolOutput,
    ToolSpec,
};
use serde_json::{Value, json, value::RawValue};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

pub struct ProcessExtensionInstance {
    id: ExtensionInstanceId,
    extension: ExtensionId,
    automation_grant: Option<AutomationGrant>,
    pub(super) transport: Arc<ProcessTransport>,
}

impl ProcessExtensionInstance {
    pub(in crate::extensions) async fn launch(
        id: ExtensionInstanceId,
        extension: &ExtensionId,
        config: &ProcessExtensionDeclaration,
        excluded_env_names: &[String],
        settings: Value,
        grants: &ExtensionGrants,
    ) -> Result<(Self, PackageContributions), Fault> {
        let params = InitializeParams {
            ext_protocol_version: EXT_PROTOCOL_VERSION,
            extension_id: extension.to_string(),
            instance_id: id.0,
            logging: config.logging.kind,
            host_capabilities: super::host_capabilities(),
            settings,
            grants: grants.names(),
        };
        let transport = Arc::new(ProcessTransport::spawn(
            config,
            excluded_env_names,
            &params,
        )?);
        let handshake = transport
            .request::<_, Box<RawValue>>(
                "ext.initialize",
                &params,
                None,
                Some(Duration::from_millis(config.startup_timeout_ms)),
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
                validate(&result, grants)?;
                Ok(result)
            });
        let instance = Self {
            id,
            extension: extension.clone(),
            automation_grant: handshake
                .as_ref()
                .ok()
                .and_then(|decl| decl.automation.as_ref())
                .and(grants.automation.as_ref())
                .cloned(),
            transport,
        };
        let pending = handshake.and_then(|declarations| {
            PackageRegistrar::collect(instance.extension.clone(), |registrar| {
                instance.register(registrar, declarations, grants)
            })
        });
        match pending {
            Ok(pending) => Ok((instance, pending)),
            Err(error) => {
                instance.shutdown().await?;
                Err(error)
            }
        }
    }

    pub(crate) fn automation_grant(&self) -> Option<&AutomationGrant> {
        self.automation_grant.as_ref()
    }

    pub(crate) fn activate_automation(
        &self,
        host: std::sync::Weak<crate::Host>,
        handle: crate::ConnectionHandle,
        dispatcher: Arc<dyn super::AutomationRpcDispatcher>,
        ready_params: Value,
    ) -> Result<(), Fault> {
        if self.automation_grant.is_none() {
            return Err(fault("automation not negotiated"));
        }
        self.transport
            .activate_automation(host, handle, dispatcher, ready_params)
    }

    pub(crate) fn deactivate_automation(&self) {
        self.transport.deactivate_automation();
    }

    fn register(
        &self,
        registrar: &mut PackageRegistrar,
        declarations: InitializeResult,
        grants: &ExtensionGrants,
    ) -> Result<(), Fault> {
        if let Some(driver) = &declarations.driver {
            registrar.register_process_driver(Arc::new(
                super::driver::ProcessExternalAgentDriver::new(
                    &self.extension,
                    self.id.0,
                    self.transport.clone(),
                    driver,
                )?,
            ))?;
        }
        if declarations.model_provider.is_some() {
            registrar.register_model_provider(Arc::new(super::model::ProcessModelProvider {
                extension: self.extension.clone(),
                transport: self.transport.clone(),
            }))?;
        }
        if !declarations.tools.is_empty() {
            registrar.register_tools(
                self.extension.as_str(),
                || declarations.tools,
                ToolBinder::Process(Arc::new(ProcessToolProvider {
                    extension: self.extension.clone(),
                    transport: self.transport.clone(),
                    allow_delegate: self
                        .automation_grant
                        .as_ref()
                        .is_some_and(|grant| grant.allow_delegate),
                })),
            )?;
        }
        if !declarations.commands.is_empty() {
            registrar.register_command_provider(Arc::new(ProcessCommandProvider {
                extension: self.extension.clone(),
                commands: declarations.commands,
                transport: self.transport.clone(),
            }))?;
        }
        let allow_payload = grants.hooks_observe_payload;
        for decl in declarations.hooks {
            let hook = Hook {
                extension: self.extension.clone(),
                decl,
                transport: self.transport.clone(),
            };
            use HookPoint::*;
            match hook.decl.point {
                BeforePrompt => {
                    registrar.register_before_prompt(Arc::new(ProcessBeforePromptHook(hook)))?
                }
                BeforeToolcall => {
                    registrar.register_before_toolcall(Arc::new(ProcessBeforeToolcallHook(hook)))?
                }
                _ => registrar.register_observe(Arc::new(ProcessObserveHook {
                    hook,
                    allow_payload,
                }))?,
            }
        }
        Ok(())
    }
}

pub(super) fn validate(result: &InitializeResult, grants: &ExtensionGrants) -> Result<(), Fault> {
    if (!result.tools.is_empty() && !grants.tools)
        || (!result.commands.is_empty() && !grants.commands)
        || (result.driver.is_some() && !grants.driver)
        || (result.driver.as_ref().is_some_and(|d| d.approval) && !grants.driver_approval)
        || (result.model_provider.is_some() && !grants.model_provider)
        || (result.automation.is_some() && grants.automation.is_none())
    {
        return Err(invalid("ungranted extension capability"));
    }
    if let Some(driver) = &result.driver {
        if !driver.strict_recovery {
            return Err(invalid("v4 process drivers require strict_recovery: true"));
        }
        if driver.resume_capability != minicore_host_protocol::ExternalResumeCapability::Durable {
            return Err(invalid("strict recovery requires durable resume"));
        }
        if driver.separate_session_prepare
            || driver.structured_history_replay
            || driver.chunked_history_import
        {
            return Err(invalid(
                "strict recovery forbids separate session prepare and structured history import",
            ));
        }
        if let Some(domain) = &driver.resume_domain
            && (domain.trim().is_empty() || domain.len() > 128 || domain.contains(char::is_control))
        {
            return Err(invalid("invalid process driver resume domain"));
        }
    }
    for hook in &result.hooks {
        let granted = match hook.point {
            HookPoint::BeforePrompt => grants.hooks_before_prompt,
            HookPoint::BeforeToolcall => grants.hooks_before_toolcall,
            _ => grants.hooks_observe,
        };
        if !granted || hook.hook_id.trim().is_empty() || hook.hook_id.contains(char::is_control) {
            return Err(invalid("ungranted or invalid process extension hook"));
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
    transport: Arc<ProcessTransport>,
    allow_delegate: bool,
}

impl ProcessToolProvider {
    pub(crate) fn bind(
        &self,
        spec: &ToolSpec,
        ctx: ToolBindContext,
        capability: Option<crate::TurnCapability>,
    ) -> Result<Arc<dyn Tool>, Fault> {
        let workspace = ctx
            .workspace
            .map(|path| {
                path.into_os_string()
                    .into_string()
                    .map_err(|_| invalid("non-UTF-8 extension workspace"))
            })
            .transpose()?;
        let mut identity = json!({
            "host_id": ctx.diagnostics.host_id, "agent_id": ctx.diagnostics.agent_id,
            "session_id": ctx.diagnostics.session_id, "turn_id": ctx.diagnostics.turn_id,
        });
        if let Some(task) = ctx.task_message_id {
            identity["task_message_id"] = json!(task);
        }
        Ok(Arc::new(ProcessTool {
            identity,
            extension: self.extension.clone(),
            spec: spec.clone(),
            transport: self.transport.clone(),
            workspace,
            cancel: ctx.cancel,
            capability: capability.filter(|_| self.allow_delegate),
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
    capability: Option<crate::TurnCapability>,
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
            let capability = self.capability.clone().map(|turn| {
                let origin = minicore_host_protocol::ToolCallRef {
                    turn_id: turn.source().turn.turn_id.clone(),
                    tool_call_id: invocation.tool_call_id.clone(),
                };
                (turn, origin)
            });
            let result: ToolsCallResult = tokio::select! {
                biased;
                _ = context.cancellation.cancelled() => return Err(ToolError::Cancelled),
                _ = self.cancel.cancelled() => return Err(ToolError::Cancelled),
                _ = tokio::time::sleep_until(context.deadline.into()) => return Err(ToolError::TimedOut),
                response = self.transport.tool_request(&params, context.clone(), capability) =>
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
            let mut params = json!({
                "hook_id": self.0.decl.hook_id, "host_id": ctx.host_id,
                "agent_id": ctx.agent_id, "session_id": ctx.session_id,
                "turn_id": ctx.turn_id, "tool_call_id": ctx.tool_call_id,
                "source": ctx.source, "tool_name": ctx.tool_name,
                "arguments": ctx.arguments, "workspace": workspace,
            });
            if let Some(task) = &ctx.task_message_id {
                params["task_message_id"] = json!(task);
            }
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
        use HookPoint::*;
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

#[test]
fn strict_recovery_requires_durable_resume_without_prepare_or_replay() {
    let grants = ExtensionGrants {
        driver: true,
        ..Default::default()
    };
    let check = |driver: Value| {
        let init =
            serde_json::from_value(json!({"ext_protocol_version":4, "driver":driver})).unwrap();
        validate(&init, &grants)
    };
    assert!(check(json!({"resume_capability":"durable"})).is_err());
    assert!(check(json!({"strict_recovery":true})).is_err());
    let strict = json!({"resume_capability":"durable", "strict_recovery":true});
    check(strict.clone()).unwrap();
    for field in [
        "separate_session_prepare",
        "structured_history_replay",
        "chunked_history_import",
    ] {
        let mut driver = strict.clone();
        driver[field] = json!(true);
        assert!(check(driver).is_err());
    }
    let mut driver = strict;
    driver["resume_domain"] = json!("a".repeat(128));
    check(driver.clone()).unwrap();
    for domain in [" ".to_owned(), "a\nb".to_owned(), "a".repeat(129)] {
        driver["resume_domain"] = json!(domain);
        assert!(check(driver.clone()).is_err());
    }
}
