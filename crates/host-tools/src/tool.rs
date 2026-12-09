use crate::{
    scope::{DelegationStart, MemberInspectTarget, ResolvedSendTarget},
    *,
};
use minicore_host_protocol::*;
use minicore_host_runtime::tools::{
    Tool, ToolContext, ToolError, ToolExecutionOutcome, ToolFuture, ToolInvocation, ToolOutput,
    ToolSpec,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

fn merge_instructions(base: &str, extra: &str) -> String {
    let base = base.trim();
    let extra = extra.trim();
    match (base.is_empty(), extra.is_empty()) {
        (true, _) => extra.to_owned(),
        (_, true) => base.to_owned(),
        (false, false) => format!("{base}\n\n{extra}"),
    }
}

#[derive(Clone)]
pub struct AgentTool {
    spec: ToolSpec,
    port: Arc<dyn TurnPort>,
    scopes: Arc<ScopeManager>,
}
impl AgentTool {
    /// Binding is fallible in the backend before Session claims input. This
    /// constructor does not activate a candidate Turn or acquire a connection.
    pub fn new(port: Arc<dyn TurnPort>, scopes: Arc<ScopeManager>) -> Self {
        Self {
            spec: agent_tool_spec(),
            port,
            scopes,
        }
    }
    fn resolve_agent_selector(&self, selector: &str) -> Result<AgentId, Fault> {
        let available = self.port.available_agents()?;
        if let Some(found) = available.iter().find(|entry| entry.agent == selector) {
            return Ok(found.agent_id.clone());
        }
        if let Ok(parsed_id) = selector.parse::<AgentId>() {
            if let Some(found) = available.iter().find(|entry| entry.agent_id == parsed_id) {
                return Ok(found.agent_id.clone());
            }
            if available.is_empty() {
                return Ok(parsed_id);
            }
        }
        let message = if available.is_empty() {
            "requested agent is not configured or active".to_owned()
        } else {
            let names: Vec<&str> = available.iter().map(|entry| entry.agent.as_str()).collect();
            format!(
                "requested agent is not configured or active (available agents: {})",
                names.join(", ")
            )
        };
        Err(Fault::new(FaultKind::HostAgentNotFound, message))
    }
    async fn dispatch(
        &self,
        action: AgentAction,
        origin: ToolCallRef,
        context: ToolContext,
    ) -> Result<Value, ToolFailure> {
        self.port.check_active()?;
        match action {
            AgentAction::Create(action) => self
                .create(action, origin, &context)
                .await
                .map_err(Into::into),
            AgentAction::Send(request) => self.send(request, origin, context).await,
            AgentAction::Inspect(request) => self.inspect(request).await,
            AgentAction::Wait(request) => self.wait(request, &origin, context).await,
            AgentAction::Update(UpdateAction::Agent { target, changes }) => {
                let snapshot = self.port.agent_snapshot(&target)?;
                Ok(self
                    .port
                    .update_agent(target, snapshot.apply(&changes)?)
                    .await?)
            }
            AgentAction::Update(UpdateAction::Session { target, changes }) => {
                let snapshot = self.port.session_snapshot(&target)?;
                Ok(self
                    .port
                    .update_session(target, snapshot.apply(&changes)?)
                    .await?)
            }
            AgentAction::Control(ControlAction::CancelTurn {
                target,
                turn_id,
                keep_inbox,
            }) => {
                let target = self
                    .scopes
                    .resolve_session_selector(&self.port.source().session, target)?;
                Ok(encoded(
                    self.port
                        .cancel_turn(
                            target,
                            TurnCancelRequest {
                                operation_id: OperationId::new().map_err(id_fault)?,
                                turn_id,
                                keep_inbox,
                            },
                        )
                        .await?,
                )?)
            }
            AgentAction::Control(ControlAction::CancelSession { target, keep_inbox }) => {
                let target = self
                    .scopes
                    .resolve_session_selector(&self.port.source().session, target)?;
                Ok(encoded(
                    self.port
                        .cancel_session(
                            target,
                            SessionCancelRequest {
                                operation_id: OperationId::new().map_err(id_fault)?,
                                keep_inbox,
                            },
                        )
                        .await?,
                )?)
            }
            AgentAction::Control(ControlAction::CloseSession { target }) => {
                let caller = self.port.source().session.clone();
                let target = self.scopes.resolve_session_selector(&caller, target)?;
                let receipt = self
                    .port
                    .close_session(
                        target.clone(),
                        SessionCloseRequest {
                            operation_id: OperationId::new().map_err(id_fault)?,
                        },
                    )
                    .await?;
                self.scopes.mark_session_closed(&caller, &target);
                Ok(encoded(receipt)?)
            }
            AgentAction::Control(ControlAction::CloseScope {}) => {
                Ok(encoded(self.scopes.close_scope(self.port.as_ref())?)?)
            }
        }
    }
    async fn send(
        &self,
        request: SendAction,
        origin: ToolCallRef,
        context: ToolContext,
    ) -> Result<Value, ToolFailure> {
        let send_to_session = |target, input, delegation| {
            self.scopes.dispatch_message(
                Arc::clone(&self.port),
                DispatchContext::new(origin.clone(), &context),
                target,
                input,
                delegation,
            )
        };
        if matches!(request.target, SendTarget::Children) {
            let children = self
                .scopes
                .active_direct_children(&self.port.source().session)?;
            let mut deliveries = Vec::with_capacity(children.len());
            let mut delivered_count = 0usize;
            let mut failed_count = 0usize;
            let mut first_error = None;
            for (member_name, child) in children {
                let input = MessageInput {
                    message_id: MessageId::new().map_err(id_fault)?,
                    mode: request.mode,
                    text: request.text.clone(),
                    in_reply_to: None,
                };
                match send_to_session(child.clone(), input, None).await {
                    Ok(accepted) => {
                        delivered_count += 1;
                        deliveries.push(json!({
                            "member": member_name,
                            "agent_id": child.agent_id,
                            "session_id": child.session_id,
                            "message_id": accepted.message_id,
                            "status": "accepted",
                            "result": accepted.result,
                        }));
                    }
                    Err(error) => {
                        failed_count += 1;
                        if first_error.is_none() {
                            first_error = Some(error.clone());
                        }
                        deliveries.push(json!({
                            "member": member_name,
                            "agent_id": child.agent_id,
                            "session_id": child.session_id,
                            "status": "failed",
                            "error": error,
                        }));
                    }
                }
            }
            if delivered_count == 0
                && let Some(error) = first_error
            {
                return Err(error.into());
            }
            return Ok(json!({
                "kind": "children.send",
                "host_id": self.port.source().host_id,
                "host_incarnation": self.port.source().host_incarnation,
                "delivered_count": delivered_count,
                "failed_count": failed_count,
                "deliveries": deliveries,
            }));
        }
        let resolved_target = self.scopes.resolve_send_target(
            &self.port.source().session,
            request.target,
            request.delegate,
        )?;
        let input = MessageInput {
            message_id: MessageId::new().map_err(id_fault)?,
            mode: request.mode,
            text: request.text,
            in_reply_to: request.in_reply_to,
        };
        let accepted = match resolved_target {
            ResolvedSendTarget::Message(MessageTarget::Session {
                agent_id,
                session_id,
            }) => {
                send_to_session(
                    SessionRef {
                        agent_id,
                        session_id,
                    },
                    input,
                    request.delegate.then_some(DelegationStart {
                        allow_delegation: request.allow_delegation,
                        name: request.member,
                        ..DelegationStart::default()
                    }),
                )
                .await?
            }
            ResolvedSendTarget::ContinueMember {
                target,
                member,
                temporary,
            } => {
                send_to_session(
                    target,
                    input,
                    Some(DelegationStart {
                        temporary,
                        name: Some(member),
                        ..DelegationStart::default()
                    }),
                )
                .await?
            }
            ResolvedSendTarget::Message(target) => {
                self.port.send(SendMessage::new(input, target)).await?
            }
        };
        Ok(encoded(accepted)?)
    }
    async fn inspect(&self, mut request: InspectAction) -> Result<Value, ToolFailure> {
        let caller = self.port.source().session.clone();
        let (mut member_name, settled_fallback) = match &request.target {
            Some(InspectTarget::Team) => {
                return Ok(self.scopes.team_summary(&caller, self.port.as_ref())?);
            }
            Some(InspectTarget::Member { member }) => {
                let member_name = member.clone();
                let (session_target, settled_fallback) = match self
                    .scopes
                    .resolve_member_for_inspect(&caller, &member_name)?
                {
                    MemberInspectTarget::Active(target) => (target, None),
                    MemberInspectTarget::Settled(settled) => (
                        SessionRef {
                            agent_id: settled.agent_id.clone(),
                            session_id: settled.session_id.clone(),
                        },
                        Some(settled),
                    ),
                };
                request.target = Some(InspectTarget::Session {
                    agent_id: session_target.agent_id,
                    session_id: session_target.session_id,
                });
                (Some(member_name), settled_fallback)
            }
            _ => (None, None),
        };
        let session_target = match &request.target {
            Some(InspectTarget::Parent) => {
                let parent = self.scopes.resolve_parent_session(&caller)?;
                request.target = Some(InspectTarget::Session {
                    agent_id: parent.agent_id,
                    session_id: parent.session_id,
                });
                // Parent/self reads do not refresh or fall back to a retained child receipt.
                None
            }
            Some(InspectTarget::Session {
                agent_id,
                session_id,
            }) => Some(SessionRef {
                agent_id: agent_id.clone(),
                session_id: session_id.clone(),
            }),
            _ => None,
        };
        let mut member_status: Option<crate::scope::MemberStatusSummary> = None;
        let mut value = match self.port.inspect(request).await {
            Ok(value) => {
                if let Some(target) = session_target {
                    self.scopes.touch_retained(&target);
                    member_status = self
                        .scopes
                        .member_status(&caller, &target, self.port.as_ref());
                }
                value
            }
            Err(fault)
                if matches!(
                    fault.kind(),
                    Some(FaultKind::AgentSessionNotFound | FaultKind::HostAgentNotFound)
                ) =>
            {
                let settled = settled_fallback.or_else(|| {
                    session_target
                        .as_ref()
                        .and_then(|target| self.scopes.settled_member(&caller, target))
                });
                let Some(settled) = settled else {
                    return Err(fault.into());
                };
                member_name = member_name.or_else(|| settled.member.clone());
                member_status = Some(crate::scope::settled_member_status(&settled, None));
                json!({
                    "host_id": self.port.source().host_id,
                    "host_incarnation": self.port.source().host_incarnation,
                    "agent_id": settled.agent_id,
                    "session_id": settled.session_id,
                    "data": settled,
                })
            }
            Err(fault) => return Err(fault.into()),
        };
        if let Some(object) = value.as_object_mut() {
            if let Some(member) = member_name {
                object.insert("member".into(), Value::String(member));
            }
            if let Some(status) = member_status {
                object.insert("state".into(), Value::String(status.state.into()));
                if let Some(outcome) = status.last_outcome {
                    object.insert("last_outcome".into(), Value::String(outcome));
                }
                object.insert("can_send".into(), Value::Bool(status.can_send));
            }
        }
        Ok(value)
    }
    async fn create(
        &self,
        action: CreateAction,
        origin: ToolCallRef,
        context: &ToolContext,
    ) -> Result<Value, Fault> {
        let dispatch = DispatchContext::new(origin, context);
        match action {
            CreateAction::Agent {
                name,
                member,
                mode,
                from_agent,
                settings,
                text,
                allow_delegation,
            } => {
                let host_id = self.port.source().host_id.clone();
                // Without an explicit source the new Agent copies its creator,
                // so it has a usable model instead of empty defaults.
                let caller_agent = self.port.source().session.agent_id.clone();
                let source_agent_id = match from_agent {
                    Some(selector) => self.resolve_agent_selector(&selector)?,
                    None => caller_agent.clone(),
                };
                let same_agent = source_agent_id == caller_agent;
                let source = self
                    .port
                    .agent_snapshot(&AgentRef {
                        host_id,
                        agent_id: source_agent_id,
                    })?
                    .config;
                let settings = self.inherited(
                    same_agent,
                    settings,
                    &source.instructions,
                    &source.session_defaults.model,
                )?;
                let config = agent_config_from_settings(&source, &settings)?;
                let task_member = text
                    .as_ref()
                    .map(|_| member.unwrap_or_else(|| name.clone()));
                let initial = self.reserve_initial(
                    text,
                    DelegationStart {
                        allow_delegation,
                        temporary: mode == StorageMode::Memory,
                        name: task_member.clone(),
                        ..DelegationStart::default()
                    },
                    &dispatch,
                )?;
                let request = AgentCreate {
                    operation_id: OperationId::new().map_err(id_fault)?,
                    name,
                    mode,
                    config,
                    default_session: None,
                    initial_message: None,
                };
                let CreatedForDelegation {
                    mut receipt,
                    cleanup,
                } = if initial.is_some() {
                    self.port.create_agent_for_delegation(request).await?
                } else {
                    CreatedForDelegation {
                        receipt: self.port.create_agent(request).await?,
                        cleanup: None,
                    }
                };
                if let Some((input, start)) = initial {
                    receipt.message_id = Some(input.message_id.clone());
                    let mut steps = receipt.result.steps.clone();
                    if steps.session.succeeded() {
                        let child = SessionRef {
                            agent_id: receipt.agent_id.clone().ok_or_else(missing_created_id)?,
                            session_id: receipt
                                .session_id
                                .clone()
                                .ok_or_else(missing_created_id)?,
                        };
                        self.title_child(&child, task_member.as_deref().unwrap_or(&input.text))
                            .await;
                        match self
                            .scopes
                            .dispatch_message(
                                Arc::clone(&self.port),
                                dispatch,
                                child,
                                input,
                                Some(start),
                            )
                            .await
                        {
                            Ok(accepted) => {
                                steps.message = Some(CreateStep::Succeeded);
                                receipt.result =
                                    AgentCreateResult::accepted(steps, accepted.result)
                                        .map_err(internal)?;
                            }
                            Err(error) => {
                                let error = cleanup_rejected(cleanup, error).await;
                                steps.message = Some(CreateStep::Failed { error });
                                receipt.result = AgentCreateResult::without_delivery(steps);
                            }
                        }
                    } else {
                        steps.message = Some(CreateStep::NotAttempted);
                        receipt.result = AgentCreateResult::without_delivery(steps);
                    }
                }
                let mut value = encoded(receipt)?;
                if let Some(member) = task_member {
                    value["member"] = Value::String(member);
                }
                Ok(value)
            }
            CreateAction::Session {
                agent,
                member,
                mode,
                settings,
                text,
                allow_delegation,
            } => {
                let own = AgentRef {
                    host_id: self.port.source().host_id.clone(),
                    agent_id: self.port.source().session.agent_id.clone(),
                };
                let target = match agent {
                    Some(selector) => AgentRef {
                        host_id: self.port.source().host_id.clone(),
                        agent_id: self.resolve_agent_selector(&selector)?,
                    },
                    None => own.clone(),
                };
                let target_config = self.port.agent_snapshot(&target)?.config;
                let base_instructions = if settings
                    .as_ref()
                    .and_then(|patch| patch.instructions.as_ref())
                    .is_some()
                {
                    target_config.instructions.as_str()
                } else {
                    ""
                };
                let settings = self.inherited(
                    target == own,
                    settings,
                    base_instructions,
                    &target_config.session_defaults.model,
                )?;
                let initial = self.reserve_initial(
                    text,
                    DelegationStart {
                        allow_delegation,
                        name: member.clone(),
                        ..DelegationStart::default()
                    },
                    &dispatch,
                )?;
                // Delegated child Sessions default to memory unless explicitly persistent.
                let mode = if initial.is_some() {
                    mode.or(Some(StorageMode::Memory))
                } else {
                    mode
                };
                let request = SessionCreate {
                    operation_id: OperationId::new().map_err(id_fault)?,
                    target,
                    mode,
                    overrides: (!settings.is_empty()).then_some(SessionOverrides(settings)),
                    initial_message: None,
                };
                let CreatedForDelegation {
                    mut receipt,
                    cleanup,
                } = if initial.is_some() {
                    self.port.create_session_for_delegation(request).await?
                } else {
                    CreatedForDelegation {
                        receipt: self.port.create_session(request).await?,
                        cleanup: None,
                    }
                };
                if let Some((input, mut start)) = initial {
                    receipt.message_id = Some(input.message_id.clone());
                    let mut steps = receipt.result.steps.clone();
                    if steps.session.succeeded() {
                        let child = SessionRef {
                            agent_id: receipt.agent_id.clone(),
                            session_id: receipt
                                .session_id
                                .clone()
                                .ok_or_else(missing_created_id)?,
                        };
                        start.temporary = cleanup.is_some();
                        self.title_child(&child, member.as_deref().unwrap_or(&input.text))
                            .await;
                        match self
                            .scopes
                            .dispatch_message(
                                Arc::clone(&self.port),
                                dispatch,
                                child,
                                input,
                                Some(start),
                            )
                            .await
                        {
                            Ok(accepted) => {
                                steps.message = Some(CreateStep::Succeeded);
                                receipt.result =
                                    SessionCreateResult::accepted(steps, accepted.result)
                                        .map_err(internal)?;
                            }
                            Err(error) => {
                                let error = cleanup_rejected(cleanup, error).await;
                                steps.message = Some(CreateStep::Failed { error });
                                receipt.result = SessionCreateResult::without_delivery(steps);
                            }
                        }
                    } else {
                        steps.message = Some(CreateStep::NotAttempted);
                        receipt.result = SessionCreateResult::without_delivery(steps);
                    }
                }
                let mut value = encoded(receipt)?;
                if let Some(member) = member {
                    value["member"] = Value::String(member);
                }
                Ok(value)
            }
        }
    }
    fn reserve_initial(
        &self,
        text: Option<String>,
        mut start: DelegationStart,
        dispatch: &DispatchContext,
    ) -> Result<Option<(MessageInput, DelegationStart)>, Fault> {
        text.map(|text| {
            dispatch.check()?;
            start.reservation = Some(self.scopes.reserve_create(
                self.port.as_ref(),
                start.name.as_deref().expect("validated task member"),
                start.allow_delegation,
            )?);
            let input = MessageInput {
                message_id: MessageId::new().map_err(id_fault)?,
                mode: MessageMode::FollowUp,
                text,
                in_reply_to: None,
            };
            Ok((input, start))
        })
        .transpose()
    }
    /// Names an untitled delegated Session after its member handle (or task's
    /// first line), so Session lists and Tasks views show the member handle.
    /// Best effort: delegation does not depend on the title.
    async fn title_child(&self, child: &SessionRef, task: &str) {
        let title: String = task
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .unwrap_or_default()
            .chars()
            .take(60)
            .collect();
        let Ok(snapshot) = self.port.session_snapshot(child) else {
            return;
        };
        if title.is_empty() || snapshot.title.is_some() {
            return;
        }
        let changes = SessionChanges {
            title: NullablePatch::Set(title),
            settings: AgentSettingsPatch::default(),
        };
        if let Ok(candidate) = snapshot.apply(&changes) {
            let _ = self.port.update_session(child.clone(), candidate).await;
        }
    }
    /// A delegated Session starts from the caller's current execution policy
    /// and workspace, so a child cannot silently block on approvals its parent
    /// no longer asks for. The same Agent also keeps the caller's model and
    /// reasoning. Explicit settings always win; partial execution overrides
    /// merge onto the caller's execution settings. Explicit `settings.instructions`
    /// appends after the target Agent's instructions rather than overwriting them.
    fn inherited(
        &self,
        same_agent: bool,
        explicit: Option<AgentSettingsPatch>,
        base_instructions: &str,
        target_default_model: &ModelRef,
    ) -> Result<SessionConfigPatch, Fault> {
        let caller = self
            .port
            .session_snapshot(&self.port.source().session)?
            .config;
        let mut explicit = explicit
            .unwrap_or_default()
            .resolve(&caller.execution)
            .map_err(|error| Fault::new(FaultKind::SessionConfigInvalid, error.to_string()))?;
        if let Some(extra) = explicit.instructions.take() {
            explicit.instructions = Some(merge_instructions(base_instructions, &extra));
        }
        let model = explicit.model.or(same_agent.then_some(caller.model));
        let effective_model = model.as_ref().unwrap_or(target_default_model);
        let web_search = match explicit.web_search {
            Some(mode) => Some(mode),
            None => match caller.web_search {
                Some(mode)
                    if self
                        .port
                        .model_supports_web_search(effective_model)
                        .unwrap_or(false) =>
                {
                    Some(mode)
                }
                _ => None,
            },
        };
        Ok(SessionConfigPatch {
            model,
            reasoning: explicit
                .reasoning
                .or(same_agent.then_some(caller.reasoning)),
            web_search,
            execution: explicit.execution.or(Some(caller.execution)),
            workspace: match (explicit.workspace, caller.workspace) {
                (NullablePatch::Unchanged, Some(workspace)) => NullablePatch::Set(workspace),
                (explicit, _) => explicit,
            },
            ..explicit
        })
    }
    async fn wait(
        &self,
        request: WaitAction,
        origin: &ToolCallRef,
        context: ToolContext,
    ) -> Result<Value, ToolFailure> {
        const DEFAULT_WAIT_TIMEOUT_MS: u64 = 120_000;
        const MAX_WAIT_TIMEOUT_MS: u64 = 120_000;
        let timeout_ms = request
            .timeout_ms
            .unwrap_or(DEFAULT_WAIT_TIMEOUT_MS)
            .min(MAX_WAIT_TIMEOUT_MS);
        let business_deadline = Instant::now()
            .checked_add(Duration::from_millis(timeout_ms))
            .ok_or(ToolFailure::Invalid)?;
        let deadline = business_deadline.min(context.deadline);
        let caller = self.port.source().session.clone();
        let resolved_targets = self
            .scopes
            .resolve_wait(&caller, request.members.as_deref())?;
        let watch_children = resolved_targets.is_some() || self.scopes.is_root(&caller);
        let targets_count = resolved_targets.as_ref().map_or(0, Vec::len);
        let started = Instant::now();
        crate::diagnostics::delegation_wait_started(
            self.port.source(),
            origin,
            targets_count,
            watch_children,
            timeout_ms,
        );
        let (wake_reason, outcome) = if !watch_children {
            tokio::select! {
                biased;
                _ = context.cancellation.cancelled() => ("cancelled", Err(ToolFailure::Cancelled)),
                _ = tokio::time::sleep_until(deadline.into()) => {
                    if business_deadline <= context.deadline {
                        ("timed_out", Ok(json!({"status":"timed_out"})))
                    } else {
                        ("deadline_exceeded", Err(ToolFailure::TimedOut))
                    }
                },
                result = self.port.wait_input() => match result {
                    Ok(()) => ("input_available", Ok(json!({"status":"input_available"}))),
                    Err(fault) => ("input_error", Err(fault.into())),
                },
            }
        } else {
            let targets = resolved_targets.as_deref();
            tokio::select! {
                biased;
                _ = context.cancellation.cancelled() => ("cancelled", Err(ToolFailure::Cancelled)),
                // Any consumable next-step steer (human or agent) wakes wait immediately
                // so the model can judge whether to answer/handle it or keep waiting.
                result = self.port.wait_input() => match result {
                    Ok(()) => (
                        "input_available",
                        Ok(json!({
                            "status": "input_available",
                            "children": self.scopes.children_summary(&caller, self.port.as_ref()),
                        })),
                    ),
                    Err(fault) => ("input_error", Err(fault.into())),
                },
                status = self.scopes.wait_children(&caller, targets) => (
                    status,
                    Ok(json!({
                        "status": status,
                        "children": self.scopes.children_summary(&caller, self.port.as_ref()),
                    })),
                ),
                _ = tokio::time::sleep_until(deadline.into()) => {
                    if business_deadline <= context.deadline {
                        (
                            "timed_out",
                            Ok(json!({
                                "status": "timed_out",
                                "children": self.scopes.children_summary(&caller, self.port.as_ref()),
                            })),
                        )
                    } else {
                        ("deadline_exceeded", Err(ToolFailure::TimedOut))
                    }
                }
            }
        };
        crate::diagnostics::delegation_wait_finished(
            self.port.source(),
            origin,
            targets_count,
            watch_children,
            wake_reason,
            u64::try_from(started.elapsed().as_millis()).ok(),
        );
        outcome
    }
}
impl Tool for AgentTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    fn execute<'a>(&'a self, invocation: ToolInvocation, context: ToolContext) -> ToolFuture<'a> {
        Box::pin(async move {
            if invocation.tool_name() != self.spec.name() {
                return Err(ToolError::invalid_invocation(
                    "tool invocation name does not match agent tool",
                ));
            }
            if context.cancellation.is_cancelled() {
                return Err(ToolError::Cancelled);
            }
            if Instant::now() >= context.deadline {
                return Err(ToolError::TimedOut);
            }
            let origin = ToolCallRef {
                turn_id: self.port.source().turn.turn_id.clone(),
                tool_call_id: minicore_host_protocol::ToolCallId(
                    invocation.tool_call_id().as_str().to_owned(),
                ),
            };
            let action = match AgentAction::parse(invocation.arguments) {
                Ok(action) => action,
                Err(error) => {
                    let output =
                        ToolOutput::new(format!("invalid agent arguments: {}", error.message()))
                            .map_err(|_| {
                                ToolError::internal("agent tool output failed validation")
                            })?;
                    return Ok(ToolExecutionOutcome::Failed(output));
                }
            };
            let startup = matches!(
                &action,
                AgentAction::Create(
                    CreateAction::Agent { text: Some(_), .. }
                        | CreateAction::Session { text: Some(_), .. }
                ) | AgentAction::Send(_)
            );
            let result = if startup {
                let owned = self.clone();
                tokio::spawn(async move { owned.dispatch(action, origin, context).await })
                    .await
                    .map_err(|err| {
                        ToolError::internal(if err.is_panic() {
                            "agent tool dispatch task panicked"
                        } else {
                            "agent tool dispatch task cancelled unexpectedly"
                        })
                    })?
            } else {
                self.dispatch(action, origin, context).await
            };
            let (value, failed) = match result {
                Ok(value) => (value, false),
                Err(ToolFailure::Fault(error)) => (json!({"error":error}), true),
                Err(ToolFailure::Cancelled) => return Err(ToolError::Cancelled),
                Err(ToolFailure::TimedOut) => return Err(ToolError::TimedOut),
                Err(ToolFailure::Invalid) => {
                    return Err(ToolError::invalid_invocation(
                        "agent tool action is invalid",
                    ));
                }
            };
            let output = ToolOutput::new(
                serde_json::to_string(&value)
                    .map_err(|_| ToolError::internal("failed to serialize agent tool result"))?,
            )
            .map_err(|_| ToolError::internal("agent tool output failed validation"))?;
            Ok(if failed {
                ToolExecutionOutcome::Failed(output)
            } else {
                ToolExecutionOutcome::Completed(output)
            })
        })
    }
}
enum ToolFailure {
    Fault(Fault),
    Cancelled,
    TimedOut,
    Invalid,
}
impl From<Fault> for ToolFailure {
    fn from(error: Fault) -> Self {
        Self::Fault(error)
    }
}
fn encoded(value: impl Serialize) -> Result<Value, Fault> {
    serde_json::to_value(value).map_err(internal)
}
fn internal(error: impl std::fmt::Display) -> Fault {
    Fault::new(FaultKind::HostInternalUnexpected, error.to_string())
}
fn id_fault(error: IdGenerationError) -> Fault {
    internal(error)
}
fn missing_created_id() -> Fault {
    internal("successful creation did not return the actual object ID")
}

async fn cleanup_rejected(cleanup: Option<Arc<dyn CreationCleanup>>, error: Fault) -> Fault {
    if let Some(cleanup) = cleanup {
        let result = match OperationId::new() {
            Ok(operation) => cleanup.close(operation).await,
            Err(error) => Err(id_fault(error)),
        };
        if let Err(cleanup_error) = result {
            return internal(format!(
                "task was not accepted ({error}); temporary cleanup failed ({cleanup_error})"
            ));
        }
    }
    error
}
