use crate::TurnCapability;
use crate::team::{
    action::*,
    agent_tool_spec,
    cleanup::cleanup_rejected,
    diagnostics,
    history::{
        DEFAULT_INSPECT_HISTORY_LIMIT, build_create_patch, compact_history, encoded, internal,
        resolve_agent_selector, send_children, session_inspect_json, settled_inspect_json,
    },
    lifecycle::DelegationStart,
    registry::{
        DispatchContext, MemberInspectTarget, ProjectedMember, ResolvedSendTarget, TeamManager,
        id_fault,
    },
};
use minicore_host_protocol::*;
use minicore_host_runtime::tools::{
    Tool, ToolContext, ToolError, ToolExecutionOutcome, ToolFuture, ToolInvocation, ToolOutput,
    ToolSpec,
};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Clone)]
pub struct AgentTool {
    spec: ToolSpec,
    capability: TurnCapability,
    scopes: Arc<TeamManager>,
}

impl AgentTool {
    /// Binding is fallible in the backend before Session claims input. This
    /// constructor does not activate a candidate Turn or acquire a connection.
    pub fn new(capability: TurnCapability, scopes: Arc<TeamManager>) -> Self {
        Self {
            spec: agent_tool_spec(),
            capability,
            scopes,
        }
    }

    async fn dispatch(
        &self,
        action: AgentAction,
        origin: ToolCallRef,
        ctx: ToolContext,
    ) -> Result<Value, ToolFailure> {
        self.capability.check_active()?;
        let lease = if matches!(action, AgentAction::Control(ControlAction::CloseScope)) {
            None // Team cleanup must drain other operations, not itself.
        } else {
            self.scopes.operation_lease(&self.capability)?
        };
        match action {
            AgentAction::Create(a) => self.create(a, origin, &ctx).await.map_err(Into::into),
            AgentAction::Send(r) => self.send(r, origin, ctx).await,
            AgentAction::Inspect(r) => self.inspect(r).await,
            AgentAction::Wait(r) => {
                self.wait(r, &origin, ctx, lease.as_ref().map(|(s, _)| s.as_ref()))
                    .await
            }
            AgentAction::Control(a) => self.control(a).await.map_err(Into::into),
        }
    }

    async fn create(
        &self,
        action: CreateAction,
        origin: ToolCallRef,
        ctx: &ToolContext,
    ) -> Result<Value, Fault> {
        let dispatch = DispatchContext::new(origin, ctx);
        dispatch.check()?;
        let src = self.capability.source();
        let own = AgentRef {
            host_id: src.host_id.clone(),
            agent_id: src.session.agent_id.clone(),
        };
        let target = match &action.agent {
            Some(sel) => AgentRef {
                host_id: src.host_id.clone(),
                agent_id: resolve_agent_selector(&self.capability, sel)?,
            },
            None => own.clone(),
        };
        let patch = build_create_patch(&self.capability, &action, &target, &own)?;
        let resv = self.scopes.reserve_create(
            &self.capability,
            &action.member,
            action.allow_delegation,
        )?;
        let mut start = DelegationStart {
            allow_delegation: action.allow_delegation,
            temporary: false,
            name: action.member.clone(),
            reservation: Some(resv),
        };
        let input = MessageInput {
            message_id: MessageId::new().map_err(id_fault)?,
            mode: MessageMode::FollowUp,
            text: action.text,
            in_reply_to: None,
        };
        let req = SessionCreate {
            operation_id: OperationId::new().map_err(id_fault)?,
            target,
            mode: action.mode.or(Some(StorageMode::Memory)),
            overrides: (!patch.is_empty()).then_some(SessionOverrides(patch)),
            initial_message: None,
        };
        let (mut receipt, cleanup) = self.capability.create_session_for_delegation(req).await?;
        receipt.message_id = Some(input.message_id.clone());
        let mut steps = receipt.result.steps.clone();
        if steps.session.succeeded() {
            let child = SessionRef {
                agent_id: receipt.agent_id.clone(),
                session_id: receipt.session_id.clone().ok_or_else(missing_created_id)?,
            };
            start.temporary = cleanup.is_some();
            match self
                .scopes
                .start_member(&self.capability, dispatch, child, input, start)
            {
                Ok(acc) => {
                    steps.message = Some(CreateStep::Succeeded {});
                    receipt.result =
                        SessionCreateResult::accepted(steps, acc.result).map_err(internal)?;
                }
                Err(err) => {
                    steps.message = Some(CreateStep::Failed {
                        error: cleanup_rejected(cleanup, err).await,
                    });
                    receipt.result = SessionCreateResult::without_delivery(steps);
                }
            }
        } else {
            steps.message = Some(CreateStep::NotAttempted {});
            receipt.result = SessionCreateResult::without_delivery(steps);
        }
        let mut val = encoded(receipt)?;
        val["member"] = Value::String(action.member);
        Ok(val)
    }

    async fn send(
        &self,
        req: SendAction,
        origin: ToolCallRef,
        ctx: ToolContext,
    ) -> Result<Value, ToolFailure> {
        let caller = &self.capability.source().session;
        if matches!(req.target, SendTarget::Children) {
            return Ok(send_children(&self.capability, &self.scopes, caller, req)?);
        }
        let resolved = self.scopes.resolve_send(caller, req.target)?;
        let input = MessageInput {
            message_id: MessageId::new().map_err(id_fault)?,
            mode: req.mode,
            text: req.text,
            in_reply_to: req.in_reply_to,
        };
        let acc = match resolved {
            ResolvedSendTarget::DelegatedReply(spec) => {
                self.capability.send_delegated_reply(&spec, input)?
            }
            ResolvedSendTarget::Message(t) => {
                self.scopes.touch_retained(&t);
                self.capability
                    .send(SendMessage::new(input, t.session_id))?
            }
            ResolvedSendTarget::ContinueMember {
                target,
                member,
                temporary,
                allow_delegation,
            } => {
                let start = DelegationStart {
                    allow_delegation: Some(allow_delegation),
                    temporary,
                    name: member,
                    reservation: None,
                };
                self.scopes.start_member(
                    &self.capability,
                    DispatchContext::new(origin, &ctx),
                    target,
                    input,
                    start,
                )?
            }
        };
        Ok(encoded(acc)?)
    }

    async fn inspect(&self, req: InspectAction) -> Result<Value, ToolFailure> {
        let caller = self.capability.source().session.clone();
        let (target, member_name, settled_fallback): (
            SessionRef,
            Option<String>,
            Option<ProjectedMember>,
        ) = match req.target {
            InspectTarget::Team => {
                return Ok(self.scopes.team_summary(&caller, &self.capability)?);
            }
            InspectTarget::SelfSession => (
                caller.clone(),
                self.scopes.caller_member_handle(&caller),
                None,
            ),
            InspectTarget::Parent => (self.scopes.resolve_parent_session(&caller)?, None, None),
            InspectTarget::Member(m) => {
                match self.scopes.resolve_inspect(&caller, &m, &self.capability)? {
                    MemberInspectTarget::Active(t) => (t, Some(m), None),
                    MemberInspectTarget::Settled {
                        session,
                        projection,
                    } => {
                        if projection.state == SessionStatus::Closed {
                            return Ok(settled_inspect_json(
                                &self.capability,
                                *projection,
                                Some(m),
                            ));
                        }
                        (session, Some(m), Some(*projection))
                    }
                }
            }
        };
        let snap = match self.capability.session_state(&target) {
            Ok(s) => s,
            Err(f)
                if matches!(
                    f.kind(),
                    Some(FaultKind::AgentSessionNotFound | FaultKind::HostAgentNotFound)
                ) =>
            {
                let settled = settled_fallback.ok_or(f)?;
                return Ok(settled_inspect_json(&self.capability, settled, member_name));
            }
            Err(f) => return Err(f.into()),
        };

        let info = self.capability.session_snapshot(&target)?;
        let default_page = req.cursor.is_none() && req.limit.is_none();
        let page_req = HistoryReadRequest {
            direction: HistoryDirection::Backward,
            cursor: req.cursor,
            limit: req.limit.unwrap_or(DEFAULT_INSPECT_HISTORY_LIMIT),
        };
        let (hist_snap, cursor) = self
            .capability
            .history_read_with_cursor(&target, &page_req)
            .await?;
        let history = compact_history(hist_snap.data, cursor, page_req.direction, default_page)?;
        self.scopes.touch_retained(&target);
        let summary = self
            .scopes
            .member_status(&caller, &target, &self.capability);
        Ok(session_inspect_json(
            snap,
            info,
            summary,
            history,
            member_name,
        ))
    }

    async fn wait(
        &self,
        req: WaitAction,
        origin: &ToolCallRef,
        ctx: ToolContext,
        scope: Option<&super::registry::TeamScope>,
    ) -> Result<Value, ToolFailure> {
        const MAX_WAIT_TIMEOUT_MS: u64 = 120_000;
        let ms = req
            .timeout_ms
            .unwrap_or(MAX_WAIT_TIMEOUT_MS)
            .min(MAX_WAIT_TIMEOUT_MS);
        let biz_deadline = Instant::now()
            .checked_add(Duration::from_millis(ms))
            .ok_or(ToolFailure::Invalid)?;
        let deadline = biz_deadline.min(ctx.deadline);
        let caller = self.capability.source().session.clone();
        let resolved = self
            .scopes
            .resolve_wait_targets(&caller, req.members.as_deref())?;
        let watch = resolved.is_some() || self.scopes.is_root(&caller);
        let count = resolved.as_ref().map_or(0, Vec::len);
        let started = Instant::now();
        diagnostics::delegation_wait(self.capability.source(), origin, count, watch, ms, None);
        let wrap = |status: &'static str| {
            if watch {
                json!({
                    "status": status,
                    "children": self.scopes.children_summary(&caller, &self.capability),
                })
            } else {
                json!({ "status": status })
            }
        };
        let child_fut = async {
            if watch {
                self.scopes
                    .wait_children(&caller, resolved.as_deref())
                    .await
            } else {
                std::future::pending().await
            }
        };
        let scope_closed = async {
            match scope {
                Some(scope) => scope.closing.cancelled().await,
                None => std::future::pending().await,
            }
        };
        let (reason, outcome) = tokio::select! {
            biased;
            _ = ctx.cancellation.cancelled() => ("cancelled", Err(ToolFailure::Cancelled)),
            _ = scope_closed => ("scope_closed", Err(super::registry::closed().into())),
            r = self.capability.wait_input() => match r {
                Ok(()) => ("input_available", Ok(wrap("input_available"))),
                Err(f) => ("input_error", Err(f.into())),
            },
            status = child_fut => (status, Ok(wrap(status))),
            _ = tokio::time::sleep_until(deadline.into()) => {
                if biz_deadline <= ctx.deadline {
                    ("timed_out", Ok(wrap("timed_out")))
                } else {
                    ("deadline_exceeded", Err(ToolFailure::TimedOut))
                }
            }
        };
        diagnostics::delegation_wait(
            self.capability.source(),
            origin,
            count,
            watch,
            ms,
            Some((reason, u64::try_from(started.elapsed().as_millis()).ok())),
        );
        outcome
    }

    async fn control(&self, action: ControlAction) -> Result<Value, Fault> {
        let caller = &self.capability.source().session;
        match action {
            ControlAction::Cancel { member, keep_inbox } => {
                encoded(
                    self.scopes
                        .cancel_member(&self.capability, caller, &member, keep_inbox)?,
                )
            }
            ControlAction::CloseMember { member } => encoded(self.scopes.close_member(
                &self.capability,
                caller,
                &member,
            )?),
            ControlAction::CloseScope => encoded(self.scopes.close_scope(&self.capability).await?),
        }
    }
}

impl Tool for AgentTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    fn execute<'a>(&'a self, invocation: ToolInvocation, ctx: ToolContext) -> ToolFuture<'a> {
        Box::pin(async move {
            if invocation.tool_name() != self.spec.name() {
                return Err(ToolError::invalid_invocation(
                    "tool invocation name does not match agent tool",
                ));
            }
            if ctx.cancellation.is_cancelled() {
                return Err(ToolError::Cancelled);
            }
            if Instant::now() >= ctx.deadline {
                return Err(ToolError::TimedOut);
            }
            let origin = ToolCallRef {
                turn_id: self.capability.source().turn.turn_id.clone(),
                tool_call_id: invocation.tool_call_id().clone(),
            };
            let action = match AgentAction::parse(invocation.arguments()) {
                Ok(a) => a,
                Err(e) => {
                    let out = ToolOutput::new(format!("invalid agent arguments: {}", e.message()))
                        .map_err(|_| ToolError::internal("agent tool output failed validation"))?;
                    return Ok(ToolExecutionOutcome::Failed(out));
                }
            };
            let res = if matches!(
                &action,
                AgentAction::Create(_)
                    | AgentAction::Send(_)
                    | AgentAction::Control(ControlAction::CloseScope)
            ) {
                let owned = self.clone();
                tokio::spawn(async move { owned.dispatch(action, origin, ctx).await })
                    .await
                    .map_err(|e| {
                        ToolError::internal(if e.is_panic() {
                            "agent tool dispatch task panicked"
                        } else {
                            "agent tool dispatch task cancelled unexpectedly"
                        })
                    })?
            } else {
                self.dispatch(action, origin, ctx).await
            };
            let (value, failed) = match res {
                Ok(v) => (v, false),
                Err(ToolFailure::Fault(e)) => (json!({"error": e}), true),
                Err(ToolFailure::Cancelled) => return Err(ToolError::Cancelled),
                Err(ToolFailure::TimedOut) => return Err(ToolError::TimedOut),
                Err(ToolFailure::Invalid) => {
                    return Err(ToolError::invalid_invocation(
                        "agent tool action is invalid",
                    ));
                }
            };
            let out = ToolOutput::new(
                serde_json::to_string(&value)
                    .map_err(|_| ToolError::internal("failed to serialize agent tool result"))?,
            )
            .map_err(|_| ToolError::internal("agent tool output failed validation"))?;
            Ok(if failed {
                ToolExecutionOutcome::Failed(out)
            } else {
                ToolExecutionOutcome::Completed(out)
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
    fn from(e: Fault) -> Self {
        Self::Fault(e)
    }
}

fn missing_created_id() -> Fault {
    internal("successful creation did not return the actual object ID")
}
