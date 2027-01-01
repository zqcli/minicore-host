//! The agent tool parses one action at a time. TurnCapability remains the
//! authority for all Session access, admission, cancellation and closure.
mod action;
mod history;
mod schema;

pub use action::*;
pub use schema::agent_tool_spec;

use super::{
    CollaborationRegistry, DelegationContext, available_agents_from_infos, diagnostics,
    types::{id_fault, invalid},
};
use crate::turn_binding::{ApprovedAgentTarget, ResolvedTarget};
use crate::{SessionSubscription, TurnCapability};
use futures_util::{StreamExt, stream::FuturesUnordered};
use history::{
    DEFAULT_INSPECT_HISTORY_LIMIT, build_create_patch, compact_history, encoded,
    resolve_agent_selector, session_inspect_json,
};
use minicore_host_protocol::*;
use minicore_host_runtime::tools::{
    Tool, ToolContext, ToolError, ToolExecutionOutcome, ToolFuture, ToolInvocation, ToolOutput,
    ToolSpec,
};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Clone)]
pub struct AgentTool {
    spec: ToolSpec,
    capability: TurnCapability,
    collaboration: Arc<CollaborationRegistry>,
}

/// Shared native create/delegation of an already resolved exact Agent.
pub(crate) async fn create_for_agent(
    cap: &TurnCapability,
    action: CreateAction,
    target: AgentRef,
    origin: ToolCallRef,
) -> Result<(SessionCreateReceipt, Option<DelegationSnapshot>), Fault> {
    let own = AgentRef {
        host_id: cap.source().host_id.clone(),
        agent_id: cap.source().session.agent_id.clone(),
    };
    let patch = build_create_patch(cap, &action, &target, &own)?;
    cap.create_session_for_collaboration(
        SessionCreate {
            operation_id: OperationId::new().map_err(id_fault)?,
            target,
            mode: action.mode.or(Some(StorageMode::Memory)),
            overrides: (!patch.is_empty()).then_some(SessionOverrides(patch)),
            initial_message: None,
        },
        action.alias,
        action.text,
        action.allow_delegation,
        origin,
    )
    .await
}

fn resolve_session(
    turn: &TurnCapability,
    registry: &CollaborationRegistry,
    target: &str,
) -> Result<SessionId, Fault> {
    if target == "parent" {
        return turn
            .active_delegation_context()
            .and_then(|ctx| ctx.caller)
            .map(|parent| parent.session_id)
            .ok_or_else(|| invalid("no parent for this Turn"));
    }
    target
        .parse()
        .ok()
        .or_else(|| registry.resolve_alias(&turn.source().session.session_id, target))
        .ok_or_else(|| invalid("unknown local Session alias"))
}

impl ApprovedAgentTarget {
    pub(crate) fn capture(turn: &TurnCapability, target: &str) -> Self {
        let registry = match turn.collaboration() {
            Ok(registry) => registry,
            Err(fault) => return Self::Failed(fault),
        };
        if target == "children" {
            // The registry returns each Session once and releases its lock
            // before we read the individual owners' binding snapshots.
            let targets = registry
                .active_outgoing_targets(&turn.source().session.session_id)
                .into_iter()
                .map(|(_, s)| turn.resolve_target(&s.session_id))
                .collect::<Result<Vec<_>, _>>();
            targets.map_or_else(Self::Failed, Self::Children)
        } else {
            resolve_session(turn, &registry, target)
                .and_then(|id| turn.resolve_target(&id))
                .map_or_else(Self::Failed, Self::Single)
        }
    }
}

fn target_changed() -> Fault {
    crate::control::forbidden("agent target changed after policy evaluation; submit a new call")
}

impl AgentTool {
    pub fn new(capability: TurnCapability, collaboration: Arc<CollaborationRegistry>) -> Self {
        Self {
            spec: agent_tool_spec(),
            capability,
            collaboration,
        }
    }

    fn caller(&self) -> &SessionId {
        &self.capability.source().session.session_id
    }

    fn resolve(
        &self,
        target: &str,
        approved: Option<ApprovedAgentTarget>,
    ) -> Result<ResolvedTarget, Fault> {
        let current = || resolve_session(&self.capability, &self.collaboration, target);
        match approved {
            // Embedders can also invoke AgentTool directly without a policy.
            None => self.capability.resolve_target(&current()?),
            Some(ApprovedAgentTarget::Single(frozen))
                if current().as_ref() == Ok(&frozen.session.session_id) =>
            {
                Ok(frozen)
            }
            Some(_) => Err(target_changed()),
        }
    }

    async fn dispatch(
        &self,
        action: AgentAction,
        origin: ToolCallRef,
        ctx: ToolContext,
    ) -> Result<Value, ToolFailure> {
        self.capability.check_active()?;
        if !Arc::ptr_eq(&self.capability.collaboration()?, &self.collaboration) {
            return Err(Fault::new(
                FaultKind::SessionOwnershipMismatch,
                "agent registry does not belong to this Turn",
            )
            .into());
        }
        if ctx.cancellation.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        if Instant::now() >= ctx.deadline {
            return Err(ToolFailure::TimedOut);
        }
        let approved = self
            .capability
            .take_approved_agent_target(&origin.tool_call_id);
        // A lookup failure is final for this call, even if an alias or owner
        // became available while the gate or the operator was deciding.
        if let Some(ApprovedAgentTarget::Failed(fault)) = approved {
            return Err(fault.into());
        }
        match action {
            AgentAction::Create(a) => self.create(a, origin).await.map_err(Into::into),
            AgentAction::Delegate(a) => {
                let target = self.resolve(&a.target, approved)?;
                let selection = TurnModelOverride {
                    model: a.model,
                    reasoning: a.reasoning,
                };
                let (accepted, snapshot) = self.capability.delegate_resolved(
                    target,
                    a.text,
                    a.alias,
                    (!selection.is_empty()).then_some(selection),
                    a.allow_delegation,
                    origin,
                )?;
                Ok(
                    json!({"task_message_id":snapshot.task_message_id, "accepted":accepted, "snapshot":snapshot}),
                )
            }
            AgentAction::Send(a) => {
                let send = |target: &ResolvedTarget, text: String| {
                    let input = MessageInput {
                        message_id: MessageId::new().map_err(id_fault)?,
                        mode: a.mode,
                        text,
                        in_reply_to: a.in_reply_to.clone(),
                    };
                    let accepted = self.capability.send_resolved(target, input)?;
                    self.collaboration
                        .touch_memory_managed(&target.session.session_id);
                    encoded(accepted)
                };
                if a.target == "children" {
                    self.broadcast(approved, |target| send(target, a.text.clone()))
                } else {
                    Ok(send(&self.resolve(&a.target, approved)?, a.text)?)
                }
            }
            AgentAction::Inspect(a) => self.inspect(a, approved).await.map_err(Into::into),
            AgentAction::Wait(a) => self.wait(a, &origin, ctx).await,
            AgentAction::Control(ControlAction::Cancel {
                target,
                task_message_id,
            }) => {
                if target == "children" {
                    self.broadcast(approved, |target| {
                        self.capability
                            .cancel_delegations(target.session.session_id.clone(), None)
                    })
                } else {
                    let id = self.resolve(&target, approved)?.session.session_id;
                    Ok(self.capability.cancel_delegations(id, task_message_id)?)
                }
            }
            AgentAction::Control(ControlAction::Close { target }) => {
                let id = self.resolve(&target, approved)?.session.session_id;
                Ok(encoded(
                    self.capability.close_session_for_collaboration(id)?,
                )?)
            }
        }
    }

    async fn create(&self, action: CreateAction, origin: ToolCallRef) -> Result<Value, Fault> {
        let cap = &self.capability;
        let src = cap.source();
        let own = AgentRef {
            host_id: src.host_id.clone(),
            agent_id: src.session.agent_id.clone(),
        };
        let target = match &action.agent {
            Some(selector) => AgentRef {
                host_id: src.host_id.clone(),
                agent_id: resolve_agent_selector(cap, selector)?,
            },
            None => own.clone(),
        };
        let (receipt, snapshot) = create_for_agent(cap, action, target, origin).await?;
        let mut result = encoded(receipt)?;
        if let Some(snapshot) = snapshot {
            result["task_message_id"] = json!(snapshot.task_message_id);
            result["snapshot"] = encoded(snapshot)?;
        }
        Ok(result)
    }

    fn broadcast(
        &self,
        approved: Option<ApprovedAgentTarget>,
        op: impl Fn(&ResolvedTarget) -> Result<Value, Fault>,
    ) -> Result<Value, ToolFailure> {
        // Use exactly the snapshot checked here, even if another task starts
        // while individual deliveries are in progress.
        let current = self.collaboration.active_outgoing_targets(self.caller());
        let targets = if let Some(approved) = approved {
            let ApprovedAgentTarget::Children(targets) = approved else {
                return Err(target_changed().into());
            };
            let ids: HashSet<_> = current.iter().map(|(_, s)| &s.session_id).collect();
            if ids.len() != targets.len()
                || targets.iter().any(|t| !ids.contains(&t.session.session_id))
            {
                return Err(target_changed().into());
            }
            targets
        } else {
            current
                .into_iter()
                .map(|(_, s)| self.capability.resolve_target(&s.session_id))
                .collect::<Result<_, _>>()?
        };
        let mut deliveries = Vec::new();
        let mut failed = 0;
        for frozen in targets {
            let target = &frozen.session;
            deliveries.push(match op(&frozen) {
                Ok(result) => json!({"target":target, "result":result}),
                Err(error) => {
                    failed += 1;
                    json!({"target":target,"error":diagnostics::tool_fault(self.capability.source(), error)})
                }
            });
        }
        let all_failed = failed > 0 && deliveries.len() == failed;
        let value = json!({"delivered_count":deliveries.len()-failed,"failed_count":failed,"deliveries":deliveries});
        if all_failed {
            Err(ToolFailure::Broadcast(value))
        } else {
            Ok(value)
        }
    }

    fn overview(&self) -> Result<Value, Fault> {
        let cap = &self.capability;
        let own = &cap.source().session;
        let (aliases, used) = {
            let state = self.collaboration.lock();
            (
                state
                    .aliases
                    .get(&own.session_id)
                    .cloned()
                    .unwrap_or_default(),
                state.tasks.iter().filter(|t| t.active()).count(),
            )
        };
        let tasks = self
            .collaboration
            .query_delegations(&SessionDelegationsRequest {
                target: Some(own.into()),
                operation_id: None,
                task_message_id: None,
            });
        let context = cap.active_delegation_context();
        Ok(json!({
            "session":own, "aliases":aliases, "parent":context.as_ref().and_then(|ctx| ctx.caller.as_ref()),
            "allow_delegation":context.as_ref().is_none_or(|ctx| ctx.allow_delegation),
            "delegation_capacity":{"used":used, "limit":cap.max_active_delegations()?, "max_depth":cap.max_delegation_depth()?},
            "outgoing":tasks.outgoing, "incoming":tasks.incoming,
            "available_agents":available_agents_from_infos(&cap.agent_infos()?, &own.agent_id),
            "available_models":cap.available_models()?,
        }))
    }

    async fn inspect(
        &self,
        req: InspectAction,
        approved: Option<ApprovedAgentTarget>,
    ) -> Result<Value, Fault> {
        let id = match req.target {
            InspectTarget::Overview => return self.overview(),
            InspectTarget::SelfSession => self.caller().clone(),
            InspectTarget::Parent => self.resolve("parent", approved)?.session.session_id,
            InspectTarget::Target(target) => self.resolve(&target, approved)?.session.session_id,
        };
        let snap = self.capability.session_state_by_id(&id)?;
        let info = self.capability.session_info_by_id(&id)?;
        let default_page = req.cursor.is_none() && req.limit.is_none();
        let page = HistoryReadRequest {
            anchor_turn_id: None,
            direction: HistoryDirection::Backward,
            cursor: req.cursor,
            limit: req.limit.unwrap_or(DEFAULT_INSPECT_HISTORY_LIMIT),
        };
        let (hist, cursor) = self.capability.history_read_by_id(&id, &page).await?;
        if snap.binding_revision != info.binding_revision || snap.agent_id != hist.source.agent_id {
            return Err(Fault::new(
                FaultKind::SessionBindingConflict,
                "Session changed binding during inspect",
            ));
        }
        let history = compact_history(hist.data, cursor, page.direction, default_page)?;
        self.collaboration.touch_memory_managed(&id);
        Ok(session_inspect_json(snap, info, history))
    }

    async fn wait(
        &self,
        action: WaitAction,
        origin: &ToolCallRef,
        ctx: ToolContext,
    ) -> Result<Value, ToolFailure> {
        let ms = action.timeout_ms.unwrap_or(MAX_WAIT_TIMEOUT_MS);
        let started = Instant::now();
        let timeout = started + Duration::from_millis(ms);
        let targets = action
            .targets
            .map(|names| {
                names
                    .iter()
                    .map(|name| resolve_session(&self.capability, &self.collaboration, name))
                    .collect::<Result<HashSet<_>, _>>()
            })
            .transpose()?;
        if targets
            .as_ref()
            .is_some_and(|ids| ids.contains(self.caller()))
        {
            return Err(invalid("cannot wait on yourself").into());
        }
        let (tasks, sessions) = self.collaboration.freeze_wait(self.caller(), targets);
        let count = tasks.len() + sessions.len();
        let mut watchers = FuturesUnordered::new();
        for id in sessions {
            watchers.push(wait_session(
                self.capability.subscribe_session_for_wait(&id)?,
            ));
        }
        diagnostics::delegation_wait(
            self.capability.source(),
            origin,
            count,
            !tasks.is_empty(),
            ms,
            None,
        );
        let result = tokio::select! {
            biased;
            _ = ctx.cancellation.cancelled() => Err(ToolFailure::Cancelled),
            input = self.capability.wait_input() => input.map(|()| json!({"status":"input_available"})).map_err(Into::into),
            value = self.collaboration.wait_tasks(&tasks), if !tasks.is_empty() => Ok(value),
            Some(result) = watchers.next(), if !watchers.is_empty() => result.map_err(Into::into),
            _ = tokio::time::sleep_until(timeout.min(ctx.deadline).into()) => {
                if timeout <= ctx.deadline { Ok(json!({"status":"timed_out"})) } else { Err(ToolFailure::TimedOut) }
            }
        };
        let reason = match &result {
            Ok(v) => v["status"].as_str().expect("wait status"),
            Err(ToolFailure::Cancelled) => "cancelled",
            Err(ToolFailure::TimedOut) => "deadline_exceeded",
            Err(_) => "wait_error",
        };
        diagnostics::delegation_wait(
            self.capability.source(),
            origin,
            count,
            !tasks.is_empty(),
            ms,
            Some((reason, u64::try_from(started.elapsed().as_millis()).ok())),
        );
        result
    }
}

impl CollaborationRegistry {
    fn freeze_wait(
        &self,
        caller: &SessionId,
        targets: Option<HashSet<SessionId>>,
    ) -> (Vec<Arc<DelegationContext>>, HashSet<SessionId>) {
        let state = self.lock();
        let mut unmatched = targets.clone().unwrap_or_default();
        let mut tasks = Vec::new();
        for task in state.active_outgoing(caller) {
            if let Some(snap) = &task.snapshot
                && targets
                    .as_ref()
                    .is_none_or(|ids| ids.contains(&snap.target.session_id))
            {
                unmatched.remove(&snap.target.session_id);
                tasks.push(task.context.clone());
            }
        }
        (tasks, unmatched)
    }

    async fn wait_tasks(&self, tasks: &[Arc<DelegationContext>]) -> Value {
        loop {
            let changed = self.changed.notified();
            {
                let state = self.lock();
                for ctx in tasks {
                    // Identity, not a fresh lookup by target. Even reuse of the
                    // same message ID after retention cannot replace this task.
                    match state.tasks.iter().find(|t| Arc::ptr_eq(&t.context, ctx)) {
                        Some(task) if task.active() => continue,
                        Some(task) => {
                            return json!({"status":"delegation_settled", "task_message_id":ctx.task_message_id, "snapshot":task.snapshot});
                        }
                        None => {
                            return json!({"status":"not_retained", "task_message_id":ctx.task_message_id});
                        }
                    }
                }
            }
            changed.await;
        }
    }
}

async fn wait_session(mut subscription: SessionSubscription) -> Result<Value, Fault> {
    loop {
        let snapshot = subscription.snapshot()?;
        let data = &snapshot.data;
        let idle = data.status == SessionStatus::Idle
            && data.active_turn_id.is_none()
            && !data.owned_work.preparing
            && !data.owned_work.tool_cleanup
            && !data.owned_work.result_handoff
            && data.owned_work.compaction.is_none()
            && data.next_step.is_empty()
            && data.next_turn.is_empty()
            && data.agent_next_step.is_empty()
            && data.agent_next_turn.is_empty();
        if idle || data.status == SessionStatus::Closed {
            return Ok(
                json!({"status":if idle {"session_idle"} else {"session_closed"}, "session_id":snapshot.session_id, "last_outcome":data.last_outcome}),
            );
        }
        subscription.changed().await?;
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
            let result = if matches!(action, AgentAction::Create(_)) {
                // Creation crosses an async owner boundary. Once accepted, the
                // work and any required cleanup must outlive this tool wait.
                let owned = self.clone();
                tokio::spawn(async move { owned.dispatch(action, origin, ctx).await })
                    .await
                    .map_err(|_| ToolError::internal("agent dispatch task failed"))?
            } else {
                self.dispatch(action, origin, ctx).await
            };
            let (value, failed) = match result {
                Ok(v) => (v, false),
                Err(ToolFailure::Fault(e)) => (
                    json!({"error":diagnostics::tool_fault(self.capability.source(),e)}),
                    true,
                ),
                Err(ToolFailure::Broadcast(v)) => (v, true),
                Err(ToolFailure::Cancelled) => return Err(ToolError::Cancelled),
                Err(ToolFailure::TimedOut) => return Err(ToolError::TimedOut),
            };
            let output = ToolOutput::new(value.to_string())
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
    Broadcast(Value),
    Cancelled,
    TimedOut,
}
impl From<Fault> for ToolFailure {
    fn from(f: Fault) -> Self {
        Self::Fault(f)
    }
}

#[cfg(test)]
mod tests {
    use crate::collaboration::registry::tests::{dropped, params, registry, session};
    use minicore_host_protocol::Timestamp;
    use std::collections::HashSet;

    #[tokio::test]
    async fn wait_freezes_all_original_tasks_even_when_target_immediately_reused() {
        let reg = registry();
        let (a, b, c) = (session(), session(), session());
        let enqueue = || {
            reg.confirm_queued(
                reg.reserve(params(&a, &b)).unwrap(),
                b.clone(),
                Timestamp::now(),
            )
        };
        let first = enqueue();
        let second = enqueue();
        let (tasks, unmatched) = reg.freeze_wait(
            &a.session_id,
            Some(HashSet::from([b.session_id.clone(), c.session_id.clone()])),
        );
        assert_eq!(tasks.len(), 2);
        assert_eq!(unmatched, HashSet::from([c.session_id]));
        assert_eq!(
            reg.active_outgoing_targets(&a.session_id),
            vec![(first.task_message_id.clone(), b.clone())]
        );
        let waited = reg.wait_tasks(&tasks);
        tokio::pin!(waited);
        assert!(futures_util::poll!(&mut waited).is_pending());
        reg.settle_dropped(vec![dropped(second.task_message_id.clone(), &b)]);
        let next = enqueue();
        assert_eq!(
            reg.active_outgoing_for_target(&a.session_id, &b.session_id),
            vec![first.task_message_id, next.task_message_id]
        );
        let result = waited.await;
        assert_eq!(result["task_message_id"], second.task_message_id.as_str());
        assert_eq!(result["snapshot"]["execution"]["status"], "not_executed");
    }
}
