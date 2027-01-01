//! An explicitly granted reverse delegation can only spend an actual live
//! approved process-tool invocation, never a Session/Turn ID supplied by JSON.
use super::Shared;
use crate::{
    CallerContext, Host, TurnCapability,
    collaboration::{CreateAction, create_for_agent, is_valid_alias},
    control::{AutomationMethod, forbidden},
    turn_binding::ResolvedTarget,
};
use minicore_host_protocol::*;
use minicore_host_runtime::{
    diagnostics::{EventData, Scope, diagnostic_events},
    tools::ToolContext,
};
use tracing::Level;

diagnostic_events! {
    const REVERSE_DELEGATION_FAILED: (Level::WARN, Scope::Host, "extension.automation", "automation.delegation_failed", "Extension delegation failed");
}
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

pub(super) struct InvocationLease {
    turn: TurnCapability,
    origin: ToolCallRef,
    live: Arc<AtomicBool>,
    context: ToolContext,
    used: bool,
}
impl InvocationLease {
    pub(super) fn new(turn: TurnCapability, origin: ToolCallRef, context: ToolContext) -> Self {
        Self {
            turn,
            origin,
            live: Arc::new(AtomicBool::new(true)),
            context,
            used: false,
        }
    }
}
impl Drop for InvocationLease {
    fn drop(&mut self) {
        self.live.store(false, Ordering::SeqCst);
    }
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Delegate {
        invocation_id: u64,
        target: SessionTarget,
        binding: BindingExpectation,
        text: String,
        #[serde(default, deserialize_with = "crate::present")]
        allow_delegation: Option<bool>,
        #[serde(default, deserialize_with = "crate::present")]
        model: Option<ModelRef>,
        #[serde(default, deserialize_with = "crate::present")]
        reasoning: Option<ReasoningPreference>,
    },
    Create {
        invocation_id: u64,
        agent: AgentId,
        alias: String,
        mode: StorageMode,
        allow_delegation: bool,
        text: String,
    },
}
impl Request {
    fn invocation(&self) -> u64 {
        match self {
            Self::Delegate { invocation_id, .. } | Self::Create { invocation_id, .. } => {
                *invocation_id
            }
        }
    }
}

pub(super) fn diagnostic(fault: Fault) -> Fault {
    let fault = fault.ensure_diagnostic_id();
    REVERSE_DELEGATION_FAILED.emit(|| EventData::default().fault(&fault));
    fault
}

pub(super) fn rejected(fault: Fault) -> Value {
    json!({"status":"rejected","fault":diagnostic(fault)})
}

pub(super) struct Call {
    turn: TurnCapability,
    origin: ToolCallRef,
    request: Request,
}
impl Call {
    pub(super) fn capture(
        shared: Option<&Shared>,
        caller: &CallerContext,
        raw: Option<&serde_json::value::RawValue>,
    ) -> Result<Self, Fault> {
        let policy = caller
            .automation_policy()
            .filter(|p| p.allow_delegate)
            .ok_or_else(|| forbidden("automation delegation not granted"))?;
        let req: Request = raw
            .and_then(|r| serde_json::from_str(r.get()).ok())
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionInputInvalid,
                    "invalid turn.delegate parameters",
                )
            })?;
        let shared =
            shared.ok_or_else(|| forbidden("delegation requires a live tool invocation"))?;
        let mut state = shared.state.lock().unwrap();
        let window = state
            .pending
            .get_mut(&req.invocation())
            .filter(|p| p.started && p.cancel_deadline.is_none() && !p.reply.is_closed())
            .and_then(|p| p.delegation.as_mut())
            .filter(|w| !w.used && policy.allows_agent(&w.turn.source().session.agent_id))
            .ok_or_else(|| forbidden("delegation requires an unused live tool invocation"))?;
        // The forward call owns this fence even after reverse admission. Its
        // completion/cancellation or automation revocation invalidates it.
        let live = window.live.clone();
        let ctx = window.context.clone();
        let validity = caller.revocation();
        let turn = window.turn.for_invocation(move || {
            if live.load(Ordering::SeqCst)
                && *validity.borrow()
                && !ctx.cancellation.is_cancelled()
                && Instant::now() < ctx.deadline
            {
                Ok(())
            } else {
                Err(forbidden("delegation invocation is no longer active"))
            }
        });
        window.used = true;
        Ok(Self {
            turn,
            origin: window.origin.clone(),
            request: req,
        })
    }
    pub(super) async fn execute(self, host: &Host, caller: &CallerContext) -> Result<Value, Fault> {
        match self.dispatch(host, caller).await {
            // A native create owner can end without its receipt after
            // accepting work. That is uncertainty, never a rejection.
            Err(fault)
                if matches!(
                    fault.kind(),
                    Some(FaultKind::AgentInternalUnexpected | FaultKind::HostInternalUnexpected)
                ) =>
            {
                Err(fault)
            }
            Err(fault) => Ok(rejected(fault)),
            accepted => accepted,
        }
    }

    async fn dispatch(self, host: &Host, caller: &CallerContext) -> Result<Value, Fault> {
        let method = AutomationMethod::TurnDelegate;
        let turn = self.turn;
        turn.check_active()?;
        // The true source must itself be visible under this Automation grant.
        host.session_allowed(
            caller,
            method,
            &SessionTarget {
                session_id: turn.source().session.session_id.clone(),
            },
        )?;
        let (accepted, snapshot) = match self.request {
            Request::Delegate {
                target,
                binding,
                text,
                allow_delegation,
                model,
                reasoning,
                ..
            } => {
                let BindingExpectation::Revision { binding_revision } = binding else {
                    return Err(forbidden(
                        "delegation requires a frozen target binding revision",
                    ));
                };
                let controller = host.session_allowed(caller, method, &target)?;
                let (session, revision) = controller.published_binding();
                if revision != binding_revision {
                    return Err(forbidden("delegation target binding changed"));
                }
                let selection = TurnModelOverride { model, reasoning };
                turn.delegate_resolved(
                    ResolvedTarget {
                        session,
                        binding_revision,
                    },
                    text,
                    None,
                    (!selection.is_empty()).then_some(selection),
                    allow_delegation,
                    self.origin,
                )?
            }
            Request::Create {
                agent,
                alias,
                mode,
                allow_delegation,
                text,
                ..
            } => {
                if mode != StorageMode::Memory || text.trim().is_empty() || !is_valid_alias(&alias)
                {
                    return Err(Fault::new(
                        FaultKind::SessionInputInvalid,
                        "initial delegation requires memory mode, a valid alias and nonblank text",
                    ));
                }
                host.agent_allowed(caller, method, &agent)?;
                let target = AgentRef {
                    host_id: turn.source().host_id.clone(),
                    agent_id: agent.clone(),
                };
                let (receipt, snapshot) = create_for_agent(
                    &turn,
                    CreateAction {
                        agent: Some(agent.as_str().into()),
                        alias: Some(alias),
                        text: Some(text),
                        mode: Some(mode),
                        allow_delegation: Some(allow_delegation),
                        model: None,
                        reasoning: None,
                        instructions: None,
                        workspace: None,
                    },
                    target,
                    self.origin,
                )
                .await?;
                let Some(facts) = receipt.result.accepted else {
                    // Native owner explicitly reported no accepted input; a
                    // partially published Session is still not a delegation.
                    for step in [
                        receipt.result.steps.message,
                        Some(receipt.result.steps.session),
                    ] {
                        if let Some(CreateStep::Failed { error }) = step {
                            return Ok(rejected(error));
                        }
                    }
                    return Ok(rejected(Fault::new(
                        FaultKind::SessionInputInvalid,
                        "initial delegation was not accepted",
                    )));
                };
                let snapshot = snapshot.ok_or_else(|| {
                    Fault::new(
                        FaultKind::AgentInternalUnexpected,
                        "accepted initial delegation snapshot unavailable",
                    )
                })?;
                let accepted = MessageAccepted::new(
                    snapshot.host_id.clone(),
                    snapshot.host_incarnation.clone(),
                    snapshot.target.clone(),
                    snapshot.task_message_id.clone(),
                    facts,
                );
                (accepted, snapshot)
            }
        };
        Ok(
            json!({"task_message_id":snapshot.task_message_id,"accepted":accepted,"snapshot":snapshot}),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optional_native_delegation_selection_is_explicit_and_turn_local() {
        let mut value = json!({
            "invocation_id": 1,
            "action": "delegate",
            "target": {"session_id": SessionId::new().unwrap()},
            "binding": {"mode":"revision","binding_revision":0},
            "text": "task",
        });
        let parse = |v: &Value| serde_json::from_value::<Request>(v.clone());
        assert!(matches!(
            parse(&value).unwrap(),
            Request::Delegate {
                allow_delegation: None,
                model: None,
                reasoning: None,
                ..
            }
        ));
        value["allow_delegation"] = json!(true);
        value["model"] = json!("demo/model");
        value["reasoning"] = json!("high");
        let Request::Delegate {
            allow_delegation,
            model,
            reasoning,
            ..
        } = parse(&value).unwrap()
        else {
            panic!("wrong action")
        };
        assert_eq!(allow_delegation, Some(true));
        assert_eq!(model.unwrap().as_str(), "demo/model");
        assert_eq!(reasoning, Some(ReasoningPreference::High));
        for key in ["allow_delegation", "model", "reasoning"] {
            let mut invalid = value.clone();
            invalid[key] = Value::Null;
            assert!(parse(&invalid).is_err());
        }
    }
}
