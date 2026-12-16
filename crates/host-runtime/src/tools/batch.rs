use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::FutureExt;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::{
    ApprovalDecision, ApprovalRequest, BoundToolOutputSink, EnabledTool, ToolContext, ToolDecision,
    ToolError, ToolExecutionOutcome, ToolInvocation, ToolName, ToolOutput, ToolOutputEmitter,
    ToolPolicy, ToolPolicyError, ToolPolicyRequest, ToolResultOutcome, ToolSet, ToolSpec,
};
use crate::error::DiagnosticSummary;
use crate::execution::ExecutionConfig;
use crate::history::ToolResultHistory;
use crate::ids::{InteractionId, LoopId, ToolCallId};
use crate::interaction::{InteractionAnswer, InteractionKind, PendingInteraction};
use crate::model::ToolCall;
use crate::port_call::{PortCallOutcome, run_port_call};
use crate::time::DeadlineSource;
use crate::value::Text;

#[derive(Clone)]
pub struct ToolBatchContext {
    pub loop_id: LoopId,
    pub request_index: u32,
    pub cancellation: CancellationToken,
    pub deadline: Option<Instant>,
    pub tool_timeout: Duration,
    pub output_emitter: Option<ToolOutputEmitter>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolBatchStop {
    Cancelled,
    Deadline,
    Policy(DiagnosticSummary),
    Interaction(DiagnosticSummary),
    Internal(DiagnosticSummary),
}

#[derive(Debug)]
pub struct ToolBatchReport {
    pub results: Vec<ToolResultHistory>,
    pub stop: Option<ToolBatchStop>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolBatchEvent {
    Started {
        call_id: ToolCallId,
        tool_name: ToolName,
    },
    Finished {
        call_id: ToolCallId,
        outcome: ToolResultOutcome,
        output_bytes: usize,
    },
}

pub type ToolGateFuture<'a> =
    std::pin::Pin<Box<dyn Future<Output = Result<ToolDecision, ToolPolicyError>> + Send + 'a>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ToolDecisionSource {
    HostPolicy,
    Gate,
    User,
    InvalidCall,
    ExecutionError,
}

pub trait ToolBatchHost: Send + Sync + 'static {
    /// Optional asynchronous restriction after synchronous policy validation.
    fn tool_gate<'a>(
        &'a self,
        _call: &'a ToolInvocation,
        _cancel: &'a CancellationToken,
    ) -> Option<ToolGateFuture<'a>> {
        None
    }
    /// Shared by all calls that compete for the same owner waiting point.
    fn interaction_queue(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        None
    }
    /// Emits the final executable policy/gate/approval decision once per call.
    fn on_tool_decided(
        &self,
        _call_id: &ToolCallId,
        _decision: &ToolDecision,
        _source: ToolDecisionSource,
    ) {
    }
    fn observe(&self, event: ToolBatchEvent);
    /// Registers the exact waiting point before returning, with the owner validating and accepting its answer once.
    fn request_interaction(
        &self,
        pending: PendingInteraction,
        reply: oneshot::Sender<InteractionAnswer>,
    ) -> Result<(), ToolBatchStop>;
    /// Clears this waiting point without replacing an answer already accepted by the owner.
    fn finish_interaction(&self, interaction_id: InteractionId);
}

struct Batch<'a> {
    context: &'a ToolBatchContext,
    host: &'a dyn ToolBatchHost,
}
impl Batch<'_> {
    fn report_error(&self, call: &ToolCall, stop: &ToolBatchStop) {
        if let ToolBatchStop::Policy(diag)
        | ToolBatchStop::Internal(diag)
        | ToolBatchStop::Interaction(diag) = stop
        {
            self.on_tool_decided(
                call.tool_call_id(),
                &ToolDecision::Deny {
                    reason: Text::new(diag.message().as_str()),
                },
                ToolDecisionSource::ExecutionError,
            );
        }
    }
    fn observe(&self, event: ToolBatchEvent) {
        let _ = catch_unwind(AssertUnwindSafe(|| self.host.observe(event)));
    }
    fn on_tool_decided(
        &self,
        call_id: &ToolCallId,
        decision: &ToolDecision,
        source: ToolDecisionSource,
    ) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            self.host.on_tool_decided(call_id, decision, source)
        }));
    }
}

/// Executes only calls from a complete response validated against this same frozen snapshot.
pub async fn run_tool_batch(
    snapshot: &ExecutionConfig,
    calls: &[&ToolCall],
    context: ToolBatchContext,
    host: Arc<dyn ToolBatchHost>,
) -> ToolBatchReport {
    let mut results = Vec::with_capacity(calls.len());
    for (index, call) in calls.iter().enumerate() {
        let report = run_tool_call(
            snapshot.tools(),
            snapshot.policy().map(Arc::as_ref),
            call,
            &context,
            host.as_ref(),
        )
        .await;
        results.push(report.result);
        if report.stop.is_some() {
            results.extend(calls[index + 1..].iter().map(|call| {
                terminal_tool_result(
                    context.loop_id,
                    context.request_index,
                    call.tool_call_id(),
                    call.name(),
                    ToolResultOutcome::Cancelled,
                    "tool batch interrupted",
                )
            }));
            return ToolBatchReport {
                results,
                stop: report.stop,
            };
        }
    }
    ToolBatchReport {
        results,
        stop: None,
    }
}

#[derive(Debug)]
pub struct ToolCallReport {
    pub result: ToolResultHistory,
    pub stop: Option<ToolBatchStop>,
}

/// Execute a single validated call against its frozen tools and policy. Emits
/// the same start/finish events as the batch driver. A stop is terminal.
pub async fn run_tool_call(
    tools: &ToolSet,
    policy: Option<&dyn ToolPolicy>,
    call: &ToolCall,
    context: &ToolBatchContext,
    host: &dyn ToolBatchHost,
) -> ToolCallReport {
    let ctx = Batch { context, host };
    let step = if context.cancellation.is_cancelled() {
        Err(ToolBatchStop::Cancelled)
    } else if context
        .deadline
        .is_some_and(|deadline| tokio::time::Instant::now() >= deadline.into())
    {
        Err(ToolBatchStop::Deadline)
    } else if let Some(enabled) = tools.entry(call.name()) {
        ctx.observe(ToolBatchEvent::Started {
            call_id: call.tool_call_id().clone(),
            tool_name: call.name().clone(),
        });
        execute(&ctx, call, enabled, policy).await
    } else {
        Err(policy_failure("tool is not enabled for this request"))
            .inspect_err(|stop| ctx.report_error(call, stop))
    };
    let (result, stop) = match step {
        Ok(result) => (result, None),
        Err(stop) => {
            let (outcome, reason) = match &stop {
                ToolBatchStop::Cancelled | ToolBatchStop::Deadline => {
                    (ToolResultOutcome::Cancelled, "tool batch interrupted")
                }
                ToolBatchStop::Policy(diagnostic)
                | ToolBatchStop::Interaction(diagnostic)
                | ToolBatchStop::Internal(diagnostic) => {
                    (ToolResultOutcome::Failed, diagnostic.message().as_str())
                }
            };
            (
                terminal_tool_result(
                    context.loop_id,
                    context.request_index,
                    call.tool_call_id(),
                    call.name(),
                    outcome,
                    reason,
                ),
                Some(stop),
            )
        }
    };
    ctx.observe(ToolBatchEvent::Finished {
        call_id: call.tool_call_id().clone(),
        outcome: result.outcome,
        output_bytes: result.output.content().byte_len(),
    });
    ToolCallReport { result, stop }
}

fn internal_failure(message: impl AsRef<str>) -> ToolBatchStop {
    ToolBatchStop::Internal(
        DiagnosticSummary::new(Text::new(message.as_ref()), false)
            .expect("internal failure has safe diagnostic text"),
    )
}
fn policy_failure(message: impl AsRef<str>) -> ToolBatchStop {
    ToolBatchStop::Policy(
        DiagnosticSummary::new(Text::new(message.as_ref()), false)
            .expect("policy failure has safe diagnostic text"),
    )
}
fn interaction_failure() -> ToolBatchStop {
    ToolBatchStop::Interaction(DiagnosticSummary::static_text(
        "tool interaction did not settle",
        false,
    ))
}

/// Executes one tool call: policy decision, optional interaction, and the
/// tool port itself. Ordinary tool failures become `Failed` results so the
/// model can continue. Cancellation, deadlines and internal execution or
/// policy faults stop the batch without executing its remaining calls.
async fn execute(
    ctx: &Batch<'_>,
    call: &ToolCall,
    enabled: &EnabledTool,
    policy: Option<&dyn ToolPolicy>,
) -> Result<ToolResultHistory, ToolBatchStop> {
    let request_index = ctx.context.request_index;
    let invocation = ToolInvocation {
        tool_call_id: call.tool_call_id().clone(),
        tool_name: call.name().clone(),
        arguments: call.arguments().clone(),
    };

    let (decision, source) = async {
        let (decision, source) = decide_policy(ctx, policy, &invocation, &enabled.spec).await?;
        let ToolDecision::RequireApproval { request } = decision else {
            return Ok((decision, source));
        };
        let InteractionAnswer::Approval(answer) =
            wait_interaction(ctx, call, InteractionKind::Approval(request)).await?;
        let decision = match answer {
            ApprovalDecision::AllowOnce => ToolDecision::Allow,
            ApprovalDecision::Deny => ToolDecision::Deny {
                reason: Text::new("tool execution denied by user"),
            },
        };
        Ok((decision, ToolDecisionSource::User))
    }
    .await
    .inspect_err(|stop| ctx.report_error(call, stop))?;
    ctx.on_tool_decided(call.tool_call_id(), &decision, source);
    match decision {
        ToolDecision::Allow => (),
        ToolDecision::InvalidInvocation { reason } => {
            return Ok(output_result(
                ctx.context.loop_id,
                request_index,
                call,
                ToolResultOutcome::Failed,
                ToolOutput::new(reason.as_str())
                    .expect("validated invocation reason has valid text"),
            ));
        }
        ToolDecision::Deny { reason } => {
            let message = if source == ToolDecisionSource::User {
                "tool denied"
            } else {
                reason.as_str()
            };
            return Ok(output_result(
                ctx.context.loop_id,
                request_index,
                call,
                ToolResultOutcome::Denied,
                ToolOutput::new(message).expect("validated denial reason has valid text"),
            ));
        }
        ToolDecision::RequireApproval { .. } => unreachable!("approval settled above"),
    }

    match run_tool_port(
        ctx,
        invocation,
        Arc::clone(&enabled.implementation),
        ctx.context.deadline,
    )
    .await
    {
        ToolPort::Completed(output) => Ok(output_result(
            ctx.context.loop_id,
            request_index,
            call,
            ToolResultOutcome::Success,
            output,
        )),
        ToolPort::FailedWithOutput(output) => Ok(output_result(
            ctx.context.loop_id,
            request_index,
            call,
            ToolResultOutcome::Failed,
            output,
        )),
        ToolPort::Failed(reason) => Ok(terminal_tool_result(
            ctx.context.loop_id,
            request_index,
            call.tool_call_id(),
            call.name(),
            ToolResultOutcome::Failed,
            &reason,
        )),
        ToolPort::End(path) => Err(path),
    }
}

async fn decide_policy(
    ctx: &Batch<'_>,
    policy: Option<&dyn ToolPolicy>,
    invocation: &ToolInvocation,
    spec: &ToolSpec,
) -> Result<(ToolDecision, ToolDecisionSource), ToolBatchStop> {
    use ToolDecision::*;
    let cancellation = &ctx.context.cancellation;
    if cancellation.is_cancelled() {
        return Err(ToolBatchStop::Cancelled);
    }
    let evaluate = async {
        let policy_error = |error: ToolPolicyError| match error {
            ToolPolicyError::Cancelled => ToolBatchStop::Cancelled,
            error => policy_failure(error.to_string()),
        };
        let base = match policy {
            Some(policy) => policy
                .decide(ToolPolicyRequest { invocation, spec })
                .map_err(policy_error)?,
            None => Allow,
        };
        base.validate().map_err(policy_error)?;
        if matches!(base, InvalidInvocation { .. }) {
            return Ok((base, ToolDecisionSource::InvalidCall));
        }
        if matches!(base, Deny { .. }) {
            return Ok((base, ToolDecisionSource::HostPolicy));
        }
        let Some(gate) = ctx.host.tool_gate(invocation, cancellation) else {
            return Ok((base, ToolDecisionSource::HostPolicy));
        };
        let restriction = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(ToolBatchStop::Cancelled),
            _ = ctx.deadline() => return Err(ToolBatchStop::Deadline),
            result = gate => result.map_err(policy_error)?,
        };
        restriction.validate().map_err(policy_error)?;
        if matches!(restriction, InvalidInvocation { .. }) {
            return Ok((restriction, ToolDecisionSource::InvalidCall));
        }
        let decision = match (base, restriction) {
            (base, Allow) => base,
            (RequireApproval { request: a }, RequireApproval { request: b }) => {
                let risk = if matches!(a.risk, super::ApprovalRisk::High)
                    || matches!(b.risk, super::ApprovalRisk::Low)
                {
                    a.risk
                } else {
                    b.risk
                };
                RequireApproval {
                    request: ApprovalRequest {
                        prompt: Text::new(format!("{}\n{}", a.prompt.as_str(), b.prompt.as_str())),
                        risk,
                    },
                }
            }
            (_, other) => other,
        };
        Ok((decision, ToolDecisionSource::Gate))
    };
    AssertUnwindSafe(evaluate)
        .catch_unwind()
        .await
        .unwrap_or_else(|_| Err(policy_failure("tool policy evaluation panicked")))
}

enum ToolPort {
    Completed(ToolOutput),
    FailedWithOutput(ToolOutput),
    /// The reason is shown to the model and the user; a bare failure cannot be corrected.
    Failed(String),
    End(ToolBatchStop),
}

async fn run_tool_port(
    ctx: &Batch<'_>,
    invocation: ToolInvocation,
    implementation: Arc<dyn crate::tools::Tool>,
    turn_deadline: Option<Instant>,
) -> ToolPort {
    let call_id = invocation.tool_call_id().clone();
    let output_sink: Option<BoundToolOutputSink> =
        ctx.context.output_emitter.as_ref().map(|emitter| {
            let emitter = Arc::clone(emitter);
            Arc::new(move |channel: &str, text: &str| emitter(&call_id, channel, text))
                as BoundToolOutputSink
        });
    let result = run_port_call(
        &ctx.context.cancellation,
        turn_deadline,
        ctx.context.tool_timeout,
        |child, deadline| {
            let mut context = ToolContext::new(child, deadline);
            if let Some(sink) = output_sink {
                context = context.with_output_sink(sink);
            }
            implementation.execute(invocation, context)
        },
    )
    .await;
    match result {
        PortCallOutcome::Returned(Ok(ToolExecutionOutcome::Completed(output))) => {
            ToolPort::Completed(output)
        }
        PortCallOutcome::Returned(Ok(ToolExecutionOutcome::Failed(output))) => {
            ToolPort::FailedWithOutput(output)
        }
        PortCallOutcome::Cancelled => ToolPort::End(ToolBatchStop::Cancelled),
        PortCallOutcome::DeadlineExceeded(DeadlineSource::Turn) => {
            ToolPort::End(ToolBatchStop::Deadline)
        }
        PortCallOutcome::Returned(Err(ToolError::Cancelled)) => {
            ToolPort::End(ToolBatchStop::Cancelled)
        }
        PortCallOutcome::Returned(Err(error @ (ToolError::Internal(_) | ToolError::Panicked))) => {
            ToolPort::End(internal_failure(error.to_string()))
        }
        PortCallOutcome::Returned(Err(
            error @ (ToolError::Failed(_) | ToolError::TimedOut | ToolError::InvalidInvocation(_)),
        )) => ToolPort::Failed(format!("tool failed: {error}")),
        PortCallOutcome::DeadlineExceeded(DeadlineSource::Port) => ToolPort::Failed(format!(
            "tool failed: no result within the {}s tool timeout",
            ctx.context.tool_timeout.as_secs()
        )),
        PortCallOutcome::Panicked => ToolPort::End(internal_failure("tool operation panicked")),
        PortCallOutcome::InvalidDeadline(_) => {
            ToolPort::End(internal_failure("tool deadline is invalid"))
        }
    }
}

impl Batch<'_> {
    async fn deadline(&self) {
        match self.context.deadline {
            Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
            None => std::future::pending().await,
        }
    }
}

struct InteractionGuard<'a> {
    host: &'a dyn ToolBatchHost,
    id: Option<InteractionId>,
}
impl InteractionGuard<'_> {
    fn finish(&mut self) -> Result<(), ToolBatchStop> {
        if let Some(id) = self.id.take() {
            catch_unwind(AssertUnwindSafe(|| self.host.finish_interaction(id)))
                .map_err(|_| interaction_failure())?;
        }
        Ok(())
    }
}
impl Drop for InteractionGuard<'_> {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

async fn wait_interaction(
    ctx: &Batch<'_>,
    call: &ToolCall,
    kind: InteractionKind,
) -> Result<InteractionAnswer, ToolBatchStop> {
    let queue = catch_unwind(AssertUnwindSafe(|| ctx.host.interaction_queue()))
        .map_err(|_| interaction_failure())?;
    let _permit = tokio::select! {
        biased;
        _ = ctx.context.cancellation.cancelled() => return Err(ToolBatchStop::Cancelled),
        _ = ctx.deadline() => return Err(ToolBatchStop::Deadline),
        permit = async { match queue { Some(q) => Some(q.lock_owned().await), None => None } } => permit,
    };
    let interaction_id =
        InteractionId::new().map_err(|_| internal_failure("tool execution failed internally"))?;
    let (reply, mut receiver) = oneshot::channel();
    let pending = PendingInteraction {
        interaction_id: interaction_id.clone(),
        tool_call_id: call.tool_call_id().clone(),
        tool_name: call.name().clone(),
        kind,
    };
    let mut guard = InteractionGuard {
        host: ctx.host,
        id: Some(interaction_id),
    };
    catch_unwind(AssertUnwindSafe(|| {
        ctx.host.request_interaction(pending, reply)
    }))
    .map_err(|_| interaction_failure())??;
    let result = tokio::select! {
        biased;
        _ = ctx.context.cancellation.cancelled() => Err(ToolBatchStop::Cancelled),
        _ = ctx.deadline() => Err(ToolBatchStop::Deadline),
        answer = &mut receiver => answer.map_err(|_| interaction_failure()),
    };
    guard.finish()?;
    result
}

fn output_result(
    id: LoopId,
    request_index: u32,
    call: &ToolCall,
    outcome: ToolResultOutcome,
    output: ToolOutput,
) -> ToolResultHistory {
    ToolResultHistory {
        loop_id: id,
        request_index,
        call_id: call.tool_call_id().clone(),
        tool_name: call.name().clone(),
        outcome,
        output,
    }
}

fn terminal_tool_result(
    id: LoopId,
    request_index: u32,
    call_id: &ToolCallId,
    tool_name: &ToolName,
    outcome: ToolResultOutcome,
    message: &str,
) -> ToolResultHistory {
    ToolResultHistory {
        loop_id: id,
        request_index,
        call_id: call_id.clone(),
        tool_name: tool_name.clone(),
        outcome,
        output: ToolOutput::new(message).expect("tool failure text is valid"),
    }
}
