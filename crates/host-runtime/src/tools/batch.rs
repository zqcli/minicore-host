use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::{
    ApprovalDecision, ApprovalRequest, BoundToolOutputSink, EnabledTool, ToolContext, ToolDecision,
    ToolError, ToolExecutionOutcome, ToolInvocation, ToolName, ToolOutput, ToolOutputEmitter,
    ToolPolicy, ToolPolicyError, ToolPolicyRequest, ToolResultOutcome, ToolSpec,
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

pub trait ToolBatchHost: Send + Sync + 'static {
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

struct Batch {
    context: ToolBatchContext,
    host: Arc<dyn ToolBatchHost>,
}
impl Batch {
    fn observe(&self, event: ToolBatchEvent) {
        let _ = catch_unwind(AssertUnwindSafe(|| self.host.observe(event)));
    }
}

enum ToolStep {
    Result(ToolResultHistory),
    End(ToolBatchStop),
}

/// Executes only calls from a complete response validated against this same frozen snapshot.
pub async fn run_tool_batch(
    snapshot: &ExecutionConfig,
    calls: &[&ToolCall],
    context: ToolBatchContext,
    host: Arc<dyn ToolBatchHost>,
) -> ToolBatchReport {
    let ctx = Batch { context, host };
    let mut results = Vec::with_capacity(calls.len());
    for (index, call) in calls.iter().enumerate() {
        let step = if ctx.context.cancellation.is_cancelled() {
            ToolStep::End(ToolBatchStop::Cancelled)
        } else if ctx
            .context
            .deadline
            .is_some_and(|deadline| tokio::time::Instant::now() >= deadline.into())
        {
            ToolStep::End(ToolBatchStop::Deadline)
        } else {
            let enabled = snapshot
                .tools()
                .entry(call.name())
                .expect("model assembly accepts only this request's frozen tools");
            ctx.observe(ToolBatchEvent::Started {
                call_id: call.tool_call_id().clone(),
                tool_name: call.name().clone(),
            });
            run_tool_call(
                &ctx,
                ctx.context.request_index,
                call,
                enabled,
                snapshot.policy().cloned(),
            )
            .await
        };
        match step {
            ToolStep::Result(result) => {
                ctx.observe(ToolBatchEvent::Finished {
                    call_id: call.tool_call_id().clone(),
                    outcome: result.outcome,
                    output_bytes: result.output.content().byte_len(),
                });
                results.push(result);
            }
            ToolStep::End(stop) => {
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
                let result = terminal_tool_result(
                    ctx.context.loop_id,
                    ctx.context.request_index,
                    call.tool_call_id(),
                    call.name(),
                    outcome,
                    reason,
                );
                ctx.observe(ToolBatchEvent::Finished {
                    call_id: call.tool_call_id().clone(),
                    outcome,
                    output_bytes: result.output.content().byte_len(),
                });
                results.push(result);
                results.extend(calls[index + 1..].iter().map(|call| {
                    terminal_tool_result(
                        ctx.context.loop_id,
                        ctx.context.request_index,
                        call.tool_call_id(),
                        call.name(),
                        ToolResultOutcome::Cancelled,
                        "tool batch interrupted",
                    )
                }));
                return ToolBatchReport {
                    results,
                    stop: Some(stop),
                };
            }
        }
    }
    ToolBatchReport {
        results,
        stop: None,
    }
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
async fn run_tool_call(
    ctx: &Batch,
    request_index: u32,
    call: &ToolCall,
    enabled: &EnabledTool,
    policy: Option<Arc<dyn ToolPolicy>>,
) -> ToolStep {
    let invocation = ToolInvocation {
        tool_call_id: call.tool_call_id().clone(),
        tool_name: call.name().clone(),
        arguments: call.arguments().clone(),
    };

    let decision = match decide_policy(
        policy,
        &invocation,
        &enabled.spec,
        &ctx.context.cancellation,
    ) {
        PolicyStep::Allow => None,
        PolicyStep::InvalidInvocation(reason) => {
            return ToolStep::Result(output_result(
                ctx.context.loop_id,
                request_index,
                call,
                ToolResultOutcome::Failed,
                ToolOutput::new(reason.as_str())
                    .expect("validated invocation reason has valid text"),
            ));
        }
        PolicyStep::Denied(reason) => {
            return ToolStep::Result(denied_result(
                ctx.context.loop_id,
                request_index,
                call,
                reason,
            ));
        }
        PolicyStep::RequireApproval(request) => Some(request),
        PolicyStep::End(stop) => return ToolStep::End(stop),
    };

    if let Some(request) = decision {
        let interaction_id = match InteractionId::new() {
            Ok(id) => id,
            Err(_) => return ToolStep::End(internal_failure("tool execution failed internally")),
        };
        let (reply, receiver) = oneshot::channel();
        let answer = match wait_interaction(
            ctx,
            call,
            interaction_id,
            InteractionKind::Approval(request),
            reply,
            receiver,
        )
        .await
        {
            Ok(answer) => answer,
            Err(path) => return ToolStep::End(path),
        };
        match answer {
            InteractionAnswer::Approval(ApprovalDecision::AllowOnce) => {}
            InteractionAnswer::Approval(ApprovalDecision::Deny) => {
                return ToolStep::Result(denied_result(
                    ctx.context.loop_id,
                    request_index,
                    call,
                    None,
                ));
            }
        }
    }

    match run_tool_port(
        ctx,
        invocation,
        Arc::clone(&enabled.implementation),
        ctx.context.deadline,
    )
    .await
    {
        ToolPort::Completed(output) => ToolStep::Result(output_result(
            ctx.context.loop_id,
            request_index,
            call,
            ToolResultOutcome::Success,
            output,
        )),
        ToolPort::FailedWithOutput(output) => ToolStep::Result(output_result(
            ctx.context.loop_id,
            request_index,
            call,
            ToolResultOutcome::Failed,
            output,
        )),
        ToolPort::Failed(reason) => ToolStep::Result(terminal_tool_result(
            ctx.context.loop_id,
            request_index,
            call.tool_call_id(),
            call.name(),
            ToolResultOutcome::Failed,
            &reason,
        )),
        ToolPort::End(path) => ToolStep::End(path),
    }
}

enum PolicyStep {
    Allow,
    InvalidInvocation(Text),
    Denied(Option<Text>),
    RequireApproval(ApprovalRequest),
    End(ToolBatchStop),
}

fn decide_policy(
    policy: Option<Arc<dyn ToolPolicy>>,
    invocation: &ToolInvocation,
    spec: &ToolSpec,
    cancellation: &CancellationToken,
) -> PolicyStep {
    if cancellation.is_cancelled() {
        return PolicyStep::End(ToolBatchStop::Cancelled);
    }
    let Some(policy) = policy else {
        // An absent policy permits direct execution under the bound tool capability.
        return PolicyStep::Allow;
    };
    let request = ToolPolicyRequest { invocation, spec };
    match catch_unwind(AssertUnwindSafe(|| policy.decide(request))) {
        Ok(Ok(decision)) => {
            if let Err(error) = decision.validate() {
                return PolicyStep::End(policy_failure(error.to_string()));
            }
            match decision {
                ToolDecision::Allow => PolicyStep::Allow,
                ToolDecision::InvalidInvocation { reason } => PolicyStep::InvalidInvocation(reason),
                ToolDecision::Deny { reason } => PolicyStep::Denied(Some(reason)),
                ToolDecision::RequireApproval { request } => PolicyStep::RequireApproval(request),
            }
        }
        Ok(Err(ToolPolicyError::Cancelled)) => PolicyStep::End(ToolBatchStop::Cancelled),
        // Fail closed without misrepresenting an unavailable policy as a refusal.
        Ok(Err(error)) => PolicyStep::End(policy_failure(error.to_string())),
        Err(_) => PolicyStep::End(policy_failure("tool policy evaluation panicked")),
    }
}

enum ToolPort {
    Completed(ToolOutput),
    FailedWithOutput(ToolOutput),
    /// The reason is shown to the model and the user; a bare failure cannot be corrected.
    Failed(String),
    End(ToolBatchStop),
}

async fn run_tool_port(
    ctx: &Batch,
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

async fn wait_interaction(
    ctx: &Batch,
    call: &ToolCall,
    interaction_id: InteractionId,
    kind: InteractionKind,
    reply: oneshot::Sender<InteractionAnswer>,
    mut receiver: oneshot::Receiver<InteractionAnswer>,
) -> Result<InteractionAnswer, ToolBatchStop> {
    let pending = PendingInteraction {
        interaction_id: interaction_id.clone(),
        tool_call_id: call.tool_call_id().clone(),
        tool_name: call.name().clone(),
        kind,
    };
    catch_unwind(AssertUnwindSafe(|| {
        ctx.host.request_interaction(pending, reply)
    }))
    .map_err(|_| interaction_failure())??;
    let timeout = async {
        match ctx.context.deadline {
            Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
            None => std::future::pending().await,
        }
    };
    let result = tokio::select! {
        biased;
        _ = ctx.context.cancellation.cancelled() => Err(ToolBatchStop::Cancelled),
        _ = timeout => Err(ToolBatchStop::Deadline),
        answer = &mut receiver => answer.map_err(|_| interaction_failure()),
    };
    catch_unwind(AssertUnwindSafe(|| {
        ctx.host.finish_interaction(interaction_id)
    }))
    .map_err(|_| interaction_failure())?;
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

fn denied_result(
    id: LoopId,
    request_index: u32,
    call: &ToolCall,
    reason: Option<Text>,
) -> ToolResultHistory {
    ToolResultHistory {
        loop_id: id,
        request_index,
        call_id: call.tool_call_id().clone(),
        tool_name: call.name().clone(),
        outcome: ToolResultOutcome::Denied,
        output: ToolOutput::new(reason.as_ref().map_or("tool denied", Text::as_str))
            .expect("validated denial reason has valid text"),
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
