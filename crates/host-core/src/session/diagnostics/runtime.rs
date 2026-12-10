//! Runtime, tool, interaction, metadata, and cleanup diagnostics.
use super::*;
use crate::observation::ToolCallStateData;
use crate::{InteractionRequestData, InteractionResolution, PendingInteractionData};
use minicore_host_runtime::model::{
    ModelCallReport, ModelFinishReason, ModelRetryProgress, ModelTiming, RetryHint, WebSearchCall,
};
use minicore_host_runtime::tools::ToolResultOutcome;

fn tool_ctx(src: &ToolCallIdentity) -> Context {
    Context {
        tool_call_id: Some(src.tool_call_id.clone()),
        ..turn_context(&src.turn)
    }
}
pub(in crate::session) fn interaction_kind_name(req: &InteractionRequestData) -> &'static str {
    match req {
        InteractionRequestData::Approval { .. } => "approval",
    }
}
pub(in crate::session) fn preparation_failed(ctx: Context, fault: &Fault, rev: u64) -> Record {
    rec!(Level::ERROR, Scope::Session, "session.controller", "session.preparation_failed", "Session Turn preparation failed unexpectedly; original business fault is retained", ctx, fault: fault; phase: "preparing", controller_revision: rev)
}
pub(in crate::session) fn session_updated(
    src: &SessionIdentity,
    op: Option<&OperationId>,
    mode: StorageMode,
    info: &SessionInfo,
    title_changed: bool,
) -> Record {
    let ctx = Context {
        operation_id: op.cloned(),
        ..diagnostic::session_context(src)
    };
    rec!(Level::INFO, Scope::Session, "session.metadata", "session.updated", "Session configuration or metadata committed", ctx; mode: if mode == StorageMode::Memory { "memory" } else { "persistent" }, config_revision: info.config_revision, model: info.config.model.as_str(), reasoning: reasoning_name(info.config.reasoning), tools_count: info.config.tools.len() as u64, title_changed: title_changed)
}
pub(in crate::session) fn session_model_migrated(
    src: &SessionIdentity,
    from: &str,
    to: &str,
    reasoning: ReasoningPreference,
    rev: u64,
) -> Record {
    rec!(Level::WARN, Scope::Session, "session.metadata", "session.model_migrated", "Session migrated from removed model to Host fallback model", diagnostic::session_context(src); from_model: from, to_model: to, reasoning: reasoning_name(reasoning), config_revision: rev)
}
pub(in crate::session) fn session_branch_selected(
    src: &SessionIdentity,
    target_turn_id: Option<&TurnId>,
    edit_prompt: bool,
    history_position: u64,
) -> Record {
    rec!(Level::INFO, Scope::Session, "session.tree", "session.branch_selected", "Session active conversation branch switched", diagnostic::session_context(src); edit_prompt: edit_prompt, history_position: history_position; opt target_turn_id: target_turn_id.map(TurnId::as_str))
}
pub(in crate::session) fn tool_started(src: &ToolCallIdentity, st: &ToolCallStateData) -> Record {
    rec!(Level::DEBUG, Scope::Runtime, "session.tools", "tool.started", "Tool execution started", tool_ctx(src); tool_name: st.name.as_str(), response_index: st.response_index, runner_revision: st.runner_revision)
}
pub(in crate::session) fn tool_finished(
    src: &ToolCallIdentity,
    st: &ToolCallStateData,
    outcome: ToolResultOutcome,
    duration_ms: Option<u64>,
) -> Record {
    use ToolResultOutcome as O;
    let out = match outcome {
        O::Success => "success",
        O::Failed => "failed",
        O::Denied => "denied",
        O::Cancelled => "cancelled",
        O::InputProvided => "input_provided",
    };
    rec!(Level::DEBUG, Scope::Runtime, "session.tools", "tool.finished", "Original tool result and its actual owned cleanup are complete", tool_ctx(src); tool_name: st.name.as_str(), response_index: st.response_index, runner_revision: st.runner_revision, outcome: out; opt duration_ms: duration_ms)
}
pub(in crate::session) fn interaction_requested(
    src: &ToolCallIdentity,
    p: &PendingInteractionData,
) -> Record {
    let InteractionRequestData::Approval { risk, .. } = &p.request;
    let r = match risk {
        ApprovalRisk::Low => "low",
        ApprovalRisk::Medium => "medium",
        ApprovalRisk::High => "high",
    };
    rec!(Level::INFO, Scope::Turn, "session.interaction", "interaction.requested", "Turn is waiting for interactive user decision", tool_ctx(src); interaction_id: p.interaction_id.as_str(), tool_name: p.name.as_str(), kind: interaction_kind_name(&p.request), risk: r)
}
pub(in crate::session) fn interaction_resolved(
    src: &ToolCallIdentity,
    p: &PendingInteractionData,
    res: InteractionResolution,
    decision: Option<&'static str>,
    duration_ms: Option<u64>,
    op: Option<&OperationId>,
) -> Record {
    use InteractionResolution as R;
    let r = match res {
        R::Answered => "answered",
        R::Cancelled => "cancelled",
        R::Expired => "expired",
        R::Failed => "failed",
    };
    let ctx = Context {
        operation_id: op.cloned(),
        ..tool_ctx(src)
    };
    rec!(Level::INFO, Scope::Turn, "session.interaction", "interaction.resolved", "Interactive decision settled", ctx; interaction_id: p.interaction_id.as_str(), tool_name: p.name.as_str(), kind: interaction_kind_name(&p.request), resolution: r; opt decision: decision, duration_ms: duration_ms)
}
pub(in crate::session) fn process_exit(
    src: &ToolCallIdentity,
    name: &str,
    pid: u32,
    exit_code: Option<i32>,
    signal: Option<i32>,
    waited: bool,
    confirmed: bool,
) -> Record {
    rec!(Level::DEBUG, Scope::Runtime, "session.tools", "tool.process_observed", "Command owner observed original process wait and cleanup facts", tool_ctx(src); tool_name: name, pid: u64::from(pid), process_waited: waited, cleanup_confirmed: confirmed; opt exit_code: exit_code.map(i64::from), signal: signal.map(i64::from))
}
pub(in crate::session) fn cleanup_failed(
    src: &TurnIdentity,
    info: &TurnInfo,
    fault: &Fault,
    confirmed: bool,
) -> Record {
    let spec = event(
        Level::ERROR,
        Scope::Turn,
        "session.tool_cleanup",
        "turn.cleanup_failed",
        "Turn cleanup owner reported an independent failure",
        attrs!(phase outcome requests tool_rounds controller_revision runner_revision cleanup_confirmed),
    );
    Record::new(
        spec,
        set!(turn_data(src, info).fault(fault); phase: "finalizing", cleanup_confirmed: confirmed),
    )
}
pub(in crate::session) fn model_retry(
    src: &TurnIdentity,
    loop_id: LoopId,
    idx: u32,
    retry: &ModelRetryProgress,
) -> Record {
    let retry_after_ms = match retry.error.retry_hint() {
        RetryHint::Retryable {
            retry_after: Some(d),
        } => u64::try_from(d.as_millis()).ok(),
        _ => None,
    };
    let (lvl, fault) = (
        if retry.attempt == 2 {
            Level::WARN
        } else {
            Level::DEBUG
        },
        runtime_model_fault(&retry.error),
    );
    rec!(lvl, Scope::Runtime, "session.runtime", "model.retry_scheduled", "Runtime scheduled its next actual model attempt", turn_context(src), fault: &fault; loop_id: loop_id.to_string(), request_index: u64::from(idx), response_index: u64::from(idx), attempt: u64::from(retry.attempt), max_attempts: u64::from(retry.max_attempts); opt retry_after_ms: retry_after_ms)
}

const MODEL_ATTRS: &[&str] = attrs!(loop_id request_index response_index attempt model provider outcome finish_reason duration_ms first_token_ms input_tokens output_tokens reasoning_tokens cache_read_tokens cache_write_tokens provider_total_tokens wait_duration_ms);

pub(in crate::session) fn model_reported(
    src: &TurnIdentity,
    loop_id: LoopId,
    idx: u32,
    model: &str,
    provider: Option<&str>,
    timing: Option<ModelTiming>,
    report: &ModelCallReport,
) -> Vec<Record> {
    if report.attempts == 0 {
        return Vec::new();
    }
    let resp = report.outcome.as_ref().ok();
    let usage = match &report.outcome {
        Ok(r) => r.usage().copied(),
        Err(f) => f.usage(),
    };
    let build = || {
        let out = if resp.is_some() {
            "complete_response"
        } else {
            "no_complete_response"
        };
        let d = attr_if(
            set!(EventData::default().context(turn_context(src)); loop_id: loop_id.to_string(), request_index: u64::from(idx), response_index: u64::from(idx), attempt: u64::from(report.attempts), model: model, outcome: out),
            "provider",
            provider,
        );
        let d = match timing {
            Some(t) => attr_if(
                attr_if(d, "duration_ms", t.duration_ms),
                "first_token_ms",
                t.first_token_ms,
            ),
            None => d,
        };
        let fin = resp.map(|r| match r.finish_reason() {
            ModelFinishReason::Stop => "stop",
            ModelFinishReason::ToolCalls => "tool_calls",
            ModelFinishReason::Length => "length",
            ModelFinishReason::ContentFiltered => "content_filtered",
            ModelFinishReason::Refused => "refused",
            ModelFinishReason::Unknown => "unknown",
        });
        attach_usage_attrs(attr_if(d, "finish_reason", fin), usage)
    };
    let mut records = vec![Record::new(
        event(
            Level::DEBUG,
            Scope::Runtime,
            "session.runtime",
            "model.finished",
            "Runtime returned the original model request's attempt and response facts",
            MODEL_ATTRS,
        ),
        build(),
    )];
    if resp.is_some() && report.attempts > 1 {
        let wait = u64::try_from(report.retry_wait_elapsed.as_millis()).ok();
        records.push(Record::new(
            event(
                Level::INFO,
                Scope::Runtime,
                "session.runtime",
                "model.recovered",
                "Runtime produced a complete response after actual retries",
                MODEL_ATTRS,
            ),
            attr_if(build(), "wait_duration_ms", wait),
        ));
    }
    records
}
pub(in crate::session) fn web_search_finished(
    src: &TurnIdentity,
    loop_id: LoopId,
    idx: u32,
    call: &WebSearchCall,
    duration_ms: Option<u64>,
) -> Record {
    rec!(Level::DEBUG, Scope::Runtime, "session.runtime", "web_search.finished", "Provider-hosted web search reached a terminal phase", turn_context(src); loop_id: loop_id.to_string(), request_index: u64::from(idx), response_index: u64::from(idx), search_id: call.id(), action_kind: call.action().map_or("unknown", |a| a.kind()), status: call.phase().as_str(), source_count: call.action().map_or(0, |a| a.source_count() as u64); opt duration_ms: duration_ms)
}
