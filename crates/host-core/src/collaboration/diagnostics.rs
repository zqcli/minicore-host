//! Structured metadata only. No message, response or history bodies.
use super::{CollaborationHostHandle, DelegationContext};
use crate::TurnSource;
use minicore_host_protocol::{
    DelegationExecutionStatus, DelegationSnapshot, Fault, HostId, HostIncarnation, SessionId,
    SessionRef, ToolCallRef,
};
use minicore_host_runtime::diagnostics::{Context, EventData, Scope, diagnostic_events};
use tracing::Level;

diagnostic_events! {
    const DELEGATION_STARTED: (Level::INFO, Scope::Session, "agent.delegation", "delegation.started", "Delegated task accepted", ["delegation_name", "delegated_by", "delegated_by_agent", "origin_turn_id", "origin_tool_call_id", "depth", "allow_delegation", "active_delegations"]);
    const DELEGATION_SETTLED: (Level::INFO, Scope::Session, "agent.delegation", "delegation.settled", "Delegated task settled", ["delegation_name", "delegated_by", "delegated_by_agent", "depth", "outcome", "delivered", "duration_ms"]);
    const DELEGATION_SETTLE_FAILED: (Level::ERROR, Scope::Session, "agent.delegation", "delegation.settle_failed", "Delegated task settlement delivery failed", ["delegation_name", "delegated_by", "delegated_by_agent", "depth", "outcome", "delivered", "duration_ms", "execution_diagnostic_id"]);
    const DELEGATION_CAPACITY_REJECTED: (Level::WARN, Scope::Session, "agent.delegation", "delegation.capacity_rejected", "Delegation rejected because active delegation capacity limit was reached", ["delegation_name", "delegated_by", "delegated_by_agent", "active_delegations", "max_active_delegations"]);
    const DELEGATION_MEMORY_EVICTED: (Level::WARN, Scope::Session, "agent.delegation", "delegation.memory_evicted", "Idle collaboration memory Session evicted by LRU retention cap", ["retained_limit", "closed_ok"]);
    const EVICTION_FAILED: (Level::WARN, Scope::Session, "agent.delegation", "delegation.eviction_failed", "Idle memory Session reclamation failed");
    const TOOL_FAILED: (Level::WARN, Scope::Turn, "agent.delegation", "delegation.tool_failed", "Collaboration operation failed");
    const WAIT_STARTED: (Level::DEBUG, Scope::Turn, "agent.delegation", "delegation.wait_started", "Agent wait tool started waiting", ["targets_count", "watch_tasks", "timeout_ms"]);
    const WAIT_FINISHED: (Level::DEBUG, Scope::Turn, "agent.delegation", "delegation.wait_finished", "Agent wait tool finished waiting", ["targets_count", "watch_tasks", "wake_reason", "duration_ms"]);
}

fn snapshot_data(snapshot: &DelegationSnapshot, depth: usize) -> EventData {
    let ctx = Context {
        host_id: Some(snapshot.host_id.clone()),
        host_incarnation: Some(snapshot.host_incarnation.clone()),
        agent_id: Some(snapshot.target.agent_id.clone()),
        session_id: Some(snapshot.target.session_id.clone()),
        message_id: Some(snapshot.task_message_id.clone()),
        ..Context::default()
    };
    let mut data = EventData::default()
        .context(ctx)
        .attribute("depth", depth as u64);
    if let Some(label) = snapshot.label.as_deref().filter(|l| !l.is_empty()) {
        data = data.attribute("delegation_name", label);
    }
    if let Some(caller) = &snapshot.caller {
        data = data
            .attribute("delegated_by", caller.session_id.as_str())
            .attribute("delegated_by_agent", caller.agent_id.as_str());
    }
    data
}

pub(super) fn delegation_started(
    snapshot: &DelegationSnapshot,
    ctx: &DelegationContext,
    active_delegations: usize,
) {
    DELEGATION_STARTED.emit(|| {
        let mut data = snapshot_data(snapshot, ctx.depth)
            .attribute("allow_delegation", ctx.allow_delegation)
            .attribute("active_delegations", active_delegations as u64);
        if let Some(origin) = &ctx.origin {
            data = data
                .attribute("origin_turn_id", origin.turn_id.as_str())
                .attribute("origin_tool_call_id", origin.tool_call_id.as_str());
        }
        data
    });
}

pub(super) fn delegation_settled(
    snapshot: &DelegationSnapshot,
    depth: usize,
    delivered: bool,
    delivery_fault: Option<&Fault>,
) {
    let outcome = match &snapshot.execution {
        DelegationExecutionStatus::Completed { .. } => "completed",
        DelegationExecutionStatus::Failed { .. } => "failed",
        DelegationExecutionStatus::Cancelled { .. } => "cancelled",
        DelegationExecutionStatus::NotExecuted {} => "not_executed",
        DelegationExecutionStatus::Queued {} => "queued",
        DelegationExecutionStatus::Running { .. } => "running",
    };
    let duration_ms = snapshot.settled_at.and_then(|end| {
        let start = snapshot.started_at.unwrap_or(snapshot.accepted_at);
        u64::try_from(
            end.unix_milliseconds()
                .saturating_sub(start.unix_milliseconds()),
        )
        .ok()
    });
    let ev = if delivery_fault.is_some() {
        &DELEGATION_SETTLE_FAILED
    } else {
        &DELEGATION_SETTLED
    };
    ev.emit(|| {
        let mut data = snapshot_data(snapshot, depth)
            .attribute("outcome", outcome)
            .attribute("delivered", delivered);
        if let Some(ms) = duration_ms {
            data = data.attribute("duration_ms", ms);
        }
        if let Some(fault) = delivery_fault {
            data = data.fault(fault);
            // Keep the delivery fault's primary identity when both axes fail.
            if let Some(id) = snapshot.fault.as_ref().and_then(Fault::diagnostic_id) {
                data = data.attribute("execution_diagnostic_id", id);
            }
        } else if let Some(fault) = &snapshot.fault {
            data = data.fault(fault);
        }
        data
    });
}

#[allow(clippy::too_many_arguments)]
pub(super) fn delegation_capacity_rejected(
    host_id: &HostId,
    host_incarnation: &HostIncarnation,
    caller: Option<&SessionRef>,
    origin: Option<&ToolCallRef>,
    label: Option<&str>,
    active_delegations: usize,
    max_active_delegations: usize,
    fault: &Fault,
) {
    DELEGATION_CAPACITY_REJECTED.emit(|| {
        let ctx = Context {
            host_id: Some(host_id.clone()),
            host_incarnation: Some(host_incarnation.clone()),
            agent_id: caller.map(|c| c.agent_id.clone()),
            session_id: caller.map(|c| c.session_id.clone()),
            turn_id: origin.map(|o| o.turn_id.clone()),
            tool_call_id: origin.map(|o| o.tool_call_id.clone()),
            ..Context::default()
        };
        let mut data = EventData::default()
            .context(ctx)
            .fault(fault)
            .attribute("active_delegations", active_delegations as u64)
            .attribute("max_active_delegations", max_active_delegations as u64);
        if let Some(name) = label.filter(|l| !l.is_empty()) {
            data = data.attribute("delegation_name", name);
        }
        if let Some(c) = caller {
            data = data
                .attribute("delegated_by", c.session_id.as_str())
                .attribute("delegated_by_agent", c.agent_id.as_str());
        }
        data
    });
}

pub(super) fn delegation_memory_evicted(
    handle: &CollaborationHostHandle,
    session: &SessionId,
    retained_limit: usize,
    closed_ok: bool,
) {
    DELEGATION_MEMORY_EVICTED.emit(|| {
        EventData::default()
            .context(Context {
                host_id: Some(handle.host_id.clone()),
                host_incarnation: Some(handle.host_incarnation.clone()),
                session_id: Some(session.clone()),
                ..Context::default()
            })
            .attribute("retained_limit", retained_limit as u64)
            .attribute("closed_ok", closed_ok)
    });
}

pub(super) fn handoff_failed(snapshot: &DelegationSnapshot, fault: &Fault) {
    let context = Context {
        host_id: Some(snapshot.host_id.clone()),
        host_incarnation: Some(snapshot.host_incarnation.clone()),
        agent_id: Some(snapshot.target.agent_id.clone()),
        session_id: Some(snapshot.target.session_id.clone()),
        message_id: Some(snapshot.task_message_id.clone()),
        ..Context::default()
    };
    crate::diagnostics::message_error(
        context,
        snapshot.caller.as_ref().expect("handoff caller"),
        &snapshot.task_message_id,
        snapshot.origin.as_ref(),
        "delegation_notify",
        fault,
    )
    .emit();
}

pub(super) fn eviction_failed(
    handle: &CollaborationHostHandle,
    session: &SessionId,
    fault: &Fault,
) {
    EVICTION_FAILED.emit(|| {
        EventData::default()
            .context(Context {
                host_id: Some(handle.host_id.clone()),
                host_incarnation: Some(handle.host_incarnation.clone()),
                session_id: Some(session.clone()),
                ..Context::default()
            })
            .fault(fault)
    });
}

fn turn_context(src: &TurnSource) -> Context {
    Context {
        host_id: Some(src.host_id.clone()),
        host_incarnation: Some(src.host_incarnation.clone()),
        agent_id: Some(src.session.agent_id.clone()),
        session_id: Some(src.session.session_id.clone()),
        turn_id: Some(src.turn.turn_id.clone()),
        ..Context::default()
    }
}

pub(super) fn tool_fault(src: &TurnSource, fault: Fault) -> Fault {
    let fault = fault.ensure_diagnostic_id();
    TOOL_FAILED.emit(|| {
        EventData::default()
            .context(turn_context(src))
            .fault(&fault)
    });
    fault
}

pub(super) fn delegation_wait(
    src: &TurnSource,
    origin: &ToolCallRef,
    targets: usize,
    watch: bool,
    timeout_ms: u64,
    wake: Option<(&str, Option<u64>)>,
) {
    let base = || {
        EventData::default()
            .context(Context {
                tool_call_id: Some(origin.tool_call_id.clone()),
                ..turn_context(src)
            })
            .attribute("targets_count", targets as u64)
            .attribute("watch_tasks", watch)
    };
    match wake {
        None => WAIT_STARTED.emit(|| base().attribute("timeout_ms", timeout_ms)),
        Some((reason, ms)) => WAIT_FINISHED.emit(|| {
            let data = base().attribute("wake_reason", reason);
            if let Some(ms) = ms {
                data.attribute("duration_ms", ms)
            } else {
                data
            }
        }),
    }
}
