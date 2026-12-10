//! Structured delegation lifecycle diagnostics (`agent.delegation`).
use crate::{TurnSource, collaboration::ChildDelegationSpec};
use minicore_host_protocol::{
    Fault, HostId, HostIncarnation, OperationId, SessionId, SessionRef, ToolCallRef,
};
use minicore_host_runtime::diagnostics::{Context, EventData, Scope, diagnostic_events};
use tracing::Level;

diagnostic_events! {
    const DELEGATION_STARTED: (Level::INFO, Scope::Session, "agent.delegation", "delegation.started", "Delegated child task accepted", ["delegation_name", "delegated_by", "delegated_by_agent", "delegation_root", "origin_turn_id", "origin_tool_call_id", "depth", "temporary", "allow_delegation", "active_members"]);
    const DELEGATION_CONTINUED: (Level::INFO, Scope::Session, "agent.delegation", "delegation.continued", "Previously settled delegated member continued with a new task", ["delegation_name", "delegated_by", "delegated_by_agent", "delegation_root", "origin_turn_id", "origin_tool_call_id", "depth", "temporary", "active_members"]);
    const DELEGATION_SETTLED: (Level::INFO, Scope::Session, "agent.delegation", "delegation.settled", "Delegated member settled", ["delegation_name", "delegated_by", "delegated_by_agent", "delegation_root", "depth", "temporary", "outcome", "delivered", "scope_closed", "duration_ms"]);
    const DELEGATION_SETTLE_FAILED: (Level::ERROR, Scope::Session, "agent.delegation", "delegation.settle_failed", "Delegated member settlement failed", ["delegation_name", "delegated_by", "delegated_by_agent", "delegation_root", "depth", "temporary", "outcome", "delivered", "scope_closed", "duration_ms"]);
    const DELEGATION_CAPACITY_REJECTED: (Level::WARN, Scope::Session, "agent.delegation", "delegation.capacity_rejected", "Delegation rejected because active team capacity limit was reached", ["delegation_name", "delegation_root", "active_members", "max_members"]);
    const DELEGATION_MEMORY_EVICTED: (Level::WARN, Scope::Session, "agent.delegation", "delegation.memory_evicted", "Settled temporary delegated Session evicted by LRU retention cap", ["delegation_name", "delegated_by", "retained_limit", "closed_ok"]);
    const DELEGATION_SCOPE_CLOSE_FAILED: (Level::ERROR, Scope::Session, "agent.delegation", "delegation.scope_close_failed", "Background delegation scope root close failed");
    const DELEGATION_WAIT_STARTED: (Level::DEBUG, Scope::Turn, "agent.delegation", "delegation.wait_started", "Agent wait tool started waiting", ["targets_count", "watch_children", "timeout_ms"]);
    const DELEGATION_WAIT_FINISHED: (Level::DEBUG, Scope::Turn, "agent.delegation", "delegation.wait_finished", "Agent wait tool finished waiting", ["targets_count", "watch_children", "wake_reason", "duration_ms"]);
}

fn turn_ctx(s: &TurnSource, origin: Option<&ToolCallRef>) -> Context {
    let tid = origin.map_or_else(|| s.turn.turn_id.clone(), |o| o.turn_id.clone());
    let tcid = origin.map(|o| o.tool_call_id.clone());
    Context {
        host_id: Some(s.host_id.clone()),
        host_incarnation: Some(s.host_incarnation.clone()),
        agent_id: Some(s.session.agent_id.clone()),
        session_id: Some(s.session.session_id.clone()),
        turn_id: Some(tid),
        tool_call_id: tcid,
        ..Context::default()
    }
}

fn spec_data(spec: &ChildDelegationSpec, depth: usize) -> EventData {
    let ctx = Context {
        host_id: Some(spec.host_id.clone()),
        host_incarnation: Some(spec.host_incarnation.clone()),
        agent_id: Some(spec.child.agent_id.clone()),
        session_id: Some(spec.child.session_id.clone()),
        message_id: Some(spec.task_message_id.clone()),
        ..Context::default()
    };
    let d = EventData::default()
        .context(ctx)
        .attribute("delegated_by", spec.parent.session_id.as_str())
        .attribute("delegated_by_agent", spec.parent.agent_id.as_str())
        .attribute("delegation_root", spec.root.session_id.as_str())
        .attribute("depth", depth as u64)
        .attribute("temporary", spec.temporary);
    if spec.member.is_empty() {
        d
    } else {
        d.attribute("delegation_name", spec.member.as_str())
    }
}

pub(crate) fn delegation_started(
    spec: &ChildDelegationSpec,
    depth: usize,
    allow: Option<bool>,
    active: usize,
) {
    let f = |d: EventData| {
        d.attribute("origin_turn_id", spec.origin.turn_id.as_str())
            .attribute("origin_tool_call_id", spec.origin.tool_call_id.as_str())
            .attribute("active_members", active as u64)
    };
    match allow {
        Some(grant) => DELEGATION_STARTED
            .emit(|| f(spec_data(spec, depth)).attribute("allow_delegation", grant)),
        None => DELEGATION_CONTINUED.emit(|| f(spec_data(spec, depth))),
    }
}

pub(crate) fn delegation_settled(
    spec: &ChildDelegationSpec,
    depth: usize,
    outcome: &str,
    delivered: bool,
    scope_closed: bool,
    ms: Option<u64>,
    fault: Option<&Fault>,
) {
    let ev = if fault.is_some() {
        &DELEGATION_SETTLE_FAILED
    } else {
        &DELEGATION_SETTLED
    };
    ev.emit(|| {
        let mut d = spec_data(spec, depth)
            .attribute("outcome", outcome)
            .attribute("delivered", delivered)
            .attribute("scope_closed", scope_closed);
        if let Some(ms) = ms {
            d = d.attribute("duration_ms", ms);
        }
        if let Some(f) = fault {
            d = d.fault(f);
        }
        d
    });
}

pub(crate) fn delegation_capacity_rejected(
    src: &TurnSource,
    root: &SessionRef,
    name: Option<&str>,
    active: usize,
    max: usize,
    fault: &Fault,
) {
    DELEGATION_CAPACITY_REJECTED.emit(|| {
        let mut d = EventData::default()
            .context(turn_ctx(src, None))
            .fault(fault)
            .attribute("delegation_root", root.session_id.as_str())
            .attribute("active_members", active as u64)
            .attribute("max_members", max as u64);
        if let Some(n) = name {
            d = d.attribute("delegation_name", n);
        }
        d
    });
}

pub(crate) fn delegation_memory_evicted(
    hid: &HostId,
    hinc: &HostIncarnation,
    sess: &SessionRef,
    psid: &SessionId,
    name: Option<&str>,
    limit: usize,
    ok: bool,
) {
    DELEGATION_MEMORY_EVICTED.emit(|| {
        let ctx = Context {
            host_id: Some(hid.clone()),
            host_incarnation: Some(hinc.clone()),
            agent_id: Some(sess.agent_id.clone()),
            session_id: Some(sess.session_id.clone()),
            ..Context::default()
        };
        let mut d = EventData::default()
            .context(ctx)
            .attribute("delegated_by", psid.as_str())
            .attribute("retained_limit", limit as u64)
            .attribute("closed_ok", ok);
        if let Some(n) = name {
            d = d.attribute("delegation_name", n);
        }
        d
    });
}

pub(crate) fn delegation_scope_close_failed(
    hid: &HostId,
    hinc: &HostIncarnation,
    root: &SessionRef,
    op: &OperationId,
    fault: &Fault,
) {
    DELEGATION_SCOPE_CLOSE_FAILED.emit(|| {
        let ctx = Context {
            host_id: Some(hid.clone()),
            host_incarnation: Some(hinc.clone()),
            agent_id: Some(root.agent_id.clone()),
            session_id: Some(root.session_id.clone()),
            operation_id: Some(op.clone()),
            ..Context::default()
        };
        EventData::default().context(ctx).fault(fault)
    });
}

pub(crate) fn delegation_wait(
    src: &TurnSource,
    origin: &ToolCallRef,
    targets: usize,
    watch: bool,
    timeout_ms: u64,
    wake: Option<(&'static str, Option<u64>)>,
) {
    let base = || {
        EventData::default()
            .context(turn_ctx(src, Some(origin)))
            .attribute("targets_count", targets as u64)
            .attribute("watch_children", watch)
    };
    match wake {
        None => DELEGATION_WAIT_STARTED.emit(|| base().attribute("timeout_ms", timeout_ms)),
        Some((reason, ms)) => DELEGATION_WAIT_FINISHED.emit(|| {
            let d = base().attribute("wake_reason", reason);
            if let Some(ms) = ms {
                d.attribute("duration_ms", ms)
            } else {
                d
            }
        }),
    }
}
