//! Structured delegation lifecycle diagnostics (`agent.delegation`).
//! Emits scalar metadata and identity leaves only — never prompts, tasks, or result bodies.
use crate::{DelegationRegistration, ToolSource};
use minicore_host_diagnostics::{Context, EventData, EventSpec, Scope};
use minicore_host_protocol::{
    Fault, HostId, HostIncarnation, OperationId, SessionId, SessionRef, ToolCallRef,
};
use tracing::Level;

fn child_context(registration: &DelegationRegistration) -> Context {
    Context {
        host_id: Some(registration.host_id.clone()),
        host_incarnation: Some(registration.host_incarnation.clone()),
        agent_id: Some(registration.child.agent_id.clone()),
        session_id: Some(registration.child.session_id.clone()),
        message_id: Some(registration.task_message_id.clone()),
        ..Context::default()
    }
}

pub(crate) fn delegation_started(
    registration: &DelegationRegistration,
    depth: usize,
    allow_delegation: bool,
    active_members: usize,
) {
    EventSpec {
        level: Level::INFO,
        scope: Scope::Session,
        component: "agent.delegation",
        event: "delegation.started",
        message: "Delegated child task accepted",
        attributes: &[
            "delegation_name",
            "delegated_by",
            "delegated_by_agent",
            "delegation_root",
            "origin_turn_id",
            "origin_tool_call_id",
            "depth",
            "temporary",
            "allow_delegation",
            "active_members",
        ],
    }
    .emit(|| {
        let mut data = EventData::default()
            .context(child_context(registration))
            .attribute("delegated_by", registration.parent.session_id.as_str())
            .attribute("delegated_by_agent", registration.parent.agent_id.as_str())
            .attribute("delegation_root", registration.root.session_id.as_str())
            .attribute("origin_turn_id", registration.origin.turn_id.as_str())
            .attribute(
                "origin_tool_call_id",
                registration.origin.tool_call_id.as_str(),
            )
            .attribute("depth", depth as u64)
            .attribute("temporary", registration.temporary)
            .attribute("allow_delegation", allow_delegation)
            .attribute("active_members", active_members as u64);
        if let Some(name) = &registration.name {
            data = data.attribute("delegation_name", name.as_str());
        }
        data
    });
}

pub(crate) fn delegation_continued(
    registration: &DelegationRegistration,
    depth: usize,
    active_members: usize,
) {
    EventSpec {
        level: Level::INFO,
        scope: Scope::Session,
        component: "agent.delegation",
        event: "delegation.continued",
        message: "Previously settled delegated member continued with a new task",
        attributes: &[
            "delegation_name",
            "delegated_by",
            "delegated_by_agent",
            "delegation_root",
            "origin_turn_id",
            "origin_tool_call_id",
            "depth",
            "temporary",
            "active_members",
        ],
    }
    .emit(|| {
        let mut data = EventData::default()
            .context(child_context(registration))
            .attribute("delegated_by", registration.parent.session_id.as_str())
            .attribute("delegated_by_agent", registration.parent.agent_id.as_str())
            .attribute("delegation_root", registration.root.session_id.as_str())
            .attribute("origin_turn_id", registration.origin.turn_id.as_str())
            .attribute(
                "origin_tool_call_id",
                registration.origin.tool_call_id.as_str(),
            )
            .attribute("depth", depth as u64)
            .attribute("temporary", registration.temporary)
            .attribute("active_members", active_members as u64);
        if let Some(name) = &registration.name {
            data = data.attribute("delegation_name", name.as_str());
        }
        data
    });
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn delegation_settled(
    registration: &DelegationRegistration,
    depth: usize,
    outcome: &str,
    delivered: bool,
    scope_closed: bool,
    duration_ms: Option<u64>,
    fault: Option<&Fault>,
) {
    let is_error = fault.is_some();
    EventSpec {
        level: if is_error { Level::ERROR } else { Level::INFO },
        scope: Scope::Session,
        component: "agent.delegation",
        event: if is_error {
            "delegation.settle_failed"
        } else {
            "delegation.settled"
        },
        message: if is_error {
            "Delegated member settlement failed"
        } else {
            "Delegated member settled"
        },
        attributes: &[
            "delegation_name",
            "delegated_by",
            "delegated_by_agent",
            "delegation_root",
            "depth",
            "temporary",
            "outcome",
            "delivered",
            "scope_closed",
            "duration_ms",
        ],
    }
    .emit(|| {
        let mut data = EventData::default()
            .context(child_context(registration))
            .attribute("delegated_by", registration.parent.session_id.as_str())
            .attribute("delegated_by_agent", registration.parent.agent_id.as_str())
            .attribute("delegation_root", registration.root.session_id.as_str())
            .attribute("depth", depth as u64)
            .attribute("temporary", registration.temporary)
            .attribute("outcome", outcome)
            .attribute("delivered", delivered)
            .attribute("scope_closed", scope_closed);
        if let Some(name) = &registration.name {
            data = data.attribute("delegation_name", name.as_str());
        }
        if let Some(duration_ms) = duration_ms {
            data = data.attribute("duration_ms", duration_ms);
        }
        if let Some(fault) = fault {
            data = data.fault(fault);
        }
        data
    });
}

pub(crate) fn delegation_capacity_rejected(
    source: &ToolSource,
    root: &SessionRef,
    name: Option<&str>,
    active_members: usize,
    max_members: usize,
    fault: &Fault,
) {
    EventSpec {
        level: Level::WARN,
        scope: Scope::Session,
        component: "agent.delegation",
        event: "delegation.capacity_rejected",
        message: "Delegation rejected because active team capacity limit was reached",
        attributes: &[
            "delegation_name",
            "delegation_root",
            "active_members",
            "max_members",
        ],
    }
    .emit(|| {
        let mut data = EventData::default()
            .context(Context {
                host_id: Some(source.host_id.clone()),
                host_incarnation: Some(source.host_incarnation.clone()),
                agent_id: Some(source.session.agent_id.clone()),
                session_id: Some(source.session.session_id.clone()),
                turn_id: Some(source.turn.turn_id.clone()),
                ..Context::default()
            })
            .fault(fault)
            .attribute("delegation_root", root.session_id.as_str())
            .attribute("active_members", active_members as u64)
            .attribute("max_members", max_members as u64);
        if let Some(name) = name {
            data = data.attribute("delegation_name", name);
        }
        data
    });
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn delegation_memory_evicted(
    host_id: &HostId,
    host_incarnation: &HostIncarnation,
    session: &SessionRef,
    parent_session_id: &SessionId,
    name: Option<&str>,
    retained_limit: usize,
    closed_ok: bool,
) {
    EventSpec {
        level: Level::WARN,
        scope: Scope::Session,
        component: "agent.delegation",
        event: "delegation.memory_evicted",
        message: "Settled temporary delegated Session evicted by LRU retention cap",
        attributes: &[
            "delegation_name",
            "delegated_by",
            "retained_limit",
            "closed_ok",
        ],
    }
    .emit(|| {
        let mut data = EventData::default()
            .context(Context {
                host_id: Some(host_id.clone()),
                host_incarnation: Some(host_incarnation.clone()),
                agent_id: Some(session.agent_id.clone()),
                session_id: Some(session.session_id.clone()),
                ..Context::default()
            })
            .attribute("delegated_by", parent_session_id.as_str())
            .attribute("retained_limit", retained_limit as u64)
            .attribute("closed_ok", closed_ok);
        if let Some(name) = name {
            data = data.attribute("delegation_name", name);
        }
        data
    });
}

pub(crate) fn delegation_scope_close_failed(
    host_id: &HostId,
    host_incarnation: &HostIncarnation,
    root: &SessionRef,
    operation_id: &OperationId,
    fault: &Fault,
) {
    EventSpec {
        level: Level::ERROR,
        scope: Scope::Session,
        component: "agent.delegation",
        event: "delegation.scope_close_failed",
        message: "Background delegation scope root close failed",
        attributes: &[],
    }
    .emit(|| {
        EventData::default()
            .context(Context {
                host_id: Some(host_id.clone()),
                host_incarnation: Some(host_incarnation.clone()),
                agent_id: Some(root.agent_id.clone()),
                session_id: Some(root.session_id.clone()),
                operation_id: Some(operation_id.clone()),
                ..Context::default()
            })
            .fault(fault)
    });
}

pub(crate) fn delegation_wait_started(
    source: &ToolSource,
    origin: &ToolCallRef,
    mode: &'static str,
    targets_count: usize,
    watch_children: bool,
    timeout_ms: u64,
) {
    EventSpec {
        level: Level::DEBUG,
        scope: Scope::Turn,
        component: "agent.delegation",
        event: "delegation.wait_started",
        message: "Agent wait tool started waiting",
        attributes: &["mode", "targets_count", "watch_children", "timeout_ms"],
    }
    .emit(|| {
        EventData::default()
            .context(Context {
                host_id: Some(source.host_id.clone()),
                host_incarnation: Some(source.host_incarnation.clone()),
                agent_id: Some(source.session.agent_id.clone()),
                session_id: Some(source.session.session_id.clone()),
                turn_id: Some(origin.turn_id.clone()),
                tool_call_id: Some(origin.tool_call_id.clone()),
                ..Context::default()
            })
            .attribute("mode", mode)
            .attribute("targets_count", targets_count as u64)
            .attribute("watch_children", watch_children)
            .attribute("timeout_ms", timeout_ms)
    });
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn delegation_wait_finished(
    source: &ToolSource,
    origin: &ToolCallRef,
    mode: &'static str,
    targets_count: usize,
    watch_children: bool,
    wake_reason: &'static str,
    duration_ms: Option<u64>,
) {
    EventSpec {
        level: Level::DEBUG,
        scope: Scope::Turn,
        component: "agent.delegation",
        event: "delegation.wait_finished",
        message: "Agent wait tool finished waiting",
        attributes: &[
            "mode",
            "targets_count",
            "watch_children",
            "wake_reason",
            "duration_ms",
        ],
    }
    .emit(|| {
        let mut data = EventData::default()
            .context(Context {
                host_id: Some(source.host_id.clone()),
                host_incarnation: Some(source.host_incarnation.clone()),
                agent_id: Some(source.session.agent_id.clone()),
                session_id: Some(source.session.session_id.clone()),
                turn_id: Some(origin.turn_id.clone()),
                tool_call_id: Some(origin.tool_call_id.clone()),
                ..Context::default()
            })
            .attribute("mode", mode)
            .attribute("targets_count", targets_count as u64)
            .attribute("watch_children", watch_children)
            .attribute("wake_reason", wake_reason);
        if let Some(duration_ms) = duration_ms {
            data = data.attribute("duration_ms", duration_ms);
        }
        data
    });
}
