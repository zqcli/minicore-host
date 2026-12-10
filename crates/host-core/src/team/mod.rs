//! Single-track team collaboration and `agent` tool runtime.

mod action;
#[cfg(test)]
mod action_tests;
mod cleanup;
mod diagnostics;
mod handoff;
mod history;
mod lifecycle;
mod projection;
mod registry;
mod resolve;
mod schema;
mod tool;
#[cfg(test)]
mod tool_tests;

pub use action::{
    AgentAction, ControlAction, CreateAction, InspectAction, InspectTarget, SendAction, SendTarget,
    WaitAction, is_reserved_member_name, is_valid_member_name,
};
pub(crate) use registry::available_agents_from_infos;
pub use registry::{
    AvailableAgentEntry, DispatchContext, MAX_RETAINED_TEMPORARY_CHILDREN, MemberPromptSnapshot,
    ScopeCloseAccepted, TeamManager,
};
pub use schema::agent_tool_spec;
pub use tool::AgentTool;

pub type ScopeManager = TeamManager;
