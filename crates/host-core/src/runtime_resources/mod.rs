//! Production model/tool/workspace composition, outside the Host owner locks.
//!
//! The builder prepares immutable Host candidates; the resolver binds selected
//! Turn implementations or declaration-only compaction resources; prompt
//! preparation retains frozen Host, Role, Agent and Workspace context.
//! No model requests, business tools, environment scans, dynamic module loading,
//! or process-wide cwd changes occur during preparation.

mod approval;
mod builder;
mod external_agent;
mod model;
mod outbound;
mod prompt;
mod prompt_cache;
mod resolver;
mod team_tail;
mod workspaces;

pub use builder::{HostCredentials, HostResourceBuilder};
pub(crate) use resolver::reasoning;
