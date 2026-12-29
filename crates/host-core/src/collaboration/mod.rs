//! Host-local, one-Turn delegation facts. The registry is a leaf lock: all
//! Session operations, observation, diagnostics and handoff happen after unlock.
mod admission;
mod diagnostics;
mod query;
mod registry;
mod retention;
mod settlement;
mod tool;
mod types;

pub use admission::CreateAliasReservation;
pub use minicore_host_protocol::DelegationAssociation;
pub use registry::CollaborationRegistry;
pub use settlement::format_delegation_result;
pub use tool::*;
pub use types::*;
