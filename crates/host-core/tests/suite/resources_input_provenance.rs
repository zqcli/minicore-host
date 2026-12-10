//! Permanent regressions for the independently proven ordinary-input omission.
//! No live-model quality claim: only provider replies are scripted.
#[path = "resources_input_provenance/agent_context.rs"]
mod agent_context;
#[allow(dead_code)]
use crate::support::resources as base;
#[path = "resources_input_provenance/compaction.rs"]
mod compaction;
#[path = "resources_input_provenance/input.rs"]
mod input;
use crate::support::input_context;
#[path = "resources_input_provenance/support.rs"]
mod support;
