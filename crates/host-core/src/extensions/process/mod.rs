//! Process extensions use one supervised, non-restarting stdio connection per instance.
//! The child runs as the host OS user; environment filtering is not a sandbox.
//!
//! Protocol v4 drivers require strict recovery and receive `driver.turn.start`.
//! Every driver callback includes
//! its `params.callback_token`. `turn.delta`, `turn.wave_finish`, `turn.title`,
//! `turn.context_usage`, `turn.external_compaction` and `turn.observed_tool_start`,
//! `turn.observed_tool_output`, `turn.observed_tool_finish` may be notifications.
//! `turn.remote_creation`, `turn.dispatched`, `turn.execute_host_tool`, `turn.request_approval`,
//! `turn.claim_steering` and `turn.try_complete` require a request ID. A steering
//! notification (`driver.turn.steer_available`) only signals availability.
//! Continue with any steering returned by the Host; finish the RPC on successful
//! completion or cancellation. Service tool and gate RPCs while waiting for
//! callbacks; driver Turns have their own `max_concurrency` pool.
mod adapters;
mod automation;
mod driver;
mod fault;
mod logging;
mod model;
mod protocol;
mod transport;

pub(crate) use adapters::{ProcessExtensionInstance, ProcessToolProvider};
pub use automation::{
    AutomationRpcDispatcher, AutomationRpcFuture, AutomationRpcOutcome,
    MAX_AUTOMATION_OUTBOUND_BYTES,
};
pub(crate) use driver::ProcessExternalAgentDriver;
pub(super) use protocol::host_capabilities;
use transport::ProcessTransport;

#[cfg(test)]
mod tests;
