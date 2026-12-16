//! Process extensions use one supervised, non-restarting stdio connection per instance.
//! The child runs as the host OS user; environment filtering is not a sandbox.
//!
//! A granted `supports_driver` peer receives `driver.turn.start` and replies only
//! after `turn.try_complete` returns `completed: true`. Every reverse call includes
//! the opaque `params.callback_token` from that start. `turn.delta` (channel, delta),
//! `turn.observed_tool` (name, arguments, outcome, output) and `turn.wave_finish`
//! (optional usage) may be notifications. `turn.remote_session` (remote_session_id),
//! `turn.execute_host_tool` (name, arguments) and `turn.try_complete` require a
//! request ID. Finish the open wave before attempting completion; on `completed:
//! false`, use the returned steering text to continue the same Turn.
mod adapters;
mod driver;
mod protocol;
mod transport;

pub use adapters::*;
pub use protocol::*;
pub use transport::{ProcessLaunchConfig, ProcessTransport};

#[cfg(test)]
mod tests;
