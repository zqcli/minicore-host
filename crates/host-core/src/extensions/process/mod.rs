//! Process extensions use one supervised, non-restarting stdio connection per instance.
//! The child runs as the host OS user; environment filtering is not a sandbox.
mod adapters;
mod protocol;
mod transport;

pub use adapters::*;
pub use protocol::*;
pub use transport::{ProcessLaunchConfig, ProcessTransport};

#[cfg(test)]
mod tests;
