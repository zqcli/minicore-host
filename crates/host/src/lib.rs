//! Direct typed clients, trusted stdio RPC, and authenticated TLS WebSockets.
//!
//! The embedding application owns Host configuration and establishes the trusted
//! stdio channel or supplies a configured WSS listener. No fixture model,
//! version negotiation or production process is started by this library. See the crate
//! README for the exact supported method and framing scope.
//!
//! ```no_run
//! use minicore_host_core::Host;
//! use minicore_host_protocol::{CallError, CallOptions};
//! use minicore_host::HostClient;
//! use std::sync::Arc;
//!
//! async fn inspect(host: Arc<Host>) -> Result<(), CallError> {
//!     let client = HostClient::in_process(host)?;
//!     let info = client.info(CallOptions::default()).await?;
//!     assert_eq!(info.host_id, client.initial_info().host_id);
//!     Ok(())
//! }
//! ```
mod client;
mod deadline;
mod diagnostics;
mod operations;
mod output;
mod rpc;
mod wss;

pub use client::{ClientSubscription, HostClient, HostService, SessionClient};
pub use minicore_host_core::{Host, runtime_resources::HostResourceBuilder};
/// Stable wire contract for embedded frontends; Host owner internals stay in `host-core`.
pub use minicore_host_protocol as protocol;
pub use minicore_host_protocol::{ToolListRequest, ToolListTarget};
pub use operations::SUPPORTED_METHODS;
pub use output::OutputBuffer;
pub use rpc::serve_stdio;
pub use tokio_rustls::rustls as tls;
pub use wss::{
    MAX_PREAUTH_WIRE_BYTES, load_tls_client_config, load_tls_server_config, serve_ws, serve_wss,
};

/// Assemble the same built-in resources and feature-selected extensions as the CLI.
pub fn default_host_builder()
-> Result<minicore_host_core::runtime_resources::HostResourceBuilder, minicore_host_protocol::Fault>
{
    let builder = minicore_host_core::runtime_resources::HostResourceBuilder::builtins()?;
    #[cfg(feature = "ext-agy")]
    let builder = builder.with_extension(minicore_ext_agy::AgyPackage)?;
    Ok(builder)
}
