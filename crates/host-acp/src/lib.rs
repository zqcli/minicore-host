//! External Agent Client Protocol (ACP) harness runner, minimal Loopback
//! Streamable HTTP MCP server, and account quota inspection for `minicore-host`.

#![forbid(unsafe_code)]

mod mcp;
mod profile;
mod projector;
mod protocol;
mod quota;
mod runner;

pub use mcp::{McpServer, McpTenantHandle};
pub use profile::{
    AgyLaunchSpec, MINICORE_BRIDGE_AGENT, expand_tilde, resolve_agy_launch,
    sync_minicore_bridge_plugin,
};
pub use quota::AgyQuotaReader;
pub use runner::{AgyHarnessConfig, AgyHarnessRunner, AgySessionManager};
