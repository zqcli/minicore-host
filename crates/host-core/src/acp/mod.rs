//! Agent Client Protocol (ACP) external agent runner, minimal Loopback
//! Streamable HTTP MCP server, and account quota inspection for `minicore-host`.

mod compaction;
mod control;
mod driver;
pub use driver::AgyDriver;
pub(crate) use driver::builtins;
mod mcp;
mod permissions;
mod profile;
mod projector;
mod protocol;
mod quota;
mod runner;
mod session_pool;
mod usage;

pub use mcp::{McpServer, McpTenantHandle};
pub use profile::{
    AgyConfig, AgyLaunchSpec, BuiltinToolsPolicy, MINICORE_BRIDGE_AGENT, expand_tilde,
    resolve_agy_launch, sync_minicore_bridge_plugin,
};
pub use quota::AgyQuotaReader;
pub use runner::{AgyExternalAgentConfig, AgyExternalAgentRunner};
pub use session_pool::AgySessionManager;
