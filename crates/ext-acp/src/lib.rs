//! Agent Client Protocol runner and loopback Streamable HTTP MCP bridge.
mod adapter;
mod compaction;
mod control;
mod driver;
mod mcp;
mod permissions;
mod projector;
mod protocol;
mod runner;
mod session_pool;
mod usage;

pub use adapter::*;
pub use driver::AcpDriver;
pub use mcp::{MINICORE_MCP_SERVER_NAME, McpServer, McpTenantHandle};
