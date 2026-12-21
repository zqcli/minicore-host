//! In-process extension contracts. A tool binding conveys no team authority.
mod command;
mod driver;
mod package;
pub(crate) mod process;
mod registry;
mod supervisor;
pub use command::*;
pub use driver::*;
pub use package::*;
pub use process::{
    AutomationRpcDispatcher, AutomationRpcFuture, AutomationRpcOutcome,
    MAX_AUTOMATION_OUTBOUND_BYTES,
};
pub use registry::*;
pub use supervisor::*;
mod shutdown_tracker;

pub use crate::resources::ExternalAgentCapabilities;
pub use minicore_host_protocol::OrderedJsonObject;
pub use shutdown_tracker::ShutdownTracker;

use crate::ToolId;
use minicore_host_protocol::{Fault, HostIncarnation, SessionId};
use minicore_host_runtime::{
    diagnostics::Context,
    model::{Model, ModelDescriptor, ModelUsageSource},
    tools::{Tool, ToolSpec},
};
use std::{path::PathBuf, sync::Arc};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExternalConfigChangeEffect {
    PreserveRemote,
    InvalidateRemote,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ExternalSessionKey {
    pub host_incarnation: HostIncarnation,
    pub driver_id: minicore_host_protocol::ExternalAgentId,
    pub session_id: SessionId,
    pub remote_generation: u64,
}

pub struct ToolBindContext {
    pub workspace: Option<PathBuf>,
    pub cancel: CancellationToken,
    pub diagnostics: Context,
}

pub trait ToolProvider: Send + Sync + 'static {
    fn extension_id(&self) -> &str;
    /// Static declarations; registration never creates an executor.
    fn specs(&self) -> Vec<ToolSpec>;
    fn bind(&self, id: &ToolId, ctx: ToolBindContext) -> Result<Arc<dyn Tool>, Fault>;
}

/// Bound once per configured model in a resource candidate. Runtime owns
/// individual attempts, tool execution and retries; the caller owns the lease.
pub trait ModelProvider: Send + Sync + 'static {
    fn extension_id(&self) -> &str;
    fn bind(
        &self,
        provider_model: &str,
        descriptor: ModelDescriptor,
        source: ModelUsageSource,
    ) -> Result<Arc<dyn Model>, Fault>;
}
