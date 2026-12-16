//! In-process extension contracts. A tool binding conveys no team authority.
mod command;
mod driver;
mod package;
pub mod process;
mod registry;
mod supervisor;
pub use command::*;
pub use driver::*;
pub use package::*;
pub use registry::*;
pub use supervisor::*;
mod shutdown_tracker;

pub use crate::resources::ExternalAgentCapabilities;
pub use minicore_host_protocol::OrderedJsonObject;
pub use shutdown_tracker::ShutdownTracker;

use crate::{QuotaQueryFuture, ToolId, UsageQuotaRequest};
use minicore_host_protocol::{AgentSource, ExternalAgentConfig, Fault, HostIncarnation, SessionId};
use minicore_host_runtime::{
    diagnostics::Context,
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
}

/// Driver-local configuration, never a quota response or diagnostic payload.
#[derive(Clone)]
pub struct DriverQuotaTarget {
    pub agent_name: String,
    pub source: AgentSource,
    pub external_agent: Option<ExternalAgentConfig>,
}

pub trait QuotaProvider: Send + Sync + 'static {
    fn query_quota(
        &self,
        req: UsageQuotaRequest,
        targets: Vec<DriverQuotaTarget>,
        cancel: CancellationToken,
    ) -> QuotaQueryFuture<'_>;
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
