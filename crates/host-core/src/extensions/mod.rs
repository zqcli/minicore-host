//! In-process extension contracts. A tool binding conveys no team authority.
mod command;
mod driver;
mod model_provider;
mod package;
pub mod process;
mod registry;
mod supervisor;
pub use command::*;
pub use driver::*;
pub use model_provider::*;
pub use package::*;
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
