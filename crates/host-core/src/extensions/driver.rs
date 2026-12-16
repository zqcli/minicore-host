use super::{ExternalAgentCapabilities, ExternalConfigChangeEffect, ExternalSessionKey};
use crate::{ExternalAgentCompactionRequest, ExternalAgentCompactionResult, ExternalAgentRunner};
use futures_util::future::BoxFuture;
use minicore_host_protocol::{
    ApprovalMode, ExternalAgentConfig, ExternalAgentId, Fault, ReasoningPreference,
};
use minicore_host_runtime::{model::ModelDescriptor, tools::ToolSpec};
use std::{path::PathBuf, sync::Arc, time::Duration};

/// Host tools and execution authority stay with the Session. The driver receives
/// only declarations and lazy prompt builders, activated at Turn execution.
pub struct ExternalDriverResolveRequest {
    pub key: ExternalSessionKey,
    pub descriptor: ModelDescriptor,
    pub provider: String,
    pub provider_model: String,
    pub reasoning: ReasoningPreference,
    pub approval: ApprovalMode,
    pub external_agent: Option<ExternalAgentConfig>,
    pub workspace_cwd: PathBuf,
    pub system_prompt_append_builder: Arc<dyn Fn() -> String + Send + Sync>,
    pub team_snapshot_provider: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>>,
    pub mcp_specs_builder: Arc<dyn Fn(bool) -> Vec<ToolSpec> + Send + Sync>,
    pub model_timeout: Duration,
}

pub trait ExternalAgentDriver: Send + Sync + 'static {
    fn id(&self) -> &ExternalAgentId;
    fn capabilities(&self) -> ExternalAgentCapabilities;
    /// Pure validation and canonical encoding. Never resolve environment or files here.
    fn normalize_config(
        &self,
        raw: Option<&ExternalAgentConfig>,
    ) -> Result<Option<ExternalAgentConfig>, Fault>;
    fn classify_config_change(
        &self,
        old: Option<&ExternalAgentConfig>,
        new: Option<&ExternalAgentConfig>,
    ) -> ExternalConfigChangeEffect;
    fn resolve_turn(
        &self,
        req: ExternalDriverResolveRequest,
    ) -> BoxFuture<'_, Result<Arc<dyn ExternalAgentRunner>, Fault>>;
    fn compact_session(
        &self,
        req: ExternalAgentCompactionRequest,
        cwd: PathBuf,
        provider: String,
        provider_model: String,
    ) -> BoxFuture<'_, Result<ExternalAgentCompactionResult, Fault>>;
    fn close_session(&self, key: &ExternalSessionKey);
    fn shutdown(&self) -> BoxFuture<'_, Result<(), Fault>>;
}
