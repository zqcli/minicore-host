use crate::{AcpAdapter, runner::AcpRunner, session_pool::AcpSessionManager};
use futures_util::future::BoxFuture;
use minicore_host_core::{
    ExternalAgentCompactionRequest, ExternalAgentCompactionResult, ExternalAgentRunner,
    extensions::*,
};
use minicore_host_protocol::{ExternalAgentConfig, ExternalAgentId, Fault};
use minicore_host_runtime::model::{ModelCredentialSource, ModelUsageSource};
use std::{path::PathBuf, sync::Arc};

pub struct AcpDriver {
    sessions: Arc<AcpSessionManager>,
}
impl AcpDriver {
    pub fn new(adapter: Arc<dyn AcpAdapter>) -> Self {
        Self {
            sessions: Arc::new(AcpSessionManager::new(adapter)),
        }
    }
}
impl ExternalAgentDriver for AcpDriver {
    fn id(&self) -> &ExternalAgentId {
        self.sessions.adapter.id()
    }
    fn capabilities(&self) -> ExternalAgentCapabilities {
        self.sessions.adapter.capabilities()
    }
    fn normalize_config(
        &self,
        raw: Option<&ExternalAgentConfig>,
    ) -> Result<Option<ExternalAgentConfig>, Fault> {
        self.sessions.adapter.normalize_config(raw)
    }
    fn classify_config_change(
        &self,
        old: Option<&ExternalAgentConfig>,
        new: Option<&ExternalAgentConfig>,
    ) -> ExternalConfigChangeEffect {
        self.sessions.adapter.classify_config_change(old, new)
    }
    fn resolve_turn(
        &self,
        req: ExternalDriverResolveRequest,
    ) -> BoxFuture<'_, Result<Arc<dyn ExternalAgentRunner>, Fault>> {
        Box::pin(async move {
            let launch = self
                .sessions
                .adapter
                .resolve_launch(req.external_agent.as_ref())?;
            Ok(Arc::new(AcpRunner {
                manager: self.sessions.clone(),
                usage_source: ModelUsageSource {
                    provider: req.provider.clone(),
                    credential: ModelCredentialSource::Profile(launch.profile_name),
                },
                config: req,
            }) as Arc<dyn ExternalAgentRunner>)
        })
    }
    fn compact_session(
        &self,
        req: ExternalAgentCompactionRequest,
        cwd: PathBuf,
        provider: String,
        provider_model: String,
    ) -> BoxFuture<'_, Result<ExternalAgentCompactionResult, Fault>> {
        Box::pin(
            self.sessions
                .compact_session(req, cwd, provider, provider_model),
        )
    }
    fn close_session(&self, key: &ExternalSessionKey) {
        self.sessions.close_session(&key.session_id);
    }
    fn shutdown(&self) -> BoxFuture<'_, Result<(), Fault>> {
        Box::pin(self.sessions.shutdown_all())
    }
}
