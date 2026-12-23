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
    /// Read the live exclusions at child launch, including explicit env overrides.
    pub environment_exclusions: crate::ToolEnvironmentExclusions,
    /// Expected profile identity to check at launch. Never log or print it.
    pub recovery_scope: Option<String>,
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
    pub tool_specs: Vec<ToolSpec>,
    pub model_timeout: Duration,
}

/// Identity policy pinned to the driver generation that prepared the Turn.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum ExternalResumeDomain {
    /// Accept only saved sessions that have no domain.
    #[default]
    Unscoped,
    /// Require an exact nonblank domain match. `None` disables resume entirely.
    Required(Option<String>),
}

impl ExternalResumeDomain {
    pub(crate) fn bind(driver: &dyn ExternalAgentDriver) -> Self {
        driver.resume_domain_policy()
    }

    pub(crate) fn accepts(&self, saved: Option<&str>) -> bool {
        match self {
            Self::Unscoped => saved.is_none(),
            Self::Required(current) => current
                .as_deref()
                .is_some_and(|domain| !domain.trim().is_empty() && saved == Some(domain)),
        }
    }
}

/// Runtime-only profile facts resolved using the current environment exclusions.
pub struct ExternalDriverRuntimeInspect {
    pub recovery_scope: Option<String>,
    pub profile_name: Option<String>,
    pub idle_timeout: Option<Duration>,
}

pub trait ExternalAgentDriver: Send + Sync + 'static {
    fn id(&self) -> &ExternalAgentId;
    fn capabilities(&self) -> ExternalAgentCapabilities;
    fn supports_async_config_inspect(&self) -> bool {
        false
    }
    fn normalize_config_async<'a>(
        &'a self,
        raw: Option<&'a ExternalAgentConfig>,
    ) -> BoxFuture<'a, Result<Option<ExternalAgentConfig>, Fault>> {
        Box::pin(async move { self.normalize_config(raw) })
    }
    fn inspect_runtime_async<'a>(
        &'a self,
        config: Option<&'a ExternalAgentConfig>,
        exclusions: &'a crate::ToolEnvironmentExclusions,
    ) -> BoxFuture<'a, Result<ExternalDriverRuntimeInspect, Fault>> {
        Box::pin(async move {
            Ok(ExternalDriverRuntimeInspect {
                recovery_scope: self.recovery_scope(config, exclusions)?,
                profile_name: None,
                idle_timeout: None,
            })
        })
    }
    /// Resolve the non-secret identity of a profile requiring same-session recovery.
    fn recovery_scope(
        &self,
        _config: Option<&ExternalAgentConfig>,
        _exclusions: &crate::ToolEnvironmentExclusions,
    ) -> Result<Option<String>, Fault> {
        Ok(None)
    }
    /// Pure, stable identity within this driver generation.
    fn resume_domain_policy(&self) -> ExternalResumeDomain {
        ExternalResumeDomain::Unscoped
    }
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

#[test]
fn required_resume_domain_needs_a_nonblank_exact_match() {
    use ExternalResumeDomain::{Required, Unscoped};
    assert!(Unscoped.accepts(None));
    assert!(!Unscoped.accepts(Some("old-domain")));
    assert!(!Required(None).accepts(None));
    assert!(!Required(None).accepts(Some("old-domain")));
    assert!(!Required(Some(" ".into())).accepts(Some(" ")));
    let bound = Required(Some("current".into()));
    assert!(!bound.accepts(None));
    assert!(!bound.accepts(Some("previous")));
    assert!(bound.accepts(Some("current")));
}
