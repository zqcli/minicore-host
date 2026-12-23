//! Keep driver validation and resource selection on one publication.
use super::resolver::session_invalid;
use crate::ResourceResolver;
use crate::configuration::{ConfigurationOwner, OwnerResources, PublishedConfiguration};
use crate::extensions::{ExtensionRegistry, GenerationLease};
use minicore_host_protocol::{AgentSource, ExternalAgentConfig, Fault, FaultKind, SessionConfig};
use std::sync::Arc;

pub(crate) struct ConfigValidation {
    pub(crate) resolver: Arc<dyn ResourceResolver>,
    pub(crate) extensions: Option<Arc<ExtensionRegistry>>,
    publication: Option<(Arc<ConfigurationOwner>, Arc<PublishedConfiguration>)>,
    _lease: Option<GenerationLease>,
}

impl ConfigValidation {
    pub(crate) fn acquire(resources: OwnerResources) -> Result<Self, Fault> {
        match resources {
            OwnerResources::Direct(resolver) => Ok(Self {
                resolver,
                extensions: None,
                publication: None,
                _lease: None,
            }),
            OwnerResources::Published(owner) => {
                let (snapshot, lease) = owner.acquire_generation()?;
                Ok(Self {
                    resolver: ConfigurationOwner::resources(&snapshot)?,
                    extensions: snapshot.extensions.clone(),
                    publication: Some((owner, snapshot)),
                    _lease: Some(lease),
                })
            }
        }
    }

    /// Directory preflight already normalized the Agent and its initial Session.
    /// The accepted reload pins publication through these writes, even if the
    /// supervisor activated this generation as draining during forced shutdown.
    pub(crate) fn prepared_directory(owner: Arc<ConfigurationOwner>) -> Result<Self, Fault> {
        let snapshot = owner.snapshot();
        Ok(Self {
            resolver: ConfigurationOwner::resources(&snapshot)?,
            extensions: None,
            publication: Some((owner, snapshot)),
            _lease: None,
        })
    }

    pub(crate) fn check_current(&self, kind: FaultKind) -> Result<(), Fault> {
        if let Some((owner, snapshot)) = &self.publication
            && !Arc::ptr_eq(&owner.snapshot(), snapshot)
        {
            return Err(Fault::new(kind, "Host configuration changed"));
        }
        Ok(())
    }
}

pub(crate) async fn normalize(
    extensions: Option<&ExtensionRegistry>,
    source: &AgentSource,
    config: &mut Option<Box<ExternalAgentConfig>>,
) -> Result<(), Fault> {
    if let (Some(registry), AgentSource::External(id)) = (extensions, source)
        && !registry.dormant_source(source)
        && let Some(driver) = registry.driver(id)
        && driver.supports_async_config_inspect()
    {
        registry.require(source)?;
        *config = driver
            .normalize_config_async(config.as_deref())
            .await?
            .map(Box::new);
    }
    Ok(())
}

pub(crate) async fn normalize_session(
    extensions: Option<&ExtensionRegistry>,
    config: &mut SessionConfig,
) -> Result<(), Fault> {
    normalize(extensions, &config.source, &mut config.external_agent)
        .await
        .map_err(|error| match error.kind() {
            Some(FaultKind::AgentConfigInvalid) => session_invalid(error.message()),
            _ => error,
        })
}
