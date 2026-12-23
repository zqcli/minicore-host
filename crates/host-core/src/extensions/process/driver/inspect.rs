use super::super::{
    fault::{driver_config_kind, remote_message},
    protocol::{
        ConfigInspectMode, ConfigInspectParams, ConfigRuntimeResult, ConfigValidateResult,
        MAX_IDLE_TIMEOUT_MS,
    },
};
use super::*;

fn config_fault(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::SessionConfigInvalid, message)
}

impl ProcessExternalAgentDriver {
    async fn inspect<R: serde::de::DeserializeOwned>(
        &self,
        params: ConfigInspectParams,
    ) -> Result<R, Fault> {
        // The typed wire path preserves the profile order in ExternalAgentConfig.
        self.transport
            .short_request("driver.config.inspect", &params, None)
            .await
            .map_err(|failure| match failure {
                Failure::Remote(remote) => Fault::new(
                    driver_config_kind(&remote).unwrap_or(match params.mode {
                        ConfigInspectMode::Validate => FaultKind::AgentConfigInvalid,
                        ConfigInspectMode::Runtime => FaultKind::SessionConfigInvalid,
                    }),
                    remote_message(self.id.as_str(), &remote),
                ),
                failure => fault(failure),
            })
    }

    pub(super) async fn validate_config(
        &self,
        raw: Option<&ExternalAgentConfig>,
    ) -> Result<Option<ExternalAgentConfig>, Fault> {
        if !self.caps.strict_recovery {
            return self.normalize_config(raw);
        }
        let result: ConfigValidateResult = self
            .inspect(ConfigInspectParams {
                mode: ConfigInspectMode::Validate,
                external_agent: raw.cloned(),
                excluded_env_vars: vec![],
            })
            .await?;
        Ok(result.normalized_config)
    }

    pub(super) async fn inspect_runtime(
        &self,
        config: Option<&ExternalAgentConfig>,
        exclusions: &crate::ToolEnvironmentExclusions,
    ) -> Result<ExternalDriverRuntimeInspect, Fault> {
        if !self.caps.strict_recovery {
            return Ok(ExternalDriverRuntimeInspect {
                recovery_scope: None,
                profile_name: None,
                idle_timeout: None,
            });
        }
        let result: ConfigRuntimeResult = self
            .inspect(ConfigInspectParams {
                mode: ConfigInspectMode::Runtime,
                external_agent: config.cloned(),
                excluded_env_vars: exclusions.names(),
            })
            .await?;
        if result
            .recovery_scope
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
        {
            return Err(config_fault("missing strict recovery scope"));
        }
        if result
            .idle_timeout_ms
            .is_some_and(|ms| !(1..=MAX_IDLE_TIMEOUT_MS).contains(&ms))
        {
            return Err(config_fault("invalid external driver idle timeout"));
        }
        Ok(ExternalDriverRuntimeInspect {
            recovery_scope: result.recovery_scope,
            profile_name: result.profile_name,
            idle_timeout: result.idle_timeout_ms.map(Duration::from_millis),
        })
    }
}
