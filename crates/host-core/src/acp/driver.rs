use super::{
    AgyConfig, AgyExternalAgentConfig, AgyExternalAgentRunner, AgyQuotaReader, AgySessionManager,
    resolve_agy_launch,
};
use crate::{
    ExternalAgentCompactionRequest, ExternalAgentCompactionResult, ExternalAgentRunner,
    QuotaQueryFuture, UsageQuotaRequest, extensions::*,
};
use futures_util::future::BoxFuture;
use minicore_host_protocol::{AgentSource, ExternalAgentConfig, ExternalAgentId, Fault, FaultKind};
use minicore_host_runtime::model::{ModelCredentialSource, ModelUsageSource};
use std::{
    path::PathBuf,
    sync::{Arc, LazyLock},
};
use tokio_util::sync::CancellationToken;

static ID: LazyLock<ExternalAgentId> =
    LazyLock::new(|| "agy".parse().expect("valid agy driver id"));
pub(super) fn source() -> AgentSource {
    AgentSource::External(ID.clone())
}
pub(super) const CAPABILITIES: ExternalAgentCapabilities = ExternalAgentCapabilities {
    system_prompt_append: true,
    compaction: true,
    quota: true,
};

#[derive(Default)]
pub struct AgyDriver {
    sessions: AgySessionManager,
}

pub(crate) fn builtins() -> Result<ExtensionRegistry, Fault> {
    let mut registry = ExtensionRegistry::default();
    registry.register_driver(Arc::new(AgyDriver::default()))?;
    registry.register_quota(ID.clone(), Arc::new(AgyQuotaReader::default()))?;
    Ok(registry)
}

impl ExternalAgentDriver for AgyDriver {
    fn id(&self) -> &ExternalAgentId {
        &ID
    }
    fn capabilities(&self) -> ExternalAgentCapabilities {
        CAPABILITIES
    }
    fn normalize_config(
        &self,
        raw: Option<&ExternalAgentConfig>,
    ) -> Result<Option<ExternalAgentConfig>, Fault> {
        raw.map(|raw| AgyConfig::decode(raw)?.canonical())
            .transpose()
    }
    fn classify_config_change(
        &self,
        old: Option<&ExternalAgentConfig>,
        new: Option<&ExternalAgentConfig>,
    ) -> ExternalConfigChangeEffect {
        use ExternalConfigChangeEffect::*;
        let decode = |raw: Option<&ExternalAgentConfig>| {
            raw.map(AgyConfig::decode)
                .transpose()
                .map(Option::unwrap_or_default)
        };
        let (Ok(a), Ok(b)) = (decode(old), decode(new)) else {
            return InvalidateRemote;
        };
        if a.profile_dir != b.profile_dir
            || a.app_data_dir != b.app_data_dir
            || a.command != b.command
            || a.agent != b.agent
            || a.auth_method != b.auth_method
            || account_env(&a) != account_env(&b)
            || account_args(&a) != account_args(&b)
        {
            InvalidateRemote
        } else {
            PreserveRemote
        }
    }
    fn resolve_turn(
        &self,
        req: ExternalDriverResolveRequest,
    ) -> BoxFuture<'_, Result<Arc<dyn ExternalAgentRunner>, Fault>> {
        Box::pin(async move {
            let launch = resolve_agy_launch(req.external_agent.as_ref())?;
            let config = AgyExternalAgentConfig {
                descriptor: req.descriptor,
                provider_model: req.provider_model,
                reasoning: req.reasoning,
                approval: req.approval,
                external_agent: req.external_agent,
                workspace_cwd: req.workspace_cwd,
                system_prompt_append_builder: req.system_prompt_append_builder,
                team_snapshot_provider: req.team_snapshot_provider,
                usage_source: ModelUsageSource {
                    provider: req.provider,
                    credential: ModelCredentialSource::Profile(launch.profile_name),
                },
                mcp_specs_builder: req.mcp_specs_builder,
                model_timeout: req.model_timeout,
            };
            Ok(
                Arc::new(AgyExternalAgentRunner::new(self.sessions.clone(), config))
                    as Arc<dyn ExternalAgentRunner>,
            )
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

fn account_env(config: &AgyConfig) -> Vec<(&String, &String)> {
    config
        .env
        .iter()
        .filter(|(name, _)| {
            matches!(
                name.to_ascii_uppercase().as_str(),
                "HOME"
                    | "USERPROFILE"
                    | "GEMINI_HOME"
                    | "XDG_CONFIG_HOME"
                    | "XDG_DATA_HOME"
                    | "APPDATA"
                    | "LOCALAPPDATA"
                    | "GOOGLE_APPLICATION_CREDENTIALS"
                    | "GOOGLE_API_KEY"
                    | "GEMINI_API_KEY"
                    | "AGY_CLI_FORCE_FILE_TOKEN_STORAGE"
                    | "AGY_ACP_FORCE_FILE_STORAGE"
            )
        })
        .collect()
}
fn account_args(config: &AgyConfig) -> Vec<&str> {
    let mut args = config.args.iter().map(String::as_str);
    let mut account = Vec::new();
    while let Some(arg) = args.next() {
        let (name, value) = arg
            .split_once('=')
            .map_or((arg, None), |(k, v)| (k, Some(v)));
        if matches!(
            name,
            "--gemini-dir" | "--app-data-dir" | "--auth-method" | "--agent" | "--profile-dir"
        ) {
            account.push(name);
            account.extend(value.or_else(|| args.next()));
        }
    }
    account
}

impl QuotaProvider for AgyQuotaReader {
    fn query_quota(
        &self,
        req: UsageQuotaRequest,
        targets: Vec<DriverQuotaTarget>,
        cancel: CancellationToken,
    ) -> QuotaQueryFuture<'_> {
        Box::pin(async move {
            tokio::select! {
                result=self.query(req,targets)=>result,
                _=cancel.cancelled()=>Err(Fault::new(FaultKind::HostLifecycleUnavailable,"quota query cancelled during shutdown")),
            }
        })
    }
}
