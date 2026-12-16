use crate::{
    AgyConfig, AgyLaunchSpec, BuiltinToolsPolicy, permissions, profile::prepare_agy_launch,
    resolve_agy_launch,
};
use futures_util::future::BoxFuture;
use minicore_ext_acp::{
    AcpAdapter, AcpLaunchSpec, AcpPeerCapabilities, AcpPermissionDecision, NormalizedToolCall,
};
use minicore_host_core::extensions::{ExternalAgentCapabilities, ExternalConfigChangeEffect};
use minicore_host_protocol::{AgentSource, ExternalAgentConfig, ExternalAgentId, Fault};
use serde_json::{Value, json};
use std::{collections::HashSet, sync::LazyLock};

static ID: LazyLock<ExternalAgentId> =
    LazyLock::new(|| "agy".parse().expect("valid agy driver id"));
pub(super) fn source() -> AgentSource {
    AgentSource::External(ID.clone())
}
pub(super) const CAPABILITIES: ExternalAgentCapabilities = ExternalAgentCapabilities {
    system_prompt_append: true,
    compaction: true,
};

pub struct AgyAdapter;
impl AcpAdapter for AgyAdapter {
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

    fn resolve_launch(&self, config: Option<&ExternalAgentConfig>) -> Result<AcpLaunchSpec, Fault> {
        resolve_agy_launch(config).map(Into::into)
    }
    fn prepare_launch<'a>(
        &'a self,
        config: Option<&'a ExternalAgentConfig>,
    ) -> BoxFuture<'a, Result<AcpLaunchSpec, Fault>> {
        Box::pin(async move { prepare_agy_launch(config).await.map(Into::into) })
    }
    fn parse_peer_capabilities(&self, caps: &Value) -> AcpPeerCapabilities {
        AcpPeerCapabilities {
            system_prompt_append: caps
                .pointer("/_meta/antigravity/systemPrompt/append")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        }
    }
    fn session_meta(&self, append: &str) -> Option<Value> {
        Some(json!({"antigravity":{"systemPrompt":{"append":append}}}))
    }
    fn mcp_tool_meta(&self) -> Option<Value> {
        Some(json!({"antigravity/alwaysLoad":true}))
    }
    fn compact_command(&self) -> Option<&str> {
        Some("compact")
    }
    fn classify_permission(
        &self,
        request: &Value,
        registered: &HashSet<String>,
    ) -> AcpPermissionDecision {
        permissions::classify_permission(request, registered)
    }
    fn normalize_tool_call(&self, update: &Value) -> NormalizedToolCall {
        permissions::normalize_for_display(update)
    }
    fn auth_required_message(&self) -> &'static str {
        "Antigravity authentication required (run `agy acp --login` or sign in to this profile)"
    }
    fn auth_prompt_prefix(&self) -> Option<&'static str> {
        Some("Open the following link to authenticate the ACP server:")
    }
}

impl From<AgyLaunchSpec> for AcpLaunchSpec {
    fn from(spec: AgyLaunchSpec) -> Self {
        Self {
            command: spec.command,
            args: spec.args,
            env: spec.env,
            profile_name: spec.profile_name,
            allow_builtin_tools: spec.builtin_tools == BuiltinToolsPolicy::Allow,
        }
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
