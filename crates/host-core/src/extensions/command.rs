use futures_util::future::BoxFuture;
use minicore_host_protocol::{
    ConfigRevision, ExtensionCommandDescription, Fault, HostId, HostIncarnation, OperationId,
    SessionRef,
};
use serde_json::Value;
use std::{path::PathBuf, sync::Arc};
use tokio_util::sync::CancellationToken;

/// Host-bound snapshot without credentials or handles to Session owners.
#[derive(Clone, serde::Serialize)]
pub struct CommandSessionContext {
    pub session: SessionRef,
    pub session_config_revision: ConfigRevision,
    pub workspace_root: Option<PathBuf>,
}

#[derive(Clone, serde::Serialize)]
pub struct CommandContext {
    pub host_id: HostId,
    pub host_incarnation: HostIncarnation,
    pub config_revision: ConfigRevision,
    pub operation_id: OperationId,
    pub command: String,
    pub args: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<CommandSessionContext>,
    #[serde(skip)]
    pub cancel: CancellationToken,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandOutput {
    pub data: Value,
}

#[derive(Clone)]
pub struct CommandBinding {
    pub description: ExtensionCommandDescription,
    pub provider: Arc<dyn CommandProvider>,
}

pub trait CommandProvider: Send + Sync + 'static {
    fn extension_id(&self) -> &str;
    fn commands(&self) -> Vec<ExtensionCommandDescription>;
    fn call(&self, ctx: CommandContext) -> BoxFuture<'_, Result<CommandOutput, Fault>>;
}

#[cfg(test)]
#[test]
fn command_output_rejects_pagination_metadata() {
    for key in ["revision_token", "next_cursor", "cursor"] {
        let mut output = serde_json::json!({"data": null});
        output[key] = Value::String("obsolete".into());
        assert!(serde_json::from_value::<CommandOutput>(output).is_err());
    }
}
