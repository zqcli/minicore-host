use futures_util::future::BoxFuture;
use minicore_host_protocol::{
    AgentId, ConfigRevision, ExtensionCallActionInput, ExtensionCallResult,
    ExtensionCommandDescription, ExtensionId, ExtensionView, ExtensionViewAction, Fault, HostId,
    HostIncarnation, OperationId, SessionRef,
};
use serde_json::Value;
use std::{path::PathBuf, sync::Arc};
use tokio_util::sync::CancellationToken;

/// Host-bound snapshot without credentials or handles to Session owners.
#[derive(Clone, serde::Serialize)]
pub struct CommandSessionContext {
    pub session: SessionRef,
    pub agent_id: AgentId,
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
    pub action: Option<ExtensionCallActionInput>,
    pub cursor: Option<String>,
    pub session: Option<CommandSessionContext>,
    #[serde(skip)]
    pub cancel: CancellationToken,
}

#[derive(serde::Deserialize)]
pub struct CommandOutput {
    pub data: Value,
    pub revision_token: Option<String>,
    pub next_cursor: Option<String>,
    #[serde(default)]
    pub actions: Vec<ExtensionViewAction>,
    #[serde(rename = "view")]
    pub raw_view: Option<Value>,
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

pub fn finalize_command_output(
    ctx: &CommandContext,
    extension_id: ExtensionId,
    output: CommandOutput,
) -> ExtensionCallResult {
    let (view, view_warning) = match output.raw_view.map(serde_json::from_value::<ExtensionView>) {
        None => (None, None),
        // Decoder diagnostics may echo arbitrary extension payloads.
        Some(Err(_)) => (
            None,
            Some("Malformed extension view: invalid schema".into()),
        ),
        Some(Ok(view)) => match view.validate() {
            Ok(()) => (Some(view), None),
            Err(error) => (None, Some(format!("Invalid extension view: {error}"))),
        },
    };
    ExtensionCallResult {
        host_incarnation: ctx.host_incarnation.clone(),
        config_revision: ctx.config_revision,
        operation_id: ctx.operation_id.clone(),
        extension_id,
        command: ctx.command.clone(),
        data: output.data,
        revision_token: output.revision_token,
        next_cursor: output.next_cursor,
        actions: output.actions,
        view,
        view_warning,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn invalid_presentation_never_discards_business_output() {
        let id = "9k3m7x2p5v8c4r6t0w1z";
        let ctx = CommandContext {
            host_id: id.parse().unwrap(),
            host_incarnation: id.parse().unwrap(),
            config_revision: 2,
            operation_id: id.parse().unwrap(),
            command: "list".into(),
            args: None,
            action: None,
            cursor: None,
            session: None,
            cancel: CancellationToken::new(),
        };
        let finalize = |raw_view| {
            finalize_command_output(
                &ctx,
                "demo".parse().unwrap(),
                CommandOutput {
                    data: json!({"count": 42}),
                    revision_token: Some("r2".into()),
                    next_cursor: Some("page2".into()),
                    actions: vec![],
                    raw_view,
                },
            )
        };
        let plain = finalize(None);
        assert!(plain.view.is_none() && plain.view_warning.is_none());
        let valid = finalize(Some(json!({"kind":"list","title":"Page","items":[]})));
        assert!(valid.view.is_some() && valid.view_warning.is_none());
        for raw in [
            json!({"kind":"unknown"}),
            json!({"kind":"list","title":"Page","items":[{"id":"","title":"Item"}]}),
        ] {
            let result = finalize(Some(raw));
            assert!(result.view.is_none());
            assert!(!result.view_warning.unwrap().is_empty());
            assert_eq!(result.data, json!({"count":42}));
            assert_eq!(result.next_cursor.as_deref(), Some("page2"));
            assert_eq!(result.revision_token.as_deref(), Some("r2"));
        }
    }
}
