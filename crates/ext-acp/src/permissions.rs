//! ACP tool-call unwrapping and `session/request_permission` handling.

use super::{AcpPermissionDecision, protocol::PermissionHandler};
use minicore_host_core::{ApprovalRisk, ExternalAgentTurnSink};
use minicore_host_protocol::ApprovalMode;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

/// A single-use option must be unambiguous by both kind and ID.
fn once_option<'a>(options: &'a [Value], kind: &str) -> Option<&'a str> {
    let mut matches = options.iter().filter(|o| o["kind"] == kind);
    let id = matches.next()?["optionId"].as_str()?;
    (!id.trim().is_empty()
        && matches.next().is_none()
        && options.iter().filter(|o| o["optionId"] == id).count() == 1)
        .then_some(id)
}

impl AcpPermissionDecision {
    /// Return None only when approval must be requested from the Host.
    pub fn immediate_outcome(
        self,
        options: &[Value],
        allow_builtin_tools: bool,
        approval: ApprovalMode,
    ) -> Option<Value> {
        let allow = match self {
            Self::Cancel => return Some(json!({"outcome":{"outcome":"cancelled"}})),
            Self::Deny => false,
            Self::HostTool => once_option(options, "allow_once").is_some(),
            Self::BuiltinTool if !allow_builtin_tools => false,
            Self::BuiltinTool if approval == ApprovalMode::Auto => true,
            Self::BuiltinTool => return None,
        };
        Some(pick_permission_outcome(options, allow))
    }
}

pub(super) fn build_permission_handler(
    approval: ApprovalMode,
    allow_builtin_tools: bool,
    classify: impl Fn(&Value) -> AcpPermissionDecision + Send + Sync + 'static,
    sink: Arc<dyn ExternalAgentTurnSink>,
    cancellation: CancellationToken,
) -> PermissionHandler {
    Arc::new(move |params: Value| {
        let decision = classify(&params);
        let sink = Arc::clone(&sink);
        let cancellation = cancellation.clone();
        Box::pin(async move {
            let call_id = params
                .pointer("/toolCall/toolCallId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            if cancellation.is_cancelled() {
                return json!({ "outcome": { "outcome": "cancelled" } });
            }

            let options = params
                .get("options")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or_default();

            if let Some(outcome) =
                decision.immediate_outcome(options, allow_builtin_tools, approval)
            {
                return outcome;
            }
            let tool_name = params
                .pointer("/toolCall/name")
                .and_then(Value::as_str)
                .unwrap_or("acp_tool");
            let title = params
                .pointer("/toolCall/title")
                .and_then(Value::as_str)
                .unwrap_or(tool_name);
            let prompt = format!("Allow ACP action `{tool_name}`: {title}?");
            let approved = sink
                .request_approval(
                    &call_id,
                    tool_name,
                    prompt,
                    ApprovalRisk::Medium,
                    cancellation.clone(),
                )
                .await
                .unwrap_or(false);
            if cancellation.is_cancelled() {
                json!({ "outcome": { "outcome": "cancelled" } })
            } else {
                pick_permission_outcome(options, approved)
            }
        })
    })
}

fn pick_permission_outcome(options: &[Value], allow: bool) -> Value {
    // Host approves or rejects this invocation only. Never upgrade that decision
    // to a persistent rule based on option ordering or opaque option IDs.
    let kind = if allow { "allow_once" } else { "reject_once" };
    let option_id = once_option(options, kind);
    if let Some(option_id) = option_id {
        json!({ "outcome": { "outcome": "selected", "optionId": option_id } })
    } else {
        json!({ "outcome": { "outcome": "cancelled" } })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permission_decisions_choose_only_single_invocation_options() {
        let options = vec![
            json!({"kind": "allow_always", "optionId": "persist-allow"}),
            json!({"kind": "reject_always", "optionId": "persist-reject"}),
            json!({"kind": "allow_once", "optionId": "this-allow"}),
            json!({"kind": "reject_once", "optionId": "this-reject"}),
        ];
        for (allow, id) in [(true, "this-allow"), (false, "this-reject")] {
            assert_eq!(
                pick_permission_outcome(&options, allow),
                json!({"outcome": {"outcome": "selected", "optionId": id}}),
            );
            for untrusted in [
                options[..2].to_vec(),
                vec![json!({"kind": "custom", "optionId": "allow_once"})],
                vec![json!({"kind": "allow_once"})],
                Vec::new(),
            ] {
                assert_eq!(
                    pick_permission_outcome(&untrusted, allow),
                    json!({"outcome": {"outcome": "cancelled"}}),
                );
            }
        }
    }
}
