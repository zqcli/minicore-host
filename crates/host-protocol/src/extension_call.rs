use crate::{
    BindingExpectation, ConfigRevision, ExtensionId, HostIncarnation, OperationId, SessionId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionCallRequest {
    pub operation_id: OperationId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<ConfigRevision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_session_revision: Option<ConfigRevision>,
    pub extension_id: ExtensionId,
    pub command: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<ExtensionCallSession>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionCallSession {
    pub session_id: SessionId,
    pub binding: BindingExpectation,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionCallResult {
    pub host_incarnation: HostIncarnation,
    pub config_revision: ConfigRevision,
    pub operation_id: OperationId,
    pub extension_id: ExtensionId,
    pub command: String,
    pub data: Value,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn calls_reject_legacy_presentation_fields() {
        let mut request = json!({
            "operation_id": "0123456789abcdefghjk", "extension_id": "demo", "command": "read"
        });
        serde_json::from_value::<ExtensionCallRequest>(request.clone()).unwrap();
        for key in ["cursor", "revision_token"] {
            let mut legacy = request.clone();
            legacy[key] = json!("old");
            assert!(serde_json::from_value::<ExtensionCallRequest>(legacy).is_err());
        }
        request["action"] = json!({"id": "open"});
        assert!(serde_json::from_value::<ExtensionCallRequest>(request).is_err());

        let result = json!({
            "host_incarnation": "0123456789abcdefghjk", "config_revision": 1,
            "operation_id": "0123456789abcdefghjk", "extension_id": "demo",
            "command": "read", "data": {"view": "business data"}
        });
        serde_json::from_value::<ExtensionCallResult>(result.clone()).unwrap();
        for (field, value) in [
            ("revision_token", json!("old")),
            ("next_cursor", json!("old")),
            ("view", Value::Null),
            ("actions", json!([])),
            ("view_warning", json!("invalid view")),
        ] {
            let mut legacy = result.clone();
            legacy[field] = value;
            assert!(serde_json::from_value::<ExtensionCallResult>(legacy).is_err());
        }
    }
}
