use crate::{
    ConfigRevision, ExtensionId, HostIncarnation, OperationId, SessionRef, ValidationError, invalid,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionCallActionInput {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision_token: Option<String>,
}

/// Host-scoped command. The optional Session supplies context, not authority.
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
    pub session: Option<SessionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<ExtensionCallActionInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// `data` is the command result even when the optional presentation is invalid.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionCallResult {
    pub host_incarnation: HostIncarnation,
    pub config_revision: ConfigRevision,
    pub operation_id: OperationId,
    pub extension_id: ExtensionId,
    pub command: String,
    pub data: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<ExtensionViewAction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<ExtensionView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_warning: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionViewAction {
    pub id: String,
    pub label: String,
    #[serde(default)]
    pub confirm: Option<String>,
    #[serde(default)]
    pub requires_revision_token: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionListItem {
    pub id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subtitle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub badge: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<ExtensionViewAction>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionKeyValue {
    pub key: String,
    pub value: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionTable {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExtensionDetailSection {
    KeyValues {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        heading: Option<String>,
        items: Vec<ExtensionKeyValue>,
    },
    Markdown {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        heading: Option<String>,
        content: String,
    },
    Table {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        heading: Option<String>,
        table: ExtensionTable,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExtensionView {
    List {
        title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        items: Vec<ExtensionListItem>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        empty_text: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        actions: Vec<ExtensionViewAction>,
    },
    Detail {
        title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        sections: Vec<ExtensionDetailSection>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        actions: Vec<ExtensionViewAction>,
    },
}

const MAX_LIST_ITEMS: usize = 500;
const MAX_SECTIONS: usize = 64;
const MAX_TABLE_ROWS: usize = 500;
const MAX_TABLE_COLS: usize = 16;
const MAX_ACTIONS: usize = 32;
const MAX_TEXT_BYTES: usize = 128 * 1024;

fn limit(field: &str, size: usize, max: usize) -> Result<(), ValidationError> {
    if size > max {
        return Err(invalid(format!("{field} exceeds limit of {max}")));
    }
    Ok(())
}

fn text(value: &str) -> Result<(), ValidationError> {
    limit("view text bytes", value.len(), MAX_TEXT_BYTES)
}

fn optional_text(value: &Option<String>) -> Result<(), ValidationError> {
    value.as_deref().map_or(Ok(()), text)
}

/// Actions are addressed by (item_id, id), so different items can share an action.
pub fn validate_actions(actions: &[ExtensionViewAction]) -> Result<(), ValidationError> {
    validate_action_group(actions, &[])
}

fn validate_action_group(
    actions: &[ExtensionViewAction],
    extra: &[ExtensionViewAction],
) -> Result<(), ValidationError> {
    limit("actions", actions.len() + extra.len(), MAX_ACTIONS)?;
    let mut ids = HashSet::new();
    for action in actions.iter().chain(extra) {
        text(&action.id)?;
        if action.id.trim().is_empty() || !ids.insert(&action.id) {
            return Err(invalid("empty or duplicate action id"));
        }
        text(&action.label)?;
        optional_text(&action.confirm)?;
    }
    Ok(())
}

impl ExtensionView {
    /// Command and view actions share the same item-less target.
    pub fn validate_command_actions(
        &self,
        extra: &[ExtensionViewAction],
    ) -> Result<(), ValidationError> {
        let (Self::List { actions, .. } | Self::Detail { actions, .. }) = self;
        validate_action_group(actions, extra)
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::List {
                title,
                summary,
                items,
                empty_text,
                actions,
            } => {
                text(title)?;
                optional_text(summary)?;
                optional_text(empty_text)?;
                validate_actions(actions)?;
                limit("list items", items.len(), MAX_LIST_ITEMS)?;
                let mut ids = HashSet::new();
                for item in items {
                    text(&item.id)?;
                    if item.id.trim().is_empty() || !ids.insert(&item.id) {
                        return Err(invalid("empty or duplicate list item id"));
                    }
                    text(&item.title)?;
                    optional_text(&item.subtitle)?;
                    optional_text(&item.badge)?;
                    validate_actions(&item.actions)?;
                }
            }
            Self::Detail {
                title,
                summary,
                sections,
                actions,
            } => {
                text(title)?;
                optional_text(summary)?;
                validate_actions(actions)?;
                limit("detail sections", sections.len(), MAX_SECTIONS)?;
                for section in sections {
                    section.validate()?;
                }
            }
        }
        Ok(())
    }
}

impl ExtensionDetailSection {
    fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::KeyValues { heading, items } => {
                optional_text(heading)?;
                limit("key-value items", items.len(), MAX_LIST_ITEMS)?;
                for item in items {
                    text(&item.key)?;
                    text(&item.value)?;
                }
            }
            Self::Markdown { heading, content } => {
                optional_text(heading)?;
                text(content)?;
            }
            Self::Table { heading, table } => {
                optional_text(heading)?;
                limit("table columns", table.columns.len(), MAX_TABLE_COLS)?;
                limit("table rows", table.rows.len(), MAX_TABLE_ROWS)?;
                for column in &table.columns {
                    text(column)?;
                }
                for row in &table.rows {
                    if row.len() != table.columns.len() {
                        return Err(invalid("table row width does not match columns"));
                    }
                    for cell in row {
                        text(cell)?;
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn call_round_trip_omits_absent_optional_fields() {
        let id = "9k3m7x2p5v8c4r6t0w1z";
        let mut request = json!({"operation_id":id,"extension_id":"demo","command":"show",
            "action":{"id":"open","item_id":"a"}});
        let call: ExtensionCallRequest = serde_json::from_value(request.clone()).unwrap();
        assert_eq!(serde_json::to_value(call).unwrap(), request);
        request["extra"] = json!(true);
        assert!(serde_json::from_value::<ExtensionCallRequest>(request).is_err());

        let response = json!({"operation_id":id,"host_incarnation":id,"config_revision":1,
        "extension_id":"demo","command":"show","data":{"count":1},
        "view":{"kind":"detail","title":"Overview","sections":[
            {"kind":"key_values","items":[{"key":"count","value":"1"}]},
            {"kind":"markdown","content":"**ok**"},
            {"kind":"table","table":{"columns":["Name"],"rows":[["a"]]}}
        ]}});
        let result: ExtensionCallResult = serde_json::from_value(response.clone()).unwrap();
        result.view.as_ref().unwrap().validate().unwrap();
        assert_eq!(serde_json::to_value(result).unwrap(), response);
    }

    #[test]
    fn action_ids_are_unique_per_target() {
        let action = json!({"id":"open","label":"Open"});
        let mut wire = json!({"kind":"list","title":"Items","items":[
            {"id":"a","title":"A","actions":[action]},
            {"id":"b","title":"B","actions":[action]}
        ]});
        let validate = |value| {
            serde_json::from_value::<ExtensionView>(value)
                .unwrap()
                .validate()
        };
        validate(wire.clone()).unwrap();
        for bad_id in ["a", " "] {
            wire["items"][1]["id"] = json!(bad_id);
            assert!(validate(wire.clone()).is_err());
        }
        wire["items"][1]["id"] = json!("b");
        wire["items"][1]["actions"] = json!([action, action]);
        assert!(validate(wire.clone()).is_err());
        wire["items"][1]["actions"] = json!([{"id":"","label":"Open"}]);
        assert!(validate(wire).is_err());
    }

    #[test]
    fn detail_limits_count_utf8_bytes_and_require_rectangular_tables() {
        let validate = |section| {
            serde_json::from_value::<ExtensionDetailSection>(section)
                .unwrap()
                .validate()
        };
        let mut content = "é".repeat(MAX_TEXT_BYTES / 2);
        validate(json!({"kind":"markdown","content":content})).unwrap();
        content.push('x');
        assert!(validate(json!({"kind":"markdown","content":content})).is_err());
        for table in [
            json!({"columns":["a"],"rows":[[]]}),
            json!({"columns":vec!["a"; MAX_TABLE_COLS + 1],"rows":[]}),
            json!({"columns":["a"],"rows":vec![["x"]; MAX_TABLE_ROWS + 1]}),
        ] {
            assert!(validate(json!({"kind":"table","table":table})).is_err());
        }
    }
}
