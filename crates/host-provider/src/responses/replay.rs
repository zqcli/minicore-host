use minicore_host_runtime::model::ProviderReplay;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::wire::{IncompleteDetails, Item, ProviderUsage};

pub(super) const FORMAT: &str = "minicore-host.openai-responses.v2";
pub(super) const PARTIAL_FORMAT: &str = "minicore-host.openai-responses.partial.v2";

/// Completed native items for subsequent Responses requests. Runtime's
/// normalized display text is not used to reconstruct provider messages.
#[derive(Deserialize, Serialize)]
pub(super) struct Replay {
    pub model: String,
    #[serde(default)]
    pub response_id: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub items: Vec<ReplayItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<ProviderUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incomplete_details: Option<IncompleteDetails>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incomplete_tool_header: Option<Item>,
}

impl Replay {
    pub fn into_provider_replay(self, format: &str) -> Result<ProviderReplay, &'static str> {
        let payload =
            serde_json::to_value(self).map_err(|_| "failed to serialize Responses replay")?;
        ProviderReplay::new(format, payload).map_err(|_| "invalid Responses replay payload")
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum ReplayItem {
    Message {
        item: Item,
    },
    FunctionCall {
        id: String,
        call_id: String,
        name: String,
    },
    /// Stores the full reasoning JSON object verbatim so future provider fields
    /// survive replay without causing prefix mismatches.
    Reasoning {
        item: Map<String, Value>,
    },
    WebSearch {
        item: Item,
    },
}
