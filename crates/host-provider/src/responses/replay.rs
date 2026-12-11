use minicore_host_runtime::model::ProviderReplay;
use serde::{Deserialize, Serialize};

use super::wire::{IncompleteDetails, Item, ProviderUsage};

pub(super) const FORMAT: &str = "minicore-host.openai-responses.v2";
pub(super) const PARTIAL_FORMAT: &str = "minicore-host.openai-responses.partial.v2";

/// Completed native items for subsequent Responses requests. Runtime's
/// normalized display text is not used to reconstruct provider messages.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Replay {
    pub model: String,
    pub response_id: Option<String>,
    pub status: Option<String>,
    pub items: Vec<ReplayItem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<ProviderUsage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incomplete_details: Option<IncompleteDetails>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incomplete_tool_header: Option<Item>,
}

impl Replay {
    pub fn into_provider_replay(self, format: &str) -> Result<ProviderReplay, ()> {
        let payload = serde_json::to_value(self).map_err(|_| ())?;
        ProviderReplay::new(format, payload).map_err(|_| ())
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum ReplayItem {
    Message {
        item: Item,
    },
    FunctionCall {
        id: String,
        call_id: String,
        name: String,
    },
    Reasoning {
        item: Item,
    },
    WebSearch {
        item: Item,
    },
}
