//! Consumed Responses wire shapes and JSON helpers with open-world tolerance
//! for unknown item types, phases, search actions, search sources, and fields.

use std::collections::BTreeMap;

use minicore_host_runtime::model::{Usage, WebSearchAction, WebSearchPhase, WebSearchSource};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub(super) struct IncompleteDetails {
    #[serde(default)]
    pub reason: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Item {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<Vec<Content>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<Vec<Content>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encrypted_content: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<String>,
    #[serde(
        default,
        deserialize_with = "deserialize_opt_search_action",
        skip_serializing_if = "Option::is_none"
    )]
    pub action: Option<Box<SearchAction>>,
}

impl Item {
    pub(super) fn new_message(id: &str, status: Option<String>, phase: Option<&str>) -> Self {
        Self {
            kind: "message".to_owned(),
            id: id.to_owned(),
            status,
            role: Some("assistant".to_owned()),
            phase: phase.map(str::to_owned),
            content: Some(Vec::new()),
            summary: None,
            encrypted_content: None,
            call_id: None,
            name: None,
            arguments: None,
            action: None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub(super) enum SearchAction {
    Known(KnownSearchAction),
    Unknown(Map<String, Value>),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum KnownSearchAction {
    Search {
        #[serde(skip_serializing_if = "Option::is_none")]
        queries: Option<Vec<String>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        query: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        sources: Option<Vec<SearchSource>>,
    },
    OpenPage {
        #[serde(skip_serializing_if = "Option::is_none")]
        url: Option<String>,
    },
    FindInPage {
        pattern: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        url: Option<String>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub(super) enum SearchSource {
    Known(KnownSearchSource),
    Unknown(Value),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum KnownSearchSource {
    Url { url: String },
}

impl SearchAction {
    pub(super) fn from_object(obj: Map<String, Value>) -> Self {
        match obj.get("type").and_then(Value::as_str) {
            Some("search") => {
                let query = obj.get("query").and_then(Value::as_str).map(str::to_owned);
                let queries = obj.get("queries").and_then(Value::as_array).map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                });
                let sources = obj.get("sources").and_then(Value::as_array).map(|arr| {
                    arr.iter()
                        .map(|entry| {
                            if entry.get("type").and_then(Value::as_str) == Some("url")
                                && let Some(url) = entry.get("url").and_then(Value::as_str)
                            {
                                SearchSource::Known(KnownSearchSource::Url {
                                    url: url.to_owned(),
                                })
                            } else {
                                SearchSource::Unknown(entry.clone())
                            }
                        })
                        .collect()
                });
                Self::Known(KnownSearchAction::Search {
                    queries,
                    query,
                    sources,
                })
            }
            Some("open_page") => Self::Known(KnownSearchAction::OpenPage {
                url: obj.get("url").and_then(Value::as_str).map(str::to_owned),
            }),
            Some("find_in_page") => match obj.get("pattern").and_then(Value::as_str) {
                Some(pattern) => Self::Known(KnownSearchAction::FindInPage {
                    pattern: pattern.to_owned(),
                    url: obj.get("url").and_then(Value::as_str).map(str::to_owned),
                }),
                None => Self::Unknown(obj),
            },
            _ => Self::Unknown(obj),
        }
    }

    pub(super) fn to_runtime(&self) -> Option<WebSearchAction> {
        match self {
            Self::Known(KnownSearchAction::Search {
                queries,
                query,
                sources,
            }) => Some(WebSearchAction::Search {
                query: query.clone(),
                queries: queries.clone().unwrap_or_default(),
                sources: sources
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .filter_map(|source| match source {
                        SearchSource::Known(KnownSearchSource::Url { url }) => {
                            Some(WebSearchSource::Url { url: url.clone() })
                        }
                        SearchSource::Unknown(_) => None,
                    })
                    .collect(),
            }),
            Self::Known(KnownSearchAction::OpenPage { url }) => {
                Some(WebSearchAction::OpenPage { url: url.clone() })
            }
            Self::Known(KnownSearchAction::FindInPage { pattern, url }) => {
                Some(WebSearchAction::FindInPage {
                    pattern: pattern.clone(),
                    url: url.clone(),
                })
            }
            Self::Unknown(_) => None,
        }
    }
}

fn deserialize_opt_search_action<'de, D>(
    deserializer: D,
) -> Result<Option<Box<SearchAction>>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(match Option::<Value>::deserialize(deserializer)? {
        Some(Value::Object(obj)) => Some(Box::new(SearchAction::from_object(obj))),
        _ => None,
    })
}

/// Preserves Responses API annotation objects verbatim for replay.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub(super) struct Annotation(Map<String, Value>);

impl Annotation {
    pub(super) fn from_value(value: &Value) -> Option<Self> {
        value.as_object().cloned().map(Self)
    }

    pub fn valid(&self) -> bool {
        let has_kind = self
            .0
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|kind| !kind.is_empty());
        if !has_kind {
            return false;
        }
        match (
            self.0.get("start_index").and_then(Value::as_u64),
            self.0.get("end_index").and_then(Value::as_u64),
        ) {
            (Some(start), Some(end)) => start <= end,
            _ => true,
        }
    }
}

fn deserialize_annotations<'de, D>(deserializer: D) -> Result<Vec<Annotation>, D::Error>
where
    D: Deserializer<'de>,
{
    let Some(Value::Array(items)) = Option::<Value>::deserialize(deserializer)? else {
        return Ok(Vec::new());
    };
    Ok(items
        .iter()
        .filter_map(Annotation::from_value)
        .filter(Annotation::valid)
        .collect())
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Content {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refusal: Option<String>,
    #[serde(
        default,
        deserialize_with = "deserialize_annotations",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub annotations: Vec<Annotation>,
}

impl Content {
    pub(super) fn text(&self) -> Option<&str> {
        match self.kind.as_str() {
            "output_text" | "reasoning_text" | "summary_text" => self.text.as_deref(),
            "refusal" => self.refusal.as_deref(),
            _ => None,
        }
    }
}

pub(super) fn valid_id(value: &str) -> bool {
    !value.is_empty() && !value.chars().any(char::is_control)
}

/// Open-world message `phase`: accepts any string without control characters.
pub(super) fn valid_phase(value: Option<&str>) -> bool {
    value.is_none_or(|phase| !phase.chars().any(char::is_control))
}

/// Normalize empty `encrypted_content` strings to absence without failing.
pub(super) fn strip_empty_encrypted_content(obj: &mut Map<String, Value>) {
    if obj
        .get("encrypted_content")
        .and_then(Value::as_str)
        .is_some_and(str::is_empty)
    {
        obj.remove("encrypted_content");
    }
}

pub(super) fn has_encrypted_content(obj: &Map<String, Value>) -> bool {
    obj.get("encrypted_content")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty())
}

pub(super) fn take_object(obj: &mut Map<String, Value>, key: &str) -> Option<Map<String, Value>> {
    match obj.remove(key)? {
        Value::Object(map) => Some(map),
        _ => None,
    }
}

pub(super) fn optional_usize(obj: &Map<String, Value>, key: &str) -> Option<usize> {
    obj.get(key)
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
}

pub(super) fn parse_message_item(
    raw: Map<String, Value>,
    allow_incomplete: bool,
    err: &'static str,
) -> Result<(Item, bool), &'static str> {
    let mut item = serde_json::from_value::<Item>(Value::Object(raw)).map_err(|_| err)?;
    if item.encrypted_content.as_deref().is_some_and(str::is_empty) {
        item.encrypted_content = None;
    }
    if item.role.as_deref().is_some_and(|r| r != "assistant") {
        return Err("message item has non-assistant role");
    }
    if !valid_phase(item.phase.as_deref()) {
        return Err("message phase contains control characters");
    }
    let incomplete = match item.status.as_deref() {
        None | Some("completed") => false,
        Some("incomplete") if allow_incomplete => true,
        _ => return Err("unexpected message terminal status"),
    };
    Ok((item, incomplete))
}

pub(super) fn empty_message_part(refusal: bool) -> Content {
    Content {
        kind: if refusal { "refusal" } else { "output_text" }.to_owned(),
        text: (!refusal).then(String::new),
        refusal: refusal.then(String::new),
        annotations: Vec::new(),
    }
}

pub(super) fn append_message_delta(
    parts: &mut BTreeMap<usize, Content>,
    content_index: usize,
    refusal: bool,
    delta: &str,
) {
    let expected = if refusal { "refusal" } else { "output_text" };
    let part = parts
        .entry(content_index)
        .or_insert_with(|| empty_message_part(refusal));
    if part.kind != expected {
        let Some(next_key) = parts.keys().next_back().and_then(|key| key.checked_add(1)) else {
            return;
        };
        let fallback = parts
            .entry(next_key)
            .or_insert_with(|| empty_message_part(refusal));
        push_part_text(fallback, refusal, delta);
        return;
    }
    push_part_text(part, refusal, delta);
}

pub(super) fn push_part_text(part: &mut Content, refusal: bool, value: &str) {
    if refusal {
        part.refusal.get_or_insert_with(String::new).push_str(value);
    } else {
        part.text.get_or_insert_with(String::new).push_str(value);
    }
}

pub(super) fn merge_message_snapshot(
    native: &mut Item,
    parts: &BTreeMap<usize, Content>,
    snapshot: Item,
) {
    if snapshot.role.is_some() {
        native.role = snapshot.role;
    } else if native.role.is_none() {
        native.role = Some("assistant".to_owned());
    }
    if snapshot.phase.is_some() && native.phase.is_none() {
        native.phase = snapshot.phase;
    }
    if snapshot.status.is_some() {
        native.status = snapshot.status;
    }
    if snapshot.encrypted_content.is_some() {
        native.encrypted_content = snapshot.encrypted_content;
    }
    let Some(snap_parts) = snapshot.content.filter(|parts| !parts.is_empty()) else {
        if native.content.as_ref().is_none_or(Vec::is_empty) && !parts.is_empty() {
            native.content = Some(parts.values().cloned().collect());
        }
        return;
    };
    let previous_content = native.content.take().unwrap_or_default();
    let merged: Vec<Content> = snap_parts
        .into_iter()
        .enumerate()
        .map(|(idx, mut snap)| {
            let streamed = parts.get(&idx);
            let prior = previous_content.get(idx);
            let best_annotations = [streamed, prior]
                .into_iter()
                .flatten()
                .map(|c| &c.annotations)
                .filter(|anns| anns.len() > snap.annotations.len())
                .max_by_key(|anns| anns.len());
            if let Some(anns) = best_annotations {
                snap.annotations = anns.clone();
            }
            if snap.text().is_none_or(str::is_empty)
                && let Some(fallback_text) = [streamed, prior]
                    .into_iter()
                    .flatten()
                    .find(|c| c.kind == snap.kind && c.text().is_some_and(|t| !t.is_empty()))
                    .and_then(Content::text)
            {
                let is_refusal = snap.kind == "refusal";
                push_part_text(&mut snap, is_refusal, fallback_text);
            }
            snap
        })
        .collect();
    native.content = Some(merged);
}

pub(super) fn extract_reasoning_parts(
    value: Option<&Value>,
    expected_kind: &str,
    err: &'static str,
) -> Result<Vec<(usize, String)>, &'static str> {
    let Some(Value::Array(items)) = value else {
        return Ok(Vec::new());
    };
    let mut parts = Vec::new();
    for (idx, entry) in items.iter().enumerate() {
        let Some(obj) = entry.as_object() else {
            continue;
        };
        if obj.get("type").and_then(Value::as_str) != Some(expected_kind) {
            return Err(err);
        }
        if let Some(text) = obj
            .get("text")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            parts.push((idx, text.to_owned()));
        }
    }
    Ok(parts)
}

pub(super) fn web_search_phase_rank(phase: WebSearchPhase) -> u8 {
    match phase {
        WebSearchPhase::InProgress => 0,
        WebSearchPhase::Searching => 1,
        WebSearchPhase::Completed | WebSearchPhase::Failed | WebSearchPhase::Incomplete => 2,
    }
}

pub(super) fn web_search_terminal_phase(status: Option<&str>) -> Option<WebSearchPhase> {
    match status {
        Some("completed") => Some(WebSearchPhase::Completed),
        Some("failed") => Some(WebSearchPhase::Failed),
        Some("incomplete") => Some(WebSearchPhase::Incomplete),
        _ => None,
    }
}

pub(super) fn parse_usage(obj: &Map<String, Value>) -> Result<Option<ProviderUsage>, &'static str> {
    let Some(value) = obj.get("usage").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    serde_json::from_value(value.clone())
        .map(Some)
        .map_err(|_| "invalid response usage")
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct ProviderUsage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_tokens_details: Option<InputDetails>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_tokens_details: Option<OutputDetails>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct InputDetails {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cached_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<u64>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct OutputDetails {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<u64>,
}

impl ProviderUsage {
    pub fn runtime(&self) -> Usage {
        let cached = self
            .input_tokens_details
            .as_ref()
            .and_then(|v| v.cached_tokens);
        let written = self
            .input_tokens_details
            .as_ref()
            .and_then(|v| v.cache_write_tokens);
        let reasoning = self
            .output_tokens_details
            .as_ref()
            .and_then(|v| v.reasoning_tokens);
        let input = match (self.input_tokens, cached) {
            (Some(total), Some(cached)) => total
                .checked_sub(cached)
                .and_then(|v| v.checked_sub(written.unwrap_or(0))),
            _ => None,
        };
        let output = match (self.output_tokens, reasoning) {
            (Some(total), Some(reasoning)) => total.checked_sub(reasoning),
            _ => None,
        };
        Usage::from_optional(input, output, reasoning)
            .with_cache_read_tokens(cached)
            .with_cache_write_tokens(written)
            .with_provider_total_tokens(self.total_tokens)
            .with_provider_token_parts(self.input_tokens, self.output_tokens)
    }
}
