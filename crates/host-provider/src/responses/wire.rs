//! Concrete consumed Responses wire fields. Unknown output item types and
//! extension fields are tolerated open-world; consumed items keep typed checks.

use minicore_host_runtime::model::Usage;
use serde::{Deserialize, Serialize, de::IgnoredAny};
use serde_json::Value;

fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Deserialize)]
pub(super) struct Event {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(rename = "sequence_number")]
    pub _sequence_number: Option<IgnoredAny>,
    pub response: Option<Response>,
    pub response_id: Option<String>,
    pub output_index: Option<usize>,
    pub item_id: Option<String>,
    pub content_index: Option<usize>,
    pub summary_index: Option<usize>,
    pub annotation_index: Option<usize>,
    pub annotation: Option<Annotation>,
    pub item: Option<OutputItem>,
    pub part: Option<Content>,
    pub delta: Option<String>,
    pub text: Option<String>,
    pub refusal: Option<String>,
    pub arguments: Option<String>,
    pub error: Option<Value>,
    pub code: Option<String>,
    pub message: Option<String>,
    pub request_id: Option<String>,
    #[serde(rename = "param")]
    pub _param: Option<IgnoredAny>,
}

#[derive(Deserialize)]
pub(super) struct Response {
    pub id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default, deserialize_with = "null_as_default")]
    pub output: Vec<OutputItem>,
    pub usage: Option<ProviderUsage>,
    pub error: Option<Value>,
    pub incomplete_details: Option<IncompleteDetails>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct IncompleteDetails {
    pub reason: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum OutputItem {
    Known(Box<Item>),
    Ignored { id: Option<String> },
}

impl<'de> Deserialize<'de> for OutputItem {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        let Some(object) = value.as_object() else {
            return Err(serde::de::Error::custom(
                "output item must be a JSON object",
            ));
        };
        let Some(kind) = object.get("type").and_then(Value::as_str) else {
            return Err(serde::de::Error::custom("output item missing string type"));
        };
        match kind {
            "message" | "reasoning" | "function_call" | "web_search_call" => {
                serde_json::from_value::<Item>(value)
                    .map(|item| Self::Known(Box::new(item)))
                    .map_err(serde::de::Error::custom)
            }
            _ => Ok(Self::Ignored {
                id: object.get("id").and_then(Value::as_str).map(str::to_owned),
            }),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Item {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<Vec<Content>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<Vec<Content>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encrypted_content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arguments: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action: Option<Box<SearchAction>>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum SearchAction {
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

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum SearchSource {
    Url { url: String },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum UrlCitationKind {
    UrlCitation,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct UrlCitationAnnotation {
    #[serde(rename = "type")]
    pub kind: UrlCitationKind,
    pub start_index: usize,
    pub end_index: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub url: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub(super) enum Annotation {
    UrlCitation(UrlCitationAnnotation),
    /// Preserves other Responses API annotation variants (e.g. `file_citation`,
    /// `container_file_citation`, `file_path`, or provider-extended citations)
    /// verbatim for replay without aborting streaming turns.
    Other(serde_json::Map<String, Value>),
}

impl Annotation {
    pub fn valid(&self) -> bool {
        match self {
            Self::UrlCitation(citation) => citation.start_index <= citation.end_index,
            Self::Other(map) => {
                let has_kind = map
                    .get("type")
                    .and_then(Value::as_str)
                    .is_some_and(|kind| !kind.is_empty());
                if !has_kind {
                    return false;
                }
                match (
                    map.get("start_index").and_then(Value::as_u64),
                    map.get("end_index").and_then(Value::as_u64),
                ) {
                    (Some(start), Some(end)) => start <= end,
                    _ => true,
                }
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Content {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refusal: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub annotations: Vec<Annotation>,
}

impl Content {
    pub fn text(&self) -> Result<&str, ()> {
        if (!self.annotations.is_empty() && self.kind != "output_text")
            || self
                .annotations
                .iter()
                .any(|annotation| !annotation.valid())
        {
            return Err(());
        }
        match self.kind.as_str() {
            "output_text" | "reasoning_text" | "summary_text" if self.refusal.is_none() => {
                self.text.as_deref().ok_or(())
            }
            "refusal" if self.text.is_none() => self.refusal.as_deref().ok_or(()),
            _ => Err(()),
        }
    }
}

pub(super) fn valid_id(value: &str) -> bool {
    !value.is_empty() && !value.chars().any(char::is_control)
}

pub(super) fn validate_web_search_structure(item: &Item) -> Result<(), ()> {
    if item.kind != "web_search_call" || !valid_id(&item.id) {
        return Err(());
    }
    Ok(())
}

pub(super) fn validate_web_search(item: &Item) -> Result<(), ()> {
    if !matches!(
        item.status.as_deref(),
        Some("completed" | "failed" | "incomplete")
    ) {
        return Err(());
    }
    validate_web_search_structure(item)
}

pub(super) fn valid_phase(value: Option<&str>) -> bool {
    matches!(value, None | Some("commentary" | "final_answer"))
}

pub(super) fn validate_reasoning(item: &Item) -> Result<(), ()> {
    if item.status.as_deref().is_some_and(|s| s != "completed") {
        return Err(());
    }
    validate_reasoning_structure(item)
}

pub(super) fn validate_reasoning_structure(item: &Item) -> Result<(), ()> {
    if item.kind != "reasoning"
        || !valid_id(&item.id)
        || item
            .encrypted_content
            .as_deref()
            .is_some_and(|s| s.is_empty())
    {
        return Err(());
    }
    for (parts, kind) in [
        (&item.summary, "summary_text"),
        (&item.content, "reasoning_text"),
    ] {
        if let Some(parts) = parts {
            for part in parts {
                if part.kind != kind {
                    return Err(());
                }
                part.text()?;
            }
        }
    }
    Ok(())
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
