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
pub(super) struct Chunk {
    pub request_id: Option<Value>,
    #[serde(default)]
    pub error: Option<Value>,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub choices: Vec<Choice>,
    #[serde(default)]
    pub usage: Option<ProviderUsage>,
}

#[derive(Deserialize)]
pub(super) struct ErrorEnvelope {
    pub request_id: Option<Value>,
    #[serde(default)]
    pub error: Option<Value>,
    // These fields are irrelevant to a rejection, but repeated envelope fields
    // are still malformed. Their nested normal-response types are not decoded.
    #[serde(default, rename = "id")]
    pub _id: Option<IgnoredAny>,
    #[serde(default, rename = "choices")]
    pub _choices: Option<IgnoredAny>,
    #[serde(default, rename = "usage")]
    pub _usage: Option<IgnoredAny>,
}

#[derive(Deserialize)]
pub(super) struct Choice {
    pub index: u32,
    #[serde(default, deserialize_with = "null_as_default")]
    pub delta: Delta,
    #[serde(default)]
    pub finish_reason: Option<String>,
}

#[derive(Default, Deserialize)]
pub(super) struct Delta {
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default)]
    pub reasoning_content: Option<String>,
    #[serde(default)]
    pub reasoning: Option<String>,
    #[serde(default)]
    pub refusal: Option<String>,
    #[serde(default)]
    pub tool_calls: Option<Vec<ToolDelta>>,
}

#[derive(Deserialize)]
pub(super) struct ToolDelta {
    pub index: u32,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(rename = "type", default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub function: Option<FunctionDelta>,
}

#[derive(Default, Deserialize)]
pub(super) struct FunctionDelta {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub arguments: Option<String>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct ProviderUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prompt_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    completion_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    total_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prompt_tokens_details: Option<PromptDetails>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    completion_tokens_details: Option<CompletionDetails>,
}

#[derive(Deserialize, Serialize)]
struct PromptDetails {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cached_tokens: Option<u64>,
}

#[derive(Deserialize, Serialize)]
struct CompletionDetails {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reasoning_tokens: Option<u64>,
}

impl ProviderUsage {
    pub(super) fn runtime(self) -> Result<Usage, ()> {
        let cached = self
            .prompt_tokens_details
            .and_then(|details| details.cached_tokens);
        let reasoning = self
            .completion_tokens_details
            .and_then(|details| details.reasoning_tokens);
        // OpenAI totals include cached/reasoning tokens. Runtime's categories
        // are disjoint. Missing details stay unknown, never an invented zero.
        let input = match (self.prompt_tokens, cached) {
            (Some(total), Some(cached)) => Some(total.checked_sub(cached).ok_or(())?),
            _ => None,
        };
        let output = match (self.completion_tokens, reasoning) {
            (Some(total), Some(reasoning)) => Some(total.checked_sub(reasoning).ok_or(())?),
            _ => None,
        };
        if let (Some(input), Some(output), Some(total)) = (
            self.prompt_tokens,
            self.completion_tokens,
            self.total_tokens,
        ) && input.checked_add(output) != Some(total)
        {
            return Err(());
        }
        Ok(Usage::from_optional(input, output, reasoning)
            .with_cache_read_tokens(cached)
            .with_provider_total_tokens(self.total_tokens)
            .with_provider_token_parts(self.prompt_tokens, self.completion_tokens))
    }
}
