use serde::{Deserialize, Serialize};

/// Non-secret accounting attribution supplied by the bound model resource.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelUsageSource {
    pub provider: String,
    pub credential: ModelCredentialSource,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(tag = "kind", content = "name", rename_all = "snake_case")]
pub enum ModelCredentialSource {
    Environment(String),
    Inline,
    External,
    /// Non-secret external harness profile identifier (e.g., `"default"`, `"account2"`).
    Profile(String),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Usage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reasoning_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cache_read_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cache_write_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider_total_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider_input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider_output_tokens: Option<u64>,
}

impl Usage {
    pub const fn new(input_tokens: u64, output_tokens: u64, reasoning_tokens: u64) -> Self {
        Self::from_optional(
            Some(input_tokens),
            Some(output_tokens),
            Some(reasoning_tokens),
        )
    }

    pub const fn from_optional(
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
        reasoning_tokens: Option<u64>,
    ) -> Self {
        Self {
            input_tokens,
            output_tokens,
            reasoning_tokens,
            cache_read_tokens: None,
            cache_write_tokens: None,
            provider_total_tokens: None,
            provider_input_tokens: None,
            provider_output_tokens: None,
        }
    }

    pub const fn with_cache_read_tokens(mut self, value: Option<u64>) -> Self {
        self.cache_read_tokens = value;
        self
    }

    pub const fn with_cache_write_tokens(mut self, value: Option<u64>) -> Self {
        self.cache_write_tokens = value;
        self
    }

    pub const fn with_provider_total_tokens(mut self, value: Option<u64>) -> Self {
        self.provider_total_tokens = value;
        self
    }

    /// Record gross provider counts before subtracting cache and reasoning splits.
    pub const fn with_provider_token_parts(
        mut self,
        input: Option<u64>,
        output: Option<u64>,
    ) -> Self {
        self.provider_input_tokens = input;
        self.provider_output_tokens = output;
        self
    }

    pub const fn input_tokens(&self) -> Option<u64> {
        self.input_tokens
    }

    pub const fn output_tokens(&self) -> Option<u64> {
        self.output_tokens
    }

    pub const fn reasoning_tokens(&self) -> Option<u64> {
        self.reasoning_tokens
    }

    pub const fn cache_read_tokens(&self) -> Option<u64> {
        self.cache_read_tokens
    }

    pub const fn cache_write_tokens(&self) -> Option<u64> {
        self.cache_write_tokens
    }

    pub const fn provider_total_tokens(&self) -> Option<u64> {
        self.provider_total_tokens
    }

    /// Full reported prompt size, including cache reads and writes.
    pub const fn provider_input_tokens(&self) -> Option<u64> {
        self.provider_input_tokens
    }

    /// Full reported generated count, including reasoning.
    pub const fn provider_output_tokens(&self) -> Option<u64> {
        self.provider_output_tokens
    }

    /// Gross prompt tokens: explicit `provider_input_tokens` if recorded, otherwise
    /// `input_tokens + cache_read_tokens.unwrap_or(0) + cache_write_tokens.unwrap_or(0)`.
    pub const fn prompt_tokens(&self) -> Option<u64> {
        if let Some(tokens) = self.provider_input_tokens {
            return Some(tokens);
        }
        let Some(input) = self.input_tokens else {
            return None;
        };
        let cache_read = match self.cache_read_tokens {
            Some(value) => value,
            None => 0,
        };
        let cache_write = match self.cache_write_tokens {
            Some(value) => value,
            None => 0,
        };
        let Some(sum) = input.checked_add(cache_read) else {
            return None;
        };
        sum.checked_add(cache_write)
    }

    /// Gross generated tokens: explicit `provider_output_tokens` if recorded,
    /// otherwise `output_tokens + reasoning_tokens.unwrap_or(0)`.
    pub const fn generated_tokens(&self) -> Option<u64> {
        if let Some(tokens) = self.provider_output_tokens {
            return Some(tokens);
        }
        let Some(output) = self.output_tokens else {
            return None;
        };
        let reasoning = match self.reasoning_tokens {
            Some(value) => value,
            None => 0,
        };
        output.checked_add(reasoning)
    }

    /// Sums only when all three core token counts are reported and the sum fits.
    pub const fn total_tokens(&self) -> Option<u64> {
        let (Some(input), Some(output), Some(reasoning)) =
            (self.input_tokens, self.output_tokens, self.reasoning_tokens)
        else {
            return None;
        };
        let Some(total) = input.checked_add(output) else {
            return None;
        };
        total.checked_add(reasoning)
    }
}

/// Wall-clock latency facts for the winning model attempt.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelTiming {
    /// Milliseconds from final attempt start until the first streamed output delta.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_token_ms: Option<u64>,
    /// Total milliseconds from final attempt start until response completion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gross_tokens_roundtrip_and_compute_prompt_and_generated_totals() {
        let usage = Usage::from_optional(Some(100), Some(40), Some(15))
            .with_cache_read_tokens(Some(25))
            .with_cache_write_tokens(Some(10))
            .with_provider_token_parts(Some(200), Some(60));
        let encoded = serde_json::to_string(&usage).unwrap();
        let decoded: Usage = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, usage);
        assert_eq!(decoded.prompt_tokens(), Some(200));
        assert_eq!(decoded.generated_tokens(), Some(60));

        let computed = Usage::from_optional(Some(100), Some(40), Some(15))
            .with_cache_read_tokens(Some(25))
            .with_cache_write_tokens(Some(10));
        assert_eq!(computed.prompt_tokens(), Some(135));
        assert_eq!(computed.generated_tokens(), Some(55));
        assert_eq!(Usage::default().prompt_tokens(), None);
        assert_eq!(Usage::default().generated_tokens(), None);
    }
}
