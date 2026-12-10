//! Hourly model and tool rollup buckets plus exact token-coverage accumulators.

use minicore_host_protocol::usage::UsageAmount;
use minicore_host_runtime::model::{ModelCredentialSource, ModelTiming, ModelUsageSource, Usage};
use serde::{Deserialize, Serialize};

use super::calendar::{MINUTE_MS, bucket_hour_ms};

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum UsageKind {
    #[default]
    Response,
    Partial,
    Compaction,
}

impl UsageKind {
    pub(crate) fn is_response(self) -> bool {
        self == Self::Response
    }

    fn is_default(&self) -> bool {
        *self == Self::Response
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub(crate) struct ModelRollupKey {
    pub bucket_hour_ms: i64,
    pub model: String,
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential: Option<ModelCredentialSource>,
    #[serde(default, skip_serializing_if = "UsageKind::is_default")]
    pub kind: UsageKind,
}

impl ModelRollupKey {
    pub(crate) fn from_source(
        bucket_hour_ms: i64,
        model: String,
        source: Option<&ModelUsageSource>,
        kind: UsageKind,
    ) -> Self {
        Self {
            bucket_hour_ms,
            model,
            provider: source.map_or_else(|| "unknown".to_owned(), |s| s.provider.clone()),
            credential: source.map(|s| s.credential.clone()),
            kind,
        }
    }

    pub(crate) fn api_key_env(&self) -> Option<&str> {
        match self.credential.as_ref() {
            Some(ModelCredentialSource::Environment(name)) => Some(name),
            _ => None,
        }
    }

    pub(crate) fn has_single_request_timing(&self) -> bool {
        !matches!(self.credential, Some(ModelCredentialSource::Profile(_)))
    }

    pub(crate) fn key_profile(&self) -> String {
        let label = match self.credential.as_ref() {
            Some(ModelCredentialSource::Environment(name)) => name.as_str(),
            Some(ModelCredentialSource::Inline) => "(inline)",
            Some(ModelCredentialSource::External) => "(external)",
            Some(ModelCredentialSource::Profile(name)) => name.as_str(),
            None => "(unknown)",
        };
        format!("{} · {label}", self.provider)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct ModelRollupStats {
    pub requests: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub succeeded: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub failed: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub total_tokens: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_total: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub incomplete_total: bool,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub input_tokens: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_input: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub incomplete_input: bool,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub output_tokens: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_output: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub incomplete_output: bool,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub generated_tokens: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_generated: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub incomplete_generated: bool,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub reasoning_tokens: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_reasoning: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub incomplete_reasoning: bool,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub cache_read_tokens: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_cache_read: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub incomplete_cache_read: bool,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub cache_write_tokens: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_cache_write: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub incomplete_cache_write: bool,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub cache_prompt_tokens: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub cache_hit_read_tokens: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub incomplete_cache_hit: bool,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub total_duration_ms: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub duration_samples: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub total_ttft_ms: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub ttft_samples: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub speed_tokens: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub speed_ms: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub active_minutes_mask: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub peak_minute_requests: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub peak_minute_tokens: u64,
    pub last_used_ms: i64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct MinuteTracker {
    minute_idx: Option<i64>,
    requests: u64,
    tokens: u64,
}

impl MinuteTracker {
    pub(crate) fn record(&mut self, minute_idx: i64, tokens: u64) -> (u64, u64) {
        if self.minute_idx == Some(minute_idx) {
            self.requests = self.requests.saturating_add(1);
            self.tokens = self.tokens.saturating_add(tokens);
        } else {
            self.minute_idx = Some(minute_idx);
            self.requests = 1;
            self.tokens = tokens;
        }
        (self.requests, self.tokens)
    }
}

fn usage_parts(usage: &Usage) -> [Option<u64>; 8] {
    [
        usage.provider_total_tokens(),
        usage.provider_input_tokens(),
        usage.provider_output_tokens(),
        usage.input_tokens(),
        usage.output_tokens(),
        usage.reasoning_tokens(),
        usage.cache_read_tokens(),
        usage.cache_write_tokens(),
    ]
}

pub(crate) fn has_reported_usage(usage: &Usage) -> bool {
    usage_parts(usage).into_iter().any(|v| v.is_some())
}

pub(crate) fn is_zero_placeholder(usage: &Usage) -> bool {
    usage_parts(usage).into_iter().all(|v| v == Some(0))
}

fn sum_optional<const N: usize>(values: [Option<u64>; N]) -> Option<u64> {
    values.into_iter().flatten().reduce(u64::saturating_add)
}

fn usage_amount(usage: &Usage) -> UsageAmount {
    let prompt = usage.prompt_tokens();
    let generated = usage.generated_tokens();
    if let Some(total) = usage
        .provider_total_tokens()
        .or_else(|| prompt?.checked_add(generated?))
    {
        return UsageAmount {
            total: Some(total),
            total_coverage: None,
        };
    }
    UsageAmount::subtotal(sum_optional([
        prompt.or_else(|| {
            sum_optional([
                usage.input_tokens(),
                usage.cache_read_tokens(),
                usage.cache_write_tokens(),
            ])
        }),
        generated.or_else(|| sum_optional([usage.output_tokens(), usage.reasoning_tokens()])),
    ]))
}

impl ModelRollupStats {
    pub(crate) fn record(
        &mut self,
        recorded_at_ms: i64,
        kind: UsageKind,
        usage: Usage,
        timing: Option<ModelTiming>,
        single_request_timing: bool,
        minute_tracker: &mut MinuteTracker,
    ) {
        let is_response = kind.is_response();
        self.requests = self.requests.saturating_add(1);
        match kind {
            UsageKind::Response | UsageKind::Compaction => {
                self.succeeded = self.succeeded.saturating_add(1);
            }
            UsageKind::Partial => self.failed = self.failed.saturating_add(1),
        }
        self.last_used_ms = self.last_used_ms.max(recorded_at_ms);

        let amount = usage_amount(&usage);
        if let Some(total) = amount.total {
            self.has_total = true;
            self.total_tokens = self.total_tokens.saturating_add(total);
        }
        if amount.total_coverage.is_some() || amount.total.is_none() {
            self.incomplete_total = true;
        }

        let prompt = usage.prompt_tokens();
        let generated = usage.generated_tokens();
        self.record_breakdowns(&usage, generated, is_response);

        match (prompt, usage.cache_read_tokens()) {
            (Some(p), Some(read)) if read <= p => {
                self.cache_prompt_tokens = self.cache_prompt_tokens.saturating_add(p);
                self.cache_hit_read_tokens = self.cache_hit_read_tokens.saturating_add(read);
            }
            _ if is_response => self.incomplete_cache_hit = true,
            _ => {}
        }

        if is_response {
            let minute_in_hour =
                ((recorded_at_ms - bucket_hour_ms(recorded_at_ms)) / MINUTE_MS).clamp(0, 59);
            self.active_minutes_mask |= 1u64 << (minute_in_hour as u32);
            let (cur_reqs, cur_toks) = minute_tracker.record(
                recorded_at_ms.div_euclid(MINUTE_MS),
                amount.total.unwrap_or(0),
            );
            self.peak_minute_requests = self.peak_minute_requests.max(cur_reqs);
            self.peak_minute_tokens = self.peak_minute_tokens.max(cur_toks);
            if single_request_timing {
                self.record_timing(timing, generated);
            }
        }
    }

    fn record_breakdowns(&mut self, u: &Usage, generated: Option<u64>, r: bool) {
        if let Some(v) = u.input_tokens() {
            self.has_input = true;
            self.input_tokens = self.input_tokens.saturating_add(v);
        } else if r {
            self.incomplete_input = true;
        }
        if let Some(v) = u.output_tokens() {
            self.has_output = true;
            self.output_tokens = self.output_tokens.saturating_add(v);
        } else if r {
            self.incomplete_output = true;
        }
        if let Some(v) = generated {
            self.has_generated = true;
            self.generated_tokens = self.generated_tokens.saturating_add(v);
        } else if r {
            self.incomplete_generated = true;
        }
        if let Some(v) = u.reasoning_tokens() {
            self.has_reasoning = true;
            self.reasoning_tokens = self.reasoning_tokens.saturating_add(v);
        } else if r {
            self.incomplete_reasoning = true;
        }
        if let Some(v) = u.cache_read_tokens() {
            self.has_cache_read = true;
            self.cache_read_tokens = self.cache_read_tokens.saturating_add(v);
        } else if r {
            self.incomplete_cache_read = true;
        }
        if let Some(v) = u.cache_write_tokens() {
            self.has_cache_write = true;
            self.cache_write_tokens = self.cache_write_tokens.saturating_add(v);
        } else if r {
            self.incomplete_cache_write = true;
        }
    }

    fn record_timing(&mut self, timing: Option<ModelTiming>, generated: Option<u64>) {
        if let Some(ttft) = timing.and_then(|t| t.first_token_ms) {
            self.total_ttft_ms = self.total_ttft_ms.saturating_add(ttft);
            self.ttft_samples = self.ttft_samples.saturating_add(1);
        }
        if let Some(dur) = timing.and_then(|t| t.duration_ms) {
            self.total_duration_ms = self.total_duration_ms.saturating_add(dur);
            self.duration_samples = self.duration_samples.saturating_add(1);
            if let Some(out) = generated
                && out >= 10
                && let Some(ft) = timing.and_then(|t| t.first_token_ms)
                && let Some(gen_ms) = dur.checked_sub(ft)
                && gen_ms > 0
            {
                self.speed_tokens = self.speed_tokens.saturating_add(out);
                self.speed_ms = self.speed_ms.saturating_add(gen_ms);
            }
        }
    }

    pub(crate) fn amount(&self) -> UsageAmount {
        if self.requests == 0 {
            return UsageAmount::default();
        }
        if self.has_total && !self.incomplete_total {
            UsageAmount {
                total: Some(self.total_tokens),
                total_coverage: None,
            }
        } else {
            UsageAmount::subtotal(self.has_total.then_some(self.total_tokens))
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub(crate) struct ToolRollupKey {
    pub bucket_hour_ms: i64,
    pub tool_name: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct ToolRollupStats {
    pub calls: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub succeeded: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub failed: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub total_duration_ms: u64,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ReportedSum {
    total: Option<u64>,
    incomplete: bool,
}

impl ReportedSum {
    pub(crate) fn add_bucket(&mut self, sum: u64, has: bool, incomplete: bool) {
        self.incomplete |= incomplete;
        if has {
            self.total = Some(self.total.unwrap_or(0).saturating_add(sum));
        }
    }

    pub(crate) fn complete(&self) -> Option<u64> {
        self.total.filter(|_| !self.incomplete)
    }
}

#[derive(Default)]
pub(crate) struct CacheReadRatio {
    prompt: u64,
    read: u64,
    incomplete: bool,
}

impl CacheReadRatio {
    pub(crate) fn add_bucket(&mut self, stats: &ModelRollupStats) {
        self.incomplete |= stats.incomplete_cache_hit;
        self.prompt = self.prompt.saturating_add(stats.cache_prompt_tokens);
        self.read = self.read.saturating_add(stats.cache_hit_read_tokens);
    }

    pub(crate) fn pct(&self) -> Option<f64> {
        (!self.incomplete && self.prompt > 0)
            .then(|| (self.read as f64 / self.prompt as f64) * 100.0)
    }
}
