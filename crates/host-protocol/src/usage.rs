//! Canonical wire DTOs for `usage.query` and `usage.quota`.
//!
//! Security boundary: attribution identifies a model's credential source name
//! (if known), never any credential value.

use serde::{Deserialize, Serialize};

use crate::{AgentId, AgentSource, ExternalAgentConfig, SessionId, SessionRef};

fn default_true() -> bool {
    true
}

/// Time window filter for `usage.query`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageRangeKind {
    Days7,
    Days30,
    Days90,
    Year1,
    #[default]
    AllTime,
}

impl UsageRangeKind {
    pub const fn window_days(self) -> Option<i64> {
        match self {
            Self::Days7 => Some(7),
            Self::Days30 => Some(30),
            Self::Days90 => Some(90),
            Self::Year1 => Some(365),
            Self::AllTime => None,
        }
    }
}

/// Parameters for the read-only `usage.query` Host operation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageQueryRequest {
    #[serde(default)]
    pub range: UsageRangeKind,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub key_profile: Option<String>,
    #[serde(default = "default_true")]
    pub include_delegated: bool,
    /// Client local timezone offset in minutes east of UTC (e.g. `+480` for UTC+8).
    #[serde(default)]
    pub tz_offset_minutes: i32,
    /// Optional `YYYY-MM-DD` date drilldown filter applied to `top_sessions`.
    #[serde(default)]
    pub date: Option<String>,
    #[serde(default)]
    pub top_sessions_limit: Option<usize>,
    /// Optional root session filter; matches the root session plus any delegated descendants.
    #[serde(default)]
    pub root_session: Option<SessionRef>,
    /// Optional exact single-session filter (matches live, persistent, or reclaimed ephemeral).
    #[serde(default)]
    pub session: Option<SessionRef>,
}

impl UsageQueryRequest {
    pub fn includes_session(
        &self,
        agent_id: &AgentId,
        session_id: &SessionId,
        delegated_by: Option<&SessionRef>,
        delegation_root: Option<&SessionRef>,
        is_delegated: bool,
    ) -> bool {
        if let Some(target) = &self.session {
            return agent_id == &target.agent_id && session_id == &target.session_id;
        }
        if let Some(root) = &self.root_session {
            let is_root = agent_id == &root.agent_id && session_id == &root.session_id;
            return is_root
                || (self.include_delegated
                    && (delegation_root == Some(root) || delegated_by == Some(root)));
        }
        self.include_delegated || !is_delegated
    }
}

impl Default for UsageQueryRequest {
    fn default() -> Self {
        Self {
            range: UsageRangeKind::AllTime,
            model: None,
            key_profile: None,
            include_delegated: true,
            tz_offset_minutes: 0,
            date: None,
            top_sessions_limit: None,
            root_session: None,
            session: None,
        }
    }
}

/// Whether a shown amount is only a known subtotal or has no reported value.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageTotalCoverage {
    Partial,
    Unknown,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct UsageAmount {
    pub total: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_coverage: Option<UsageTotalCoverage>,
}

impl UsageAmount {
    pub const fn subtotal(total: Option<u64>) -> Self {
        Self {
            total,
            total_coverage: Some(if total.is_some() {
                UsageTotalCoverage::Partial
            } else {
                UsageTotalCoverage::Unknown
            }),
        }
    }

    pub fn add(&mut self, amount: Self) {
        if let Some(rhs) = amount.total {
            self.total = Some(self.total.unwrap_or(0).saturating_add(rhs));
        }
        if self.total_coverage.is_some() || amount.total_coverage.is_some() {
            self.total_coverage = Self::subtotal(self.total).total_coverage;
        }
    }

    pub fn reported(self) -> Option<Self> {
        (self.total.is_some() || self.total_coverage.is_some()).then_some(self)
    }
}

/// Aggregated token & cache totals.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageTokenTotals {
    pub total: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_coverage: Option<UsageTotalCoverage>,
    pub input: Option<u64>,
    pub output: Option<u64>,
    /// Full generation count, including reasoning, if all relevant values are known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated_output: Option<u64>,
    pub reasoning: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
    pub cache_hit_pct: Option<f64>,
}

/// Aggregated rate and latency metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageRateTotals {
    pub active_rpm: Option<f64>,
    /// Largest request count in a natural minute across the selected data.
    pub peak_rpm: Option<u64>,
    pub active_tpm: Option<f64>,
    /// Largest token count in a natural minute across the selected data.
    pub peak_tpm: Option<u64>,
    pub avg_ttft_ms: Option<f64>,
    pub speed_tok_s: Option<f64>,
}

/// One local calendar day bucket powering both the heatmap and daily stacked bars.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DailyUsageRow {
    pub date: String,
    pub input: u64,
    pub output: u64,
    pub reasoning: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub total: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_coverage: Option<UsageTotalCoverage>,
    pub requests: u64,
    pub sessions: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub top_model: Option<String>,
}

/// Per-model usage breakdown row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelUsageRow {
    pub model: String,
    pub requests: u64,
    pub input: u64,
    pub output: u64,
    pub reasoning: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub total: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_coverage: Option<UsageTotalCoverage>,
    pub cache_hit_pct: Option<f64>,
    pub sessions: u64,
}

/// Per-key/provider profile usage breakdown row (env var name only, never secrets).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyUsageRow {
    pub key_profile: String,
    pub provider: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key_env: Option<String>,
    pub requests: u64,
    pub total: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_coverage: Option<UsageTotalCoverage>,
    pub models: Vec<String>,
    pub sessions: u64,
    pub last_used_ms: i64,
}

/// Per-tool call & success breakdown row.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolUsageRow {
    pub name: String,
    pub calls: u64,
    pub ok: u64,
}

/// Aggregated message-role counts across matched sessions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageMessageTotals {
    pub user: u64,
    pub assistant: u64,
    pub tool: u64,
    pub err: u64,
}

/// One row in `top_sessions`, ready for direct navigation in TUI and Web.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionUsageRow {
    pub agent_id: AgentId,
    pub session_id: SessionId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preview: Option<String>,
    pub model: String,
    pub is_delegated: bool,
    pub delegated_tasks: u64,
    pub requests: u64,
    pub total: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_coverage: Option<UsageTotalCoverage>,
    pub cache_hit_pct: Option<f64>,
    pub last_activity_ms: i64,
    pub ephemeral: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegated_by: Option<SessionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_root: Option<SessionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_name: Option<String>,
}

/// Parameters for the read-only on-demand `usage.quota` Host operation.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UsageQuotaRequest {
    /// Bypass the short Host-side TTL cache and re-probe configured profiles.
    #[serde(default)]
    pub force: bool,
    /// Optional profile name filter (e.g., `"default"`, `"account2"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
}

/// Probe status for a single external agent profile.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaStatus {
    Ok,
    Unavailable,
    Error,
}

/// One quota window bucket (e.g., 5-hour or weekly remaining fraction).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QuotaBucketRow {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<String>,
    /// Remaining quota percentage in `[0.0, 100.0]`.
    pub remaining_pct: f64,
    /// RFC3339 UTC timestamp when this quota bucket resets, if active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<String>,
}

/// Logical model group sharing a set of quota buckets.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QuotaGroupRow {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub buckets: Vec<QuotaBucketRow>,
}

/// Quota snapshot for one deduplicated external agent profile.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QuotaProfileRow {
    pub source: AgentSource,
    pub profile: String,
    #[serde(default)]
    pub agents: Vec<String>,
    pub status: QuotaStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checked_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default)]
    pub groups: Vec<QuotaGroupRow>,
}

/// Structured snapshot returned by `usage.quota`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageQuotaResult {
    #[serde(default)]
    pub profiles: Vec<QuotaProfileRow>,
}

/// Non-secret agent/profile target passed by Host to `ResourceResolver::query_quota`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuotaAgentTarget {
    pub agent_name: String,
    pub source: AgentSource,
    pub external_agent: Option<ExternalAgentConfig>,
}

/// Full structured snapshot returned by `usage.query`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageQueryResult {
    pub tokens: UsageTokenTotals,
    pub rates: UsageRateTotals,
    pub sessions_total: u64,
    pub main_sessions: u64,
    pub delegated_sessions: u64,
    /// Ordinary complete model responses, excluding partials and utility calls.
    pub requests_total: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_usage: Option<UsageAmount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_usage: Option<UsageAmount>,
    pub active_days: u64,
    pub current_streak: u64,
    pub longest_streak: u64,
    pub peak_day_tokens: u64,
    pub daily: Vec<DailyUsageRow>,
    pub today_date: String,
    pub today_label: String,
    pub now_hour: u8,
    pub hourly_tokens: [u64; 24],
    pub today_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub today_total_coverage: Option<UsageTotalCoverage>,
    pub by_model: Vec<ModelUsageRow>,
    pub by_key: Vec<KeyUsageRow>,
    pub top_sessions: Vec<SessionUsageRow>,
    pub available_models: Vec<String>,
    pub available_keys: Vec<String>,
    #[serde(default)]
    pub messages: UsageMessageTotals,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub by_tool: Vec<ToolUsageRow>,
}
