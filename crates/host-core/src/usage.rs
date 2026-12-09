//! Native Host cross-session usage aggregation, incremental derived index
//! (`usage/index.json`) and durable retained-session ledger
//! (`usage/ephemeral.jsonl`).
//!
//! Security boundary: attribution identifies the model's actual credential
//! source (if known), never its credential value.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use minicore_host_protocol::{AgentId, SessionId, SessionRef, TurnOutcome};
use minicore_host_runtime::HistoryItem;
use minicore_host_runtime::model::{ModelCredentialSource, ModelTiming, ModelUsageSource, Usage};
use minicore_host_runtime::tools::ToolResultOutcome;
use serde::{Deserialize, Serialize};

use minicore_host_storage::{HistoryEntry, HistoryRecord, ProviderTokenParts};

const INDEX_SCHEMA_VERSION: u32 = 3;
const DEFAULT_TOP_SESSIONS_LIMIT: usize = 50;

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
    fn window_days(self) -> Option<i64> {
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
    pub(crate) fn includes_session(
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
    fn subtotal(total: Option<u64>) -> Self {
        Self {
            total,
            total_coverage: Some(if total.is_some() {
                UsageTotalCoverage::Partial
            } else {
                UsageTotalCoverage::Unknown
            }),
        }
    }

    fn add(&mut self, amount: Self) {
        add_opt(&mut self.total, amount.total);
        if self.total_coverage.is_some() || amount.total_coverage.is_some() {
            self.total_coverage = Self::subtotal(self.total).total_coverage;
        }
    }

    fn reported(self) -> Option<Self> {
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

/// Aggregated rate, latency and success metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageRateTotals {
    pub active_rpm: Option<f64>,
    pub peak_rpm: Option<u64>,
    pub active_tpm: Option<f64>,
    pub peak_tpm: Option<u64>,
    pub success_pct: Option<f64>,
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

/// Probe status for a single external harness profile.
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

/// Quota snapshot for one deduplicated external harness profile.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QuotaProfileRow {
    pub source: minicore_host_protocol::AgentSource,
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
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QuotaAgentTarget {
    pub agent_name: String,
    pub source: minicore_host_protocol::AgentSource,
    pub harness: Option<minicore_host_protocol::HarnessConfig>,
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

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum UsageKind {
    #[default]
    Response,
    Partial,
    Compaction,
}
impl UsageKind {
    fn is_response(&self) -> bool {
        *self == Self::Response
    }
}

/// Compact per-request numeric record stored in the index and retained ledger.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredUsageRequest {
    pub position: u64,
    pub recorded_at_ms: i64,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source: Option<ModelUsageSource>,
    #[serde(default, skip_serializing_if = "UsageKind::is_response")]
    kind: UsageKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider_tokens: Option<ProviderTokenParts>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider_total: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_token_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

impl StoredUsageRequest {
    fn from_native(
        record: &HistoryRecord,
        model: Option<&str>,
        kind: UsageKind,
        usage: Option<Usage>,
        provider_tokens: Option<ProviderTokenParts>,
        timing: Option<ModelTiming>,
    ) -> Self {
        let usage = usage.unwrap_or_default();
        Self {
            position: record.position,
            recorded_at_ms: record.recorded_at.unix_milliseconds(),
            model: model.unwrap_or("unknown").to_owned(),
            source: record.usage_source.clone(),
            kind,
            provider_tokens,
            provider_total: usage.provider_total_tokens(),
            input: usage.input_tokens(),
            output: usage.output_tokens(),
            reasoning: usage.reasoning_tokens(),
            cache_read: usage.cache_read_tokens(),
            cache_write: usage.cache_write_tokens(),
            first_token_ms: timing.and_then(|t| t.first_token_ms),
            duration_ms: timing.and_then(|t| t.duration_ms),
        }
    }

    fn has_reported_usage(&self) -> bool {
        self.provider_total.is_some()
            || self
                .provider_tokens
                .is_some_and(|parts| parts.input.is_some() || parts.output.is_some())
            || self.input.is_some()
            || self.output.is_some()
            || self.reasoning.is_some()
            || self.cache_read.is_some()
            || self.cache_write.is_some()
    }

    fn is_zero_placeholder(&self) -> bool {
        self.provider_total == Some(0)
            && self.provider_tokens
                == Some(ProviderTokenParts {
                    input: Some(0),
                    output: Some(0),
                })
            && self.input == Some(0)
            && self.output == Some(0)
            && self.reasoning == Some(0)
            && self.cache_read == Some(0)
            && self.cache_write == Some(0)
    }

    fn counts_in_usage(&self) -> bool {
        if self.is_zero_placeholder() {
            return false;
        }
        self.kind.is_response() || self.has_reported_usage()
    }

    fn prompt_tokens(&self) -> Option<u64> {
        self.provider_tokens
            .and_then(|parts| parts.input)
            .or_else(|| {
                self.input?
                    .checked_add(self.cache_read?)?
                    .checked_add(self.cache_write?)
            })
    }

    fn generated_tokens(&self) -> Option<u64> {
        self.provider_tokens
            .and_then(|parts| parts.output)
            .or_else(|| self.output?.checked_add(self.reasoning?))
    }

    fn amount(&self) -> UsageAmount {
        let prompt = self.prompt_tokens();
        let generated = self.generated_tokens();
        if let Some(total) = self
            .provider_total
            .or_else(|| prompt?.checked_add(generated?))
        {
            return UsageAmount {
                total: Some(total),
                total_coverage: None,
            };
        }
        // Gross counts replace the respective splits rather than being added
        // to them. The absence of coverage is not a reported zero.
        UsageAmount::subtotal(sum_optional([
            prompt.or_else(|| sum_optional([self.input, self.cache_read, self.cache_write])),
            generated.or_else(|| sum_optional([self.output, self.reasoning])),
        ]))
    }

    fn provider(&self) -> &str {
        self.source
            .as_ref()
            .map_or("unknown", |s| s.provider.as_str())
    }

    fn api_key_env(&self) -> Option<&str> {
        match self.source.as_ref().map(|s| &s.credential) {
            Some(ModelCredentialSource::Environment(name)) => Some(name),
            _ => None,
        }
    }

    fn has_single_request_timing(&self) -> bool {
        !matches!(
            self.source.as_ref().map(|s| &s.credential),
            Some(ModelCredentialSource::Profile(_))
        )
    }

    fn key_profile(&self) -> String {
        let label = match self.source.as_ref().map(|s| &s.credential) {
            Some(ModelCredentialSource::Environment(name)) => name,
            Some(ModelCredentialSource::Inline) => "(inline)",
            Some(ModelCredentialSource::External) => "(external)",
            Some(ModelCredentialSource::Profile(name)) => name,
            None => "(unknown)",
        };
        format!("{} · {label}", self.provider())
    }
}

#[derive(Default)]
struct ReportedSum {
    total: Option<u64>,
    incomplete: bool,
}
impl ReportedSum {
    /// Accumulates an optional metric. Ordinary responses enforce completeness
    /// so unreported components stay distinct from zero; partial/compaction
    /// records contribute any reported counts without poisoning ordinary totals.
    fn add(&mut self, amount: Option<u64>, require_complete: bool) {
        if require_complete {
            self.incomplete |= amount.is_none();
        }
        add_opt(&mut self.total, amount);
    }

    fn complete(&self) -> Option<u64> {
        self.total.filter(|_| !self.incomplete)
    }
}

#[derive(Default)]
struct CacheReadRatio {
    prompt: u64,
    read: u64,
    incomplete: bool,
}
impl CacheReadRatio {
    fn add(&mut self, r: &StoredUsageRequest) {
        match (r.prompt_tokens(), r.cache_read) {
            (Some(prompt), Some(read)) if read <= prompt => {
                self.prompt = self.prompt.saturating_add(prompt);
                self.read = self.read.saturating_add(read);
            }
            _ if r.kind.is_response() => self.incomplete = true,
            _ => {}
        }
    }

    fn pct(&self) -> Option<f64> {
        (!self.incomplete && self.prompt > 0)
            .then(|| (self.read as f64 / self.prompt as f64) * 100.0)
    }
}

/// Compact per-session numeric rollup retained in `usage/index.json` or `usage/ephemeral.jsonl`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct StoredSessionUsage {
    pub agent_id: AgentId,
    pub session_id: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<String>,
    pub default_model: String,
    pub is_delegated: bool,
    pub delegated_tasks: u64,
    pub ephemeral: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deleted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegated_by: Option<SessionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_root: Option<SessionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_name: Option<String>,
    pub last_activity_ms: i64,
    pub scanned_records: usize,
    #[serde(default)]
    pub messages: UsageMessageTotals,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tools: BTreeMap<String, (u64, u64)>,
    pub requests: Vec<StoredUsageRequest>,
}

impl StoredSessionUsage {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        agent_id: AgentId,
        session_id: SessionId,
        title: Option<String>,
        preview: Option<String>,
        default_model: String,
        is_delegated: bool,
        ephemeral: bool,
        last_activity_ms: i64,
    ) -> Self {
        Self {
            agent_id,
            session_id,
            title,
            preview,
            default_model,
            is_delegated,
            delegated_tasks: 0,
            ephemeral,
            deleted: false,
            delegated_by: None,
            delegation_root: None,
            member_name: None,
            last_activity_ms,
            scanned_records: 0,
            messages: UsageMessageTotals::default(),
            tools: BTreeMap::new(),
            requests: Vec::new(),
        }
    }

    // Retained usage is not a second source of human-readable Session data.
    fn clear_labels(&mut self) {
        self.title = None;
        self.preview = None;
        self.member_name = None;
    }

    pub(crate) fn ingest(&mut self, records: &[HistoryRecord]) {
        for record in records {
            self.delegated_tasks = self
                .delegated_tasks
                .saturating_add(record.delegations.len() as u64);
            match &record.entry {
                HistoryEntry::Input { .. } => self.messages.user += 1,
                HistoryEntry::Runtime {
                    item: HistoryItem::Assistant(response),
                    ..
                } => {
                    self.messages.assistant += 1;
                    self.requests.push(StoredUsageRequest::from_native(
                        record,
                        Some(response.model.as_str()),
                        UsageKind::Response,
                        Some(response.usage),
                        record.provider_tokens,
                        response.timing,
                    ));
                }
                HistoryEntry::Partial { partial, .. } => {
                    let req = StoredUsageRequest::from_native(
                        record,
                        record.usage_model.as_ref().map(|m| m.as_str()),
                        UsageKind::Partial,
                        partial.usage,
                        record.provider_tokens,
                        None,
                    );
                    if req.has_reported_usage() {
                        self.requests.push(req);
                    }
                }
                HistoryEntry::Runtime {
                    item: HistoryItem::ToolResult(result),
                    ..
                } => {
                    let stat = self
                        .tools
                        .entry(result.tool_name.as_str().to_owned())
                        .or_default();
                    stat.0 += 1;
                    if result.outcome == ToolResultOutcome::Success {
                        stat.1 += 1;
                    }
                    if result.outcome == ToolResultOutcome::Failed {
                        self.messages.err += 1;
                    } else {
                        self.messages.tool += 1;
                    }
                }
                HistoryEntry::TurnFinished {
                    outcome: TurnOutcome::Failed,
                    ..
                } => self.messages.err += 1,
                HistoryEntry::Compaction { .. } | HistoryEntry::UtilityUsage => {
                    self.requests.extend(
                        record
                            .utility_usage
                            .iter()
                            .map(|utility| {
                                StoredUsageRequest::from_native(
                                    record,
                                    record.usage_model.as_ref().map(|m| m.as_str()),
                                    UsageKind::Compaction,
                                    utility.usage,
                                    utility.provider_tokens,
                                    None,
                                )
                            })
                            .filter(StoredUsageRequest::has_reported_usage),
                    );
                }
                _ => {}
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
struct UsageIndexFile {
    schema_version: u32,
    sessions: BTreeMap<String, StoredSessionUsage>,
}

/// Host-owned incremental usage cache backed by `data_root/usage/index.json`
/// (derived cache, rebuildable) and `data_root/usage/ephemeral.jsonl` (durable
/// ledger for closed `memory` sessions and deleted sessions).
#[derive(Default)]
pub(crate) struct UsageLedger {
    loaded: bool,
    pub(crate) persistent: BTreeMap<String, StoredSessionUsage>,
    pub(crate) ephemeral: BTreeMap<String, StoredSessionUsage>,
}

impl UsageLedger {
    pub(crate) fn is_loaded(&self) -> bool {
        self.loaded
    }

    pub(crate) fn session_key(agent_id: &AgentId, session_id: &SessionId) -> String {
        format!("{agent_id}/{session_id}")
    }

    pub(crate) fn ensure_loaded(&mut self, data_root: Option<&Path>) -> std::io::Result<()> {
        if self.loaded {
            return Ok(());
        }
        let Some(root) = data_root else {
            self.loaded = true;
            return Ok(());
        };
        let dir = usage_dir(root);
        let index_path = dir.join("index.json");
        if let Ok(bytes) = fs::read(&index_path)
            && let Ok(parsed) = serde_json::from_slice::<UsageIndexFile>(&bytes)
            && parsed.schema_version == INDEX_SCHEMA_VERSION
        {
            self.persistent = parsed.sessions;
            self.persistent.retain(|_, entry| !entry.ephemeral);
        }
        let file = match fs::File::open(dir.join("ephemeral.jsonl")) {
            Ok(file) => Some(file),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        let mut retained = BTreeMap::new();
        if let Some(file) = file {
            let mut reader = BufReader::new(file);
            let mut line = Vec::new();
            let mut number = 0;
            while reader.read_until(b'\n', &mut line)? != 0 {
                number += 1;
                match serde_json::from_slice::<StoredSessionUsage>(&line) {
                    Ok(mut entry) => {
                        entry.clear_labels();
                        retained
                            .insert(Self::session_key(&entry.agent_id, &entry.session_id), entry);
                    }
                    // Only an unframed final append can be incomplete. A bad
                    // completed record is lost durable data, not an empty cache.
                    Err(error) if !line.ends_with(b"\n") && error.is_eof() => break,
                    Err(error) => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!(
                                "invalid retained usage record at line {number}, column {} ({:?})",
                                error.column(),
                                error.classify()
                            ),
                        ));
                    }
                }
                line.clear();
            }
        }
        self.ephemeral = retained;
        self.loaded = true;
        Ok(())
    }

    pub(crate) fn save_index(&self, data_root: Option<&Path>) -> std::io::Result<()> {
        let Some(root) = data_root else {
            return Ok(());
        };
        let dir = usage_dir(root);
        fs::create_dir_all(&dir)?;
        let payload = UsageIndexFile {
            schema_version: INDEX_SCHEMA_VERSION,
            sessions: self
                .persistent
                .iter()
                .filter(|(_, entry)| !entry.ephemeral)
                .map(|(key, entry)| (key.clone(), entry.clone()))
                .collect(),
        };
        let bytes = serde_json::to_vec(&payload)?;
        let tmp = dir.join("index.json.tmp");
        let target = dir.join("index.json");
        let mut file = fs::File::create(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(tmp, target)
    }

    pub(crate) fn record_retained(
        &mut self,
        data_root: Option<&Path>,
        entry: StoredSessionUsage,
    ) -> std::io::Result<()> {
        self.record_retained_with_retries(data_root, entry).0
    }

    pub(crate) fn record_retained_with_retries(
        &mut self,
        data_root: Option<&Path>,
        mut entry: StoredSessionUsage,
    ) -> (std::io::Result<()>, Vec<(u8, std::io::ErrorKind)>) {
        let mut retries = Vec::new();
        if let Err(error) = self.ensure_loaded(data_root) {
            return (Err(error), retries);
        }
        entry.clear_labels();
        let key = Self::session_key(&entry.agent_id, &entry.session_id);
        if self
            .ephemeral
            .get(&key)
            .is_some_and(|current| current.deleted)
        {
            return (Ok(()), retries);
        }
        if let Some(root) = data_root {
            let dir = usage_dir(root);
            let mut line = match serde_json::to_vec(&entry) {
                Ok(line) => line,
                Err(error) => return (Err(error.into()), retries),
            };
            line.push(b'\n');
            let append = || {
                fs::create_dir_all(&dir)?;
                let mut file = OpenOptions::new()
                    .create(true)
                    .read(true)
                    .write(true)
                    .truncate(false)
                    .open(dir.join("ephemeral.jsonl"))?;
                repair_unfinished_usage_append(&mut file)?;
                file.seek(SeekFrom::End(0))?;
                file.write_all(&line)?;
                file.sync_all()
            };
            let mut result = append();
            if !entry.deleted {
                // Only a frozen automatic snapshot is retried. An uncertain
                // sync can leave a valid row; the same Session key wins once.
                for attempt in 1u8..3u8 {
                    match &result {
                        Ok(()) => break,
                        Err(error) => retries.push((attempt, error.kind())),
                    }
                    result = append();
                }
            }
            if let Err(error) = result {
                return (Err(error), retries);
            }
        }
        self.ephemeral.insert(key, entry);
        (Ok(()), retries)
    }

    pub(crate) fn query(
        &self,
        request: &UsageQueryRequest,
        now_ms: i64,
        live: &BTreeSet<String>,
        transient: &HashMap<String, StoredSessionUsage>,
    ) -> UsageQueryResult {
        let mut all_sessions: Vec<&StoredSessionUsage> =
            Vec::with_capacity(live.len() + self.ephemeral.len());
        for key in live {
            if self.ephemeral.get(key).is_none_or(|entry| entry.deleted)
                && let Some(entry) = transient.get(key).or_else(|| self.persistent.get(key))
            {
                all_sessions.push(entry);
            }
        }
        all_sessions.extend(self.ephemeral.iter().filter_map(|(key, entry)| {
            // Deleted retention may be staged before actual deletion succeeds.
            (!entry.deleted || !live.contains(key)).then_some(entry)
        }));
        aggregate_usage(&all_sessions, request, now_ms)
    }
}

/// Preserve complete records; remove only the final unframed invalid append.
fn repair_unfinished_usage_append(file: &mut fs::File) -> std::io::Result<()> {
    let len = file.metadata()?.len();
    if len == 0 {
        return Ok(());
    }
    file.seek(SeekFrom::End(-1))?;
    let mut last = [0];
    file.read_exact(&mut last)?;
    if last[0] == b'\n' {
        return Ok(());
    }
    let mut end = len;
    let mut buffer = [0; 4096];
    let start = loop {
        let begin = end.saturating_sub(buffer.len() as u64);
        let count = (end - begin) as usize;
        file.seek(SeekFrom::Start(begin))?;
        file.read_exact(&mut buffer[..count])?;
        if let Some(index) = buffer[..count].iter().rposition(|byte| *byte == b'\n') {
            break begin + index as u64 + 1;
        }
        if begin == 0 {
            break 0;
        }
        end = begin;
    };
    file.seek(SeekFrom::Start(start))?;
    let mut tail = Vec::new();
    file.read_to_end(&mut tail)?;
    match serde_json::from_slice::<StoredSessionUsage>(&tail) {
        Ok(_) => file.write_all(b"\n"),
        Err(error) if error.is_eof() => file.set_len(start),
        Err(error) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "invalid retained usage tail at column {} ({:?})",
                error.column(),
                error.classify()
            ),
        )),
    }
}

fn usage_dir(data_root: &Path) -> PathBuf {
    data_root.join("usage")
}

pub(crate) fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn sum_optional<const N: usize>(values: [Option<u64>; N]) -> Option<u64> {
    let mut any = false;
    let mut acc = 0u64;
    for v in values.into_iter().flatten() {
        any = true;
        acc = acc.saturating_add(v);
    }
    any.then_some(acc)
}

fn add_opt(target: &mut Option<u64>, add: Option<u64>) {
    if let Some(v) = add {
        *target = Some(target.unwrap_or(0).saturating_add(v));
    }
}

/// Converts milliseconds since Unix epoch + client timezone offset minutes into
/// `(local_days_since_epoch, year, month 1..=12, day 1..=31, hour 0..=23)`.
fn local_parts(ts_ms: i64, tz_offset_minutes: i32) -> (i64, i32, u8, u8, u8) {
    let offset_ms = i64::from(tz_offset_minutes.clamp(-840, 840)) * 60_000;
    let local_ms = ts_ms.saturating_add(offset_ms);
    let local_secs = local_ms.div_euclid(1_000);
    let days = local_secs.div_euclid(86_400);
    let sec_of_day = local_secs.rem_euclid(86_400);
    let hour = (sec_of_day / 3_600) as u8;
    let (y, m, d) = civil_from_days(days);
    (days, y, m, d, hour)
}

/// Howard Hinnant's exact civil-from-days algorithm (days since 1970-01-01).
fn civil_from_days(days: i64) -> (i32, u8, u8) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (year as i32, m as u8, d as u8)
}

fn format_date(y: i32, m: u8, d: u8) -> String {
    format!("{y:04}-{m:02}-{d:02}")
}

fn month_abbr(m: u8) -> &'static str {
    match m {
        1 => "Jan",
        2 => "Feb",
        3 => "Mar",
        4 => "Apr",
        5 => "May",
        6 => "Jun",
        7 => "Jul",
        8 => "Aug",
        9 => "Sep",
        10 => "Oct",
        11 => "Nov",
        _ => "Dec",
    }
}

pub(crate) fn aggregate_usage(
    sessions: &[&StoredSessionUsage],
    request: &UsageQueryRequest,
    now_ms: i64,
) -> UsageQueryResult {
    let (today_days, today_y, today_m, today_d, now_hour) =
        local_parts(now_ms, request.tz_offset_minutes);
    let today_date = format_date(today_y, today_m, today_d);
    let today_label = format!("{} {:02}", month_abbr(today_m), today_d);
    let min_day = request.range.window_days().map(|d| today_days - (d - 1));

    let mut available_models = BTreeSet::new();
    let mut available_keys = BTreeSet::new();
    for s in sessions {
        for r in s.requests.iter().filter(|r| r.counts_in_usage()) {
            available_models.insert(r.model.clone());
            available_keys.insert(r.key_profile());
        }
    }

    let mut total_input = ReportedSum::default();
    let mut total_output = ReportedSum::default();
    let mut total_generated = ReportedSum::default();
    let mut total_reasoning = ReportedSum::default();
    let mut total_cache_read = ReportedSum::default();
    let mut total_cache_write = ReportedSum::default();

    let mut matched_responses: Vec<&StoredUsageRequest> = Vec::new();
    let mut overall = UsageAmount::default();
    let mut partial = UsageAmount::default();
    let mut compaction = UsageAmount::default();
    let mut cache_ratio = CacheReadRatio::default();

    let mut main_sessions = 0u64;
    let mut delegated_sessions = 0u64;

    #[derive(Default)]
    struct DayAcc {
        date: String,
        input: u64,
        output: u64,
        reasoning: u64,
        cache_read: u64,
        cache_write: u64,
        amount: UsageAmount,
        requests: u64,
        sessions: BTreeSet<String>,
        model_tokens: HashMap<String, u64>,
    }
    let mut daily_map: BTreeMap<i64, DayAcc> = BTreeMap::new();
    let mut hourly_tokens = [0u64; 24];
    let mut today = UsageAmount::default();

    #[derive(Default)]
    struct ModelAcc {
        requests: u64,
        input: u64,
        output: u64,
        reasoning: u64,
        cache_read: u64,
        cache_write: u64,
        amount: UsageAmount,
        cache_ratio: CacheReadRatio,
        sessions: BTreeSet<String>,
    }
    let mut model_map: HashMap<String, ModelAcc> = HashMap::new();

    #[derive(Default)]
    struct KeyAcc {
        provider: String,
        api_key_env: Option<String>,
        requests: u64,
        amount: UsageAmount,
        models: BTreeSet<String>,
        sessions: BTreeSet<String>,
        last_used_ms: i64,
    }
    let mut key_map: HashMap<String, KeyAcc> = HashMap::new();

    let mut session_rows: Vec<SessionUsageRow> = Vec::new();
    let mut messages = UsageMessageTotals::default();
    let mut tool_map: BTreeMap<String, (u64, u64)> = BTreeMap::new();

    for s in sessions {
        if s.deleted && (request.session.is_some() || request.root_session.is_some()) {
            continue;
        }
        if !request.includes_session(
            &s.agent_id,
            &s.session_id,
            s.delegated_by.as_ref(),
            s.delegation_root.as_ref(),
            s.is_delegated,
        ) {
            continue;
        }
        let s_key = UsageLedger::session_key(&s.agent_id, &s.session_id);
        let mut sess_matched_any = false;
        let mut sess_reqs = 0u64;
        let mut sess_amount = UsageAmount::default();
        let mut sess_cache_ratio = CacheReadRatio::default();
        let mut sess_last_ms = 0i64;
        let mut sess_date_match = request.date.is_none();
        let mut sess_model_tokens: HashMap<&str, u64> = HashMap::new();

        for r in s.requests.iter().filter(|r| r.counts_in_usage()) {
            let (r_days, r_y, r_m, r_d, r_hour) =
                local_parts(r.recorded_at_ms, request.tz_offset_minutes);
            if min_day.is_some_and(|min| r_days < min) {
                continue;
            }
            if let Some(m_filter) = &request.model
                && !m_filter.is_empty()
                && &r.model != m_filter
            {
                continue;
            }
            let kp = r.key_profile();
            if let Some(k_filter) = &request.key_profile
                && !k_filter.is_empty()
                && &kp != k_filter
            {
                continue;
            }

            sess_matched_any = true;
            let response = u64::from(r.kind.is_response());
            sess_reqs += response;
            sess_last_ms = sess_last_ms.max(r.recorded_at_ms);
            let amount = r.amount();
            match r.kind {
                UsageKind::Response => matched_responses.push(r),
                UsageKind::Partial => partial.add(amount),
                UsageKind::Compaction => compaction.add(amount),
            }
            overall.add(amount);
            cache_ratio.add(r);

            let is_response = r.kind.is_response();
            total_input.add(r.input, is_response);
            total_output.add(r.output, is_response);
            total_generated.add(r.generated_tokens(), is_response);
            total_reasoning.add(r.reasoning, is_response);
            total_cache_read.add(r.cache_read, is_response);
            total_cache_write.add(r.cache_write, is_response);

            let inp = r.input.unwrap_or(0);
            let out = r.output.unwrap_or(0);
            let rsn = r.reasoning.unwrap_or(0);
            let cr = r.cache_read.unwrap_or(0);
            let cw = r.cache_write.unwrap_or(0);
            let req_tok = amount.total.unwrap_or(0);
            sess_amount.add(amount);
            sess_cache_ratio.add(r);
            *sess_model_tokens.entry(r.model.as_str()).or_default() += req_tok;

            let date_str = format_date(r_y, r_m, r_d);
            if let Some(date_filter) = &request.date
                && &date_str == date_filter
            {
                sess_date_match = true;
            }

            let day = daily_map.entry(r_days).or_insert_with(|| DayAcc {
                date: date_str,
                ..DayAcc::default()
            });
            day.input = day.input.saturating_add(inp);
            day.output = day.output.saturating_add(out);
            day.reasoning = day.reasoning.saturating_add(rsn);
            day.cache_read = day.cache_read.saturating_add(cr);
            day.cache_write = day.cache_write.saturating_add(cw);
            day.amount.add(amount);
            day.requests += response;
            day.sessions.insert(s_key.clone());
            *day.model_tokens.entry(r.model.clone()).or_default() += req_tok;

            if r_days == today_days {
                let hour = &mut hourly_tokens[usize::from(r_hour)];
                *hour = hour.saturating_add(req_tok);
                today.add(amount);
            }

            let m_acc = model_map.entry(r.model.clone()).or_default();
            m_acc.requests += response;
            m_acc.input = m_acc.input.saturating_add(inp);
            m_acc.output = m_acc.output.saturating_add(out);
            m_acc.reasoning = m_acc.reasoning.saturating_add(rsn);
            m_acc.cache_read = m_acc.cache_read.saturating_add(cr);
            m_acc.cache_write = m_acc.cache_write.saturating_add(cw);
            m_acc.amount.add(amount);
            m_acc.cache_ratio.add(r);
            m_acc.sessions.insert(s_key.clone());

            let k_acc = key_map.entry(kp).or_insert_with(|| KeyAcc {
                provider: r.provider().to_owned(),
                api_key_env: r.api_key_env().map(str::to_owned),
                ..KeyAcc::default()
            });
            k_acc.requests += response;
            k_acc.amount.add(amount);
            k_acc.models.insert(r.model.clone());
            k_acc.sessions.insert(s_key.clone());
            k_acc.last_used_ms = k_acc.last_used_ms.max(r.recorded_at_ms);
        }

        let include_empty_scoped = !sess_matched_any
            && (request.session.is_some() || request.root_session.is_some())
            && request.range == UsageRangeKind::AllTime
            && request.model.is_none()
            && request.key_profile.is_none();

        if sess_matched_any || include_empty_scoped {
            messages.user = messages.user.saturating_add(s.messages.user);
            messages.assistant = messages.assistant.saturating_add(s.messages.assistant);
            messages.tool = messages.tool.saturating_add(s.messages.tool);
            messages.err = messages.err.saturating_add(s.messages.err);
            for (name, &(calls, ok)) in &s.tools {
                let entry = tool_map.entry(name.clone()).or_default();
                entry.0 = entry.0.saturating_add(calls);
                entry.1 = entry.1.saturating_add(ok);
            }
        }

        if sess_matched_any {
            if s.is_delegated {
                delegated_sessions += 1;
            } else {
                main_sessions += 1;
            }
            if sess_date_match && !s.deleted {
                let primary_model = sess_model_tokens
                    .into_iter()
                    .max_by_key(|(_, tok)| *tok)
                    .map(|(m, _)| m.to_owned())
                    .unwrap_or_else(|| s.default_model.clone());
                session_rows.push(SessionUsageRow {
                    agent_id: s.agent_id.clone(),
                    session_id: s.session_id.clone(),
                    title: s.title.clone(),
                    preview: s.preview.clone(),
                    model: primary_model,
                    is_delegated: s.is_delegated,
                    delegated_tasks: s.delegated_tasks,
                    requests: sess_reqs,
                    total: sess_amount.total.unwrap_or(0),
                    total_coverage: sess_amount.total_coverage,
                    cache_hit_pct: sess_cache_ratio.pct(),
                    last_activity_ms: sess_last_ms.max(s.last_activity_ms),
                    ephemeral: s.ephemeral,
                    delegated_by: s.delegated_by.clone(),
                    delegation_root: s.delegation_root.clone(),
                    member_name: s.member_name.clone(),
                });
            }
        }
    }

    let tokens = UsageTokenTotals {
        total: overall.total,
        total_coverage: overall.total_coverage,
        input: total_input.complete(),
        output: total_output.complete(),
        generated_output: total_generated.complete(),
        reasoning: total_reasoning.complete(),
        cache_read: total_cache_read.complete(),
        cache_write: total_cache_write.complete(),
        cache_hit_pct: cache_ratio.pct(),
    };

    let rates = compute_rates(&matched_responses);

    let active_days = daily_map.len() as u64;
    let peak_day_tokens = daily_map
        .values()
        .filter_map(|d| d.amount.total)
        .max()
        .unwrap_or(0);
    let (current_streak, longest_streak) = compute_streaks(today_days, &daily_map);

    let daily: Vec<DailyUsageRow> = daily_map
        .into_values()
        .map(|d| {
            let top_model = d
                .model_tokens
                .into_iter()
                .max_by(|a, b| a.1.cmp(&b.1).then_with(|| b.0.cmp(&a.0)))
                .map(|(m, _)| m);
            DailyUsageRow {
                date: d.date,
                input: d.input,
                output: d.output,
                reasoning: d.reasoning,
                cache_read: d.cache_read,
                cache_write: d.cache_write,
                total: d.amount.total.unwrap_or(0),
                total_coverage: d.amount.total_coverage,
                requests: d.requests,
                sessions: d.sessions.len() as u64,
                top_model,
            }
        })
        .collect();

    let mut by_model: Vec<ModelUsageRow> = model_map
        .into_iter()
        .map(|(model, acc)| ModelUsageRow {
            model,
            requests: acc.requests,
            input: acc.input,
            output: acc.output,
            reasoning: acc.reasoning,
            cache_read: acc.cache_read,
            cache_write: acc.cache_write,
            total: acc.amount.total.unwrap_or(0),
            total_coverage: acc.amount.total_coverage,
            cache_hit_pct: acc.cache_ratio.pct(),
            sessions: acc.sessions.len() as u64,
        })
        .collect();
    by_model.sort_by(|a, b| b.total.cmp(&a.total).then_with(|| a.model.cmp(&b.model)));

    let mut by_key: Vec<KeyUsageRow> = key_map
        .into_iter()
        .map(|(key_profile, acc)| KeyUsageRow {
            key_profile,
            provider: acc.provider,
            api_key_env: acc.api_key_env,
            requests: acc.requests,
            total: acc.amount.total.unwrap_or(0),
            total_coverage: acc.amount.total_coverage,
            models: acc.models.into_iter().collect(),
            sessions: acc.sessions.len() as u64,
            last_used_ms: acc.last_used_ms,
        })
        .collect();
    by_key.sort_by(|a, b| {
        b.total
            .cmp(&a.total)
            .then_with(|| a.key_profile.cmp(&b.key_profile))
    });

    session_rows.sort_by(|a, b| {
        b.total
            .cmp(&a.total)
            .then_with(|| b.last_activity_ms.cmp(&a.last_activity_ms))
    });
    let limit = request
        .top_sessions_limit
        .unwrap_or(DEFAULT_TOP_SESSIONS_LIMIT)
        .min(200);
    session_rows.truncate(limit);

    let mut by_tool: Vec<ToolUsageRow> = tool_map
        .into_iter()
        .map(|(name, (calls, ok))| ToolUsageRow { name, calls, ok })
        .collect();
    by_tool.sort_by(|a, b| b.calls.cmp(&a.calls).then_with(|| a.name.cmp(&b.name)));

    UsageQueryResult {
        tokens,
        rates,
        sessions_total: main_sessions.saturating_add(delegated_sessions),
        main_sessions,
        delegated_sessions,
        requests_total: matched_responses.len() as u64,
        partial_usage: partial.reported(),
        compaction_usage: compaction.reported(),
        active_days,
        current_streak,
        longest_streak,
        peak_day_tokens,
        daily,
        today_date,
        today_label,
        now_hour,
        hourly_tokens,
        today_tokens: today.total,
        today_total_coverage: today.total_coverage,
        by_model,
        by_key,
        top_sessions: session_rows,
        available_models: available_models.into_iter().collect(),
        available_keys: available_keys.into_iter().collect(),
        messages,
        by_tool,
    }
}

fn compute_rates(requests: &[&StoredUsageRequest]) -> UsageRateTotals {
    if requests.is_empty() {
        return UsageRateTotals::default();
    }

    let mut active_minutes: BTreeSet<i64> = BTreeSet::new();
    let mut total_tok = 0u64;
    let mut complete_tokens = true;
    let mut timeline: Vec<(i64, u64)> = Vec::with_capacity(requests.len());
    let mut ttft_sum = 0f64;
    let mut ttft_n = 0u64;
    let mut speed_tok = 0u64;
    let mut speed_ms = 0u64;

    for r in requests {
        active_minutes.insert(r.recorded_at_ms.div_euclid(60_000));
        let amount = r.amount();
        let tok = amount.total.unwrap_or(0);
        complete_tokens &= amount.total_coverage.is_none() && amount.total.is_some();
        total_tok = total_tok.saturating_add(tok);
        timeline.push((r.recorded_at_ms, tok));
        if r.has_single_request_timing() {
            if let Some(ttft) = r.first_token_ms {
                ttft_sum += ttft as f64;
                ttft_n += 1;
            }
            if let Some(out) = r.generated_tokens()
                && out >= 10
                && let (Some(ft), Some(dur)) = (r.first_token_ms, r.duration_ms)
                && let Some(gen_ms) = dur.checked_sub(ft)
                && gen_ms > 0
            {
                speed_tok = speed_tok.saturating_add(out);
                speed_ms = speed_ms.saturating_add(gen_ms);
            }
        }
    }

    let mins = active_minutes.len() as f64;
    timeline.sort_by_key(|&(ts, _)| ts);
    let mut left = 0usize;
    let mut win_tok = 0u64;
    let mut peak_rpm = 0u64;
    let mut peak_tpm = 0u64;
    for right in 0..timeline.len() {
        let (ts_r, tok_r) = timeline[right];
        win_tok = win_tok.saturating_add(tok_r);
        while ts_r.saturating_sub(timeline[left].0) >= 60_000 {
            win_tok = win_tok.saturating_sub(timeline[left].1);
            left += 1;
        }
        peak_rpm = peak_rpm.max((right - left + 1) as u64);
        peak_tpm = peak_tpm.max(win_tok);
    }

    UsageRateTotals {
        active_rpm: (mins > 0.0).then(|| requests.len() as f64 / mins),
        peak_rpm: Some(peak_rpm),
        active_tpm: (mins > 0.0 && complete_tokens).then(|| total_tok as f64 / mins),
        peak_tpm: complete_tokens.then_some(peak_tpm),
        success_pct: None,
        avg_ttft_ms: (ttft_n > 0).then(|| ttft_sum / ttft_n as f64),
        speed_tok_s: (speed_ms > 0).then(|| speed_tok as f64 / (speed_ms as f64 / 1_000.0)),
    }
}

fn compute_streaks<T>(today_days: i64, daily: &BTreeMap<i64, T>) -> (u64, u64) {
    if daily.is_empty() {
        return (0, 0);
    }
    let mut longest = 0u64;
    let mut run = 0u64;
    let mut prev: Option<i64> = None;
    for &day in daily.keys() {
        if prev.is_some_and(|p| day == p + 1) {
            run += 1;
        } else {
            run = 1;
        }
        longest = longest.max(run);
        prev = Some(day);
    }
    let mut cursor = if daily.contains_key(&today_days) {
        today_days
    } else if daily.contains_key(&(today_days - 1)) {
        today_days - 1
    } else {
        return (0, longest);
    };
    let mut current = 0u64;
    while daily.contains_key(&cursor) {
        current += 1;
        cursor -= 1;
    }
    (current, longest)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn retained_entry() -> StoredSessionUsage {
        StoredSessionUsage::new(
            AgentId::new().unwrap(),
            SessionId::new().unwrap(),
            None,
            None,
            "test/model".into(),
            false,
            true,
            0,
        )
    }

    #[test]
    fn measured_totals_include_partial_and_utility_without_manufacturing_coverage() {
        use minicore_host_protocol::TurnId;
        use minicore_host_runtime::{
            AssistantHistory, LoopId,
            model::{ModelFinishReason, ModelPartial, ModelRef, ReasoningPreference},
        };
        use minicore_host_storage::UtilityUsageSample;

        let mut session = retained_entry();
        let sid = session.session_id.clone();
        let turn_id = TurnId::new().unwrap();
        let loop_id = LoopId::new().unwrap();
        let model: ModelRef = "alias/model".parse().unwrap();
        let actual_source = ModelUsageSource {
            provider: "provider".into(),
            credential: ModelCredentialSource::Environment("TEST_LABEL".into()),
        };
        let assistant = |position, usage, timing| {
            let mut record = HistoryRecord::new(
                sid.clone(),
                position,
                HistoryEntry::Runtime {
                    turn_id: turn_id.clone(),
                    response_index: 0,
                    item: HistoryItem::Assistant(AssistantHistory {
                        loop_id,
                        request_index: 0,
                        model: model.clone(),
                        reasoning: ReasoningPreference::Auto,
                        content: Vec::new(),
                        provider_replay: None,
                        finish_reason: ModelFinishReason::Stop,
                        usage,
                        timing,
                    }),
                },
            );
            record.usage_source = Some(actual_source.clone());
            record
        };
        let ordinary = assistant(
            0,
            Usage::default()
                .with_cache_read_tokens(Some(40))
                .with_provider_total_tokens(Some(125)),
            Some(ModelTiming {
                first_token_ms: None,
                duration_ms: Some(1600),
            }),
        );
        let mut partial = HistoryRecord::new(
            sid.clone(),
            1,
            HistoryEntry::Partial {
                turn_id: turn_id.clone(),
                loop_id,
                response_index: 1,
                partial: ModelPartial {
                    request_index: 1,
                    content: Vec::new(),
                    incomplete_tool_calls: Vec::new(),
                    usage: Some(Usage::default().with_provider_token_parts(Some(7), Some(0))),
                    provider_replay: None,
                },
            },
        );
        partial.usage_model = Some(model.clone());
        partial.usage_source = Some(actual_source.clone());
        let mut utility = HistoryRecord::new(sid.clone(), 2, HistoryEntry::UtilityUsage);
        utility.usage_model = Some(model.clone());
        utility.usage_source = Some(actual_source.clone());
        utility.utility_usage = vec![UtilityUsageSample::new(Some(
            Usage::default().with_provider_token_parts(Some(2), Some(1)),
        ))];
        let wire = serde_json::to_vec(&[ordinary, partial, utility]).unwrap();
        let native: Vec<HistoryRecord> = serde_json::from_slice(&wire).unwrap();
        session.ingest(&native);
        let query = |session: &StoredSessionUsage| {
            aggregate_usage(&[session], &UsageQueryRequest::default(), now_unix_ms())
        };
        let result = query(&session);
        assert_eq!(result.tokens.total, Some(135));
        assert_eq!(result.tokens.total_coverage, None);
        assert_eq!(result.tokens.cache_hit_pct, None);
        assert_eq!(result.rates.avg_ttft_ms, None);
        assert_eq!(result.requests_total, 1);
        assert_eq!(result.partial_usage.unwrap().total, Some(7));
        assert_eq!(result.compaction_usage.unwrap().total, Some(3));
        assert_eq!(result.by_key[0].key_profile, "provider · TEST_LABEL");
        session.ingest(&[assistant(3, Usage::default(), None)]);
        let with_unknown = query(&session);
        assert_eq!(with_unknown.tokens.total, Some(135));
        assert_eq!(
            with_unknown.tokens.total_coverage,
            Some(UsageTotalCoverage::Partial)
        );
        assert_eq!(with_unknown.requests_total, 2);
    }

    #[test]
    fn usage_less_partials_do_not_poison_totals_breakdowns_or_models() {
        use minicore_host_protocol::TurnId;
        use minicore_host_runtime::{
            AssistantHistory, LoopId,
            model::{ModelFinishReason, ModelPartial, ModelRef, ReasoningPreference},
        };

        let mut session = retained_entry();
        let sid = session.session_id.clone();
        let turn_id = TurnId::new().unwrap();
        let loop_id = LoopId::new().unwrap();
        let model: ModelRef = "cus-resp/gpt-6-luna".parse().unwrap();
        let actual_source = ModelUsageSource {
            provider: "cus-resp".into(),
            credential: ModelCredentialSource::Inline,
        };
        let mut response = HistoryRecord::new(
            sid.clone(),
            0,
            HistoryEntry::Runtime {
                turn_id: turn_id.clone(),
                response_index: 0,
                item: HistoryItem::Assistant(AssistantHistory {
                    loop_id,
                    request_index: 0,
                    model: model.clone(),
                    reasoning: ReasoningPreference::Auto,
                    content: Vec::new(),
                    provider_replay: None,
                    finish_reason: ModelFinishReason::Stop,
                    usage: Usage::new(6_000, 300, 100)
                        .with_cache_read_tokens(Some(4_000))
                        .with_cache_write_tokens(Some(0))
                        .with_provider_total_tokens(Some(10_400)),
                    timing: None,
                }),
            },
        );
        response.usage_source = Some(actual_source.clone());

        // Interrupted partial without upstream usage (e.g. stream timeout / Esc cancel).
        let empty_partial = HistoryRecord::new(
            sid.clone(),
            1,
            HistoryEntry::Partial {
                turn_id: turn_id.clone(),
                loop_id,
                response_index: 1,
                partial: ModelPartial {
                    request_index: 1,
                    content: Vec::new(),
                    incomplete_tool_calls: Vec::new(),
                    usage: None,
                    provider_replay: None,
                },
            },
        );
        session.ingest(&[response, empty_partial]);
        assert_eq!(
            session.requests.len(),
            1,
            "usage-less partial should not be ingested into the usage ledger"
        );

        // Also simulate an older cached index.json already containing a usage-less partial.
        session.requests.push(StoredUsageRequest {
            position: 17,
            recorded_at_ms: now_unix_ms(),
            model: "unknown".into(),
            source: None,
            kind: UsageKind::Partial,
            provider_tokens: None,
            provider_total: None,
            input: None,
            output: None,
            reasoning: None,
            cache_read: None,
            cache_write: None,
            first_token_ms: None,
            duration_ms: None,
        });

        let clean = aggregate_usage(&[&session], &UsageQueryRequest::default(), now_unix_ms());
        assert_eq!(clean.tokens.total, Some(10_400));
        assert_eq!(clean.tokens.total_coverage, None);
        assert_eq!(clean.tokens.input, Some(6_000));
        assert_eq!(clean.tokens.output, Some(300));
        assert_eq!(clean.tokens.generated_output, Some(400));
        assert_eq!(clean.tokens.cache_read, Some(4_000));
        assert!((clean.tokens.cache_hit_pct.unwrap() - 40.0).abs() < 1e-6);
        assert_eq!(clean.partial_usage, None);
        assert!(!clean.available_models.iter().any(|m| m == "unknown"));
        assert!(!clean.by_model.iter().any(|m| m.model == "unknown"));
        assert!(
            !clean
                .by_key
                .iter()
                .any(|k| k.key_profile.contains("unknown"))
        );

        // A partial that DID report upstream usage appears in partial_usage without
        // wiping out ordinary response INPUT / OUTPUT / CACHE breakdowns.
        let mut metered_partial = HistoryRecord::new(
            sid,
            2,
            HistoryEntry::Partial {
                turn_id,
                loop_id,
                response_index: 2,
                partial: ModelPartial {
                    request_index: 2,
                    content: Vec::new(),
                    incomplete_tool_calls: Vec::new(),
                    usage: Some(Usage::default().with_provider_token_parts(Some(10), Some(5))),
                    provider_replay: None,
                },
            },
        );
        metered_partial.usage_model = Some(model);
        metered_partial.usage_source = Some(actual_source);
        session.ingest(&[metered_partial]);

        let with_metered =
            aggregate_usage(&[&session], &UsageQueryRequest::default(), now_unix_ms());
        assert_eq!(with_metered.tokens.total, Some(10_415));
        assert_eq!(with_metered.tokens.total_coverage, None);
        assert_eq!(with_metered.tokens.input, Some(6_000));
        assert_eq!(with_metered.tokens.generated_output, Some(405));
        assert_eq!(with_metered.tokens.cache_read, Some(4_000));
        assert!((with_metered.tokens.cache_hit_pct.unwrap() - 40.0).abs() < 1e-6);
        assert_eq!(
            with_metered.partial_usage,
            Some(UsageAmount {
                total: Some(15),
                total_coverage: None,
            })
        );
    }

    #[test]
    fn retained_write_failure_is_returned_without_claiming_durable_success() {
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = UsageLedger::default();
        ledger.ensure_loaded(Some(dir.path())).unwrap();
        std::fs::create_dir_all(dir.path().join("usage/ephemeral.jsonl")).unwrap();
        for deleted in [false, true] {
            let mut entry = retained_entry();
            entry.deleted = deleted;
            let key = UsageLedger::session_key(&entry.agent_id, &entry.session_id);
            assert!(ledger.record_retained(Some(dir.path()), entry).is_err());
            assert!(!ledger.ephemeral.contains_key(&key));
        }
    }

    #[test]
    fn retained_load_reports_io_failure_and_preserves_valid_unframed_records() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("usage/ephemeral.jsonl");
        std::fs::create_dir_all(&path).unwrap();
        let mut ledger = UsageLedger::default();
        assert!(ledger.ensure_loaded(Some(dir.path())).is_err());
        assert!(!ledger.loaded);
        std::fs::remove_dir(&path).unwrap();
        let entry = retained_entry();
        std::fs::write(&path, serde_json::to_vec(&entry).unwrap()).unwrap();
        ledger.ensure_loaded(Some(dir.path())).unwrap();
        ledger
            .record_retained(Some(dir.path()), retained_entry())
            .unwrap();
        let mut reopened = UsageLedger::default();
        reopened.ensure_loaded(Some(dir.path())).unwrap();
        assert_eq!(reopened.ephemeral.len(), 2);
    }

    #[test]
    fn civil_from_days_matches_known_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(20_785), (2026, 11, 28));
    }

    #[test]
    fn ledger_persists_index_and_ephemeral_memory_records_without_secret_values() {
        let dir = tempfile::tempdir().unwrap();
        let agent_id = AgentId::new().unwrap();
        let main_id = SessionId::new().unwrap();
        let eph_id = SessionId::new().unwrap();

        let mut ledger = UsageLedger::default();
        let mut main = StoredSessionUsage::new(
            agent_id.clone(),
            main_id.clone(),
            Some("Main work".into()),
            None,
            "cus-resp/gpt-6-luna".into(),
            false,
            false,
            1_795_860_000_000,
        );
        main.requests.push(StoredUsageRequest {
            position: 1,
            recorded_at_ms: 1_795_860_000_000,
            model: "cus-resp/gpt-6-luna".into(),
            source: Some(ModelUsageSource {
                provider: "cus-resp".into(),
                credential: ModelCredentialSource::Environment("CUS_RESP_API_KEY".into()),
            }),
            kind: UsageKind::Response,
            provider_tokens: None,
            provider_total: None,
            input: Some(1_000),
            output: Some(200),
            reasoning: Some(50),
            cache_read: Some(4_000),
            cache_write: Some(100),
            first_token_ms: Some(800),
            duration_ms: Some(3_800),
        });
        ledger
            .persistent
            .insert(UsageLedger::session_key(&agent_id, &main_id), main);
        ledger.save_index(Some(dir.path())).unwrap();

        let mut eph = StoredSessionUsage::new(
            agent_id.clone(),
            eph_id.clone(),
            Some("worker-1".into()),
            None,
            "cus-resp/gpt-6-luna".into(),
            true,
            true,
            1_795_860_010_000,
        );
        let main_ref = SessionRef {
            agent_id: agent_id.clone(),
            session_id: main_id.clone(),
        };
        let eph_ref = SessionRef {
            agent_id: agent_id.clone(),
            session_id: eph_id.clone(),
        };
        eph.delegated_by = Some(main_ref.clone());
        eph.delegation_root = Some(main_ref.clone());
        eph.member_name = Some("edge_audit".into());
        eph.messages = UsageMessageTotals {
            user: 1,
            assistant: 1,
            tool: 2,
            err: 0,
        };
        eph.tools.insert("bash".into(), (2, 2));
        eph.requests.push(StoredUsageRequest {
            position: 1,
            recorded_at_ms: 1_795_860_010_000,
            model: "cus-resp/gpt-6-luna".into(),
            source: Some(ModelUsageSource {
                provider: "cus-resp".into(),
                credential: ModelCredentialSource::Environment("CUS_RESP_API_KEY".into()),
            }),
            kind: UsageKind::Response,
            provider_tokens: None,
            provider_total: None,
            input: Some(500),
            output: Some(100),
            reasoning: None,
            cache_read: Some(2_000),
            cache_write: None,
            first_token_ms: Some(600),
            duration_ms: Some(2_600),
        });
        ledger.record_retained(Some(dir.path()), eph).unwrap();
        let retained_file = fs::read_to_string(dir.path().join("usage/ephemeral.jsonl")).unwrap();
        assert!(!retained_file.contains("edge_audit"));

        // Reload cleanly from disk in a fresh ledger.
        let mut reloaded = UsageLedger::default();
        reloaded.ensure_loaded(Some(dir.path())).unwrap();
        let live = BTreeSet::from([UsageLedger::session_key(&agent_id, &main_id)]);
        let transient = HashMap::new();
        let all = reloaded.query(
            &UsageQueryRequest {
                include_delegated: true,
                ..UsageQueryRequest::default()
            },
            1_795_860_020_000,
            &live,
            &transient,
        );
        assert_eq!(all.sessions_total, 2);
        assert_eq!(all.main_sessions, 1);
        assert_eq!(all.delegated_sessions, 1);
        assert_eq!(all.tokens.total, Some(7_950));
        assert_eq!(all.by_key.len(), 1);
        assert_eq!(all.by_key[0].key_profile, "cus-resp · CUS_RESP_API_KEY");
        assert_eq!(all.by_tool.len(), 1);
        assert_eq!(all.by_tool[0].name, "bash");
        assert_eq!(all.by_tool[0].calls, 2);
        assert_eq!(all.messages.tool, 2);

        // Excluding delegated omits the ephemeral child cleanly.
        let main_only = reloaded.query(
            &UsageQueryRequest {
                include_delegated: false,
                ..UsageQueryRequest::default()
            },
            1_795_860_020_000,
            &live,
            &transient,
        );
        assert_eq!(main_only.sessions_total, 1);
        assert_eq!(main_only.tokens.total, Some(5_350));

        // Scoped root_session query returns main + its delegated ephemeral child.
        let tree = reloaded.query(
            &UsageQueryRequest {
                root_session: Some(main_ref.clone()),
                include_delegated: true,
                ..UsageQueryRequest::default()
            },
            1_795_860_020_000,
            &live,
            &transient,
        );
        assert_eq!(tree.sessions_total, 2);
        assert_eq!(tree.tokens.total, Some(7_950));
        assert!(tree.top_sessions.iter().any(|row| {
            row.session_id == eph_id
                && row.member_name.is_none()
                && row.delegation_root.as_ref() == Some(&main_ref)
        }));

        // Scoped single-session query returns the reclaimed ephemeral subagent alone.
        let single_child = reloaded.query(
            &UsageQueryRequest {
                session: Some(eph_ref),
                ..UsageQueryRequest::default()
            },
            1_795_860_020_000,
            &live,
            &transient,
        );
        assert_eq!(single_child.sessions_total, 1);
        assert_eq!(single_child.delegated_sessions, 1);
        assert_eq!(single_child.tokens.total, Some(2_600));
        assert_eq!(single_child.by_tool[0].name, "bash");
        assert_eq!(single_child.messages.user, 1);
    }

    #[test]
    fn zero_placeholder_acp_waves_do_not_inflate_requests_or_rpm() {
        let placeholder = StoredUsageRequest {
            position: 1,
            recorded_at_ms: 1_795_860_000_000,
            model: "gemini-4-hydrogen".into(),
            source: None,
            kind: UsageKind::Response,
            provider_tokens: Some(ProviderTokenParts {
                input: Some(0),
                output: Some(0),
            }),
            provider_total: Some(0),
            input: Some(0),
            output: Some(0),
            reasoning: Some(0),
            cache_read: Some(0),
            cache_write: Some(0),
            first_token_ms: None,
            duration_ms: None,
        };
        let metered = StoredUsageRequest {
            position: 2,
            recorded_at_ms: 1_795_860_005_000,
            model: "gemini-4-hydrogen".into(),
            source: None,
            kind: UsageKind::Response,
            provider_tokens: Some(ProviderTokenParts {
                input: Some(10_000),
                output: Some(500),
            }),
            provider_total: Some(10_500),
            input: Some(1_000),
            output: Some(300),
            reasoning: Some(200),
            cache_read: Some(9_000),
            cache_write: Some(0),
            first_token_ms: None,
            duration_ms: None,
        };
        assert!(!placeholder.counts_in_usage());
        assert!(metered.counts_in_usage());
    }

    #[test]
    fn external_profile_requests_do_not_pollute_speed_or_ttft_rates() {
        let external = StoredUsageRequest {
            position: 1,
            recorded_at_ms: 1_795_860_000_000,
            model: "gemini-4-neon".into(),
            source: Some(ModelUsageSource {
                provider: "agy".into(),
                credential: ModelCredentialSource::Profile("default".into()),
            }),
            kind: UsageKind::Response,
            provider_tokens: Some(ProviderTokenParts {
                input: Some(10_000),
                output: Some(1_000),
            }),
            provider_total: Some(11_000),
            input: Some(1_000),
            output: Some(500),
            reasoning: Some(500),
            cache_read: Some(9_000),
            cache_write: Some(0),
            first_token_ms: Some(2_000),
            duration_ms: Some(12_000),
        };
        let rates = compute_rates(&[&external]);
        assert_eq!(rates.avg_ttft_ms, None);
        assert_eq!(rates.speed_tok_s, None);
    }
}
