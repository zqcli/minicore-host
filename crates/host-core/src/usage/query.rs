//! Cross-session usage query aggregation and rate computation.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use minicore_host_protocol::usage::{
    DailyUsageRow, KeyUsageRow, ModelUsageRow, SessionUsageRow, ToolUsageRow, UsageAmount,
    UsageMessageTotals, UsageQueryRequest, UsageQueryResult, UsageRangeKind, UsageRateTotals,
    UsageTokenTotals,
};
use minicore_host_protocol::{Fault, SessionId};

use super::bucket::{CacheReadRatio, ModelRollupKey, ModelRollupStats, ReportedSum, UsageKind};
use super::calendar::{compute_streaks, format_date, local_parts, month_abbr};
use super::tracker::{SessionUsageEntry, SessionUsageLabels};

const DEFAULT_TOP_SESSIONS_LIMIT: usize = 50;

#[derive(Default)]
struct SharedBuckets<'a> {
    requests: u64,
    input: u64,
    output: u64,
    reasoning: u64,
    cache_read: u64,
    cache_write: u64,
    amount: UsageAmount,
    sessions: BTreeSet<&'a str>,
}

impl<'a> SharedBuckets<'a> {
    fn add(&mut self, stats: &ModelRollupStats, amount: UsageAmount, reqs: u64, s_key: &'a str) {
        self.requests = self.requests.saturating_add(reqs);
        self.input = self.input.saturating_add(stats.input_tokens);
        self.output = self.output.saturating_add(stats.output_tokens);
        self.reasoning = self.reasoning.saturating_add(stats.reasoning_tokens);
        self.cache_read = self.cache_read.saturating_add(stats.cache_read_tokens);
        self.cache_write = self.cache_write.saturating_add(stats.cache_write_tokens);
        self.amount.add(amount);
        self.sessions.insert(s_key);
    }
}

#[derive(Default)]
struct DayAcc<'a> {
    date: String,
    totals: SharedBuckets<'a>,
    model_tokens: HashMap<String, u64>,
}

#[derive(Default)]
struct ModelAcc<'a> {
    totals: SharedBuckets<'a>,
    cache_ratio: CacheReadRatio,
}

#[derive(Default)]
struct KeyAcc<'a> {
    provider: String,
    api_key_env: Option<String>,
    requests: u64,
    amount: UsageAmount,
    models: BTreeSet<String>,
    sessions: BTreeSet<&'a str>,
    last_used_ms: i64,
}

#[cfg(test)]
pub(crate) fn aggregate_usage(
    sessions: &[(&SessionUsageEntry, Option<&SessionUsageLabels>)],
    request: &UsageQueryRequest,
    now_ms: i64,
) -> UsageQueryResult {
    aggregate_usage_checked(sessions, request, now_ms, &BTreeMap::new()).unwrap()
}

pub(super) fn aggregate_usage_checked(
    sessions: &[(&SessionUsageEntry, Option<&SessionUsageLabels>)],
    request: &UsageQueryRequest,
    now_ms: i64,
    faults: &BTreeMap<SessionId, Fault>,
) -> Result<UsageQueryResult, Fault> {
    let (today_days, today_y, today_m, today_d, now_hour) =
        local_parts(now_ms, request.tz_offset_minutes);
    let min_day = request.range.window_days().map(|d| today_days - (d - 1));

    let mut available_models = BTreeSet::new();
    let mut available_keys = BTreeSet::new();
    let creation_root = request
        .root_session
        .as_ref()
        .filter(|_| request.session.is_none() && request.include_delegated);
    // Build from the complete ledger before applying usage filters: a reclaimed
    // Session or one without matching rollups can still link its descendants.
    let mut children: HashMap<&SessionId, Vec<&SessionId>> = HashMap::new();
    for &(s, live) in sessions {
        if creation_root.is_some() {
            let creator = live.map_or(&s.created_by_session_id, |l| &l.created_by_session_id);
            let parent = live.map_or(&s.delegated_by, |l| &l.delegated_by);
            let root = live.map_or(&s.delegation_root, |l| &l.delegation_root);
            for id in creator
                .iter()
                .chain(parent.iter().chain(root).map(|r| &r.session_id))
            {
                children.entry(id).or_default().push(&s.session_id);
            }
        }
        for key in s.model_rollups.keys() {
            available_models.insert(key.model.clone());
            available_keys.insert(key.key_profile());
        }
    }

    // Follow mixed legacy and creation edges at most once, even for cyclic data.
    let mut descendants = HashSet::new();
    let mut pending: Vec<_> = creation_root.into_iter().collect();
    while let Some(id) = pending.pop() {
        if descendants.insert(id)
            && let Some(ids) = children.remove(id)
        {
            pending.extend(ids);
        }
    }

    let mut sums = [ReportedSum::default(); 6];
    let mut rates = RateAccumulator::default();
    let [mut overall, mut partial, mut compaction] = [UsageAmount::default(); 3];
    let mut cache_ratio = CacheReadRatio::default();
    let (mut main_sessions, mut delegated_sessions) = (0u64, 0u64);
    let mut daily_map: BTreeMap<i64, DayAcc<'_>> = BTreeMap::new();
    let mut hourly_tokens = [0u64; 24];
    let mut today = UsageAmount::default();
    let mut model_map: HashMap<String, ModelAcc<'_>> = HashMap::new();
    let mut key_map: HashMap<String, KeyAcc<'_>> = HashMap::new();
    let mut session_rows: Vec<SessionUsageRow> = Vec::new();
    let mut messages = UsageMessageTotals::default();
    let mut tool_map: BTreeMap<String, (u64, u64)> = BTreeMap::new();

    for &(s, live) in sessions {
        let is_delegated = live.map_or(s.is_delegated, |l| l.is_delegated);
        let delegated_by = live.map_or(&s.delegated_by, |l| &l.delegated_by);
        let delegation_root = live.map_or(&s.delegation_root, |l| &l.delegation_root);
        if s.deleted && (request.session.is_some() || request.root_session.is_some()) {
            continue;
        }
        if !request.includes_session(
            &s.session_id,
            delegated_by.as_ref(),
            delegation_root.as_ref(),
            is_delegated,
        ) && !descendants.contains(&s.session_id)
        {
            continue;
        }
        if let Some(fault) = faults.get(&s.session_id) {
            return Err(fault.clone());
        }
        let s_key = s.session_id.as_str();
        let (mut sess_matched_any, mut sess_reqs, mut sess_last_ms) = (false, 0u64, 0i64);
        let (mut sess_amount, mut sess_cache) = (UsageAmount::default(), CacheReadRatio::default());
        let mut sess_date_match = request.date.is_none();
        let mut sess_model_tokens: HashMap<&str, u64> = HashMap::new();

        for (r_key, stats) in &s.model_rollups {
            let (r_days, r_y, r_m, r_d, r_hour) =
                local_parts(r_key.bucket_hour_ms, request.tz_offset_minutes);
            if min_day.is_some_and(|min| r_days < min) {
                continue;
            }
            if request
                .model
                .as_ref()
                .is_some_and(|m| !m.is_empty() && m != &r_key.model)
            {
                continue;
            }
            let kp = r_key.key_profile();
            if request
                .key_profile
                .as_ref()
                .is_some_and(|k| !k.is_empty() && k != &kp)
            {
                continue;
            }

            sess_matched_any = true;
            let is_resp = r_key.kind.is_response();
            let req_n = if is_resp { stats.requests } else { 0 };
            sess_reqs = sess_reqs.saturating_add(req_n);
            sess_last_ms = sess_last_ms.max(stats.last_used_ms);
            let amount = stats.amount();
            match r_key.kind {
                UsageKind::Response => rates.add(r_key, stats, amount),
                UsageKind::Partial => partial.add(amount),
                UsageKind::Compaction => compaction.add(amount),
            }
            overall.add(amount);
            cache_ratio.add_bucket(stats);
            let (ir, st) = (is_resp, stats);
            sums[0].add_bucket(st.input_tokens, st.has_input, ir && st.incomplete_input);
            sums[1].add_bucket(st.output_tokens, st.has_output, ir && st.incomplete_output);
            sums[2].add_bucket(
                st.generated_tokens,
                st.has_generated,
                ir && st.incomplete_generated,
            );
            sums[3].add_bucket(
                st.reasoning_tokens,
                st.has_reasoning,
                ir && st.incomplete_reasoning,
            );
            sums[4].add_bucket(
                st.cache_read_tokens,
                st.has_cache_read,
                ir && st.incomplete_cache_read,
            );
            sums[5].add_bucket(
                st.cache_write_tokens,
                st.has_cache_write,
                ir && st.incomplete_cache_write,
            );

            let req_tok = amount.total.unwrap_or(0);
            sess_amount.add(amount);
            sess_cache.add_bucket(stats);
            *sess_model_tokens.entry(r_key.model.as_str()).or_default() += req_tok;

            let date_str = format_date(r_y, r_m, r_d);
            if request.date.as_ref().is_some_and(|df| df == &date_str) {
                sess_date_match = true;
            }
            let day = daily_map.entry(r_days).or_insert_with(|| DayAcc {
                date: date_str,
                ..DayAcc::default()
            });
            day.totals.add(stats, amount, req_n, s_key);
            *day.model_tokens.entry(r_key.model.clone()).or_default() += req_tok;

            if r_days == today_days {
                let hour = &mut hourly_tokens[usize::from(r_hour)];
                *hour = hour.saturating_add(req_tok);
                today.add(amount);
            }

            let m_acc = model_map.entry(r_key.model.clone()).or_default();
            m_acc.totals.add(stats, amount, req_n, s_key);
            m_acc.cache_ratio.add_bucket(stats);

            let k_acc = key_map.entry(kp).or_insert_with(|| KeyAcc {
                provider: r_key.provider.clone(),
                api_key_env: r_key.api_key_env().map(str::to_owned),
                ..KeyAcc::default()
            });
            k_acc.requests = k_acc.requests.saturating_add(req_n);
            k_acc.amount.add(amount);
            k_acc.models.insert(r_key.model.clone());
            k_acc.sessions.insert(s_key);
            k_acc.last_used_ms = k_acc.last_used_ms.max(stats.last_used_ms);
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
            for (t_key, t_stats) in &s.tool_rollups {
                if min_day.is_some_and(|m| {
                    local_parts(t_key.bucket_hour_ms, request.tz_offset_minutes).0 < m
                }) {
                    continue;
                }
                let entry = tool_map.entry(t_key.tool_name.clone()).or_default();
                entry.0 = entry.0.saturating_add(t_stats.calls);
                entry.1 = entry.1.saturating_add(t_stats.succeeded);
            }
        }

        if sess_matched_any {
            if is_delegated {
                delegated_sessions += 1;
            } else {
                main_sessions += 1;
            }
            if sess_date_match
                && !s.deleted
                && let Some((model, _)) = sess_model_tokens.into_iter().max_by_key(|(_, tok)| *tok)
            {
                session_rows.push(SessionUsageRow {
                    agent_id: live.map_or(&s.agent_id, |l| &l.agent_id).clone(),
                    session_id: s.session_id.clone(),
                    title: live.map_or(&s.title, |l| &l.title).clone(),
                    preview: live.map_or(&s.preview, |l| &l.preview).clone(),
                    model: model.to_owned(),
                    is_delegated,
                    delegated_tasks: s.delegated_tasks,
                    requests: sess_reqs,
                    total: sess_amount.total.unwrap_or(0),
                    total_coverage: sess_amount.total_coverage,
                    cache_hit_pct: sess_cache.pct(),
                    last_activity_ms: sess_last_ms
                        .max(s.last_activity_ms)
                        .max(live.map_or(i64::MIN, |l| l.last_activity_ms)),
                    ephemeral: live.map_or(s.ephemeral, |l| l.ephemeral),
                    delegated_by: delegated_by.clone(),
                    delegation_root: delegation_root.clone(),
                    member_name: live.map_or(&s.member_name, |l| &l.member_name).clone(),
                });
            }
        }
    }

    let tokens = UsageTokenTotals {
        total: overall.total,
        total_coverage: overall.total_coverage,
        input: sums[0].complete(),
        output: sums[1].complete(),
        generated_output: sums[2].complete(),
        reasoning: sums[3].complete(),
        cache_read: sums[4].complete(),
        cache_write: sums[5].complete(),
        cache_hit_pct: cache_ratio.pct(),
    };
    let (requests_total, rates) = rates.finish();
    let active_days = daily_map.len() as u64;
    let peak_day_tokens = daily_map
        .values()
        .filter_map(|d| d.totals.amount.total)
        .max()
        .unwrap_or(0);
    let (current_streak, longest_streak) = compute_streaks(today_days, &daily_map);

    let daily = daily_map
        .into_values()
        .map(|d| DailyUsageRow {
            date: d.date,
            input: d.totals.input,
            output: d.totals.output,
            reasoning: d.totals.reasoning,
            cache_read: d.totals.cache_read,
            cache_write: d.totals.cache_write,
            total: d.totals.amount.total.unwrap_or(0),
            total_coverage: d.totals.amount.total_coverage,
            requests: d.totals.requests,
            sessions: d.totals.sessions.len() as u64,
            top_model: d
                .model_tokens
                .into_iter()
                .max_by(|a, b| a.1.cmp(&b.1).then_with(|| b.0.cmp(&a.0)))
                .map(|(m, _)| m),
        })
        .collect();

    let mut by_model: Vec<ModelUsageRow> = model_map
        .into_iter()
        .map(|(model, acc)| ModelUsageRow {
            model,
            requests: acc.totals.requests,
            input: acc.totals.input,
            output: acc.totals.output,
            reasoning: acc.totals.reasoning,
            cache_read: acc.totals.cache_read,
            cache_write: acc.totals.cache_write,
            total: acc.totals.amount.total.unwrap_or(0),
            total_coverage: acc.totals.amount.total_coverage,
            cache_hit_pct: acc.cache_ratio.pct(),
            sessions: acc.totals.sessions.len() as u64,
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

    Ok(UsageQueryResult {
        tokens,
        rates,
        sessions_total: main_sessions.saturating_add(delegated_sessions),
        main_sessions,
        delegated_sessions,
        requests_total,
        partial_usage: partial.reported(),
        compaction_usage: compaction.reported(),
        active_days,
        current_streak,
        longest_streak,
        peak_day_tokens,
        daily,
        today_date: format_date(today_y, today_m, today_d),
        today_label: format!("{} {:02}", month_abbr(today_m), today_d),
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
    })
}

#[derive(Default)]
struct RateAccumulator {
    total_requests: u64,
    total_tok: u64,
    incomplete: bool,
    minute_totals: HashMap<(i64, u8), (u64, u64)>,
    ttft_sum: u64,
    ttft_n: u64,
    speed_tok: u64,
    speed_ms: u64,
}
impl RateAccumulator {
    fn add(&mut self, key: &ModelRollupKey, stats: &ModelRollupStats, amount: UsageAmount) {
        self.total_requests = self.total_requests.saturating_add(stats.requests);
        if let Some(total) = amount.total.filter(|_| amount.total_coverage.is_none()) {
            self.total_tok = self.total_tok.saturating_add(total);
        } else {
            self.incomplete = true;
        }

        for (&minute, mb) in &stats.minute_buckets {
            let entry = self
                .minute_totals
                .entry((key.bucket_hour_ms, minute))
                .or_default();
            entry.0 = entry.0.saturating_add(mb.requests);
            entry.1 = entry.1.saturating_add(mb.tokens);
        }

        if key.has_single_request_timing() {
            self.ttft_sum = self.ttft_sum.saturating_add(stats.total_ttft_ms);
            self.ttft_n = self.ttft_n.saturating_add(stats.ttft_samples);
            self.speed_tok = self.speed_tok.saturating_add(stats.speed_tokens);
            self.speed_ms = self.speed_ms.saturating_add(stats.speed_ms);
        }
    }

    fn finish(self) -> (u64, UsageRateTotals) {
        let (peak_rpm, peak_tpm) = self
            .minute_totals
            .values()
            .fold((0u64, 0u64), |(pr, pt), &(r, t)| (pr.max(r), pt.max(t)));

        let mins = std::num::NonZeroUsize::new(self.minute_totals.len()).map(|n| n.get() as f64);
        let rates = UsageRateTotals {
            active_rpm: mins.map(|mins| self.total_requests as f64 / mins),
            peak_rpm: (self.total_requests > 0).then_some(peak_rpm),
            active_tpm: mins
                .filter(|_| !self.incomplete)
                .map(|mins| self.total_tok as f64 / mins),
            peak_tpm: (self.total_requests > 0 && !self.incomplete).then_some(peak_tpm),
            avg_ttft_ms: std::num::NonZeroU64::new(self.ttft_n)
                .map(|n| self.ttft_sum as f64 / n.get() as f64),
            speed_tok_s: std::num::NonZeroU64::new(self.speed_ms)
                .map(|ms| self.speed_tok as f64 / (ms.get() as f64 / 1_000.0)),
        };
        (self.total_requests, rates)
    }
}
