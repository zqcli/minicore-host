//! On-demand account quota reader for Antigravity profiles (`agy usage --json`).

use crate::acp::profile::{AgyLaunchSpec, resolve_agy_launch};
use crate::{
    QuotaAgentTarget, QuotaBucketRow, QuotaGroupRow, QuotaProfileRow, QuotaStatus,
    UsageQuotaRequest, UsageQuotaResult,
};
use minicore_host_protocol::{AgentSource, Fault};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::process::Command;

const QUOTA_TTL: Duration = Duration::from_secs(60);
const QUOTA_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct CachedQuota {
    fetched_at: Instant,
    row: QuotaProfileRow,
}

// Private and deliberately not Debug/Serialize: effective environment values
// participate in probe identity but must never appear in quota responses/logs.
#[derive(Eq, Ord, PartialEq, PartialOrd)]
struct QuotaKey {
    profile: String,
    gemini_dir: PathBuf,
    command: String,
    auth_method: String,
    env: BTreeMap<String, String>,
    usage_home: Option<PathBuf>,
}

impl QuotaKey {
    fn from_launch(spec: &AgyLaunchSpec) -> Self {
        Self {
            profile: spec.profile_name.clone(),
            gemini_dir: spec.gemini_dir.clone(),
            command: spec.command.clone(),
            auth_method: spec.auth_method.clone(),
            env: spec.env.clone(),
            usage_home: spec.is_isolated_profile.then(|| spec.usage_home.clone()),
        }
    }
}

/// On-demand cached reader for Antigravity profile quota (`usage.quota`).
/// Never runs background polling timers; only executes when queried.
#[derive(Clone, Default)]
pub struct AgyQuotaReader {
    cache: Arc<Mutex<BTreeMap<QuotaKey, CachedQuota>>>,
}

impl AgyQuotaReader {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn query(
        &self,
        request: UsageQuotaRequest,
        targets: Vec<QuotaAgentTarget>,
    ) -> Result<UsageQuotaResult, Fault> {
        let mut grouped: BTreeMap<QuotaKey, (AgyLaunchSpec, Vec<String>)> = BTreeMap::new();
        for target in targets {
            if target.source != AgentSource::Agy {
                continue;
            }
            let spec = match resolve_agy_launch(target.harness.as_ref()) {
                Ok(spec) => spec,
                Err(_) => continue,
            };
            if let Some(filter) = &request.profile
                && filter != &spec.profile_name
            {
                continue;
            }
            let key = QuotaKey::from_launch(&spec);
            grouped
                .entry(key)
                .and_modify(|(_, agents)| {
                    if !agents.contains(&target.agent_name) {
                        agents.push(target.agent_name.clone());
                    }
                })
                .or_insert_with(|| (spec, vec![target.agent_name]));
        }

        let mut profiles = Vec::with_capacity(grouped.len());
        for (cache_key, (spec, mut agents)) in grouped {
            agents.sort();
            if !request.force
                && let Some(cached) = self.cached_fresh(&cache_key)
            {
                let mut row = cached;
                row.agents = agents;
                profiles.push(row);
                continue;
            }
            let row = probe_profile(&spec, agents).await;
            self.cache
                .lock()
                .expect("quota cache mutex poisoned")
                .insert(
                    cache_key,
                    CachedQuota {
                        fetched_at: Instant::now(),
                        row: row.clone(),
                    },
                );
            profiles.push(row);
        }
        profiles.sort_by(|a, b| a.profile.cmp(&b.profile));
        Ok(UsageQuotaResult { profiles })
    }

    fn cached_fresh(&self, key: &QuotaKey) -> Option<QuotaProfileRow> {
        let guard = self.cache.lock().expect("quota cache mutex poisoned");
        let entry = guard.get(key)?;
        (entry.fetched_at.elapsed() < QUOTA_TTL).then(|| entry.row.clone())
    }
}

async fn probe_profile(spec: &AgyLaunchSpec, agents: Vec<String>) -> QuotaProfileRow {
    let checked_at = now_rfc3339();
    if spec.auth_method == "gemini-api-key" || spec.auth_method == "agent-platform" {
        return QuotaProfileRow {
            source: AgentSource::Agy,
            profile: spec.profile_name.clone(),
            agents,
            status: QuotaStatus::Unavailable,
            checked_at: Some(checked_at),
            message: Some("API key / Agent Platform auth has no account quota buckets".into()),
            groups: Vec::new(),
        };
    }

    let mut cmd = Command::new(&spec.command);
    cmd.args(["usage", "--json"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .env_clear()
        .envs(&spec.env);

    // Ensure isolated profiles resolve `$HOME/.gemini` consistently for `agy usage`.
    if spec.is_isolated_profile {
        cmd.env("HOME", &spec.usage_home)
            .env("USERPROFILE", &spec.usage_home);
    }

    let output = match tokio::time::timeout(QUOTA_TIMEOUT, cmd.output()).await {
        Ok(Ok(out)) => out,
        Ok(Err(err)) => {
            return QuotaProfileRow {
                source: AgentSource::Agy,
                profile: spec.profile_name.clone(),
                agents,
                status: QuotaStatus::Error,
                checked_at: Some(checked_at),
                message: Some(format!("failed to invoke `{}` usage: {err}", spec.command)),
                groups: Vec::new(),
            };
        }
        Err(_) => {
            return QuotaProfileRow {
                source: AgentSource::Agy,
                profile: spec.profile_name.clone(),
                agents,
                status: QuotaStatus::Error,
                checked_at: Some(checked_at),
                message: Some("agy usage timed out after 30s".into()),
                groups: Vec::new(),
            };
        }
    };

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() && stdout.trim().is_empty() {
        let lower = stderr.to_ascii_lowercase();
        let status = if lower.contains("sign in") || lower.contains("authentication") {
            QuotaStatus::Unavailable
        } else {
            QuotaStatus::Error
        };
        return QuotaProfileRow {
            source: AgentSource::Agy,
            profile: spec.profile_name.clone(),
            agents,
            status,
            checked_at: Some(checked_at),
            message: Some(
                stderr
                    .trim()
                    .lines()
                    .last()
                    .unwrap_or("agy usage returned non-zero status")
                    .to_owned(),
            ),
            groups: Vec::new(),
        };
    }

    match parse_agy_usage_json(&stdout) {
        Ok(groups) => QuotaProfileRow {
            source: AgentSource::Agy,
            profile: spec.profile_name.clone(),
            agents,
            status: QuotaStatus::Ok,
            checked_at: Some(checked_at),
            message: None,
            groups,
        },
        Err(reason) => QuotaProfileRow {
            source: AgentSource::Agy,
            profile: spec.profile_name.clone(),
            agents,
            status: QuotaStatus::Error,
            checked_at: Some(checked_at),
            message: Some(reason),
            groups: Vec::new(),
        },
    }
}

#[derive(Deserialize)]
struct AgyUsageEnvelope {
    #[serde(default)]
    command: Option<AgyUsageCommand>,
}
#[derive(Deserialize)]
struct AgyUsageCommand {
    #[serde(default)]
    data: Option<AgyUsageData>,
}
#[derive(Deserialize)]
struct AgyUsageData {
    #[serde(default)]
    groups: Vec<AgyUsageGroup>,
}
#[derive(Deserialize)]
struct AgyUsageGroup {
    name: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    buckets: Vec<AgyUsageBucket>,
}
#[derive(Deserialize)]
struct AgyUsageBucket {
    id: String,
    name: String,
    #[serde(default)]
    window: Option<String>,
    #[serde(default)]
    remaining_fraction: Option<f64>,
    #[serde(default)]
    reset_time: Option<String>,
}

/// Parses `agy usage --json` output into normalized MiniCore quota rows.
pub fn parse_agy_usage_json(raw: &str) -> Result<Vec<QuotaGroupRow>, String> {
    let trimmed = raw.trim();
    let envelope: AgyUsageEnvelope =
        serde_json::from_str(trimmed).map_err(|err| format!("invalid agy usage JSON: {err}"))?;
    let groups = envelope
        .command
        .and_then(|c| c.data)
        .map(|d| d.groups)
        .ok_or_else(|| "agy usage JSON missing command.data.groups".to_owned())?;

    Ok(groups
        .into_iter()
        .map(|group| QuotaGroupRow {
            name: group.name,
            description: group.description,
            buckets: group
                .buckets
                .into_iter()
                .map(|bucket| {
                    let pct = bucket.remaining_fraction.unwrap_or(0.0).clamp(0.0, 1.0) * 100.0;
                    // Antigravity emits Unix epoch for unused buckets; normalize to None.
                    let resets_at = bucket
                        .reset_time
                        .filter(|ts| !ts.is_empty() && !ts.starts_with("1970-01-01T00:00:00"));
                    QuotaBucketRow {
                        id: bucket.id,
                        name: bucket.name,
                        window: bucket.window,
                        remaining_pct: pct,
                        resets_at,
                    }
                })
                .collect(),
        })
        .collect())
}

fn now_rfc3339() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_real_agy_usage_json_and_strips_epoch_reset() {
        let sample = r#"{
            "status":"SUCCESS",
            "command":{
                "name":"usage",
                "data":{
                    "groups":[
                        {
                            "name":"Gemini Models",
                            "description":"Gemini 4",
                            "buckets":[
                                {"id":"gemini-weekly","name":"Weekly Limit Remaining","window":"weekly","remaining_fraction":0.85,"reset_time":"2026-12-15T05:48:57Z"},
                                {"id":"gemini-5h","name":"Five Hour Limit Remaining","window":"5h","remaining_fraction":1,"reset_time":"1970-01-01T00:00:00Z"}
                            ]
                        }
                    ]
                }
            }
        }"#;
        let groups = parse_agy_usage_json(sample).unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].buckets.len(), 2);
        assert!((groups[0].buckets[0].remaining_pct - 85.0).abs() < 0.001);
        assert_eq!(
            groups[0].buckets[0].resets_at.as_deref(),
            Some("2026-12-15T05:48:57Z")
        );
        assert!((groups[0].buckets[1].remaining_pct - 100.0).abs() < 0.001);
        assert_eq!(groups[0].buckets[1].resets_at, None);
    }
}
