//! On-demand account quota reader for Antigravity profiles (`agy usage --json`).

use crate::profile::{AgyLaunchSpec, AgyProfile, launch_for_profile, resolve_user_home};
use minicore_host_core::{
    DriverQuotaTarget, QuotaBucketRow, QuotaGroupRow, QuotaProfileRow, QuotaStatus,
    UsageQuotaRequest, UsageQuotaResult,
};
use minicore_host_core::{QuotaQueryFuture, extensions::QuotaProvider};
use minicore_host_protocol::{Fault, FaultKind};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

const QUOTA_TTL: Duration = Duration::from_secs(60);
const QUOTA_TIMEOUT: Duration = Duration::from_secs(30);

struct CachedQuota {
    fetched_at: Instant,
    probe: ProbeResult,
}

#[derive(Clone)]
struct ProbeResult {
    status: QuotaStatus,
    checked_at: String,
    message: Option<String>,
    groups: Vec<QuotaGroupRow>,
}

// Private and deliberately not Debug/Serialize: effective environment values
// participate in probe identity but must never appear in quota responses/logs.
#[derive(Eq, Ord, PartialEq, PartialOrd)]
struct QuotaKey {
    profile_name: String,
    gemini_dir: PathBuf,
    app_data_dir: String,
    command: String,
    auth_method: String,
    env: BTreeMap<String, String>,
}

impl QuotaKey {
    fn from_launch(spec: AgyLaunchSpec) -> Self {
        Self {
            profile_name: spec.profile_name,
            gemini_dir: spec.gemini_dir,
            app_data_dir: spec.app_data_dir,
            command: spec.command,
            auth_method: spec.auth_method,
            env: spec.env,
        }
    }
}

/// On-demand cached reader for Antigravity profile quota (`usage.quota`).
/// Never runs background polling timers; only executes when queried.
#[derive(Clone, Default)]
pub struct AgyQuotaReader {
    cache: Arc<Mutex<BTreeMap<QuotaKey, CachedQuota>>>,
}

impl QuotaProvider for AgyQuotaReader {
    fn query_quota(
        &self,
        req: UsageQuotaRequest,
        targets: Vec<DriverQuotaTarget>,
        cancel: CancellationToken,
    ) -> QuotaQueryFuture<'_> {
        Box::pin(async move {
            // Dropping the losing query also drops its kill_on_drop probe.
            tokio::select! {
                biased;
                _ = cancel.cancelled() => Err(Fault::new(FaultKind::HostLifecycleUnavailable, "quota query cancelled during shutdown")),
                result = self.query(req, targets) => result,
            }
        })
    }
}

impl AgyQuotaReader {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn query(
        &self,
        request: UsageQuotaRequest,
        targets: Vec<DriverQuotaTarget>,
    ) -> Result<UsageQuotaResult, Fault> {
        {
            let mut cache = self.cache.lock().expect("quota cache mutex poisoned");
            let now = Instant::now();
            cache.retain(|_, entry| now.duration_since(entry.fetched_at) < QUOTA_TTL);
        }
        let mut grouped: BTreeMap<QuotaKey, Vec<String>> = BTreeMap::new();
        let mut profiles = Vec::new();
        for target in targets {
            if target.source != super::adapter::source() {
                continue;
            }
            let raw = target.external_agent.as_ref();
            let public_name = AgyProfile::public_name(raw);
            if let (Some(filter), Some(name)) = (&request.profile, public_name)
                && filter != name
            {
                continue;
            }
            let profile = resolve_user_home().and_then(|home| AgyProfile::resolve(raw, &home));
            let name = profile
                .as_ref()
                .map_or(public_name.unwrap_or("unknown"), |p| p.name.as_str());
            if let Some(filter) = &request.profile
                && filter != name
            {
                continue;
            }
            let name = name.to_owned();
            let Ok(spec) = profile.and_then(|p| launch_for_profile(p, raw)) else {
                profiles.push(QuotaProfileRow {
                    source: target.source,
                    profile: name,
                    agents: vec![target.agent_name],
                    status: QuotaStatus::Error,
                    checked_at: Some(now_rfc3339()),
                    message: Some("cannot resolve agy quota launch configuration".into()),
                    groups: Vec::new(),
                });
                continue;
            };
            grouped
                .entry(QuotaKey::from_launch(spec))
                .or_default()
                .push(target.agent_name);
        }

        for (cache_key, mut agents) in grouped {
            agents.sort();
            agents.dedup();
            let profile = cache_key.profile_name.clone();
            let probe = if !request.force
                && let Some(cached) = self.cached_fresh(&cache_key)
            {
                cached
            } else {
                let probe = probe_profile(&cache_key).await;
                self.cache
                    .lock()
                    .expect("quota cache mutex poisoned")
                    .insert(
                        cache_key,
                        CachedQuota {
                            fetched_at: Instant::now(),
                            probe: probe.clone(),
                        },
                    );
                probe
            };
            profiles.push(QuotaProfileRow {
                source: super::adapter::source(),
                profile,
                agents,
                status: probe.status,
                checked_at: Some(probe.checked_at),
                message: probe.message,
                groups: probe.groups,
            });
        }
        profiles.sort_by(|a, b| a.profile.cmp(&b.profile));
        Ok(UsageQuotaResult { profiles })
    }

    fn cached_fresh(&self, key: &QuotaKey) -> Option<ProbeResult> {
        let guard = self.cache.lock().expect("quota cache mutex poisoned");
        let entry = guard.get(key)?;
        (entry.fetched_at.elapsed() < QUOTA_TTL).then(|| entry.probe.clone())
    }
}

async fn probe_profile(spec: &QuotaKey) -> ProbeResult {
    let checked_at = now_rfc3339();
    if spec.auth_method == "gemini-api-key" || spec.auth_method == "agent-platform" {
        return ProbeResult {
            status: QuotaStatus::Unavailable,
            checked_at,
            message: Some("API key / Agent Platform auth has no account quota buckets".into()),
            groups: Vec::new(),
        };
    }

    let mut cmd = Command::new(&spec.command);
    // `usage` reads the global underscore flags, not ACP's subcommand flags.
    cmd.arg("--gemini_dir")
        .arg(&spec.gemini_dir)
        .arg("--app_data_dir")
        .arg(&spec.app_data_dir)
        .args(["usage", "--json"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .env_clear()
        .envs(&spec.env);

    let output = match tokio::time::timeout(QUOTA_TIMEOUT, cmd.output()).await {
        Ok(Ok(out)) => out,
        Ok(Err(_)) => {
            return ProbeResult {
                status: QuotaStatus::Error,
                checked_at,
                message: Some("failed to invoke agy usage".into()),
                groups: Vec::new(),
            };
        }
        Err(_) => {
            return ProbeResult {
                status: QuotaStatus::Error,
                checked_at,
                message: Some("agy usage timed out after 30s".into()),
                groups: Vec::new(),
            };
        }
    };

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() {
        let lower = stderr.to_ascii_lowercase();
        let status = if lower.contains("sign in") || lower.contains("authentication") {
            QuotaStatus::Unavailable
        } else {
            QuotaStatus::Error
        };
        return ProbeResult {
            status,
            checked_at,
            message: Some("agy usage returned non-zero status".into()),
            groups: Vec::new(),
        };
    }

    match parse_agy_usage_json(&stdout) {
        Ok(groups) => ProbeResult {
            status: QuotaStatus::Ok,
            checked_at,
            message: None,
            groups,
        },
        Err(reason) => ProbeResult {
            status: QuotaStatus::Error,
            checked_at,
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
        serde_json::from_str(trimmed).map_err(|_| "invalid agy usage JSON".to_owned())?;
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

    #[tokio::test]
    async fn query_evicts_expired_keys_even_without_current_targets() {
        let reader = AgyQuotaReader::new();
        for (name, age) in [("expired", QUOTA_TTL), ("fresh", Duration::ZERO)] {
            let key = QuotaKey {
                profile_name: name.into(),
                gemini_dir: PathBuf::new(),
                app_data_dir: String::new(),
                command: String::new(),
                auth_method: "gemini-api-key".into(),
                env: BTreeMap::new(),
            };
            let probe = probe_profile(&key).await;
            reader.cache.lock().unwrap().insert(
                key,
                CachedQuota {
                    fetched_at: Instant::now() - age,
                    probe,
                },
            );
        }
        reader
            .query(UsageQuotaRequest::default(), Vec::new())
            .await
            .unwrap();
        let cache = reader.cache.lock().unwrap();
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.keys().next().unwrap().profile_name, "fresh");
    }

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
