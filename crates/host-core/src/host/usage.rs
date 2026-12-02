//! Host-owned `usage.query` read operation and ephemeral memory-session ledger capture.
use super::*;
use crate::usage::{
    StoredSessionUsage, UsageLedger, UsageQueryRequest, UsageQueryResult, now_unix_ms,
};
use std::collections::{BTreeSet, HashMap};

struct PendingUsageUpdate {
    key: String,
    info: crate::SessionInfo,
    is_delegated: bool,
    member_name: Option<String>,
    delta: Vec<HistoryRecordData>,
    total_len: usize,
    is_ephemeral: bool,
}

impl Host {
    fn model_key_env_map(&self) -> HashMap<String, String> {
        let cfg = self
            .configuration
            .state
            .lock()
            .expect("Host configuration mutex poisoned");
        let config = &cfg.snapshot.config;
        config
            .models
            .iter()
            .filter_map(|m| {
                let provider = config.provider_for(m)?;
                Some((m.model.as_str().to_owned(), provider.api_key_env.clone()))
            })
            .collect()
    }

    fn data_root_path(&self) -> Option<std::path::PathBuf> {
        self.store()
            .map(|store| store.canonical_path().to_path_buf())
    }

    /// Captures a closed `StorageMode::Memory` session's usage rollup into the
    /// durable `usage/ephemeral.jsonl` ledger before its memory history is reclaimed.
    pub(crate) async fn record_ephemeral_session_usage(&self, session: &Arc<SessionController>) {
        let Some((info, is_delegated, member_name, delta, total_len)) =
            session.usage_history_delta(0).await
        else {
            return;
        };
        if delta.is_empty() {
            return;
        }
        let key_env = self.model_key_env_map();
        let is_delegated = is_delegated || info.delegated_by.is_some();
        let mut entry = StoredSessionUsage::new(
            info.agent_id,
            info.id,
            info.title,
            info.first_user_preview,
            info.config.model.as_str().to_owned(),
            is_delegated,
            true,
            info.last_activity_at.unix_milliseconds(),
        );
        entry.delegated_by = info.delegated_by;
        entry.delegation_root = info.delegation_root;
        entry.member_name = member_name;
        entry.ingest(&delta, &key_env);
        entry.scanned_records = total_len;
        if entry.requests.is_empty() {
            return;
        }
        let root = self.data_root_path();
        let mut ledger = self
            .usage_ledger
            .lock()
            .expect("Host usage ledger poisoned");
        ledger.record_ephemeral(root.as_deref(), entry);
    }

    /// Read-only cross-session usage query backed by incremental `usage/index.json`
    /// and `usage/ephemeral.jsonl` under `data_root`.
    pub async fn usage_query(
        &self,
        caller: &CallerContext,
        request: UsageQueryRequest,
    ) -> Result<UsageQueryResult, Fault> {
        // Authorize read access and collect current Agent/Session handles without
        // holding any Host or Agent lock across async cold-history reads.
        let agents: Vec<Arc<AgentOwner>> = self.access.read(caller, || {
            Ok(self
                .state
                .lock()
                .expect("Host mutex poisoned")
                .agents
                .values()
                .cloned()
                .collect())
        })?;
        let mut sessions: Vec<Arc<SessionController>> = Vec::new();
        for agent in agents {
            sessions.extend(agent.session_handles());
        }

        let root = self.data_root_path();
        let key_env = self.model_key_env_map();
        let cached_watermarks: HashMap<String, (i64, usize)> = {
            let mut ledger = self
                .usage_ledger
                .lock()
                .expect("Host usage ledger poisoned");
            ledger.ensure_loaded(root.as_deref());
            ledger
                .persistent
                .iter()
                .map(|(k, v)| (k.clone(), (v.last_activity_ms, v.scanned_records)))
                .collect()
        };

        let mut live_keys: BTreeSet<String> = BTreeSet::new();
        let mut updates: Vec<PendingUsageUpdate> = Vec::new();

        for session in sessions {
            let Some((info, _is_delegated, fast_len)) = session.usage_metadata() else {
                continue;
            };
            let key = UsageLedger::session_key(&info.agent_id, &info.id);
            live_keys.insert(key.clone());
            let last_ms = info.last_activity_at.unix_milliseconds();
            let cached = cached_watermarks.get(&key).copied();
            let unchanged = match (cached, fast_len) {
                (Some((c_ms, c_len)), Some(cur_len)) => c_ms == last_ms && c_len == cur_len,
                (Some((c_ms, c_len)), None) => c_ms == last_ms && c_len > 0,
                _ => false,
            };
            if unchanged {
                continue;
            }
            let from_pos = cached.map_or(0, |(_, len)| len);
            let is_ephemeral = info.mode == StorageMode::Memory;
            if let Some((fresh_info, fresh_del, member_name, delta, total_len)) =
                session.usage_history_delta(from_pos).await
            {
                updates.push(PendingUsageUpdate {
                    key,
                    info: fresh_info,
                    is_delegated: fresh_del,
                    member_name,
                    delta,
                    total_len,
                    is_ephemeral,
                });
            }
        }

        let mut ledger = self
            .usage_ledger
            .lock()
            .expect("Host usage ledger poisoned");
        ledger.ensure_loaded(root.as_deref());
        let mut index_dirty = false;
        for PendingUsageUpdate {
            key,
            info,
            is_delegated,
            member_name,
            delta,
            total_len,
            is_ephemeral,
        } in updates
        {
            let is_delegated = is_delegated || info.delegated_by.is_some();
            let entry = ledger.persistent.entry(key).or_insert_with(|| {
                StoredSessionUsage::new(
                    info.agent_id.clone(),
                    info.id.clone(),
                    info.title.clone(),
                    info.first_user_preview.clone(),
                    info.config.model.as_str().to_owned(),
                    is_delegated,
                    is_ephemeral,
                    info.last_activity_at.unix_milliseconds(),
                )
            });
            entry.title = info.title;
            entry.preview = info.first_user_preview;
            entry.default_model = info.config.model.as_str().to_owned();
            entry.is_delegated = is_delegated;
            if info.delegated_by.is_some() {
                entry.delegated_by = info.delegated_by;
            }
            if info.delegation_root.is_some() {
                entry.delegation_root = info.delegation_root;
            }
            if member_name.is_some() {
                entry.member_name = member_name;
            }
            entry.last_activity_ms = info.last_activity_at.unix_milliseconds();
            if !delta.is_empty() {
                entry.ingest(&delta, &key_env);
            }
            entry.scanned_records = total_len;
            if !is_ephemeral {
                index_dirty = true;
            }
        }
        // Drop deleted persistent sessions from the derived cache; keep ephemeral ledger intact.
        let before = ledger.persistent.len();
        ledger
            .persistent
            .retain(|k, v| v.ephemeral || live_keys.contains(k));
        if ledger.persistent.len() != before {
            index_dirty = true;
        }
        if index_dirty {
            ledger.save_index(root.as_deref());
        }
        Ok(ledger.query(&request, now_unix_ms()))
    }
}
