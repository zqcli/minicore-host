//! Host-owned `usage.query` and usage retention at Session cleanup.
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

    /// Captures usage before a closed memory session is reclaimed.
    pub(crate) async fn record_ephemeral_session_usage(
        self: &Arc<Self>,
        session: &SessionController,
    ) {
        if let Err(fault) = self.retain_session_usage(session, false).await {
            // Closing memory sessions still release their resources, but a
            // later Overall query must not conceal the failed durable write.
            self.usage_ledger
                .lock()
                .expect("Host usage ledger poisoned")
                .retention_fault
                .get_or_insert_with(|| fault.clone());
            crate::diagnostics::Record::new(
                crate::diagnostics::event(
                    tracing::Level::ERROR,
                    minicore_host_diagnostics::Scope::Host,
                    "host.usage",
                    "usage.retention_failed",
                    "Host could not persist retained Session usage",
                    &[],
                ),
                minicore_host_diagnostics::EventData::default()
                    .context(minicore_host_diagnostics::Context {
                        agent_id: Some(session.agent_id.clone()),
                        session_id: Some(session.id.clone()),
                        ..self.diagnostic_context()
                    })
                    .fault(&fault),
            )
            .emit();
        }
    }

    /// Preserve only usage telemetry, not the explicitly deleted session's labels.
    pub(crate) async fn retain_deleted_session_usage(
        self: &Arc<Self>,
        session: &SessionController,
    ) -> Result<(), Fault> {
        self.retain_session_usage(session, true).await
    }

    async fn retain_session_usage(
        self: &Arc<Self>,
        session: &SessionController,
        deleted: bool,
    ) -> Result<(), Fault> {
        let deleted_fault = |reason: &str| Fault::new(FaultKind::SessionDeleteFailed, reason);
        let Some((info, is_delegated, member_name, delta, total_len)) =
            session.usage_history_delta(0).await?
        else {
            // A memory session without readable history never loaded any usage.
            // A failed earlier delete may already have retained the final usage.
            if !deleted || session.storage_mode() != StorageMode::Persistent {
                return Ok(());
            }
            let root = self.data_root_path();
            let mut ledger = self
                .usage_ledger
                .lock()
                .expect("Host usage ledger poisoned");
            ledger
                .ensure_loaded(root.as_deref())
                .map_err(usage_storage_fault)?;
            let key = UsageLedger::session_key(&session.agent_id, &session.id);
            if deleted
                && session.storage_mode() == StorageMode::Persistent
                && !ledger
                    .ephemeral
                    .get(&key)
                    .is_some_and(|entry| entry.deleted)
            {
                return Err(deleted_fault(
                    "cannot read Session usage before deleting history",
                ));
            }
            return Ok(());
        };
        if delta.is_empty() {
            return Ok(());
        }
        let is_delegated = is_delegated || info.delegated_by.is_some();
        let mut entry = StoredSessionUsage::new(
            info.agent_id,
            info.id,
            if deleted { None } else { info.title },
            if deleted {
                None
            } else {
                info.first_user_preview
            },
            info.config.model.as_str().to_owned(),
            is_delegated,
            info.mode == StorageMode::Memory,
            info.last_activity_at.unix_milliseconds(),
        );
        entry.deleted = deleted;
        if !deleted {
            entry.delegated_by = info.delegated_by;
            entry.delegation_root = info.delegation_root;
            entry.member_name = member_name;
        }
        entry.ingest(&delta, &self.model_key_env_map());
        entry.scanned_records = total_len;
        if entry.requests.is_empty() {
            return Ok(());
        }
        let root = self.data_root_path();
        let host = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let mut ledger = host
                .usage_ledger
                .lock()
                .expect("Host usage ledger poisoned");
            let result = ledger
                .record_retained(root.as_deref(), entry)
                .map_err(|error| {
                    if deleted {
                        deleted_fault(&format!("cannot retain Session usage: {error}"))
                    } else {
                        usage_storage_fault(error)
                    }
                });
            if !deleted && let Err(fault) = &result {
                ledger.retention_fault.get_or_insert_with(|| fault.clone());
            }
            result
        })
        .await
        .map_err(|_| {
            Fault::new(
                FaultKind::HostInternalUnexpected,
                "usage retention worker did not finish",
            )
        })?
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
            ledger
                .ensure_loaded(root.as_deref())
                .map_err(usage_storage_fault)?;
            if let Some(fault) = &ledger.retention_fault {
                return Err(fault.clone());
            }
            ledger
                .persistent
                .iter()
                .map(|(k, v)| (k.clone(), (v.last_activity_ms, v.scanned_records)))
                .collect()
        };

        let mut live_keys: BTreeSet<String> = BTreeSet::new();
        let mut updates: Vec<PendingUsageUpdate> = Vec::new();

        for session in sessions {
            let Some((info, is_delegated, fast_len)) = session.usage_metadata() else {
                continue;
            };
            let key = UsageLedger::session_key(&info.agent_id, &info.id);
            live_keys.insert(key.clone());
            if !request.includes_session(
                &info.agent_id,
                &info.id,
                info.delegated_by.as_ref(),
                info.delegation_root.as_ref(),
                is_delegated || info.delegated_by.is_some(),
            ) {
                continue;
            }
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
                session.usage_history_delta(from_pos).await?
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
        ledger
            .ensure_loaded(root.as_deref())
            .map_err(usage_storage_fault)?;
        if let Some(fault) = &ledger.retention_fault {
            return Err(fault.clone());
        }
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
        let ledger = &mut *ledger;
        let retained = &ledger.ephemeral;
        ledger.persistent.retain(|key, value| {
            live_keys.contains(key)
                || (value.ephemeral && retained.get(key).is_none_or(|entry| !entry.deleted))
        });
        if ledger.persistent.len() != before {
            index_dirty = true;
        }
        if index_dirty {
            ledger.save_index(root.as_deref());
        }
        Ok(ledger.query(&request, now_unix_ms()))
    }
}

fn usage_storage_fault(error: std::io::Error) -> Fault {
    Fault::new(
        FaultKind::HostStorageUnavailable,
        format!("retained usage ledger is unavailable: {error}"),
    )
}
