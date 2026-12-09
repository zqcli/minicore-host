//! Host-owned usage projections and the retention handoff from Agent cleanup.
use super::*;
use crate::session::UsageHistoryDelta;
use crate::usage::{
    StoredSessionUsage, UsageLedger, UsageQueryRequest, UsageQueryResult, UsageQuotaRequest,
    UsageQuotaResult, now_unix_ms,
};
use std::collections::{BTreeSet, HashMap};

impl Host {
    fn data_root_path(&self) -> Option<std::path::PathBuf> {
        self.store()
            .map(|store| store.canonical_path().to_path_buf())
    }

    pub(crate) fn usage_is_durable(&self) -> bool {
        self.store().is_some()
    }

    /// A settled Memory Session is offered to the Host before reclaiming it.
    pub(crate) async fn record_ephemeral_session_usage(
        self: &Arc<Self>,
        session: &SessionController,
    ) {
        if let Err(fault) = self.retain_session_usage(session, false).await {
            self.log_usage_retention_failure(session, &fault);
        }
    }

    /// Built-in MemoryHistory can be retired synchronously on a pure Memory Host.
    pub(crate) fn record_ephemeral_usage_in_memory(&self, session: &SessionController) {
        let Some(entry) = session
            .usage_memory_history()
            .and_then(|delta| retained_usage(delta, false))
        else {
            return;
        };
        let result = self
            .usage_ledger
            .lock()
            .expect("Host usage ledger poisoned")
            .record_retained(None, entry);
        if let Err(error) = result {
            self.log_usage_retention_failure(session, &usage_storage_fault(error));
        }
    }

    pub(crate) fn discard_live_usage(&self, agent: &AgentId, session: &SessionId) {
        self.usage_ledger
            .lock()
            .expect("Host usage ledger poisoned")
            .persistent
            .remove(&UsageLedger::session_key(agent, session));
    }

    fn log_usage_retention_failure(&self, session: &SessionController, fault: &Fault) {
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
                .fault(fault),
        )
        .emit();
    }

    /// Explicit deletion removes labels and must not destroy its only history
    /// if the separate retained write fails.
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
        let root = self.data_root_path();
        let Some(delta) = session.usage_history_delta(0).await? else {
            if !deleted || session.storage_mode() != StorageMode::Persistent {
                return Ok(());
            }
            // A previous delete may have retained the final usage already.
            let mut ledger = self
                .usage_ledger
                .lock()
                .expect("Host usage ledger poisoned");
            ledger
                .ensure_loaded(root.as_deref())
                .map_err(usage_storage_fault)?;
            let key = UsageLedger::session_key(&session.agent_id, &session.id);
            if !ledger
                .ephemeral
                .get(&key)
                .is_some_and(|entry| entry.deleted)
            {
                return Err(Fault::new(
                    FaultKind::SessionDeleteFailed,
                    "cannot read Session usage before deleting history",
                ));
            }
            return Ok(());
        };
        let Some(entry) = retained_usage(delta, deleted) else {
            return Ok(());
        };
        let host = Arc::clone(self);
        let agent_id = session.agent_id.clone();
        let session_id = session.id.clone();
        // Freeze once. Automatic retention retries this same entry, never a new
        // snapshot after release, and does not block the async executor.
        let (result, retries) = tokio::task::spawn_blocking(move || {
            let (result, retries) = host
                .usage_ledger
                .lock()
                .expect("Host usage ledger poisoned")
                .record_retained_with_retries(root.as_deref(), entry);
            let result = result.map_err(|error| {
                if deleted {
                    Fault::new(
                        FaultKind::SessionDeleteFailed,
                        format!("cannot retain Session usage: {error}"),
                    )
                } else {
                    usage_storage_fault(error)
                }
            });
            (result, retries)
        })
        .await
        .map_err(|_| {
            Fault::new(
                FaultKind::HostInternalUnexpected,
                "usage retention worker did not finish",
            )
        })?;
        for (attempt, kind) in retries {
            crate::diagnostics::Record::new(
                crate::diagnostics::event(
                    tracing::Level::WARN,
                    minicore_host_diagnostics::Scope::Host,
                    "host.usage",
                    "usage.retention_retrying",
                    "Retrying persisted Session usage retention after write failure",
                    &["attempt", "max_attempts", "io_error_kind"],
                ),
                minicore_host_diagnostics::EventData::default()
                    .context(minicore_host_diagnostics::Context {
                        agent_id: Some(agent_id.clone()),
                        session_id: Some(session_id.clone()),
                        ..self.diagnostic_context()
                    })
                    .attribute("attempt", u64::from(attempt))
                    .attribute("max_attempts", 3u64)
                    .attribute("io_error_kind", format!("{kind:?}")),
            )
            .emit();
        }
        result
    }

    /// Read-only cross-session usage backed by the confirmed index and retained
    /// ledger, plus any currently readable live observations.
    pub async fn usage_query(
        &self,
        caller: &CallerContext,
        request: UsageQueryRequest,
    ) -> Result<UsageQueryResult, Fault> {
        let started = std::time::Instant::now();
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
        let root = self.data_root_path();
        let (cold_loaded, watermarks): (bool, HashMap<String, (i64, usize)>) = {
            let mut ledger = self
                .usage_ledger
                .lock()
                .expect("Host usage ledger poisoned");
            let was_loaded = ledger.is_loaded();
            ledger
                .ensure_loaded(root.as_deref())
                .map_err(usage_storage_fault)?;
            let marks = ledger
                .persistent
                .iter()
                .map(|(key, entry)| (key.clone(), (entry.last_activity_ms, entry.scanned_records)))
                .collect();
            (!was_loaded, marks)
        };
        let mut sources = Vec::new();
        let mut updates = Vec::new();
        for session in agents.iter().flat_map(|agent| agent.session_handles()) {
            let Some((info, in_memory_len)) = session.usage_metadata() else {
                continue;
            };
            let key = UsageLedger::session_key(&info.agent_id, &info.id);
            sources.push((key.clone(), Arc::clone(&session)));
            if !request.includes_session(
                &info.agent_id,
                &info.id,
                info.delegated_by.as_ref(),
                info.delegation_root.as_ref(),
                info.delegated_by.is_some(),
            ) {
                continue;
            }
            let cached = watermarks.get(&key).copied();
            let last_ms = info.last_activity_at.unix_milliseconds();
            let unchanged = match (cached, in_memory_len) {
                (Some((c_ms, c_len)), Some(cur_len)) => c_ms == last_ms && c_len == cur_len,
                (Some((c_ms, c_len)), None) => c_ms == last_ms && c_len > 0,
                _ => false,
            };
            if !unchanged
                && let Some(snapshot) = session
                    .usage_history_delta(cached.map_or(0, |(_, len)| len))
                    .await?
            {
                updates.push((key, snapshot));
            }
        }

        let mut ledger = self
            .usage_ledger
            .lock()
            .expect("Host usage ledger poisoned");
        // Recheck ownership after the async read. Reclaim marks the Session
        // before it calls into the ledger, without holding a Session mutex.
        let live: BTreeSet<_> = sources
            .into_iter()
            .filter_map(|(key, session)| session.usage_source_is_live().then_some(key))
            .collect();
        let sessions_scanned = updates.len() as u64;
        let mut transient = HashMap::new();
        let mut index_dirty = false;
        for (key, update) in updates {
            if !live.contains(&key) {
                continue;
            }
            let memory = update.info.mode == StorageMode::Memory;
            if memory || update.confirmed {
                let entry = ledger
                    .persistent
                    .entry(key)
                    .or_insert_with(|| fresh_usage(&update));
                let changed = merge_usage(entry, update);
                index_dirty |= changed && !memory;
            } else {
                // Readable and durable are distinct. Do not let another
                // Session's index write publish this unconfirmed range.
                let mut entry = ledger
                    .persistent
                    .get(&key)
                    .cloned()
                    .unwrap_or_else(|| fresh_usage(&update));
                if merge_usage(&mut entry, update) {
                    transient.insert(key, entry);
                }
            }
        }
        let cache_error = if index_dirty {
            ledger.save_index(root.as_deref()).err()
        } else {
            None
        };
        let index_saved = index_dirty && cache_error.is_none();
        let result = ledger.query(&request, now_unix_ms(), &live, &transient);
        drop(ledger);
        if let Some(error) = cache_error {
            let fault = usage_storage_fault(error);
            crate::diagnostics::Record::new(
                crate::diagnostics::event(
                    tracing::Level::ERROR,
                    minicore_host_diagnostics::Scope::Host,
                    "host.usage",
                    "usage.index_save_failed",
                    "Host could not save the rebuildable usage index",
                    &[],
                ),
                minicore_host_diagnostics::EventData::default()
                    .context(self.diagnostic_context())
                    .fault(&fault),
            )
            .emit();
        }
        let scope = if request.session.is_some() {
            "session"
        } else if request.root_session.is_some() {
            "root"
        } else {
            "overall"
        };
        let range = match request.range {
            crate::UsageRangeKind::Days7 => "days_7",
            crate::UsageRangeKind::Days30 => "days_30",
            crate::UsageRangeKind::Days90 => "days_90",
            crate::UsageRangeKind::Year1 => "year_1",
            crate::UsageRangeKind::AllTime => "all_time",
        };
        let mut query_data = minicore_host_diagnostics::EventData::default()
            .context(self.diagnostic_context())
            .attribute("scope", scope)
            .attribute("range", range)
            .attribute("include_delegated", request.include_delegated)
            .attribute("cold_loaded", cold_loaded)
            .attribute("sessions_scanned", sessions_scanned)
            .attribute("index_saved", index_saved);
        if let Ok(duration_ms) = u64::try_from(started.elapsed().as_millis()) {
            query_data = query_data.attribute("duration_ms", duration_ms);
        }
        crate::diagnostics::Record::new(
            crate::diagnostics::event(
                tracing::Level::DEBUG,
                minicore_host_diagnostics::Scope::Host,
                "host.usage",
                "usage.query_finished",
                "Host usage query completed",
                &[
                    "scope",
                    "range",
                    "include_delegated",
                    "cold_loaded",
                    "sessions_scanned",
                    "index_saved",
                    "duration_ms",
                ],
            ),
            query_data,
        )
        .emit();
        Ok(result)
    }

    /// On-demand external harness quota snapshot across configured non-native
    /// Agent profiles (e.g., Antigravity `agy usage --json`). Zero idle polling.
    pub async fn usage_quota(
        &self,
        caller: &CallerContext,
        request: UsageQuotaRequest,
    ) -> Result<UsageQuotaResult, Fault> {
        let targets: Vec<crate::QuotaAgentTarget> = self.access.read(caller, || {
            let state = self.state.lock().expect("Host mutex poisoned");
            Ok(state
                .agents
                .values()
                .filter_map(|agent| agent.quota_target_owned())
                .collect())
        })?;
        if targets.is_empty() {
            return Ok(UsageQuotaResult::default());
        }
        let resources = self.resources_owned()?;
        resources.query_quota(request, targets).await
    }
}

fn fresh_usage(update: &UsageHistoryDelta) -> StoredSessionUsage {
    let info = &update.info;
    StoredSessionUsage::new(
        info.agent_id.clone(),
        info.id.clone(),
        None,
        None,
        info.config.model.as_str().to_owned(),
        info.delegated_by.is_some(),
        info.mode == StorageMode::Memory,
        info.last_activity_at.unix_milliseconds(),
    )
}

fn retained_usage(update: UsageHistoryDelta, deleted: bool) -> Option<StoredSessionUsage> {
    let mut entry = fresh_usage(&update);
    merge_usage(&mut entry, update);
    if entry.requests.is_empty() {
        return None;
    }
    entry.deleted = deleted;
    if deleted {
        entry.delegated_by = None;
        entry.delegation_root = None;
    }
    Some(entry)
}

fn merge_usage(entry: &mut StoredSessionUsage, update: UsageHistoryDelta) -> bool {
    let time = update.info.last_activity_at.unix_milliseconds();
    if update.total_len < entry.scanned_records
        || (update.total_len == entry.scanned_records && time < entry.last_activity_ms)
    {
        return false;
    }
    let start = update
        .records
        .partition_point(|r| r.position < entry.scanned_records as u64);
    entry.ingest(&update.records[start..]);
    entry.scanned_records = update.total_len;
    entry.last_activity_ms = entry.last_activity_ms.max(time);
    entry.title = update.info.title;
    entry.preview = update.info.first_user_preview;
    entry.default_model = update.info.config.model.as_str().to_owned();
    entry.is_delegated = update.info.delegated_by.is_some();
    entry.delegated_by = update.info.delegated_by;
    entry.delegation_root = update.info.delegation_root;
    if update.member_name.is_some() {
        entry.member_name = update.member_name;
    }
    true
}

// Adapter to the base aggregation until the native fact collection is integrated.
fn usage_storage_fault(error: std::io::Error) -> Fault {
    Fault::new(
        FaultKind::HostStorageUnavailable,
        format!("usage storage is unavailable: {error}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use minicore_host_runtime::{
        LoopId, UserInput,
        history::{UserHistory, UserMessageKind},
    };
    use minicore_host_storage::{HistoryEntry, HistoryRecord};

    #[test]
    fn overlapping_native_snapshots_do_not_repeat_input_or_retreat_the_watermark() {
        let timestamp = Timestamp::from_unix_milliseconds(2000).unwrap();
        let info = crate::SessionInfo {
            created_at: timestamp,
            last_activity_at: timestamp,
            agent_config_revision: 0,
            id: SessionId::new().unwrap(),
            agent_id: AgentId::new().unwrap(),
            title: None,
            first_user_preview: None,
            tree_parent: None,
            forked_from: None,
            mode: StorageMode::Persistent,
            config_revision: 0,
            config: SessionConfig::default(),
            delegated_by: None,
            delegation_root: None,
        };
        let input = |position| {
            HistoryRecord::at(
                info.id.clone(),
                position,
                timestamp,
                HistoryEntry::Input {
                    received_at: timestamp,
                    turn_id: TurnId::new().unwrap(),
                    message_id: MessageId::new().unwrap(),
                    source: MessageSource::User,
                    mode: MessageMode::Steer,
                    in_reply_to: None,
                    user: UserHistory {
                        loop_id: LoopId::new().unwrap(),
                        kind: UserMessageKind::Prompt,
                        input: UserInput::text("usage overlap fixture").unwrap(),
                    },
                },
            )
        };
        let records: Vec<_> = (0..4).map(input).collect();
        let update = |start, end, timestamp_ms| UsageHistoryDelta {
            info: crate::SessionInfo {
                last_activity_at: Timestamp::from_unix_milliseconds(timestamp_ms).unwrap(),
                ..info.clone()
            },
            member_name: None,
            records: records[start..end].to_vec(),
            total_len: end,
            confirmed: true,
        };
        let initial = update(0, 2, 2000);
        let mut entry = fresh_usage(&initial);
        assert!(merge_usage(&mut entry, initial));
        assert!(merge_usage(&mut entry, update(1, 4, 4000)));
        assert!(!merge_usage(&mut entry, update(0, 3, 3000)));
        merge_usage(&mut entry, update(0, 4, 4000));
        assert_eq!(entry.scanned_records, 4);
        assert_eq!(entry.last_activity_ms, 4000);
        assert_eq!(entry.messages.user, 4);
    }
}
