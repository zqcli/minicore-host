//! Host-owned event-push usage ledger, coalesced async persistence, and cross-session queries.
use super::*;
use crate::storage::HistoryRecord;
use crate::usage::{
    SessionUsageLabels, SessionUsageSink, UsageLedger, UsageQueryRequest, UsageQueryResult,
    UsageQuotaRequest, UsageQuotaResult, now_unix_ms, read_index_file, write_index_file,
};
use std::sync::atomic::Ordering;

impl SessionUsageSink for Host {
    fn record_records(&self, labels: &SessionUsageLabels, records: &[HistoryRecord]) {
        self.ledger().record_records_live(labels, records);
        self.schedule_usage_flush();
    }

    fn sync_labels(&self, labels: &SessionUsageLabels) {
        let changed = self.ledger().sync_labels_live(labels);
        if changed {
            self.schedule_usage_flush();
        }
    }

    fn ingested_position(&self, agent_id: &AgentId, session_id: &SessionId) -> Option<u64> {
        self.ledger().ingested_position(agent_id, session_id)
    }
}

impl Host {
    fn ledger(&self) -> std::sync::MutexGuard<'_, UsageLedger> {
        self.usage_ledger
            .lock()
            .expect("Host usage ledger poisoned")
    }

    fn data_root_path(&self) -> Option<std::path::PathBuf> {
        self.store().map(|s| s.canonical_path().to_path_buf())
    }

    pub(crate) fn usage_is_durable(&self) -> bool {
        self.store().is_some()
    }

    fn schedule_usage_flush(&self) {
        if self.store().is_none() || self.usage_flush_stopped.load(Ordering::Acquire) {
            return;
        }
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        {
            let mut s = self.lock_state();
            if s.usage_flush_task
                .as_ref()
                .is_none_or(tokio::task::JoinHandle::is_finished)
            {
                let host = self.self_weak.clone();
                let notify = Arc::clone(&self.usage_flush_notify);
                s.usage_flush_task = Some(rt.spawn(async move {
                    run_usage_flush_worker(host, notify).await;
                }));
            }
        }
        self.usage_flush_notify.notify_one();
    }

    /// Ensures the usage ledger is loaded from disk (or bootstrapped from cold
    /// persistent histories when `usage/index.json` is absent) before any query
    /// or disk write. Corrupt or unsupported-schema files fail explicitly without
    /// modifying or overwriting the existing file on disk.
    pub(super) async fn ensure_usage_ready_owned(&self) -> Result<(), Fault> {
        if self.ledger().is_ready() {
            return Ok(());
        }
        let _io = self.usage_io_lock.lock().await;
        if self.ledger().is_ready() {
            return Ok(());
        }
        let Some(root) = self.data_root_path() else {
            self.ledger()
                .load_if_needed(None)
                .map_err(usage_storage_fault)?;
            return Ok(());
        };
        let needs_read = self.ledger().load_state == crate::usage::LedgerLoadState::Unloaded;
        if needs_read {
            let path = root.clone();
            let loaded = tokio::task::spawn_blocking(move || read_index_file(&path))
                .await
                .map_err(|_| {
                    Fault::new(
                        FaultKind::HostStorageUnavailable,
                        "usage storage worker did not return a confirmed result",
                    )
                })?
                .map_err(usage_storage_fault)?;
            if self.ledger().apply_loaded_index(loaded) {
                return Ok(());
            }
        }
        let agents: Vec<_> = self.lock_state().agents.values().cloned().collect();
        self.bootstrap_cold_usage(&agents).await?;
        self.ledger().finish_bootstrap();
        Ok(())
    }

    /// Initializes the ledger on persistent Host startup whenever prior Agents
    /// or an existing `usage/index.json` exist, and catches up any un-flushed
    /// tail from confirmed persistent histories. Corrupt or unsupported indexes
    /// are left untouched so later queries report the storage fault explicitly.
    pub(super) async fn initialize_usage_on_open(&self) {
        let Some(root) = self.data_root_path() else {
            return;
        };
        let has_agents = !self.lock_state().agents.is_empty();
        let index_exists = if has_agents {
            true
        } else {
            let path = root.join("usage/index.json");
            tokio::task::spawn_blocking(move || path.exists())
                .await
                .unwrap_or(false)
        };
        if !has_agents && !index_exists {
            return;
        }
        if self.ensure_usage_ready_owned().await.is_err() {
            return;
        }
        let agents: Vec<_> = self.lock_state().agents.values().cloned().collect();
        let _ = self.catch_up_cold_usage(&agents).await;
        if self.ledger().dirty {
            let _ = self.flush_usage_barrier().await;
        }
    }

    async fn catch_up_cold_usage(&self, agents: &[Arc<AgentOwner>]) -> Result<(), Fault> {
        for agent in agents {
            let name = agent.name_owned();
            for s in agent.session_handles() {
                if s.storage_mode() != StorageMode::Persistent {
                    continue;
                }
                let Some(labels) = s.usage_live_labels(Some(name.clone())) else {
                    continue;
                };
                let needs_scan = {
                    let key = UsageLedger::session_key(&s.agent_id, &s.id);
                    let ledger = self.ledger();
                    match ledger.sessions.get(&key) {
                        None => true,
                        Some(entry) => labels.last_activity_ms > entry.last_activity_ms,
                    }
                };
                if needs_scan && let Some(recs) = s.usage_cold_records().await? {
                    self.ledger().record_records(&labels, &recs);
                }
            }
        }
        Ok(())
    }

    /// Serialized, blocking-pool flush barrier guaranteeing that all currently
    /// dirty in-memory usage mutations are atomically persisted when this
    /// future returns `Ok(())`. Never writes while the ledger is not `Ready`.
    pub(super) async fn flush_usage_barrier(&self) -> std::io::Result<()> {
        let _io = self.usage_io_lock.lock().await;
        loop {
            let Some(root) = self.data_root_path() else {
                return Ok(());
            };
            let Some((generation, payload)) = self.ledger().snapshot_for_flush() else {
                return Ok(());
            };
            let path = root.clone();
            tokio::task::spawn_blocking(move || write_index_file(&path, &payload))
                .await
                .map_err(|_| std::io::Error::other("usage flush worker terminated"))??;
            let mut ledger = self.ledger();
            ledger.mark_flushed(generation);
            if !ledger.dirty {
                return Ok(());
            }
        }
    }

    pub(super) async fn finish_usage_on_shutdown(&self) {
        self.usage_flush_stopped.store(true, Ordering::Release);
        self.usage_flush_notify.notify_waiters();
        let task = self.lock_state().usage_flush_task.take();
        if let Some(t) = task {
            let _ = t.await;
        }
        let should_init = {
            let ledger = self.ledger();
            !ledger.is_ready() && ledger.has_pending()
        };
        if should_init && self.data_root_path().is_some() {
            let _ = self.ensure_usage_ready_owned().await;
        }
        let _ = self.flush_usage_barrier().await;
    }

    pub(crate) async fn record_ephemeral_session_usage(&self, session: &SessionController) {
        if self.data_root_path().is_some()
            && let Err(fault) = self.ensure_usage_ready_owned().await
        {
            self.usage_retention_failed_record(session, &fault).emit();
            return;
        }
        self.ledger()
            .retire_ephemeral(&session.agent_id, &session.id);
        if let Err(err) = self.flush_usage_barrier().await {
            self.usage_retention_failed_record(session, &usage_storage_fault(err))
                .emit();
        }
    }

    pub(crate) fn record_ephemeral_usage_in_memory(&self, session: &SessionController) {
        self.ledger()
            .retire_ephemeral(&session.agent_id, &session.id);
    }

    pub(crate) async fn retain_deleted_session_usage(
        &self,
        session: &SessionController,
    ) -> Result<(), Fault> {
        let key = UsageLedger::session_key(&session.agent_id, &session.id);
        self.ensure_usage_ready_owned().await.map_err(|e| {
            Fault::new(
                FaultKind::SessionDeleteFailed,
                format!("cannot load usage ledger: {}", e.message()),
            )
        })?;
        let known = self.ledger().sessions.contains_key(&key);
        if !known
            && session.storage_mode() == StorageMode::Persistent
            && let Some(records) = session.usage_cold_records().await?
            && let Some(labels) =
                session.usage_live_labels(self.agent_name_owned(&session.agent_id))
        {
            self.ledger().record_records(&labels, &records);
        }
        let had_usage = {
            let mut ledger = self.ledger();
            let had_usage = ledger
                .sessions
                .get(&key)
                .is_some_and(|e| e.has_usage_records());
            ledger.anonymize_deleted(&session.agent_id, &session.id);
            had_usage
        };
        if let Err(err) = self.flush_usage_barrier().await {
            if session.storage_mode() == StorageMode::Persistent && had_usage {
                return Err(Fault::new(
                    FaultKind::SessionDeleteFailed,
                    format!("cannot retain Session usage: {err}"),
                ));
            }
            self.usage_retention_failed_record(session, &usage_storage_fault(err))
                .emit();
        }
        Ok(())
    }

    pub(super) async fn anonymize_deleted_agent_usage(&self, agent_id: &AgentId) {
        if self.data_root_path().is_some() && self.ensure_usage_ready_owned().await.is_err() {
            return;
        }
        self.ledger().anonymize_deleted_agent(agent_id);
        let _ = self.flush_usage_barrier().await;
    }

    async fn bootstrap_cold_usage(&self, agents: &[Arc<AgentOwner>]) -> Result<(), Fault> {
        for agent in agents {
            let name = agent.name_owned();
            for s in agent.session_handles() {
                if let Some(recs) = s.usage_cold_records().await?
                    && let Some(labels) = s.usage_live_labels(Some(name.clone()))
                {
                    self.ledger().record_records(&labels, &recs);
                }
            }
        }
        Ok(())
    }

    pub async fn usage_query(
        &self,
        caller: &CallerContext,
        req: UsageQueryRequest,
    ) -> Result<UsageQueryResult, Fault> {
        let agents: Vec<_> = self.access.read(caller, || {
            Ok(self.lock_state().agents.values().cloned().collect())
        })?;
        let was_ready = self.ledger().is_ready();
        self.ensure_usage_ready_owned().await?;
        if !was_ready && self.ledger().dirty {
            self.flush_usage_barrier()
                .await
                .map_err(usage_storage_fault)?;
        } else {
            // Wait for any already in-flight background flush to finish without
            // initiating a new write (so read queries still succeed during disk faults).
            let _ = self.usage_io_lock.lock().await;
        }
        let extra: Vec<_> = agents
            .iter()
            .flat_map(|a| {
                let name = a.name_owned();
                a.session_handles()
                    .into_iter()
                    .filter_map(move |s| s.usage_live_labels(Some(name.clone())))
            })
            .collect();
        Ok(self.ledger().query(&req, now_unix_ms(), &extra))
    }

    pub async fn usage_quota(
        &self,
        caller: &CallerContext,
        req: UsageQuotaRequest,
    ) -> Result<UsageQuotaResult, Fault> {
        let targets: Vec<_> = self.access.read(caller, || {
            Ok(self
                .lock_state()
                .agents
                .values()
                .filter_map(|a| a.quota_target_owned())
                .collect())
        })?;
        if targets.is_empty() {
            return Ok(UsageQuotaResult::default());
        }
        self.resources_owned()?.query_quota(req, targets).await
    }
}

async fn run_usage_flush_worker(host: Weak<Host>, notify: Arc<tokio::sync::Notify>) {
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let Some(owner) = host.upgrade() else {
            return;
        };
        if owner.usage_flush_stopped.load(Ordering::Acquire) {
            return;
        }
        let needs_work = {
            let ledger = owner.ledger();
            (ledger.is_ready() && ledger.dirty) || (!ledger.is_ready() && ledger.has_pending())
        };
        if needs_work && owner.data_root_path().is_some() {
            if !owner.ledger().is_ready() && owner.ensure_usage_ready_owned().await.is_err() {
                drop(owner);
                notified.await;
                continue;
            }
            if owner.flush_usage_barrier().await.is_err() {
                drop(owner);
                notified.await;
                continue;
            }
            if !owner.usage_flush_stopped.load(Ordering::Acquire) && owner.ledger().dirty {
                drop(owner);
                continue;
            }
        }
        drop(owner);
        notified.await;
    }
}

fn usage_storage_fault(error: std::io::Error) -> Fault {
    Fault::new(
        FaultKind::HostStorageUnavailable,
        format!("usage storage is unavailable: {error}"),
    )
}
