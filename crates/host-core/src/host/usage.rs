//! Host-owned event-push usage ledger, coalesced async persistence, and cross-session queries.
use super::*;
#[cfg(test)]
use crate::storage::HistoryRecord;
use crate::usage::{
    SessionUsageLabels, SessionUsageSink, UsageLedger, UsageQueryRequest, UsageQueryResult,
    UsageRecordFact, now_unix_ms, read_index_file, write_index_file,
};
use std::sync::atomic::Ordering;

#[cfg(test)]
pub(super) mod tests;

impl SessionUsageSink for Host {
    fn record_records(&self, labels: &SessionUsageLabels, records: Vec<UsageRecordFact>) {
        self.ledger().record_records_live(labels, records);
        self.schedule_usage_flush();
    }

    fn sync_labels(&self, labels: &SessionUsageLabels) {
        let changed = self.ledger().sync_labels_live(labels);
        if changed {
            self.schedule_usage_flush();
        }
    }

    fn ingested_position(&self, session_id: &SessionId) -> Option<u64> {
        self.ledger().ingested_position(session_id)
    }
}

impl Host {
    fn report_usage_failure(&self, phase: &'static str, fault: &Fault) {
        use minicore_host_runtime::diagnostics::{EventData, Scope};
        crate::diagnostics::Record::new(
            crate::diagnostics::event(
                tracing::Level::ERROR,
                Scope::Host,
                "host.usage",
                "usage.persistence_failed",
                "Host could not persist or initialize usage",
                &["phase"],
            ),
            EventData::default()
                .context(self.diagnostic_context())
                .fault(fault)
                .attribute("phase", phase),
        )
        .emit();
    }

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
    /// Returns whether this call already caught up cold histories for bootstrap.
    pub(super) async fn ensure_usage_ready_owned(&self) -> Result<bool, Fault> {
        if self.ledger().is_ready() {
            return Ok(false);
        }
        let mut io = Arc::clone(&self.usage_io_lock).lock_owned().await;
        if self.ledger().is_ready() {
            return Ok(false);
        }
        let Some(store) = self.store() else {
            self.ledger()
                .load_if_needed(None)
                .map_err(usage_storage_fault)?;
            return Ok(false);
        };
        let needs_read = self.ledger().load_state == crate::usage::LedgerLoadState::Unloaded;
        if needs_read {
            let (guard, loaded) =
                tokio::task::spawn_blocking(move || (io, read_index_file(store.canonical_path())))
                    .await
                    .map_err(|_| {
                        Fault::new(
                            FaultKind::HostStorageUnavailable,
                            "usage storage worker did not return a confirmed result",
                        )
                    })?;
            io = guard;
            let loaded = loaded.map_err(usage_storage_fault)?;
            // Restore each binding's label clock before replaying pending facts
            // or collecting current labels from the recovered controllers.
            if let Some(index) = &loaded {
                for session in self.all_sessions() {
                    if let Some(entry) = index.get(session.id.as_str())
                        && !entry.deleted
                        && entry.binding_revision == session.published_binding_revision()
                    {
                        session.seed_metadata_revision(entry.metadata_revision);
                    }
                }
            }
            if self.ledger().apply_loaded_index(loaded) {
                return Ok(false);
            }
        }
        self.catch_up_cold_usage().await;
        self.ledger().finish_bootstrap();
        drop(io);
        Ok(true)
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
        let bootstrapped = match self.ensure_usage_ready_owned().await {
            Ok(value) => value,
            Err(fault) => {
                self.report_usage_failure("startup_load", &fault);
                return;
            }
        };
        if !bootstrapped {
            self.catch_up_cold_usage().await;
        }
        if self.ledger().dirty
            && let Err(error) = self.flush_usage_barrier().await
        {
            self.report_usage_failure("startup_flush", &usage_storage_fault(error));
        }
    }

    async fn catch_up_cold_usage(&self) {
        for s in self.all_sessions() {
            if s.storage_mode() != StorageMode::Persistent {
                continue;
            }
            let Some(labels) = s.usage_retention_labels() else {
                continue;
            };
            // Activity labels may reach disk before the corresponding history.
            // Reconcile after the ledger's confirmed position, not the activity timestamp.
            let ingested = self.ingested_position(&s.id).unwrap_or(0);
            match s.usage_cold_records(ingested).await {
                Ok(Some(recs)) => self.ledger().record_facts(&labels, recs),
                Ok(None) => self.ledger().sync_labels(&labels),
                Err(fault) => s.usage_recovery_failed(fault),
            }
        }
    }

    /// Persists one snapshot covering the mutations accepted before this barrier.
    /// Later mutations remain dirty for the Host worker's next pass. The blocking
    /// writer owns the I/O guard and data-root lease even if its waiter is dropped.
    pub(super) async fn flush_usage_barrier(&self) -> std::io::Result<()> {
        let io = Arc::clone(&self.usage_io_lock).lock_owned().await;
        let Some(store) = self.store() else {
            return Ok(());
        };
        let Some((generation, payload)) = self.ledger().snapshot_for_flush() else {
            return Ok(());
        };
        #[cfg(test)]
        let gate = self.usage_write_gate.lock().unwrap().clone();
        tokio::task::spawn_blocking(move || {
            let _io = io;
            #[cfg(test)]
            if let Some(gate) = gate {
                gate.wait();
            }
            write_index_file(store.canonical_path(), &payload)
        })
        .await
        .map_err(|_| std::io::Error::other("usage flush worker terminated"))??;
        self.ledger().mark_flushed(generation);
        Ok(())
    }

    pub(super) async fn finish_usage_on_shutdown(&self) {
        self.usage_flush_stopped.store(true, Ordering::Release);
        self.usage_flush_notify.notify_waiters();
        let task = self.lock_state().usage_flush_task.take();
        if let Some(t) = task
            && let Err(error) = t.await
        {
            self.report_usage_failure(
                "shutdown_join",
                &usage_storage_fault(std::io::Error::other(error)),
            );
        }
        let should_init = {
            let ledger = self.ledger();
            !ledger.is_ready() && ledger.has_pending()
        };
        if should_init
            && self.data_root_path().is_some()
            && let Err(fault) = self.ensure_usage_ready_owned().await
        {
            self.report_usage_failure("shutdown_load", &fault);
            return;
        }
        if let Err(error) = self.flush_usage_barrier().await {
            self.report_usage_failure("shutdown_flush", &usage_storage_fault(error));
        }
    }

    pub(crate) async fn record_ephemeral_session_usage(&self, session: &SessionController) {
        if self.data_root_path().is_some()
            && let Err(fault) = self.ensure_usage_ready_owned().await
        {
            self.usage_retention_failed_record(session, &fault).emit();
            return;
        }
        self.ledger().retire_ephemeral(&session.id);
        if let Err(err) = self.flush_usage_barrier().await {
            self.usage_retention_failed_record(session, &usage_storage_fault(err))
                .emit();
        }
    }

    pub(crate) fn record_ephemeral_usage_in_memory(&self, session: &SessionController) {
        self.ledger().retire_ephemeral(&session.id);
    }

    pub(crate) async fn retain_deleted_session_usage(
        &self,
        session: &SessionController,
    ) -> Result<(), Fault> {
        let key = UsageLedger::session_key(&session.id);
        self.ensure_usage_ready_owned().await.map_err(|e| {
            Fault::new(
                FaultKind::SessionDeleteFailed,
                format!("cannot load usage ledger: {}", e.message()),
            )
        })?;
        if session.storage_mode() == StorageMode::Persistent
            && let Some(records) = session.usage_cold_records(0).await?
            && let Some(labels) = session.usage_retention_labels()
        {
            self.ledger().record_facts(&labels, records);
        }
        let had_usage = {
            let mut ledger = self.ledger();
            let had_usage = ledger
                .sessions
                .get(&key)
                .is_some_and(|e| e.has_usage_records());
            ledger.anonymize_deleted(&session.id);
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

    pub(super) async fn anonymize_deleted_agent_usage(
        &self,
        deleted: &std::collections::BTreeSet<SessionId>,
    ) {
        if self.data_root_path().is_some()
            && let Err(fault) = self.ensure_usage_ready_owned().await
        {
            self.report_usage_failure("agent_delete_load", &fault);
            return;
        }
        self.ledger().anonymize_deleted_agent(deleted);
        if let Err(error) = self.flush_usage_barrier().await {
            self.report_usage_failure("agent_delete_flush", &usage_storage_fault(error));
        }
    }

    pub async fn usage_query(
        &self,
        caller: &CallerContext,
        req: UsageQueryRequest,
    ) -> Result<UsageQueryResult, Fault> {
        self.access.read(caller, || Ok(()))?;
        let was_ready = self.ledger().is_ready();
        self.ensure_usage_ready_owned().await?;
        if !was_ready && self.ledger().dirty {
            self.schedule_usage_flush();
        }
        let mut extra = Vec::new();
        let mut faults = BTreeMap::new();
        for session in self.all_sessions() {
            if let Some((labels, fault)) = session.usage_query_labels() {
                if let Some(fault) = fault {
                    faults.insert(labels.session_id.clone(), fault);
                }
                extra.push(labels);
            }
        }
        self.ledger()
            .query_checked(&req, now_unix_ms(), &extra, &faults)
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
            if !owner.ledger().is_ready()
                && let Err(fault) = owner.ensure_usage_ready_owned().await
            {
                owner.report_usage_failure("background_load", &fault);
                drop(owner);
                notified.await;
                continue;
            }
            if let Err(error) = owner.flush_usage_barrier().await {
                owner.report_usage_failure("background_flush", &usage_storage_fault(error));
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
