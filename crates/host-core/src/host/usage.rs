//! Host-owned event-push usage ledger and cross-session queries.
use super::*;
use crate::storage::HistoryRecord;
use crate::usage::{
    SessionUsageLabels, SessionUsageSink, UsageLedger, UsageQueryRequest, UsageQueryResult,
    UsageQuotaRequest, UsageQuotaResult, now_unix_ms,
};

impl SessionUsageSink for Host {
    fn record_records(&self, labels: &SessionUsageLabels, records: &[HistoryRecord]) {
        let _ = self.mutate_and_flush_ledger(self.data_root_path().as_deref(), |l| {
            l.record_records(labels, records)
        });
    }
    fn sync_labels(&self, labels: &SessionUsageLabels) {
        let root = self.data_root_path();
        let mut ledger = self.ledger();
        if ledger.load_if_needed(root.as_deref()).is_ok() {
            ledger.sync_labels(labels);
            let _ = ledger.flush(root.as_deref());
        }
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
    pub(super) fn flush_usage_ledger(&self) {
        let r = self.data_root_path();
        let _ = self.ledger().flush(r.as_deref());
    }
    fn mutate_and_flush_ledger(
        &self,
        root: Option<&std::path::Path>,
        f: impl FnOnce(&mut UsageLedger),
    ) -> std::io::Result<()> {
        let mut ledger = self.ledger();
        ledger.load_if_needed(root)?;
        f(&mut ledger);
        ledger.flush(root)
    }
    fn retire_ephemeral_session(
        &self,
        s: &SessionController,
        root: Option<&std::path::Path>,
        log_fail: bool,
    ) {
        if let Err(err) =
            self.mutate_and_flush_ledger(root, |l| l.retire_ephemeral(&s.agent_id, &s.id))
            && log_fail
        {
            self.usage_retention_failed_record(s, &usage_storage_fault(err))
                .emit();
        }
    }
    pub(crate) async fn record_ephemeral_session_usage(&self, session: &SessionController) {
        self.retire_ephemeral_session(session, self.data_root_path().as_deref(), true);
    }
    pub(crate) fn record_ephemeral_usage_in_memory(&self, session: &SessionController) {
        self.retire_ephemeral_session(session, None, false);
    }
    pub(crate) async fn retain_deleted_session_usage(
        &self,
        session: &SessionController,
    ) -> Result<(), Fault> {
        let root = self.data_root_path();
        let key = UsageLedger::session_key(&session.agent_id, &session.id);
        let (loaded, known) = {
            let mut l = self.ledger();
            let loaded = l.load_if_needed(root.as_deref()).map_err(|e| {
                Fault::new(
                    FaultKind::SessionDeleteFailed,
                    format!("cannot load usage ledger: {e}"),
                )
            })?;
            (loaded, l.sessions.contains_key(&key))
        };
        if !loaded {
            let agents: Vec<_> = self.lock_state().agents.values().cloned().collect();
            self.bootstrap_cold_usage(&agents).await?;
        } else if !known
            && session.storage_mode() == StorageMode::Persistent
            && let Some(records) = session.usage_cold_records().await?
            && let Some(labels) =
                session.usage_live_labels(self.agent_name_owned(&session.agent_id))
        {
            self.ledger().record_records(&labels, &records);
        }
        let mut ledger = self.ledger();
        let had_usage = ledger
            .sessions
            .get(&key)
            .is_some_and(|e| e.has_usage_records());
        ledger.anonymize_deleted(&session.agent_id, &session.id);
        if let Err(err) = ledger.flush(root.as_deref()) {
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
    pub(super) fn anonymize_deleted_agent_usage(&self, agent_id: &AgentId) {
        let _ = self.mutate_and_flush_ledger(self.data_root_path().as_deref(), |l| {
            l.anonymize_deleted_agent(agent_id)
        });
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
        let root = self.data_root_path();
        let loaded = self
            .ledger()
            .load_if_needed(root.as_deref())
            .map_err(usage_storage_fault)?;
        if !loaded {
            self.bootstrap_cold_usage(&agents).await?;
            self.ledger()
                .flush(root.as_deref())
                .map_err(usage_storage_fault)?;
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

fn usage_storage_fault(error: std::io::Error) -> Fault {
    Fault::new(
        FaultKind::HostStorageUnavailable,
        format!("usage storage is unavailable: {error}"),
    )
}
