//! Single-ledger event-push usage tracker backed by `data_root/usage/index.json` (v9).
//!
//! Security boundary: attribution identifies the model's actual credential
//! source (if known), never its credential value.

#[cfg(test)]
use super::index::write_index_file;
use super::index::{UsageIndexFile, read_index_file};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use minicore_host_protocol::usage::{UsageMessageTotals, UsageQueryRequest, UsageQueryResult};
use minicore_host_protocol::{AgentId, BindingRevision, Fault, SessionId, TurnOutcome};
use minicore_host_runtime::model::{ModelTiming, ModelUsageSource, Usage};
use minicore_host_runtime::tools::ToolResultOutcome;
use serde::{Deserialize, Serialize};

use super::{UsageEntry, UsageRecordFact};
#[cfg(test)]
use crate::storage::HistoryRecord;

use super::bucket::{
    ModelRollupKey, ModelRollupStats, ToolRollupKey, ToolRollupStats, UsageKind,
    has_reported_usage, is_zero_placeholder,
};
use super::calendar::bucket_hour_ms;
use super::query;

pub(crate) const INDEX_SCHEMA_VERSION: u32 = 9;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct SessionUsageLabels {
    pub binding_revision: BindingRevision,
    pub metadata_revision: u64,
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub title: Option<String>,
    pub preview: Option<String>,
    pub ephemeral: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_session_id: Option<SessionId>,
    pub last_activity_ms: i64,
}

impl SessionUsageLabels {
    fn version(&self) -> (BindingRevision, u64) {
        (self.binding_revision, self.metadata_revision)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionUsageEntry {
    pub binding_revision: BindingRevision,
    pub metadata_revision: u64,
    pub inherited_history_len: u64,
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub title: Option<String>,
    pub preview: Option<String>,
    pub delegated_tasks: u64,
    pub ephemeral: bool,
    pub deleted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_session_id: Option<SessionId>,
    pub last_activity_ms: i64,
    pub ingested_records: u64,
    pub messages: UsageMessageTotals,
    pub turns_total: u64,
    #[serde(skip)]
    pub model_rollups: BTreeMap<ModelRollupKey, ModelRollupStats>,
    #[serde(skip)]
    pub tool_rollups: BTreeMap<ToolRollupKey, ToolRollupStats>,
}

#[cfg(test)]
pub(crate) type StoredSessionUsage = SessionUsageEntry;

impl SessionUsageEntry {
    pub(crate) fn from_labels(l: &SessionUsageLabels) -> Self {
        Self {
            binding_revision: l.binding_revision,
            metadata_revision: l.metadata_revision,
            inherited_history_len: 0,
            agent_id: l.agent_id.clone(),
            session_id: l.session_id.clone(),
            title: l.title.clone(),
            preview: l.preview.clone(),
            delegated_tasks: 0,
            ephemeral: l.ephemeral,
            deleted: false,
            created_by_session_id: l.created_by_session_id.clone(),
            last_activity_ms: l.last_activity_ms,
            ingested_records: 0,
            messages: UsageMessageTotals::default(),
            turns_total: 0,
            model_rollups: BTreeMap::new(),
            tool_rollups: BTreeMap::new(),
        }
    }

    pub(super) fn is_delegated(&self) -> bool {
        self.created_by_session_id.is_some()
    }

    fn is_empty_shell(&self) -> bool {
        self.model_rollups.is_empty()
            && self.tool_rollups.is_empty()
            && self.messages == UsageMessageTotals::default()
            && self.turns_total == 0
            && self.delegated_tasks == 0
    }

    fn accepts(&self, l: &SessionUsageLabels) -> bool {
        !self.deleted && l.version() >= (self.binding_revision, self.metadata_revision)
    }

    pub(crate) fn apply_labels(&mut self, l: &SessionUsageLabels) -> bool {
        if !self.accepts(l) {
            return false;
        }
        let mut c = false;
        macro_rules! sync {
            ($($f:ident),+) => { $(if self.$f != l.$f { self.$f.clone_from(&l.$f); c = true; })+ };
        }
        sync!(binding_revision, metadata_revision, agent_id);
        sync!(title, preview);
        sync!(ephemeral, created_by_session_id);
        if l.last_activity_ms > self.last_activity_ms {
            self.last_activity_ms = l.last_activity_ms;
            c = true;
        }
        c
    }

    /// Retained usage is not a second source of human-readable Session data.
    pub(crate) fn clear_labels(&mut self) {
        self.title = None;
        self.preview = None;
    }

    pub(crate) fn record_model_call(
        &mut self,
        ts_ms: i64,
        model: String,
        src: Option<&ModelUsageSource>,
        kind: UsageKind,
        usage: Usage,
        timing: Option<ModelTiming>,
    ) {
        if is_zero_placeholder(&usage) || (!kind.is_response() && !has_reported_usage(&usage)) {
            return;
        }
        let key = ModelRollupKey::from_source(bucket_hour_ms(ts_ms), model, src, kind);
        let single = key.has_single_request_timing();
        let entry = self.model_rollups.entry(key).or_default();
        entry.record(ts_ms, kind, usage, timing, single);
    }

    #[cfg(test)]
    pub(crate) fn ingest(&mut self, records: &[HistoryRecord]) {
        self.ingest_facts(records.iter().filter_map(UsageRecordFact::extract));
    }

    fn ingest_facts(&mut self, records: impl IntoIterator<Item = UsageRecordFact>) {
        for r in records {
            if r.position < self.ingested_records.max(self.inherited_history_len) {
                continue;
            }
            self.ingested_records = r.position.saturating_add(1);
            let ts = r.ts;
            self.last_activity_ms = self.last_activity_ms.max(ts);
            let src = r.source.as_ref();
            match r.entry {
                UsageEntry::Input => self.messages.user += 1,
                UsageEntry::UnmeteredAssistant => self.messages.assistant += 1,
                UsageEntry::Assistant(model, usage, timing) => {
                    self.messages.assistant += 1;
                    self.record_model_call(ts, model, src, UsageKind::Response, usage, timing);
                }
                UsageEntry::Partial(model, u) => {
                    self.record_model_call(ts, model, src, UsageKind::Partial, u, None)
                }
                UsageEntry::Tool {
                    tool_name,
                    outcome,
                    delegated_tasks,
                } => {
                    self.delegated_tasks = self.delegated_tasks.saturating_add(delegated_tasks);
                    let k = ToolRollupKey {
                        bucket_hour_ms: bucket_hour_ms(ts),
                        tool_name,
                    };
                    let st = self.tool_rollups.entry(k).or_default();
                    st.calls = st.calls.saturating_add(1);
                    if outcome == ToolResultOutcome::Success {
                        st.succeeded += 1;
                    }
                    if outcome == ToolResultOutcome::Failed {
                        self.messages.err += 1;
                    } else {
                        self.messages.tool += 1;
                    }
                }
                UsageEntry::Finished(outcome) => {
                    self.turns_total += 1;
                    if outcome == TurnOutcome::Failed {
                        self.messages.err += 1;
                    }
                }
                UsageEntry::Utility(m, samples) => {
                    for u in samples {
                        self.record_model_call(ts, m.clone(), src, UsageKind::Compaction, u, None);
                    }
                }
                UsageEntry::Other => {}
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum LedgerLoadState {
    #[default]
    Unloaded,
    /// Index file was absent on disk; cold history bootstrap must finish before
    /// the ledger can overwrite `usage/index.json`.
    NeedsBootstrap,
    /// Loaded from disk (or memory-only Host) and safe to query and flush.
    Ready,
}

/// Single unified Host-owned event-push usage ledger backed by `data_root/usage/index.json`.
#[derive(Default)]
pub(crate) struct UsageTracker {
    pub(crate) load_state: LedgerLoadState,
    pub(crate) dirty: bool,
    pub(crate) dirty_generation: u64,
    pub(crate) sessions: BTreeMap<String, SessionUsageEntry>,
    pending_labels: BTreeMap<String, SessionUsageLabels>,
    pending_records: Vec<(SessionUsageLabels, Vec<UsageRecordFact>)>,
}

pub(crate) type UsageLedger = UsageTracker;

impl UsageTracker {
    pub(crate) fn new_ready() -> Self {
        Self {
            load_state: LedgerLoadState::Ready,
            ..Self::default()
        }
    }

    pub(crate) fn session_key(session_id: &SessionId) -> String {
        session_id.to_string()
    }

    #[cfg(test)]
    pub(crate) fn is_loaded(&self) -> bool {
        self.load_state == LedgerLoadState::Ready
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.load_state == LedgerLoadState::Ready
    }

    pub(crate) fn has_pending(&self) -> bool {
        !self.pending_labels.is_empty() || !self.pending_records.is_empty()
    }

    fn mark_dirty(&mut self) {
        self.dirty = true;
        self.dirty_generation = self.dirty_generation.wrapping_add(1);
    }

    pub(crate) fn apply_loaded_index(
        &mut self,
        index: Option<BTreeMap<String, SessionUsageEntry>>,
    ) -> bool {
        if self.load_state == LedgerLoadState::Ready {
            return true;
        }
        let Some(sessions) = index else {
            self.load_state = LedgerLoadState::NeedsBootstrap;
            return false;
        };
        for (k, e) in sessions {
            self.sessions.entry(k).or_insert(e);
        }
        self.load_state = LedgerLoadState::Ready;
        self.replay_pending();
        true
    }

    pub(crate) fn finish_bootstrap(&mut self) {
        self.load_state = LedgerLoadState::Ready;
        self.replay_pending();
        if !self.sessions.is_empty() {
            self.mark_dirty();
        }
    }

    fn replay_pending(&mut self) {
        let pending_labels = std::mem::take(&mut self.pending_labels);
        let pending_records = std::mem::take(&mut self.pending_records);
        for (_, labels) in pending_labels {
            self.sync_labels(&labels);
        }
        for (labels, records) in pending_records {
            self.record_facts(&labels, records);
        }
    }

    pub(crate) fn load_if_needed(&mut self, data_root: Option<&Path>) -> std::io::Result<bool> {
        match self.load_state {
            LedgerLoadState::Ready => return Ok(true),
            LedgerLoadState::NeedsBootstrap => return Ok(false),
            LedgerLoadState::Unloaded => {}
        }
        let Some(root) = data_root else {
            self.load_state = LedgerLoadState::Ready;
            self.replay_pending();
            return Ok(true);
        };
        let loaded = read_index_file(root)?;
        Ok(self.apply_loaded_index(loaded))
    }

    pub(crate) fn record_records_live(
        &mut self,
        labels: &SessionUsageLabels,
        records: Vec<UsageRecordFact>,
    ) {
        if self.load_state == LedgerLoadState::Ready {
            self.record_facts(labels, records);
        } else {
            self.pending_records.push((labels.clone(), records));
        }
    }

    pub(crate) fn sync_labels_live(&mut self, labels: &SessionUsageLabels) -> bool {
        if self.load_state == LedgerLoadState::Ready {
            let before = self.dirty_generation;
            self.sync_labels(labels);
            self.dirty_generation != before
        } else {
            let key = Self::session_key(&labels.session_id);
            if self
                .pending_labels
                .get(&key)
                .is_some_and(|stored| labels.version() < stored.version())
            {
                return false;
            }
            self.pending_labels.insert(key, labels.clone());
            true
        }
    }

    pub(crate) fn ingested_position(&self, session_id: &SessionId) -> Option<u64> {
        if self.load_state != LedgerLoadState::Ready {
            return None;
        }
        let key = Self::session_key(session_id);
        self.sessions.get(&key).map(|e| e.ingested_records)
    }

    #[cfg(test)]
    pub(crate) fn record_records(
        &mut self,
        labels: &SessionUsageLabels,
        records: &[HistoryRecord],
    ) {
        self.record_facts(labels, records.iter().filter_map(UsageRecordFact::extract));
    }

    pub(crate) fn record_facts(
        &mut self,
        labels: &SessionUsageLabels,
        records: impl IntoIterator<Item = UsageRecordFact>,
    ) {
        let key = Self::session_key(&labels.session_id);
        let mut created = false;
        let entry = self.sessions.entry(key).or_insert_with(|| {
            created = true;
            SessionUsageEntry::from_labels(labels)
        });
        let labels_changed = entry.apply_labels(labels);
        let before = entry.ingested_records;
        entry.ingest_facts(records);
        if created || labels_changed || entry.ingested_records != before {
            self.mark_dirty();
        }
    }

    pub(crate) fn sync_labels(&mut self, labels: &SessionUsageLabels) {
        let key = Self::session_key(&labels.session_id);
        if let Some(entry) = self.sessions.get_mut(&key) {
            if entry.apply_labels(labels) {
                self.mark_dirty();
            }
        } else {
            self.sessions
                .insert(key, SessionUsageEntry::from_labels(labels));
            if !labels.ephemeral {
                self.mark_dirty();
            }
        }
    }

    pub(crate) fn retire_ephemeral(&mut self, session_id: &SessionId) {
        let key = Self::session_key(session_id);
        let Some(entry) = self.sessions.get_mut(&key) else {
            return;
        };
        if entry.is_empty_shell() {
            self.sessions.remove(&key);
        } else {
            entry.clear_labels();
            entry.ephemeral = true;
            self.mark_dirty();
        }
    }

    /// Return whether the deletion barrier must persist a retained row. An
    /// unmetered creator can still connect descendants to their creation root.
    pub(crate) fn anonymize_deleted(&mut self, session_id: &SessionId) -> bool {
        let key = session_id.as_str();
        let Some(entry) = self.sessions.get(key) else {
            return false;
        };
        let retain = !entry.is_empty_shell()
            || self
                .sessions
                .values()
                .any(|s| s.created_by_session_id.as_ref() == Some(session_id));
        if retain {
            let entry = self.sessions.get_mut(key).expect("existing usage row");
            entry.deleted = true;
            entry.clear_labels();
        } else {
            self.sessions.remove(key);
        }
        self.mark_dirty();
        retain
    }

    pub(crate) fn anonymize_deleted_agent(&mut self, deleted_sessions: &BTreeSet<SessionId>) {
        for sid in deleted_sessions {
            self.anonymize_deleted(sid);
        }
    }

    fn build_index_file(&self) -> UsageIndexFile {
        UsageIndexFile::from_sessions(
            self.sessions
                .iter()
                .filter(|(_, entry)| !entry.ephemeral || entry.deleted || !entry.is_empty_shell()),
        )
    }

    pub(crate) fn snapshot_for_flush(&self) -> Option<(u64, UsageIndexFile)> {
        (self.load_state == LedgerLoadState::Ready && self.dirty)
            .then(|| (self.dirty_generation, self.build_index_file()))
    }

    pub(crate) fn mark_flushed(&mut self, generation: u64) {
        if self.dirty_generation == generation {
            self.dirty = false;
        }
    }

    #[cfg(test)]
    pub(crate) fn flush(&mut self, data_root: Option<&Path>) -> std::io::Result<()> {
        let (true, Some(root)) = (self.dirty, data_root) else {
            return Ok(());
        };
        let generation = self.dirty_generation;
        let payload = self.build_index_file();
        write_index_file(root, &payload)?;
        self.mark_flushed(generation);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn query(
        &self,
        request: &UsageQueryRequest,
        now_ms: i64,
        live: &[SessionUsageLabels],
    ) -> UsageQueryResult {
        self.query_checked(request, now_ms, live, &BTreeMap::new())
            .unwrap()
    }

    pub(crate) fn query_checked(
        &self,
        request: &UsageQueryRequest,
        now_ms: i64,
        live: &[SessionUsageLabels],
        faults: &BTreeMap<SessionId, Fault>,
    ) -> Result<UsageQueryResult, Fault> {
        // Borrow the rollups and overlay only the newest eligible metadata.
        let mut overlays = BTreeMap::<&str, &SessionUsageLabels>::new();
        for labels in live {
            let key = labels.session_id.as_str();
            if overlays
                .get(key)
                .is_none_or(|old| labels.version() >= old.version())
            {
                overlays.insert(key, labels);
            }
        }
        // A failed cold read may leave no ledger row at all. Live-only sessions
        // can also connect a retained grandchild to the requested root.
        let live_only: Vec<_> = overlays
            .values()
            .filter(|labels| {
                (faults.contains_key(&labels.session_id)
                    || (request.session.is_none()
                        && request.root_session.is_some()
                        && request.include_delegated))
                    && !self.sessions.contains_key(labels.session_id.as_str())
            })
            .map(|labels| SessionUsageEntry::from_labels(labels))
            .collect();
        let refs: Vec<_> = self
            .sessions
            .values()
            .chain(&live_only)
            .map(|s| {
                let live = overlays
                    .get(s.session_id.as_str())
                    .copied()
                    .filter(|l| s.accepts(l));
                (s, live)
            })
            .collect();
        query::aggregate_usage_checked(&refs, request, now_ms, faults)
    }
}
