//! Single-ledger event-push usage tracker backed by `data_root/usage/index.json` (v6).
//!
//! Security boundary: attribution identifies the model's actual credential
//! source (if known), never its credential value.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::Path;

use minicore_host_protocol::usage::{UsageMessageTotals, UsageQueryRequest, UsageQueryResult};
use minicore_host_protocol::{AgentId, SessionId, SessionRef, TurnOutcome};
use minicore_host_runtime::HistoryItem;
use minicore_host_runtime::model::{ModelCredentialSource, ModelTiming, ModelUsageSource, Usage};
use minicore_host_runtime::tools::ToolResultOutcome;
use serde::{Deserialize, Serialize};

use crate::storage::{HistoryEntry, HistoryRecord};

use super::bucket::{
    ModelRollupKey, ModelRollupStats, ToolRollupKey, ToolRollupStats, UsageKind,
    has_reported_usage, is_unmetered_tool_wave, is_zero_placeholder,
};
use super::calendar::bucket_hour_ms;
use super::query;

pub(crate) const INDEX_SCHEMA_VERSION: u32 = 6;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SessionUsageLabels {
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub agent_name: Option<String>,
    pub title: Option<String>,
    pub preview: Option<String>,
    pub default_model: String,
    pub is_delegated: bool,
    pub ephemeral: bool,
    pub delegated_by: Option<SessionRef>,
    pub delegation_root: Option<SessionRef>,
    pub member_name: Option<String>,
    pub created_at_ms: u64,
    pub last_activity_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SessionUsageEntry {
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub agent_name: Option<String>,
    pub title: Option<String>,
    pub preview: Option<String>,
    pub default_model: String,
    pub is_delegated: bool,
    pub delegated_tasks: u64,
    pub ephemeral: bool,
    pub deleted: bool,
    pub delegated_by: Option<SessionRef>,
    pub delegation_root: Option<SessionRef>,
    pub member_name: Option<String>,
    pub created_at_ms: u64,
    pub last_activity_ms: i64,
    pub ingested_records: u64,
    pub messages: UsageMessageTotals,
    pub turns_total: u64,
    pub turns_completed: u64,
    pub turns_failed: u64,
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
            agent_id: l.agent_id.clone(),
            session_id: l.session_id.clone(),
            agent_name: l.agent_name.clone(),
            title: l.title.clone(),
            preview: l.preview.clone(),
            default_model: l.default_model.clone(),
            is_delegated: l.is_delegated,
            delegated_tasks: 0,
            ephemeral: l.ephemeral,
            deleted: false,
            delegated_by: l.delegated_by.clone(),
            delegation_root: l.delegation_root.clone(),
            member_name: l.member_name.clone(),
            created_at_ms: l.created_at_ms,
            last_activity_ms: l.last_activity_ms,
            ingested_records: 0,
            messages: UsageMessageTotals::default(),
            turns_total: 0,
            turns_completed: 0,
            turns_failed: 0,
            model_rollups: BTreeMap::new(),
            tool_rollups: BTreeMap::new(),
        }
    }

    pub(crate) fn has_usage_records(&self) -> bool {
        !self.model_rollups.is_empty()
    }

    fn is_empty_shell(&self) -> bool {
        !self.has_usage_records()
            && self.messages == UsageMessageTotals::default()
            && self.turns_total == 0
    }

    pub(crate) fn apply_labels(&mut self, l: &SessionUsageLabels) -> bool {
        if self.deleted {
            return false;
        }
        let mut c = false;
        macro_rules! sync {
            ($($f:ident),+) => { $(if self.$f != l.$f { self.$f.clone_from(&l.$f); c = true; })+ };
        }
        sync!(agent_name, title, preview);
        sync!(default_model, is_delegated, ephemeral);
        sync!(delegated_by, delegation_root, member_name);
        if self.created_at_ms == 0 && l.created_at_ms > 0 {
            self.created_at_ms = l.created_at_ms;
            c = true;
        }
        if l.last_activity_ms > self.last_activity_ms {
            self.last_activity_ms = l.last_activity_ms;
            c = true;
        }
        c
    }

    /// Retained usage is not a second source of human-readable Session data.
    pub(crate) fn clear_labels(&mut self) {
        self.agent_name = None;
        self.title = None;
        self.preview = None;
        self.member_name = None;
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

    pub(crate) fn ingest(&mut self, records: &[HistoryRecord]) {
        for r in records {
            if r.position < self.ingested_records {
                continue;
            }
            self.ingested_records = self.ingested_records.max(r.position.saturating_add(1));
            let ts = r.recorded_at.unix_milliseconds();
            self.last_activity_ms = self.last_activity_ms.max(ts);
            self.delegated_tasks += r.delegations.len() as u64;
            let src = r.usage_source.as_ref();
            match &r.entry {
                HistoryEntry::Input { .. } => self.messages.user += 1,
                HistoryEntry::Runtime {
                    item: HistoryItem::Assistant(a),
                    ..
                } => {
                    self.messages.assistant += 1;
                    if matches!(
                        src.map(|s| &s.credential),
                        Some(ModelCredentialSource::Profile(_))
                    ) && is_unmetered_tool_wave(a)
                    {
                        continue;
                    }
                    let m = a.model.as_str().into();
                    self.record_model_call(ts, m, src, UsageKind::Response, a.usage, a.timing);
                }
                HistoryEntry::Partial { partial: p, .. } => {
                    if let Some(u) = p.usage {
                        self.record_model_call(ts, rec_model(r), src, UsageKind::Partial, u, None);
                    }
                }
                HistoryEntry::Runtime {
                    item: HistoryItem::ToolResult(t),
                    ..
                } => {
                    let k = ToolRollupKey {
                        bucket_hour_ms: bucket_hour_ms(ts),
                        tool_name: t.tool_name.as_str().into(),
                    };
                    let st = self.tool_rollups.entry(k).or_default();
                    st.calls = st.calls.saturating_add(1);
                    if t.outcome == ToolResultOutcome::Success {
                        st.succeeded += 1;
                    }
                    if t.outcome == ToolResultOutcome::Failed {
                        st.failed += 1;
                        self.messages.err += 1;
                    } else {
                        self.messages.tool += 1;
                    }
                }
                HistoryEntry::TurnFinished { outcome, .. } => {
                    self.turns_total += 1;
                    if *outcome == TurnOutcome::Completed {
                        self.turns_completed += 1;
                    } else if *outcome == TurnOutcome::Failed {
                        self.turns_failed += 1;
                        self.messages.err += 1;
                    }
                }
                HistoryEntry::Compaction { .. }
                | HistoryEntry::ExternalCompaction { .. }
                | HistoryEntry::UtilityUsage => {
                    let m = rec_model(r);
                    for u in r.utility_usage.iter().filter_map(|s| s.usage) {
                        self.record_model_call(ts, m.clone(), src, UsageKind::Compaction, u, None);
                    }
                }
                _ => {}
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct UsageIndexFile {
    schema_version: u32,
    sessions: BTreeMap<String, SessionUsageEntry>,
    model_rollups: Vec<(String, ModelRollupKey, ModelRollupStats)>,
    tool_rollups: Vec<(String, ToolRollupKey, ToolRollupStats)>,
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
    pending_records: Vec<(SessionUsageLabels, Vec<HistoryRecord>)>,
}

pub(crate) type UsageLedger = UsageTracker;

pub(crate) fn read_index_file(root: &Path) -> std::io::Result<Option<UsageIndexFile>> {
    let bytes = match fs::read(root.join("usage/index.json")) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let idx = serde_json::from_slice::<UsageIndexFile>(&bytes).map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("corrupt usage index: {e}"),
        )
    })?;
    if idx.schema_version != INDEX_SCHEMA_VERSION {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "unsupported usage index schema version {} (expected {})",
                idx.schema_version, INDEX_SCHEMA_VERSION
            ),
        ));
    }
    Ok(Some(idx))
}

pub(crate) fn write_index_file(root: &Path, payload: &UsageIndexFile) -> std::io::Result<()> {
    let dir = root.join("usage");
    fs::create_dir_all(&dir)?;
    let bytes = serde_json::to_vec(payload)?;
    let tmp = dir.join("index.json.tmp");
    let mut file = fs::File::create(&tmp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    fs::rename(tmp, dir.join("index.json"))
}

impl UsageTracker {
    pub(crate) fn new_ready() -> Self {
        Self {
            load_state: LedgerLoadState::Ready,
            ..Self::default()
        }
    }

    pub(crate) fn session_key(agent_id: &AgentId, session_id: &SessionId) -> String {
        format!("{agent_id}/{session_id}")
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

    pub(crate) fn apply_loaded_index(&mut self, index: Option<UsageIndexFile>) -> bool {
        if self.load_state == LedgerLoadState::Ready {
            return true;
        }
        let Some(mut idx) = index else {
            self.load_state = LedgerLoadState::NeedsBootstrap;
            return false;
        };
        for e in idx.sessions.values_mut() {
            if e.ephemeral || e.deleted {
                e.clear_labels();
            }
        }
        for (sk, k, st) in idx.model_rollups {
            if let Some(s) = idx.sessions.get_mut(&sk) {
                s.model_rollups.insert(k, st);
            }
        }
        for (sk, k, st) in idx.tool_rollups {
            if let Some(s) = idx.sessions.get_mut(&sk) {
                s.tool_rollups.insert(k, st);
            }
        }
        for (k, e) in idx.sessions {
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
            self.record_records(&labels, &records);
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
        records: &[HistoryRecord],
    ) {
        if self.load_state == LedgerLoadState::Ready {
            self.record_records(labels, records);
        } else {
            self.pending_records
                .push((labels.clone(), records.to_vec()));
        }
    }

    pub(crate) fn sync_labels_live(&mut self, labels: &SessionUsageLabels) -> bool {
        if self.load_state == LedgerLoadState::Ready {
            let before = self.dirty_generation;
            self.sync_labels(labels);
            self.dirty_generation != before
        } else {
            let key = Self::session_key(&labels.agent_id, &labels.session_id);
            self.pending_labels.insert(key, labels.clone());
            true
        }
    }

    pub(crate) fn ingested_position(
        &self,
        agent_id: &AgentId,
        session_id: &SessionId,
    ) -> Option<u64> {
        if self.load_state != LedgerLoadState::Ready {
            return None;
        }
        let key = Self::session_key(agent_id, session_id);
        self.sessions.get(&key).map(|e| e.ingested_records)
    }

    pub(crate) fn record_records(
        &mut self,
        labels: &SessionUsageLabels,
        records: &[HistoryRecord],
    ) {
        let key = Self::session_key(&labels.agent_id, &labels.session_id);
        let mut created = false;
        let entry = self.sessions.entry(key).or_insert_with(|| {
            created = true;
            SessionUsageEntry::from_labels(labels)
        });
        let labels_changed = entry.apply_labels(labels);
        let before = entry.ingested_records;
        entry.ingest(records);
        if created || labels_changed || entry.ingested_records != before {
            self.mark_dirty();
        }
    }

    pub(crate) fn sync_labels(&mut self, labels: &SessionUsageLabels) {
        let key = Self::session_key(&labels.agent_id, &labels.session_id);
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

    pub(crate) fn retire_ephemeral(&mut self, agent_id: &AgentId, session_id: &SessionId) {
        let key = Self::session_key(agent_id, session_id);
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

    pub(crate) fn anonymize_deleted(&mut self, agent_id: &AgentId, session_id: &SessionId) {
        let key = Self::session_key(agent_id, session_id);
        let Some(entry) = self.sessions.get_mut(&key) else {
            return;
        };
        if !entry.has_usage_records() {
            self.sessions.remove(&key);
        } else {
            entry.deleted = true;
            entry.clear_labels();
        }
        self.mark_dirty();
    }

    pub(crate) fn anonymize_deleted_agent(&mut self, agent_id: &AgentId) {
        let sids: Vec<_> = self
            .sessions
            .values()
            .filter(|e| &e.agent_id == agent_id)
            .map(|e| e.session_id.clone())
            .collect();
        for sid in sids {
            self.anonymize_deleted(agent_id, &sid);
        }
    }

    fn build_index_file(&self) -> UsageIndexFile {
        let (mut sessions, mut model_rollups, mut tool_rollups) =
            (BTreeMap::new(), Vec::new(), Vec::new());
        for (key, entry) in &self.sessions {
            if entry.ephemeral && entry.is_empty_shell() {
                continue;
            }
            let mut persisted = entry.clone();
            if persisted.ephemeral || persisted.deleted {
                persisted.clear_labels();
            }
            push_rollups(
                &mut model_rollups,
                key,
                std::mem::take(&mut persisted.model_rollups),
            );
            push_rollups(
                &mut tool_rollups,
                key,
                std::mem::take(&mut persisted.tool_rollups),
            );
            sessions.insert(key.clone(), persisted);
        }
        UsageIndexFile {
            schema_version: INDEX_SCHEMA_VERSION,
            sessions,
            model_rollups,
            tool_rollups,
        }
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

    pub(crate) fn query(
        &self,
        request: &UsageQueryRequest,
        now_ms: i64,
        extra_empty_live: &[SessionUsageLabels],
    ) -> UsageQueryResult {
        let sk = Self::session_key;
        let extra: Vec<_> = extra_empty_live
            .iter()
            .filter(|l| !self.sessions.contains_key(&sk(&l.agent_id, &l.session_id)))
            .map(SessionUsageEntry::from_labels)
            .collect();
        let refs: Vec<&SessionUsageEntry> = self.sessions.values().chain(extra.iter()).collect();
        query::aggregate_usage(&refs, request, now_ms)
    }
}

fn rec_model(r: &HistoryRecord) -> String {
    r.usage_model
        .as_ref()
        .map_or("unknown", |m| m.as_str())
        .into()
}

fn push_rollups<K, S>(d: &mut Vec<(String, K, S)>, sk: &str, m: BTreeMap<K, S>) {
    d.extend(m.into_iter().map(|(k, v)| (sk.into(), k, v)));
}
