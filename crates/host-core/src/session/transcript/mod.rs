//! Authoritative in-session transcript, provenance, branching, and usage-sink push boundary.
pub(super) mod append;
pub(super) mod provenance;
pub(super) mod read;
pub(super) mod saved;
pub(super) mod tree;

use super::*;
use crate::session::compactor::ProjectionAtSource;
use crate::storage::{CompactionProjection, HistoryTree};
use crate::usage::{SessionUsageLabels, SessionUsageSink};

pub(in crate::session) struct TranscriptState {
    pub(in crate::session) records: Option<Vec<HistoryRecord>>,
    pub(in crate::session) runtime_items: Arc<Vec<HistoryItem>>,
    pub(in crate::session) provenance: provenance::InputProvenance,
    pub(in crate::session) position: u64,
    pub(in crate::session) flushed_position: u64,
    pub(in crate::session) inherited_len: u64,
    pub(in crate::session) projection: Option<ProjectionAtSource>,
    pub(in crate::session) tree: HistoryTree,
    pub(in crate::session) cold_tree: Option<HistoryTree>,
    pub(in crate::session) cold_cache: Option<read::ColdHistoryCache>,
    /// Cold history failed to reconcile with usage. Not a Runner block or a ledger row.
    usage_fault: Option<Box<Fault>>,
    pub(in crate::session) loaded: bool,
    pub(in crate::session) preview_needs_history: bool,
}

impl TranscriptState {
    pub(in crate::session) fn new(
        id: &SessionId,
        created_at: Timestamp,
        mode: StorageMode,
        history: Vec<HistoryItem>,
    ) -> (Self, Option<Vec<HistoryRecord>>) {
        let records = (mode == StorageMode::Memory).then(|| {
            history
                .iter()
                .filter_map(|item| match item {
                    HistoryItem::Summary(s) => Some(s.clone()),
                    _ => None,
                })
                .enumerate()
                .map(|(pos, summary)| {
                    HistoryRecord::at(
                        id.clone(),
                        pos as u64,
                        created_at,
                        HistoryEntry::Summary { summary },
                    )
                })
                .collect::<Vec<_>>()
        });
        let tree = HistoryTree::from_records(records.as_deref().unwrap_or_default())
            .expect("new history contains literal summaries only");
        let position = history.len() as u64;
        let flushed_position = records.as_ref().map_or(0, |r| r.len() as u64);
        let state = Self {
            records: records.clone(),
            runtime_items: Arc::new(history),
            provenance: Default::default(),
            position,
            flushed_position,
            inherited_len: 0,
            projection: None,
            tree,
            cold_tree: None,
            cold_cache: None,
            usage_fault: None,
            loaded: mode == StorageMode::Memory,
            preview_needs_history: false,
        };
        (state, records)
    }

    pub(in crate::session) fn release_cold_ram(&mut self) {
        self.records = None;
        self.runtime_items = Arc::new(Vec::new());
        self.provenance = Default::default();
        self.tree = HistoryTree::default();
        self.cold_tree = None;
        self.cold_cache = None;
        self.projection = None;
        self.loaded = false;
    }

    pub(in crate::session) fn push_record(&mut self, record: HistoryRecord) -> Result<(), Fault> {
        self.tree
            .push(&record.entry)
            .map_err(|e| err(FaultKind::SessionHistoryLoadFailed, e.to_string()))?;
        self.records
            .as_mut()
            .ok_or_else(|| err(FaultKind::SessionHistoryLoadFailed, "history is not loaded"))?
            .push(record);
        self.position += 1;
        Ok(())
    }

    pub(in crate::session) fn push_runtime_item(
        &mut self,
        item: HistoryItem,
        record: HistoryRecord,
    ) -> Result<(), Fault> {
        self.push_record(record)?;
        Arc::make_mut(&mut self.runtime_items).push(item);
        Ok(())
    }

    pub(in crate::session) fn push_input(
        &mut self,
        user: minicore_host_runtime::UserHistory,
        record: HistoryRecord,
    ) -> Result<(), Fault> {
        self.provenance
            .record(self.runtime_items.len(), &record.entry);
        self.push_record(record)?;
        Arc::make_mut(&mut self.runtime_items).push(HistoryItem::User(user));
        Ok(())
    }

    pub(in crate::session) fn unflush_tail(&self) -> Vec<HistoryRecord> {
        let flushed = self.flushed_position as usize;
        self.records
            .as_deref()
            .unwrap_or_default()
            .get(flushed..)
            .unwrap_or_default()
            .to_vec()
    }

    pub(in crate::session) fn replace_history(
        &mut self,
        entries: Vec<HistoryRecord>,
        info: &mut SessionInfo,
        messages: &[MessageRecord],
        last_outcome: &mut Option<TurnOutcome>,
    ) -> Result<(), Fault> {
        let tree = HistoryTree::from_records(&entries)
            .map_err(|e| err(FaultKind::SessionHistoryLoadFailed, e.to_string()))?;
        let (raw, provenance, projection) = route_context(&entries, &tree)?;
        if self.preview_needs_history {
            let first = entries
                .iter()
                .filter_map(|r| match &r.entry {
                    HistoryEntry::Input {
                        received_at,
                        source: MessageSource::User,
                        user,
                        ..
                    } => Some((*received_at, user.input.as_text())),
                    _ => None,
                })
                .min_by_key(|(ts, _)| *ts)
                .map(|(_, t)| t)
                .or_else(|| {
                    messages.iter().find_map(|m| {
                        (m.source == MessageSource::User).then_some(m.input.text.as_str())
                    })
                });
            info.first_user_preview = first.map(input::first_user_preview);
            self.preview_needs_history = false;
        }
        self.position = entries.len() as u64;
        self.flushed_position = entries.len() as u64;
        self.tree = tree;
        self.cold_cache = None;
        self.cold_tree = None;
        for r in &entries {
            info.last_activity_at = info.last_activity_at.max(r.recorded_at);
            if let HistoryEntry::Input { received_at, .. } = &r.entry {
                info.last_activity_at = info.last_activity_at.max(*received_at);
            }
        }
        if last_outcome.is_none() {
            *last_outcome = SessionController::history_last_outcome(&entries);
        }
        self.records = Some(entries);
        self.runtime_items = Arc::new(raw);
        self.provenance = provenance;
        self.projection = projection;
        Ok(())
    }

    pub(in crate::session) fn rebuild_context(&mut self) -> Result<(), Fault> {
        let entries = self.records.as_deref().expect("retained native history");
        let (raw, provenance, projection) = route_context(entries, &self.tree)?;
        self.runtime_items = Arc::new(raw);
        self.provenance = provenance;
        self.projection = projection;
        Ok(())
    }
}

type RouteContext = (
    Vec<HistoryItem>,
    provenance::InputProvenance,
    Option<ProjectionAtSource>,
);

fn route_context(entries: &[HistoryRecord], tree: &HistoryTree) -> Result<RouteContext, Fault> {
    let mut raw = Vec::new();
    let mut provenance = provenance::InputProvenance::default();
    let mut projection: Option<ProjectionAtSource> = None;
    for &index in tree.route() {
        let record = &entries[index];
        if let HistoryEntry::Compaction {
            source_position,
            covered_items,
            summary,
            ..
        } = &record.entry
        {
            let candidate =
                CompactionProjection::new(*source_position, *covered_items, summary.clone());
            candidate
                .validate(
                    &raw,
                    record.position,
                    projection.as_ref().map_or(0, |p| p.marker.covered_items),
                )
                .map_err(|e| err(FaultKind::SessionHistoryLoadFailed, e.to_string()))?;
            projection = Some(ProjectionAtSource {
                marker: candidate,
                source_items: raw.len(),
            });
        } else if let Some(item) = record.runtime_item() {
            provenance.record(raw.len(), &record.entry);
            raw.push(item);
        }
    }
    Ok((raw, provenance, projection))
}

impl SessionController {
    pub(in crate::session) fn read_state<T>(
        &self,
        caller: &CallerContext,
        f: impl FnOnce(&mut SessionState) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        self.access.read(caller, || {
            self.ensure_visible()?;
            let mut state = self.lock();
            f(&mut state)
        })
    }

    pub(crate) fn attach_usage_sink(&self, sink: Weak<dyn SessionUsageSink>) {
        *self.usage_sink.lock().expect("usage sink mutex poisoned") = Some(sink);
    }

    pub(crate) fn usage_recovery_failed(&self, fault: Fault) {
        let fault = fault.ensure_diagnostic_id();
        let mut state = self.lock();
        let record = diagnostics::history_failed(
            diagnostic::session_context(&self.identity()),
            &fault,
            "usage_recovery",
            state.controller_revision,
        );
        state.transcript.usage_fault = Some(Box::new(fault));
        drop(state);
        record.emit();
    }

    pub(crate) fn usage_query_labels(
        &self,
        request: &crate::usage::UsageQueryRequest,
        agent_name: &str,
    ) -> Result<Option<SessionUsageLabels>, Fault> {
        let state = self.lock();
        if let Some(fault) = state.transcript.usage_fault.as_deref()
            && request.includes_session(
                &self.agent_id,
                &self.id,
                state.info.delegated_by.as_ref(),
                state.info.delegation_root.as_ref(),
                state.info.delegated_by.is_some(),
            )
        {
            return Err(fault.clone());
        }
        if state.lifecycle.deleting {
            return Ok(None);
        }
        Ok(Self::labels_from_state(&state, Some(agent_name.to_owned())))
    }

    pub(crate) fn usage_retention_labels(
        &self,
        agent_name: Option<String>,
    ) -> Option<SessionUsageLabels> {
        Self::labels_from_state(&self.lock(), agent_name)
    }

    pub(crate) async fn usage_cold_records(
        &self,
        ingested: u64,
    ) -> Result<Option<Vec<HistoryRecord>>, Fault> {
        let floor = {
            let state = self.lock();
            if state.lifecycle.reclaimed {
                return Ok(None);
            }
            if let Some(records) = &state.transcript.records {
                return Ok(Some(filter_usage_records(
                    confirmed_records(records, state.transcript.flushed_position),
                    ingested.max(state.transcript.inherited_len),
                )));
            }
            ingested.max(state.transcript.inherited_len)
        };
        let cold = self.backend.read_cold().await?;
        let state = self.lock();
        if state.lifecycle.reclaimed {
            return Ok(None);
        }
        if let Some(records) = &state.transcript.records {
            return Ok(Some(filter_usage_records(
                confirmed_records(records, state.transcript.flushed_position),
                ingested.max(state.transcript.inherited_len),
            )));
        }
        drop(state);
        // read_cold validates the whole journal. Only its owned, uncounted tail
        // is needed by the ledger; do not clone persisted text or tool results.
        Ok(cold.map(|mut rows| {
            rows.drain(..rows.partition_point(|record| record.position < floor));
            rows.retain(is_usage_record);
            rows
        }))
    }

    pub(in crate::session) fn labels_from_state(
        state: &SessionState,
        agent_name: Option<String>,
    ) -> Option<SessionUsageLabels> {
        if state.lifecycle.reclaimed {
            return None;
        }
        Some(SessionUsageLabels {
            agent_id: state.info.agent_id.clone(),
            session_id: state.info.id.clone(),
            agent_name,
            title: state.info.title.clone(),
            preview: state.info.first_user_preview.clone(),
            default_model: state.info.config.model.to_string(),
            is_delegated: state.info.delegated_by.is_some(),
            ephemeral: state.info.mode == StorageMode::Memory,
            delegated_by: state.info.delegated_by.clone(),
            delegation_root: state.info.delegation_root.clone(),
            member_name: state.team.member_name.clone(),
            created_at_ms: u64::try_from(state.info.created_at.unix_milliseconds().max(0))
                .unwrap_or(0),
            last_activity_ms: state.info.last_activity_at.unix_milliseconds(),
        })
    }

    fn upgrade_usage_sink(&self) -> Option<Arc<dyn SessionUsageSink>> {
        self.usage_sink
            .lock()
            .expect("usage sink mutex poisoned")
            .as_ref()
            .and_then(Weak::upgrade)
    }

    pub(in crate::session) fn push_usage_labels(&self, labels: Option<SessionUsageLabels>) {
        if let (Some(labels), Some(sink)) = (labels, self.upgrade_usage_sink()) {
            sink.sync_labels(&labels);
        }
    }

    pub(in crate::session) fn prepare_usage_records(
        &self,
        labels: &Option<SessionUsageLabels>,
        inherited_len: u64,
        records: &[HistoryRecord],
    ) -> Vec<HistoryRecord> {
        if labels.is_none() || self.upgrade_usage_sink().is_none() {
            return Vec::new();
        }
        filter_usage_records(records, inherited_len)
    }

    pub(in crate::session) fn push_filtered_usage_records(
        &self,
        labels: Option<SessionUsageLabels>,
        filtered: &[HistoryRecord],
    ) {
        if filtered.is_empty() {
            return;
        }
        if let (Some(labels), Some(sink)) = (labels, self.upgrade_usage_sink()) {
            sink.record_records(&labels, filtered);
        }
    }

    pub(in crate::session) fn catch_up_loaded_usage(&self) {
        let Some(sink) = self.upgrade_usage_sink() else {
            return;
        };
        let ingested = sink.ingested_position(&self.agent_id, &self.id);
        let (labels, tail, recovering) = {
            let mut state = self.lock();
            let Some(records) = state.transcript.records.as_deref() else {
                return;
            };
            if ingested.is_some_and(|pos| state.transcript.flushed_position <= pos) {
                state.transcript.usage_fault = None;
                return;
            }
            let Some(labels) = Self::labels_from_state(&state, None) else {
                return;
            };
            let min_pos = ingested.unwrap_or(0).max(state.transcript.inherited_len);
            let tail = filter_usage_records(
                confirmed_records(records, state.transcript.flushed_position),
                min_pos,
            );
            (labels, tail, state.transcript.usage_fault.is_some())
        };
        if !tail.is_empty() {
            sink.record_records(&labels, &tail);
        }
        if recovering {
            self.lock().transcript.usage_fault = None;
        }
    }
}

fn confirmed_records(records: &[HistoryRecord], flushed_position: u64) -> &[HistoryRecord] {
    &records[..records.partition_point(|record| record.position < flushed_position)]
}

fn is_usage_record(record: &HistoryRecord) -> bool {
    !matches!(record.entry, HistoryEntry::TreeSelected { .. })
}

fn filter_usage_records(records: &[HistoryRecord], floor: u64) -> Vec<HistoryRecord> {
    records[records.partition_point(|r| r.position < floor)..]
        .iter()
        .filter(|r| is_usage_record(r))
        .cloned()
        .collect()
}
