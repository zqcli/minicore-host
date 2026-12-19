//! Authoritative in-session transcript, provenance, branching, and usage-sink push boundary.
pub(super) mod append;
pub(super) mod native;
pub(super) mod provenance;
pub(super) mod read;
pub(super) mod saved;
#[cfg(test)]
mod tests;
pub(super) mod tree;

use super::*;
use crate::session::compactor::ProjectionAtSource;
use crate::storage::LegacyExecutionBaseline;
use crate::storage::{CompactionProjection, HistoryTree};
use crate::usage::{SessionUsageLabels, SessionUsageSink, UsageRecordFact};

pub(super) use crate::backend::{origin_for, resolve_record_execution};

pub(super) fn execution_origin(state: &SessionState) -> HistoryExecutionOrigin {
    let source = state
        .runner
        .active
        .as_ref()
        .map_or(&state.info.config.source, |a| &a.info.config.source);
    origin_for(&state.binding.agent_id, source)
}

pub(in crate::session) struct TranscriptState {
    pub(in crate::session) records: Option<Arc<Vec<HistoryRecord>>>,
    pub(in crate::session) runtime_items: Arc<Vec<HistoryItem>>,
    pub(in crate::session) provenance: provenance::InputProvenance,
    pub(in crate::session) position: u64,
    pub(in crate::session) flushed_position: u64,
    pub(in crate::session) inherited_len: u64,
    pub(in crate::session) projection: Option<ProjectionAtSource>,
    pub(in crate::session) tree: Arc<HistoryTree>,
    pub(in crate::session) cold_tree: Option<HistoryTree>,
    pub(in crate::session) cold_cache: Option<read::ColdHistoryCache>,
    /// Cold history failed to reconcile with usage. Not a Runner block or a ledger row.
    usage_fault: Option<Box<Fault>>,
    pub(in crate::session) loaded: bool,
    pub(in crate::session) preview_needs_history: bool,
}

impl TranscriptState {
    /// Physical metadata and partial observations have no Runtime index.
    pub(super) fn assistant_origins<'a>(
        &'a self,
        legacy: Option<&'a LegacyExecutionBaseline>,
    ) -> impl Iterator<Item = (usize, Option<HistoryExecutionOrigin>)> + 'a {
        let records = self
            .records
            .as_deref()
            .map(Vec::as_slice)
            .unwrap_or_default();
        self.tree
            .route()
            .iter()
            .rev()
            .map(|&index| &records[index])
            .filter(|record| {
                matches!(
                    record.entry,
                    HistoryEntry::Input { .. } | HistoryEntry::Runtime { .. }
                )
            })
            .zip((0..self.runtime_items.len()).rev())
            .filter(|(record, _)| {
                matches!(
                    record.entry,
                    HistoryEntry::Runtime {
                        item: HistoryItem::Assistant(_),
                        ..
                    }
                )
            })
            .map(move |(record, index)| (index, resolve_record_execution(record, legacy)))
    }

    pub(in crate::session) fn new(
        _id: &SessionId,
        _created_at: Timestamp,
        mode: StorageMode,
        history: Vec<HistoryItem>,
    ) -> (Self, Option<Vec<HistoryRecord>>) {
        let records = (mode == StorageMode::Memory).then(Vec::new);
        let tree = Arc::new(HistoryTree::default());
        let position = history.len() as u64;
        let flushed_position = 0;
        let state = Self {
            records: records.clone().map(Arc::new),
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
        self.tree = Arc::new(HistoryTree::default());
        self.cold_tree = None;
        self.cold_cache = None;
        self.projection = None;
        self.loaded = false;
    }

    pub(in crate::session) fn push_record(&mut self, record: HistoryRecord) -> Result<(), Fault> {
        let records = self
            .records
            .as_mut()
            .ok_or_else(|| err(FaultKind::SessionHistoryLoadFailed, "history is not loaded"))?;
        Arc::make_mut(&mut self.tree)
            .push(&record.entry)
            .map_err(|e| err(FaultKind::SessionHistoryLoadFailed, e.to_string()))?;
        Arc::make_mut(records).push(record);
        self.position += 1;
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
            .map(Vec::as_slice)
            .unwrap_or_default()
            .get(flushed..)
            .unwrap_or_default()
            .to_vec()
    }

    pub(in crate::session) fn replace_history(
        &mut self,
        entries: Vec<HistoryRecord>,
        info: &mut SessionInfo,
        first_preview: Option<&str>,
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
                        source: MessageSource::User {},
                        user,
                        ..
                    } => Some((*received_at, user.input.as_text())),
                    _ => None,
                })
                .min_by_key(|(ts, _)| *ts)
                .map(|(_, t)| input::first_user_preview(t));
            info.first_user_preview = first.or_else(|| first_preview.map(str::to_owned));
            self.preview_needs_history = false;
        }
        self.position = entries.len() as u64;
        self.flushed_position = entries.len() as u64;
        self.tree = Arc::new(tree);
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
        self.records = Some(Arc::new(entries));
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
    ) -> Result<Option<Vec<UsageRecordFact>>, Fault> {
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
        Ok(cold.map(|rows| filter_usage_records(&rows, floor)))
    }

    pub(in crate::session) fn labels_from_state(
        state: &SessionState,
        agent_name: Option<String>,
    ) -> Option<SessionUsageLabels> {
        if state.lifecycle.reclaimed {
            return None;
        }
        Some(SessionUsageLabels {
            binding_revision: state.binding.binding_revision,
            metadata_revision: state.metadata_revision,
            agent_id: state.info.agent_id.clone(),
            session_id: state.info.id.clone(),
            agent_name,
            title: state.info.title.clone(),
            preview: state.info.first_user_preview.clone(),
            is_delegated: state.info.delegated_by.is_some(),
            ephemeral: state.info.mode == StorageMode::Memory,
            delegated_by: state.info.delegated_by.clone(),
            delegation_root: state.info.delegation_root.clone(),
            member_name: state.team.member_name.clone(),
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
    ) -> Vec<UsageRecordFact> {
        if labels.is_none() || self.upgrade_usage_sink().is_none() {
            return Vec::new();
        }
        filter_usage_records(records, inherited_len)
    }

    pub(in crate::session) fn push_filtered_usage_records(
        &self,
        labels: Option<SessionUsageLabels>,
        filtered: Vec<UsageRecordFact>,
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
        let ingested = sink.ingested_position(&self.id);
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
            sink.record_records(&labels, tail);
        }
        if recovering {
            self.lock().transcript.usage_fault = None;
        }
    }
}

fn confirmed_records(records: &[HistoryRecord], flushed_position: u64) -> &[HistoryRecord] {
    &records[..records.partition_point(|record| record.position < flushed_position)]
}

fn filter_usage_records(records: &[HistoryRecord], floor: u64) -> Vec<UsageRecordFact> {
    records[records.partition_point(|r| r.position < floor)..]
        .iter()
        .filter_map(UsageRecordFact::extract)
        .collect()
}
