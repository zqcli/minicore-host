//! One selection over a loaded, validated transcript and its active tree.
//! Record positions are physical; canonical positions count only Runtime items
//! and the single effective summary. Partial observations have no such index.
mod external;
mod native;
#[cfg(test)]
mod tests;
mod text_pack;

pub(super) use external::portable_bytes;
pub(crate) use external::project_external_structured;
pub(super) use native::NativeProjection;
#[cfg(test)]
pub(crate) use text_pack::PackedBootstrap;
pub(crate) use text_pack::{BootstrapError, estimate_tokens, pack_external_text_bootstrap};

#[cfg(test)]
use super::transcript::provenance::InputProvenance;
use crate::{
    prompt_history::{ExchangeRow, Exchanges, classify},
    storage::{CompactionProjection, HistoryEntry, HistoryRecord, HistoryTree},
};
use minicore_host_protocol::{
    BindingRevision, ExternalHistoryCoverage, HistoryScope, InputDeliveryStatus, MessageMode,
    RemoteDeliveryState, TurnId, TurnOutcome,
};
use minicore_host_runtime::{HistoryItem, LoopId, history::UserMessageKind, prompt::PromptError};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// Count encoded bytes without allocating a second response buffer.
pub(crate) struct LimitedByteCounter {
    limit: usize,
    used: usize,
}

impl LimitedByteCounter {
    pub(crate) const fn new(limit: usize) -> Self {
        Self { limit, used: 0 }
    }

    pub(crate) const fn used(&self) -> usize {
        self.used
    }

    pub(crate) const fn remaining(&self) -> usize {
        self.limit - self.used
    }
}

impl std::io::Write for LimitedByteCounter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.remaining() {
            return Err(std::io::ErrorKind::WriteZero.into());
        }
        self.used += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// `None` means the byte limit was exceeded; preserve serialization failures.
pub(crate) fn measure_json_bounded<T: serde::Serialize>(
    value: &T,
    limit: usize,
) -> Result<Option<usize>, serde_json::Error> {
    let mut counter = LimitedByteCounter::new(limit);
    match serde_json::to_writer(&mut counter, value) {
        Ok(()) => Ok(Some(counter.used())),
        Err(e) if e.io_error_kind() == Some(std::io::ErrorKind::WriteZero) => Ok(None),
        Err(e) => Err(e),
    }
}

#[test]
fn bounded_json_counts_escaped_bytes_and_preserves_encoding_errors() {
    let value = "中\n\"";
    let bytes = serde_json::to_vec(value).unwrap().len();
    assert_eq!(measure_json_bounded(&value, bytes).unwrap(), Some(bytes));
    assert_eq!(measure_json_bounded(&value, bytes - 1).unwrap(), None);
    let invalid_key = BTreeMap::from([((1, 2), true)]);
    assert!(measure_json_bounded(&invalid_key, usize::MAX).is_err());
}

#[derive(Clone, Copy)]
pub(crate) enum ProjectionScope {
    PriorToTurn { end_record_exclusive: usize },
    StrictBootstrap { end_record_exclusive: usize },
    CurrentModelRequest { current_loop_id: LoopId },
    Preview { end_record_exclusive: usize },
}

pub(crate) struct SelectedItem<'a> {
    /// Carries `position`, `entry.turn_id()`, input provenance and replay origin
    /// without duplicating stored identities or payloads.
    pub(crate) record: &'a HistoryRecord,
    pub(crate) delivery: Option<InputDeliveryStatus>,
    pub(crate) route_position: usize,
    segment: usize,
}

pub(crate) struct Selection<'a> {
    pub(crate) route_len: usize,
    pub(crate) items: Vec<SelectedItem<'a>>,
    pub(crate) coverage: ExternalHistoryCoverage,
    #[cfg(test)]
    pub(in crate::session) provenance: InputProvenance,
    current: Option<LoopId>,
    exchanges: Exchanges,
}

pub(crate) type HistorySnapshot = (Arc<Vec<HistoryRecord>>, Arc<HistoryTree>, usize);
impl super::SessionController {
    pub(crate) fn active_history_snapshot(
        &self,
        turn_id: &TurnId,
        revision: BindingRevision,
    ) -> Option<HistorySnapshot> {
        let state = self.lock();
        let active = state.runner.active.as_ref()?;
        if state.binding.binding_revision != revision
            || active.binding_revision != revision
            || &active.info.id != turn_id
        {
            return None;
        }
        Some((
            state.transcript.records.clone()?,
            state.transcript.tree.clone(),
            active.start_record,
        ))
    }
}

pub(crate) fn project_external_entry(
    entry: &HistoryEntry,
) -> Result<minicore_host_protocol::ExternalHistoryEntry, PromptError> {
    external::project(entry)
}

pub(crate) struct RouteMetadata {
    pub(crate) route_len: usize,
    pub(crate) input_delivery: BTreeMap<TurnId, InputDeliveryStatus>,
    pub(crate) compacted_before_route_pos: usize,
    latest_compaction: Option<(usize, u64)>,
}

pub(crate) fn route_metadata(
    entries: &[HistoryRecord],
    tree: &HistoryTree,
    end_record_exclusive: usize,
) -> Result<RouteMetadata, PromptError> {
    scan_route(
        entries,
        tree,
        end_record_exclusive,
        HistoryScope::EffectiveContext,
        true,
        false,
    )
}

fn scan_route(
    entries: &[HistoryRecord],
    tree: &HistoryTree,
    end: usize,
    history_scope: HistoryScope,
    observe_delivery: bool,
    strict: bool,
) -> Result<RouteMetadata, PromptError> {
    if end > entries.len() {
        return Err(PromptError::InvalidHistory);
    }
    let route = tree.route();
    let prefix = &route[..route.partition_point(|&i| i < end)];
    let mut marker = None;
    let mut covered = 0;
    let mut raw_count = 0;
    let mut delivery = BTreeMap::new();
    let mut steered = BTreeSet::new();
    for (pos, &index) in prefix.iter().enumerate() {
        let record = &entries[index];
        match &record.entry {
            HistoryEntry::Compaction {
                source_position,
                covered_items,
                summary,
                ..
            } if history_scope == HistoryScope::EffectiveContext => {
                CompactionProjection::new(*source_position, *covered_items, summary.clone())
                    .validate_metadata(record.position, covered, raw_count)
                    .map_err(|_| PromptError::InvalidHistory)?;
                covered = *covered_items;
                marker = Some((pos, covered));
            }
            HistoryEntry::Input {
                turn_id,
                mode,
                user,
                ..
            } => {
                raw_count += 1;
                if observe_delivery
                    && (*mode == MessageMode::Steer || user.kind == UserMessageKind::Steering)
                {
                    steered.insert(turn_id);
                }
            }
            HistoryEntry::Runtime { .. } => raw_count += 1,
            HistoryEntry::TurnFinished {
                turn_id,
                outcome,
                remote_delivery,
                ..
            } if observe_delivery => {
                // A subsequent session/new must not retry a failed prompt. Completed
                // native and steered Turns remain valid history even with unknown delivery.
                if strict
                    && *outcome != TurnOutcome::Completed
                    && *remote_delivery != Some(RemoteDeliveryState::Delivered)
                {
                    continue;
                }
                // A turn-level acknowledgement cannot prove delivery of later
                // steering inputs; no per-steer acknowledgement is persisted.
                let status = match remote_delivery {
                    Some(RemoteDeliveryState::NotDispatched) => InputDeliveryStatus::NotDispatched,
                    Some(RemoteDeliveryState::Delivered)
                        if *outcome == TurnOutcome::Completed && !steered.contains(turn_id) =>
                    {
                        InputDeliveryStatus::Delivered
                    }
                    _ => InputDeliveryStatus::Unknown,
                };
                delivery.insert(turn_id.clone(), status);
            }
            _ => {}
        }
    }
    // Partial observations in the covered prefix disappear without consuming coverage.
    let boundary = prefix
        .iter()
        .position(|&i| match &entries[i].entry {
            HistoryEntry::Input { .. } | HistoryEntry::Runtime { .. } if covered != 0 => {
                covered -= 1;
                false
            }
            HistoryEntry::Input { .. }
            | HistoryEntry::Runtime { .. }
            | HistoryEntry::Partial { .. } => covered == 0,
            _ => false,
        })
        .unwrap_or(prefix.len());
    Ok(RouteMetadata {
        route_len: prefix.len(),
        input_delivery: delivery,
        compacted_before_route_pos: boundary,
        latest_compaction: marker,
    })
}

/// The journal/route loader validates native exchange boundaries on ingestion.
/// Only check marker metadata against this specific active prefix here.
pub(crate) fn select_history<'a>(
    entries: &'a [HistoryRecord],
    tree: &HistoryTree,
    scope: ProjectionScope,
    history_scope: HistoryScope,
) -> Result<Selection<'a>, PromptError> {
    let strict = matches!(scope, ProjectionScope::StrictBootstrap { .. });
    let (end, current) = match scope {
        ProjectionScope::PriorToTurn {
            end_record_exclusive,
        }
        | ProjectionScope::StrictBootstrap {
            end_record_exclusive,
        }
        | ProjectionScope::Preview {
            end_record_exclusive,
        } => (end_record_exclusive, None),
        ProjectionScope::CurrentModelRequest { current_loop_id } => {
            (entries.len(), Some(current_loop_id))
        }
    };
    let metadata = scan_route(entries, tree, end, history_scope, current.is_none(), strict)?;
    let prefix = &tree.route()[..metadata.route_len];
    let mut items = Vec::new();
    #[cfg(test)]
    let mut provenance = InputProvenance::default();
    #[cfg(test)]
    let mut canonical = 0;
    let mut coverage = if let Some((route_position, compacted_items)) = metadata.latest_compaction {
        let record = &entries[prefix[route_position]];
        items.push(SelectedItem {
            record,
            route_position,
            delivery: None,
            segment: 0,
        });
        #[cfg(test)]
        {
            canonical += 1;
        }
        ExternalHistoryCoverage::CompactedEffectiveRoute { compacted_items }
    } else {
        ExternalHistoryCoverage::FullActiveRoute {}
    };
    let mut segment = 0;
    let mut last_turn = None;
    for (route_position, &index) in prefix
        .iter()
        .enumerate()
        .skip(metadata.compacted_before_route_pos)
    {
        let record = &entries[index];
        let turn = record.entry.turn_id();
        if turn != last_turn {
            segment += 1;
            last_turn = turn;
        }
        let _partial = match &record.entry {
            HistoryEntry::Input { .. } | HistoryEntry::Runtime { .. } => false,
            HistoryEntry::Partial { .. } => true,
            _ => continue,
        };
        let status = if let HistoryEntry::Input { turn_id, .. } = &record.entry
            && current.is_none()
        {
            match metadata.input_delivery.get(turn_id).copied() {
                // Also exclude interrupted Turns with no terminal record.
                None | Some(InputDeliveryStatus::NotDispatched) if strict => {
                    coverage = ExternalHistoryCoverage::Unknown {};
                    continue;
                }
                status => Some(status.unwrap_or(InputDeliveryStatus::Unknown)),
            }
        } else {
            None
        };
        #[cfg(test)]
        if current.is_none() && !_partial {
            provenance.record(canonical, &record.entry);
            canonical += 1;
        }
        items.push(SelectedItem {
            record,
            route_position,
            delivery: status,
            segment,
        });
    }
    let exchanges = classify(
        items.iter().map(|item| {
            let row = match &item.record.entry {
                HistoryEntry::Input { user, .. } => ExchangeRow::Other(user.loop_id),
                HistoryEntry::Runtime { item, .. } => item.into(),
                HistoryEntry::Partial { loop_id, .. } => ExchangeRow::Partial(*loop_id),
                HistoryEntry::Compaction { .. } => ExchangeRow::Summary,
                _ => unreachable!("selection contains only projection rows"),
            };
            (item.segment, row)
        }),
        current,
    )?;
    Ok(Selection {
        route_len: metadata.route_len,
        items,
        coverage,
        #[cfg(test)]
        provenance,
        current,
        exchanges,
    })
}
