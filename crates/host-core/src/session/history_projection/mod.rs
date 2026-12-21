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
    ExternalHistoryCoverage, HistoryScope, InputDeliveryStatus, MessageMode, RemoteDeliveryState,
    TurnOutcome,
};
use minicore_host_runtime::{HistoryItem, LoopId, history::UserMessageKind, prompt::PromptError};
use std::collections::{BTreeMap, BTreeSet};

/// Count serialized bytes without building a second copy of the response.
pub(crate) struct JsonByteBudget(pub(crate) usize);
impl std::io::Write for JsonByteBudget {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(bytes.len())
            .ok_or(std::io::ErrorKind::FileTooLarge)?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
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
    segment: usize,
}

pub(crate) struct Selection<'a> {
    pub(crate) items: Vec<SelectedItem<'a>>,
    pub(crate) coverage: ExternalHistoryCoverage,
    #[cfg(test)]
    pub(in crate::session) provenance: InputProvenance,
    current: Option<LoopId>,
    exchanges: Exchanges,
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
    for &index in prefix {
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
                marker = Some(record);
            }
            HistoryEntry::Input {
                turn_id,
                mode,
                user,
                ..
            } => {
                raw_count += 1;
                if current.is_none()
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
            } if current.is_none() => {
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
                delivery.insert(turn_id, status);
            }
            _ => {}
        }
    }
    let mut items = Vec::new();
    #[cfg(test)]
    let mut provenance = InputProvenance::default();
    #[cfg(test)]
    let mut canonical = 0;
    let mut coverage = if let Some(record) = marker {
        items.push(SelectedItem {
            record,
            delivery: None,
            segment: 0,
        });
        #[cfg(test)]
        {
            canonical += 1;
        }
        ExternalHistoryCoverage::CompactedEffectiveRoute {
            compacted_items: covered,
        }
    } else {
        ExternalHistoryCoverage::FullActiveRoute {}
    };
    let mut segment = 0;
    let mut last_turn = None;
    for &index in prefix {
        let record = &entries[index];
        let turn = record.entry.turn_id();
        if turn != last_turn {
            segment += 1;
            last_turn = turn;
        }
        let partial = match &record.entry {
            HistoryEntry::Input { .. } | HistoryEntry::Runtime { .. } => false,
            HistoryEntry::Partial { .. } => true,
            _ => continue,
        };
        if covered > 0 {
            covered -= u64::from(!partial);
            continue;
        }
        let status = if let HistoryEntry::Input { turn_id, .. } = &record.entry
            && current.is_none()
        {
            match delivery.get(turn_id).copied() {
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
        if current.is_none() && !partial {
            provenance.record(canonical, &record.entry);
            canonical += 1;
        }
        items.push(SelectedItem {
            record,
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
        items,
        coverage,
        #[cfg(test)]
        provenance,
        current,
        exchanges,
    })
}
