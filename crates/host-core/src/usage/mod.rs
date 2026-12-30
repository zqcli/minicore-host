//! Native Host single-ledger event-push usage tracking and cross-session
//! aggregation (`data_root/usage/index.json`, schema v9).
//!
//! Security boundary: attribution identifies the model's actual credential
//! source (if known), never its credential value.

mod bucket;
mod calendar;
mod index;
mod query;
mod tracker;

#[cfg(test)]
mod tests;

pub use minicore_host_protocol::usage::*;

pub(crate) use bucket::{is_unmetered_tool_wave, is_zero_placeholder};
pub(crate) use calendar::now_unix_ms;
pub(crate) use tracker::{LedgerLoadState, SessionUsageLabels, UsageLedger};

pub(crate) use index::{read_index_file, write_index_file};

pub(crate) trait SessionUsageSink: Send + Sync {
    fn record_records(&self, labels: &SessionUsageLabels, records: Vec<UsageRecordFact>);
    fn sync_labels(&self, labels: &SessionUsageLabels);
    fn ingested_position(&self, _session_id: &minicore_host_protocol::SessionId) -> Option<u64> {
        None
    }
}

use crate::storage::{HistoryEntry, HistoryRecord};
use minicore_host_protocol::TurnOutcome;
use minicore_host_runtime::{
    HistoryItem,
    model::{ModelCredentialSource, ModelTiming, ModelUsageSource, Usage},
    tools::ToolResultOutcome,
};

/// Only accounting data crosses the append/ledger boundary, even before bootstrap.
#[derive(Debug, PartialEq)]
pub(crate) struct UsageRecordFact {
    position: u64,
    ts: i64,
    source: Option<ModelUsageSource>,
    pub(crate) entry: UsageEntry,
}

#[derive(Debug, PartialEq)]
pub(crate) enum UsageEntry {
    Input,
    Assistant(String, Usage, Option<ModelTiming>),
    UnmeteredAssistant,
    Partial(String, Usage),
    Tool {
        tool_name: String,
        outcome: ToolResultOutcome,
        delegated_tasks: u64,
    },
    Finished(TurnOutcome),
    Utility(String, Vec<Usage>),
    Other,
}

impl UsageRecordFact {
    pub(crate) fn extract(r: &HistoryRecord) -> Option<Self> {
        let model = || {
            r.usage_model
                .as_ref()
                .map_or("unknown", |m| m.as_str())
                .to_owned()
        };
        let entry = match &r.entry {
            HistoryEntry::TreeSelected { .. } | HistoryEntry::TreeMessageSelected { .. } => {
                return None;
            }
            HistoryEntry::Input { .. } => UsageEntry::Input,
            HistoryEntry::Runtime {
                item: HistoryItem::Assistant(a),
                ..
            } => {
                if matches!(
                    r.usage_source.as_ref().map(|s| &s.credential),
                    Some(ModelCredentialSource::Profile(_))
                ) && is_unmetered_tool_wave(a)
                {
                    UsageEntry::UnmeteredAssistant
                } else {
                    UsageEntry::Assistant(a.model.as_str().into(), a.usage, a.timing)
                }
            }
            HistoryEntry::Partial { partial, .. } => partial
                .usage
                .map_or(UsageEntry::Other, |u| UsageEntry::Partial(model(), u)),
            HistoryEntry::Runtime {
                item: HistoryItem::ToolResult(t),
                ..
            } => UsageEntry::Tool {
                tool_name: t.tool_name.as_str().into(),
                outcome: t.outcome,
                // Only the launching tool owns the count. Result inputs carry
                // the same associations for provenance.
                delegated_tasks: r.delegations.len() as u64,
            },
            HistoryEntry::TurnFinished { outcome, .. } => UsageEntry::Finished(*outcome),
            HistoryEntry::Compaction { .. }
            | HistoryEntry::ExternalCompaction { .. }
            | HistoryEntry::UtilityUsage => UsageEntry::Utility(
                model(),
                r.utility_usage.iter().filter_map(|s| s.usage).collect(),
            ),
            _ => UsageEntry::Other,
        };
        Some(Self {
            position: r.position,
            ts: r.recorded_at.unix_milliseconds(),
            source: r.usage_source.clone(),
            entry,
        })
    }
}
