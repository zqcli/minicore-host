//! Native Host single-ledger event-push usage tracking and cross-session
//! aggregation (`data_root/usage/index.json`, schema v6).
//!
//! Security boundary: attribution identifies the model's actual credential
//! source (if known), never its credential value.

mod bucket;
mod calendar;
mod query;
mod tracker;

#[cfg(test)]
mod tests;

pub use minicore_host_protocol::usage::*;

pub(crate) use bucket::{is_unmetered_tool_wave, is_zero_placeholder};
pub(crate) use calendar::now_unix_ms;
pub(crate) use tracker::{
    LedgerLoadState, SessionUsageLabels, UsageLedger, read_index_file, write_index_file,
};

pub(crate) trait SessionUsageSink: Send + Sync {
    fn record_records(
        &self,
        labels: &SessionUsageLabels,
        records: &[crate::storage::HistoryRecord],
    );
    fn sync_labels(&self, labels: &SessionUsageLabels);
    fn ingested_position(
        &self,
        _agent_id: &minicore_host_protocol::AgentId,
        _session_id: &minicore_host_protocol::SessionId,
    ) -> Option<u64> {
        None
    }
}
