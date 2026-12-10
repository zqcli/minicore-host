//! Native Host single-ledger event-push usage tracking and cross-session
//! aggregation (`data_root/usage/index.json`, schema v5).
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

pub(crate) use calendar::now_unix_ms;
pub(crate) use tracker::{SessionUsageLabels, UsageLedger};

pub(crate) trait SessionUsageSink: Send + Sync {
    fn record_records(
        &self,
        labels: &SessionUsageLabels,
        records: &[crate::storage::HistoryRecord],
    );
    fn sync_labels(&self, labels: &SessionUsageLabels);
}
