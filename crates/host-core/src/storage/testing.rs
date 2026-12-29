//! Explicit test fixtures for real journal ownership and stored bytes.
//!
//! This non-default feature is for development dependencies. It does not provide
//! production persistence, recovery, or confirmation APIs. Callers synchronize
//! their scenarios before inspecting or corrupting an owned history file.

mod read;

pub use read::read_history_bytes;
use std::{io, path::Path};

use crate::storage::{
    HistoryEntry, HistoryRecord, LoadedHistory, SaveRange, SessionJournal, StorageError,
};
use minicore_host_runtime::history::HistoryItem;

pub trait JournalTestExt {
    fn append_entries(&mut self, entries: Vec<HistoryEntry>) -> Result<SaveRange, StorageError>;
}

pub trait LoadedHistoryTestExt {
    /// Original native transcript, never the compressed model projection.
    fn runtime_history(&self) -> Vec<HistoryItem>;
}

impl LoadedHistoryTestExt for LoadedHistory {
    fn runtime_history(&self) -> Vec<HistoryItem> {
        self.records
            .iter()
            .filter_map(HistoryRecord::runtime_item)
            .collect()
    }
}

#[derive(Clone, Copy, Debug)]
pub enum AppendFailure {
    BeforeWrite,
    AfterPrefix(usize),
    BeforeFileSync,
}

/// Run an atomic batch append, failing at the named existing storage seam.
pub fn append_batch_with_failure(
    journal: &mut SessionJournal,
    records: Vec<HistoryRecord>,
    failure: AppendFailure,
) -> Result<SaveRange, StorageError> {
    journal.append_batch_with_failure_for_test(records, failure)
}

/// Corrupt actual bytes through the existing owner's handle. This does not
/// update its stamp, accepted range, pending bytes, or persistence confirmation.
pub fn overwrite_owned_history(journal: &mut SessionJournal, bytes: &[u8]) -> io::Result<()> {
    journal.overwrite_owned_history_for_test(bytes)
}

pub fn read_history_text(path: impl AsRef<Path>) -> io::Result<String> {
    String::from_utf8(read_history_bytes(path)?)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}
