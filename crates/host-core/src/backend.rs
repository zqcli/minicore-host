use minicore_host_protocol::{
    Fault, FaultDetails, FaultKind, HistoryLoadDetails, PersistenceState, SessionTreeRequest,
    StorageMode, TurnId,
};
use minicore_host_storage::{
    HistoryRecord, HistoryTree, SaveRange, SessionJournal, SessionStore, TREE_INDEX_PAGE_SIZE,
    TreeIndexMeta, TreeIndexNode, TreeIndexPage,
};
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, RwLock},
};

pub type SaveFuture<'a> =
    Pin<Box<dyn Future<Output = Result<PersistenceState, Fault>> + Send + 'a>>;
/// Narrow save ownership boundary. The implementation must keep accepted
/// batches through cancellation and perform disk work outside owner state locks.
pub type LoadFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<HistoryRecord>, Fault>> + Send + 'a>>;
/// A validated cold snapshot, or None when the existing execution owner has
/// acquired the journal and must publish its accepted history instead.
pub type HistoryReadFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<Vec<HistoryRecord>>, Fault>> + Send + 'a>>;
/// Small derived browsing checkpoint, not an execution or save acknowledgement.
/// At most one physical page is copied, independently of full history size.
pub struct TreeCheckpoint {
    pub records_len: u64,
    pub total_nodes: u64,
    pub selected: Option<TurnId>,
    pub selected_offset: Option<u64>,
    pub tail: Vec<TreeIndexNode>,
}
pub type TreePageFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<TreeIndexPage>, Fault>> + Send + 'a>>;
pub trait HistoryBackend: Send + Sync + std::any::Any {
    fn mode(&self) -> StorageMode;
    /// Original entries in save order. The Session separately projects readable
    /// content and complete Runtime context; partials never enter the latter.
    fn load(&self) -> LoadFuture<'_>;
    /// Observe cold content without loading execution or reconciling a save.
    /// Custom backends opt in explicitly; reading never falls back to load.
    fn read_cold(&self) -> HistoryReadFuture<'_> {
        Box::pin(async {
            Err(Fault::new(
                FaultKind::SessionHistoryLoadFailed,
                "this history backend does not support cold content reads",
            ))
        })
    }
    /// A derived preview page. None lets custom/nonpersistent backends use their
    /// retained native index. This never acquires model execution resources.
    fn tree_page(&self, _request: SessionTreeRequest) -> TreePageFuture<'_> {
        Box::pin(async { Ok(None) })
    }
    /// Best-effort display cache only; a miss is rebuilt from native history.
    fn checkpoint_tree(
        &self,
        _checkpoint: TreeCheckpoint,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
    }
    /// Read validated records of one saved Turn without loading execution,
    /// reconciling a save, or requiring a cold journal. Loaded backends may use
    /// their existing opening baseline; the Session's current execution wins.
    fn read_saved_turn(&self, _id: &TurnId) -> LoadFuture<'_> {
        Box::pin(async {
            Err(Fault::new(
                FaultKind::SessionHistoryLoadFailed,
                "this history backend does not support saved Turn reads",
            ))
        })
    }
    fn append<'a>(&'a self, entries: Vec<HistoryRecord>) -> SaveFuture<'a>;
    /// Explicitly continue only the original retained append. Never reload,
    /// accept another batch, or infer confirmation from readable bytes.
    fn reconcile(&self) -> SaveFuture<'_> {
        Box::pin(async {
            Err(Fault::new(
                FaultKind::SessionHistoryWriteFailed,
                "this history backend cannot reconcile the original save",
            ))
        })
    }
    /// Called by a fenced owner after actual workers have returned. Implementors
    /// retaining external storage handles must release them here, not merely
    /// publish a persisted acknowledgement.
    fn release(&self) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }
}
pub struct MemoryHistory;
impl HistoryBackend for MemoryHistory {
    fn mode(&self) -> StorageMode {
        StorageMode::Memory
    }
    fn load(&self) -> LoadFuture<'_> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn append<'a>(&'a self, _entries: Vec<HistoryRecord>) -> SaveFuture<'a> {
        Box::pin(async { Ok(PersistenceState::NotApplicable) })
    }
}

/// A save task retains the journal and its exclusive root guard even if the
/// caller abandons its future. This disk-only mutex is never an owner/access lock.
pub struct JournalHistory {
    mode: StorageMode,
    state: Arc<Mutex<JournalState>>,
    // One shared store slot, not a second root lease. Valid preview reads do not
    // wait behind native decoding, and release fences both kinds of readers.
    store: Arc<RwLock<Option<SessionStore>>>,
}
struct JournalState {
    store: Arc<RwLock<Option<SessionStore>>>,
    journal: Option<SessionJournal>,
    pending: Option<PendingAppend>,
    tree_index_ready: bool,
    #[cfg(test)]
    tree_native_reads: usize,
    #[cfg(test)]
    failure: Option<TestAppendFault>,
    #[cfg(test)]
    read_gate: Option<Arc<TestReadGate>>,
}
enum PendingAppend {
    /// No journal range has been accepted yet. Opening/encoding failure cannot
    /// discard the original records or authorize a different append.
    Unaccepted(Vec<HistoryRecord>),
    Accepted(SaveRange),
}
impl JournalState {
    fn store(&self) -> Result<SessionStore, Fault> {
        self.store
            .read()
            .expect("store lock poisoned")
            .clone()
            .ok_or_else(retired_history)
    }
    fn prepare_original(&mut self) -> Result<SaveRange, Fault> {
        if self.journal.is_none() {
            self.journal = Some(self.store()?.open_journal().map_err(load_fault)?);
        }
        match self.pending.as_ref() {
            Some(PendingAppend::Accepted(range)) => Ok(*range),
            Some(PendingAppend::Unaccepted(entries)) => {
                let range = self
                    .journal
                    .as_mut()
                    .expect("opened journal")
                    .accept_batch(entries.clone())
                    .map_err(write_fault)?;
                self.pending = Some(PendingAppend::Accepted(range));
                Ok(range)
            }
            None => Err(Fault::new(
                FaultKind::SessionHistoryWriteFailed,
                "there is no original history save to continue",
            )),
        }
    }
    fn persist_original(
        &mut self,
        reconcile: bool,
    ) -> Result<minicore_host_protocol::PersistenceState, Fault> {
        let range = self.prepare_original()?;
        let journal = self.journal.as_mut().expect("opened journal");
        if !range.is_empty() && journal.pending_range() != Some(range) {
            return Err(Fault::new(
                FaultKind::SessionHistoryWriteFailed,
                "journal no longer owns the original accepted range",
            ));
        }
        let confirmation = if reconcile {
            journal.reconcile_pending()
        } else {
            journal.persist_pending()
        }
        .map_err(write_fault)?;
        if confirmation.range != range {
            return Err(Fault::new(
                FaultKind::SessionHistoryWriteFailed,
                "history confirmation does not cover the original range",
            ));
        }
        self.pending = None;
        Ok(confirmation.persistence)
    }
}
impl JournalHistory {
    pub fn new(store: SessionStore) -> Self {
        let mode = store.mode();
        let store = Arc::new(RwLock::new(Some(store)));
        Self {
            mode,
            store: Arc::clone(&store),
            state: Arc::new(Mutex::new(JournalState {
                store,
                journal: None,
                pending: None,
                tree_index_ready: false,
                #[cfg(test)]
                tree_native_reads: 0,
                #[cfg(test)]
                failure: None,
                #[cfg(test)]
                read_gate: None,
            })),
        }
    }
}
impl HistoryBackend for JournalHistory {
    fn mode(&self) -> StorageMode {
        self.mode
    }
    fn load(&self) -> LoadFuture<'_> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut current = state.lock().expect("journal mutex poisoned");
                if current.pending.is_some()
                    || current.journal.as_ref().is_some_and(|journal| {
                        journal.needs_reconciliation() || journal.pending_range().is_some()
                    })
                {
                    return Err(Fault::new(
                        FaultKind::SessionHistoryWriteFailed,
                        "the original pending save must be reconciled before history can reload",
                    ));
                }
                let store = current.store()?;
                // loaded_records is an opening baseline, not a live history cache.
                // Only a quiescent owner calls load. Never reload to manufacture
                // acknowledgement of a failed original append.
                current.journal.take();
                current.journal = Some(store.open_journal().map_err(load_fault)?);
                // Execution is already loading native history. Build only a missing
                // index here; later Turn boundaries replace one bounded tail page.
                current.tree_index_ready = store.read_tree_page(None, 1).ok().flatten().is_some();
                if !current.tree_index_ready {
                    let records = current
                        .journal
                        .as_ref()
                        .expect("opened journal")
                        .loaded_records();
                    let source = current
                        .journal
                        .as_ref()
                        .expect("opened journal")
                        .tree_index_source();
                    current.tree_index_ready = HistoryTree::from_records(records)
                        .ok()
                        .and_then(|tree| {
                            tree.write_index(&store, source, records.len() as u64).ok()
                        })
                        .unwrap_or(false);
                }
                Ok(current
                    .journal
                    .as_ref()
                    .expect("opened journal")
                    .loaded_records()
                    .to_vec())
            })
            .await
            .map_err(|_| {
                Fault::new(
                    FaultKind::SessionHistoryLoadFailed,
                    "history reader did not return a result",
                )
            })?
        })
    }
    fn read_cold(&self) -> HistoryReadFuture<'_> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let current = state.lock().expect("journal mutex poisoned");
                let store = current.store()?;
                if current.journal.is_some() || current.pending.is_some() {
                    // The existing owner must publish its actual retained data.
                    // loaded_records is only an opening baseline, never a cache.
                    return Ok(None);
                }
                // Keep the short-lived reader under the same disk-only guard as
                // load/save/release. Neither Session nor access state is locked.
                #[cfg(test)]
                if let Some(gate) = &current.read_gate {
                    gate.block();
                }
                let history = store.read_history().map_err(load_fault)?;
                Ok(Some(history.records))
            })
            .await
            .map_err(|_| {
                Fault::new(
                    FaultKind::SessionHistoryLoadFailed,
                    "history reader did not return a result",
                )
            })?
        })
    }
    fn tree_page(&self, request: SessionTreeRequest) -> TreePageFuture<'_> {
        let state = Arc::clone(&self.state);
        let store_slot = Arc::clone(&self.store);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                {
                    let slot = store_slot.read().expect("store lock poisoned");
                    let store = slot.as_ref().ok_or_else(retired_history)?;
                    if let Some(page) = store
                        .read_tree_page(request.offset, request.limit)
                        .ok()
                        .flatten()
                    {
                        return Ok(Some(page));
                    }
                } // Never wait for the journal while retaining a preview read guard.
                #[allow(unused_mut)]
                let mut current = state.lock().expect("journal mutex poisoned");
                let store = current.store()?;
                if current.journal.is_some() || current.pending.is_some() {
                    return Ok(None);
                }
                if let Some(page) = store
                    .read_tree_page(request.offset, request.limit)
                    .ok()
                    .flatten()
                {
                    return Ok(Some(page));
                }
                // The disk-only guard coalesces old/unindexed Session repair.
                // A malformed cache cannot prevent a valid conversation opening.
                #[cfg(test)]
                {
                    current.tree_native_reads += 1;
                }
                let source = store.tree_index_source().map_err(load_fault)?;
                let records = store.read_history().map_err(load_fault)?.records;
                let tree = HistoryTree::from_records(&records).map_err(|error| {
                    Fault::new(FaultKind::SessionHistoryLoadFailed, error.to_string())
                })?;
                let _ = tree.write_index(&store, source, records.len() as u64);
                let start = request
                    .offset
                    .unwrap_or_else(|| {
                        tree.selected_offset()
                            .unwrap_or(0)
                            .saturating_sub(u64::from(request.limit) - 1)
                    })
                    .min(tree.nodes().len() as u64);
                let end = start
                    .saturating_add(u64::from(request.limit))
                    .min(tree.nodes().len() as u64);
                Ok(Some(TreeIndexPage {
                    meta: TreeIndexMeta {
                        source,
                        records_len: records.len() as u64,
                        total_nodes: tree.nodes().len() as u64,
                        selected: tree.selected().cloned(),
                        selected_offset: tree.selected_offset(),
                    },
                    offset: start,
                    nodes: tree.index_nodes(start as usize, end as usize),
                }))
            })
            .await
            .map_err(|_| {
                Fault::new(
                    FaultKind::SessionHistoryLoadFailed,
                    "tree index worker did not return",
                )
            })?
        })
    }
    fn checkpoint_tree(
        &self,
        checkpoint: TreeCheckpoint,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            // Cache write failures leave a stale watermark, never a failed native
            // save. A subsequent cold browse validates and repairs the cache.
            let _ = tokio::task::spawn_blocking(
                move || -> Result<(), minicore_host_storage::StorageError> {
                    let current = state.lock().expect("journal mutex poisoned");
                    if !current.tree_index_ready
                        || current.pending.is_some()
                        || current.journal.as_ref().is_none_or(|journal| {
                            journal.positions().persisted != Some(checkpoint.records_len)
                        })
                    {
                        return Ok(());
                    }
                    let Ok(store) = current.store() else {
                        return Ok(());
                    };
                    let source = current
                        .journal
                        .as_ref()
                        .expect("checked journal")
                        .tree_index_source();
                    if !checkpoint.tail.is_empty() {
                        store.write_tree_page(
                            (checkpoint.total_nodes - 1) / TREE_INDEX_PAGE_SIZE,
                            &checkpoint.tail,
                        )?;
                    }
                    store.publish_tree_index(&TreeIndexMeta {
                        source,
                        records_len: checkpoint.records_len,
                        total_nodes: checkpoint.total_nodes,
                        selected: checkpoint.selected,
                        selected_offset: checkpoint.selected_offset,
                    })?;
                    Ok(())
                },
            )
            .await;
        })
    }
    fn read_saved_turn(&self, id: &minicore_host_protocol::TurnId) -> LoadFuture<'_> {
        let state = Arc::clone(&self.state);
        let id = id.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let current = state.lock().expect("journal mutex poisoned");
                let store = current.store()?;
                #[cfg(test)]
                if let Some(gate) = &current.read_gate {
                    gate.block();
                }
                if let Some(journal) = &current.journal {
                    // This is only the already validated opening baseline of
                    // old saved Turns, never the current execution/history cache.
                    // The Session checks current accepted ownership on both sides
                    // of this read, including finalizing and unconfirmed saves.
                    return saved_turn_records(journal.loaded_records(), &id);
                }
                // Validate the whole file before filtering. Do not accept a
                // terminal prefix from a corrupt or incomplete history file.
                let history = store.read_history().map_err(load_fault)?;
                saved_turn_records(&history.records, &id)
            })
            .await
            .map_err(|_| {
                Fault::new(
                    FaultKind::SessionHistoryLoadFailed,
                    "saved Turn reader did not return a result",
                )
            })?
        })
    }
    fn append<'a>(&'a self, entries: Vec<HistoryRecord>) -> SaveFuture<'a> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut current = state.lock().expect("journal mutex poisoned");
                current.store()?;
                if current.pending.is_some() {
                    return Err(Fault::new(
                        FaultKind::SessionHistoryWriteFailed,
                        "the original history save is still pending",
                    ));
                }
                current.pending = Some(PendingAppend::Unaccepted(entries));
                #[cfg(test)]
                if let Some(result) = current.inject_append_fault() {
                    return result;
                }
                current.persist_original(false)
            })
            .await
            .map_err(save_worker_fault)?
        })
    }
    fn reconcile(&self) -> SaveFuture<'_> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut current = state.lock().expect("journal mutex poisoned");
                current.store()?;
                current.persist_original(true)
            })
            .await
            .map_err(save_worker_fault)?
        })
    }
    fn release(&self) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send + '_>> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut current = state.lock().expect("journal mutex poisoned");
                if current.pending.is_some()
                    || current.journal.as_ref().is_some_and(|journal| {
                        journal.needs_reconciliation() || journal.pending_range().is_some()
                    })
                {
                    return Err(Fault::new(
                        FaultKind::SessionHistoryWriteFailed,
                        "cannot retire history resources with an unconfirmed original save",
                    ));
                }
                // The Session's accepted owner fence prevents future append/load.
                // This disk-only guard also waits for any already-started worker.
                let journal = current.journal.take();
                let store = current.store.write().expect("store lock poisoned").take();
                drop(current);
                drop(journal);
                drop(store);
                Ok(())
            })
            .await
            .map_err(save_worker_fault)?
        })
    }
}
/// Saved-result views use the same stable branch-relative positions as history
/// pages and live events. The original on-disk envelopes are never rewritten.
fn saved_turn_records(records: &[HistoryRecord], id: &TurnId) -> Result<Vec<HistoryRecord>, Fault> {
    let tree = minicore_host_storage::HistoryTree::from_records(records)
        .map_err(|error| Fault::new(FaultKind::SessionHistoryLoadFailed, error.to_string()))?;
    Ok(records
        .iter()
        .filter(|record| record.entry.turn_id() == Some(id))
        .map(|record| {
            let mut record = record.clone();
            record.position = tree.position(record.position as usize) as u64;
            record
        })
        .collect())
}

fn retired_history() -> Fault {
    Fault::new(
        FaultKind::SessionLifecycleClosed,
        "history resources were retired",
    )
}
fn save_worker_fault(_: tokio::task::JoinError) -> Fault {
    Fault::new(
        FaultKind::SessionHistoryWriteFailed,
        "history worker did not return a confirmation",
    )
}
fn load_fault(error: minicore_host_storage::StorageError) -> Fault {
    let position = match &error {
        minicore_host_storage::StorageError::InvalidHistory { position, .. } => Some(*position),
        minicore_host_storage::StorageError::UnsupportedSchema { position, .. } => *position,
        _ => None,
    };
    let fault = Fault::new(FaultKind::SessionHistoryLoadFailed, error.to_string());
    if let Some(position) = position {
        fault
            .with_details(FaultDetails::HistoryLoad(HistoryLoadDetails {
                line: Some(position.line),
                byte_offset: Some(position.byte_offset),
            }))
            .expect("storage positions satisfy the history load schema")
    } else {
        fault
    }
}
fn write_fault(error: minicore_host_storage::StorageError) -> Fault {
    Fault::new(FaultKind::SessionHistoryWriteFailed, error.to_string())
}

// Explicit fault fixture: the actual SessionJournal runs its existing append
// path through its owned handle and fails at a named storage seam. Acceptance,
// encoding, retained ranges, reconciliation, and locks stay in that owner. This
// is not a live filesystem/provider failure.
#[cfg(test)]
#[derive(Clone, Copy)]
pub(crate) enum TestAppendFault {
    NoWrite,
    FullWrite,
    Prefix(usize),
}
#[cfg(test)]
impl JournalHistory {
    pub(crate) fn hold_tree_preview_for_test(
        &self,
        gate: Arc<TestReadGate>,
    ) -> tokio::task::JoinHandle<()> {
        let store = Arc::clone(&self.store);
        tokio::task::spawn_blocking(move || {
            let slot = store.read().unwrap();
            assert!(slot.is_some());
            gate.block();
            drop(slot);
        })
    }
    pub(crate) fn tree_native_reads(&self) -> usize {
        self.state.lock().unwrap().tree_native_reads
    }
    pub(crate) fn gate_cold_read(&self, gate: Arc<TestReadGate>) {
        self.state.lock().unwrap().read_gate = Some(gate);
    }
    pub(crate) fn inject_next_append_fault(&self, failure: TestAppendFault) {
        self.state.lock().unwrap().failure = Some(failure);
    }
    pub(crate) fn overwrite_owned_history_for_test(&self, bytes: &[u8]) -> std::io::Result<()> {
        let mut state = self.state.lock().unwrap();
        let journal = state
            .journal
            .as_mut()
            .ok_or_else(|| std::io::Error::other("corruption fixture requires the live journal"))?;
        minicore_host_storage::testing::overwrite_owned_history(journal, bytes)
    }
}
#[cfg(test)]
impl JournalState {
    fn inject_append_fault(
        &mut self,
    ) -> Option<Result<minicore_host_protocol::PersistenceState, Fault>> {
        use minicore_host_storage::testing::{AppendFailure, persist_pending_with_failure};
        let failure = self.failure.take()?;
        Some((|| {
            self.prepare_original()?;
            let failure = match failure {
                TestAppendFault::NoWrite => AppendFailure::BeforeWrite,
                TestAppendFault::FullWrite => AppendFailure::BeforeFileSync,
                TestAppendFault::Prefix(length) => AppendFailure::AfterPrefix(length),
            };
            persist_pending_with_failure(self.journal.as_mut().expect("owned journal"), failure)
                .map(|confirmation| confirmation.persistence)
                .map_err(write_fault)
        })())
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::TestReadGate;
