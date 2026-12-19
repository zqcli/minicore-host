use crate::storage::{
    HistoryRecord, HistoryTree, LegacyExecutionBaseline, SessionJournal, SessionStore,
    StorageError, TREE_INDEX_PAGE_SIZE, TreeIndexMeta, TreeIndexNode, TreeIndexPage,
};
use minicore_host_protocol::{
    AgentId, AgentSource, Fault, FaultDetails,
    FaultKind::{self, SessionHistoryLoadFailed as LoadErr, SessionHistoryWriteFailed as WriteErr},
    HistoryExecutionOrigin, HistoryLoadDetails, SessionTreeRequest, StorageMode, TurnId,
    UsageScope,
};
use std::sync::{Arc, Mutex, RwLock};
use std::{future::Future, pin::Pin};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type SaveFuture<'a> = BoxFuture<'a, Result<(), Fault>>;
/// Narrow save ownership boundary. Disk work runs outside owner state locks.
pub type LoadFuture<'a> = BoxFuture<'a, Result<Vec<HistoryRecord>, Fault>>;
/// A validated cold snapshot, or None when the existing execution owner has
/// acquired the journal and must publish its accepted history instead.
pub type HistoryReadFuture<'a> = BoxFuture<'a, Result<Option<Vec<HistoryRecord>>, Fault>>;
/// Small derived browsing checkpoint, not an execution or save acknowledgement.
/// At most one physical page is copied, independently of full history size.
pub struct TreeCheckpoint {
    pub records_len: u64,
    pub total_nodes: u64,
    pub selected: Option<TurnId>,
    pub selected_offset: Option<u64>,
    pub tail: Vec<TreeIndexNode>,
}
pub type TreePageFuture<'a> = BoxFuture<'a, Result<Option<TreeIndexPage>, Fault>>;

fn unsupported<T: Send + 'static>(msg: &'static str) -> BoxFuture<'static, Result<T, Fault>> {
    let err = Fault::new(LoadErr, msg);
    Box::pin(async move { Err(err) })
}

pub trait HistoryBackend: Send + Sync + std::any::Any {
    fn mode(&self) -> StorageMode;
    /// Original entries in save order. Partials never enter Runtime context.
    fn load(&self) -> LoadFuture<'_>;
    /// Observe cold content without loading execution.
    fn read_cold(&self) -> HistoryReadFuture<'_> {
        unsupported("this history backend does not support cold content reads")
    }
    /// Derived preview page; None lets custom backends use their native index.
    fn tree_page(&self, _request: SessionTreeRequest) -> TreePageFuture<'_> {
        Box::pin(async { Ok(None) })
    }
    /// Best-effort display cache only; a miss is rebuilt from native history.
    fn checkpoint_tree(&self, _checkpoint: TreeCheckpoint) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
    /// Read validated records of one saved Turn without loading execution.
    /// Resolve execution using physical journal positions before translating
    /// records into branch-relative positions.
    fn read_saved_turn(
        &self,
        _id: &TurnId,
        _legacy: Option<LegacyExecutionBaseline>,
    ) -> LoadFuture<'_> {
        unsupported("this history backend does not support saved Turn reads")
    }
    fn append<'a>(&'a self, entries: Vec<HistoryRecord>) -> SaveFuture<'a>;
    /// True when the backend is in a state where retrying an append of unsaved
    /// in-memory tail records is safe (either directly or after prefix-verified reopen).
    fn can_retry_append(&self) -> bool {
        true
    }
    /// Re-verifies and reopens a pre-write stale-stamp journal only when on-disk
    /// history exactly matches the confirmed prefix.
    fn verify_and_reopen_for_retry(&self, _confirmed_prefix: Vec<HistoryRecord>) -> SaveFuture<'_> {
        Box::pin(async { Ok(()) })
    }
    /// Called by a fenced owner after actual workers have returned to release handles.
    fn release(&self) -> BoxFuture<'_, Result<(), Fault>> {
        Box::pin(async { Ok(()) })
    }
    /// Releases any open loaded journal state when returning to `Residency::Unloaded`.
    fn unload(&self) {}
}

/// In-memory [`HistoryBackend`] backing transient/test sessions.
pub struct MemoryHistory {
    state: Mutex<Option<Vec<HistoryRecord>>>,
}
impl Default for MemoryHistory {
    fn default() -> Self {
        Self::new()
    }
}
impl MemoryHistory {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(Some(Vec::new())),
        }
    }
    pub(crate) fn seed(&self, entries: Vec<HistoryRecord>) {
        *self.state.lock().unwrap() = Some(entries);
    }
    fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Vec<HistoryRecord>) -> Result<T, Fault>,
    ) -> BoxFuture<'_, Result<T, Fault>> {
        let res = match &mut *self.state.lock().unwrap() {
            Some(r) => f(r),
            None => Err(retired_history()),
        };
        Box::pin(async move { res })
    }
}
impl HistoryBackend for MemoryHistory {
    fn mode(&self) -> StorageMode {
        StorageMode::Memory
    }
    fn load(&self) -> LoadFuture<'_> {
        self.run(|r| Ok(r.clone()))
    }
    fn read_cold(&self) -> HistoryReadFuture<'_> {
        self.run(|r| Ok(Some(r.clone())))
    }
    fn read_saved_turn(
        &self,
        id: &TurnId,
        legacy: Option<LegacyExecutionBaseline>,
    ) -> LoadFuture<'_> {
        self.run(|r| saved_turn_records(r, id, legacy.as_ref()))
    }
    fn append<'a>(&'a self, entries: Vec<HistoryRecord>) -> SaveFuture<'a> {
        self.run(|r| {
            r.extend(entries);
            Ok(())
        })
    }
    fn release(&self) -> BoxFuture<'_, Result<(), Fault>> {
        *self.state.lock().unwrap() = None;
        Box::pin(async { Ok(()) })
    }
}

/// A save task retains the journal and its exclusive root guard even if the
/// caller abandons its future. This disk-only mutex is never an owner/access lock.
pub struct JournalHistory {
    mode: StorageMode,
    state: Arc<Mutex<JournalState>>,
    store: Arc<RwLock<Option<SessionStore>>>,
}
#[derive(Default)]
struct JournalState {
    store: Arc<RwLock<Option<SessionStore>>>,
    journal: Option<SessionJournal>,
    stale_stamp: bool,
    tree_index_ready: bool,
    #[cfg(test)]
    tree_native_reads: usize,
    #[cfg(test)]
    cold_native_reads: usize,
    #[cfg(test)]
    failure: Option<TestAppendFault>,
    #[cfg(test)]
    read_gate: Option<Arc<TestReadGate>>,
}
impl JournalState {
    fn store(&self) -> Result<SessionStore, Fault> {
        self.store
            .read()
            .unwrap()
            .clone()
            .ok_or_else(retired_history)
    }
    fn maybe_block(&self) {
        #[cfg(test)]
        if let Some(g) = &self.read_gate {
            g.block();
        }
    }
}
impl JournalHistory {
    pub fn new(store: SessionStore) -> Self {
        let (mode, store) = (store.mode(), Arc::new(RwLock::new(Some(store))));
        let state = Arc::new(Mutex::new(JournalState {
            store: Arc::clone(&store),
            ..Default::default()
        }));
        Self { mode, store, state }
    }
    fn spawn<'a, T: Send + 'static>(
        &self,
        kind: FaultKind,
        f: impl FnOnce(&mut JournalState) -> Result<T, Fault> + Send + 'static,
    ) -> BoxFuture<'a, Result<T, Fault>> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || f(&mut state.lock().unwrap()))
                .await
                .map_err(|_| Fault::new(kind, "history worker did not return"))?
        })
    }
}

impl HistoryBackend for JournalHistory {
    fn mode(&self) -> StorageMode {
        self.mode
    }
    fn load(&self) -> LoadFuture<'_> {
        self.spawn(LoadErr, |cur| {
            let store = cur.store()?;
            cur.journal.take();
            cur.stale_stamp = false;
            let journal = store.open_journal().map_err(load_fault)?;
            let recs = journal.loaded_records().to_vec();
            let src = journal.tree_index_source();
            cur.tree_index_ready = store.read_tree_page(None, 1).ok().flatten().is_some()
                || HistoryTree::from_records(&recs)
                    .ok()
                    .and_then(|t| t.write_index(&store, src, recs.len() as u64).ok())
                    .is_some();
            cur.journal = Some(journal);
            Ok(recs)
        })
    }
    fn read_cold(&self) -> HistoryReadFuture<'_> {
        self.spawn(LoadErr, |cur| {
            let store = cur.store()?;
            if cur.journal.is_some() {
                return Ok(None);
            }
            cur.maybe_block();
            #[cfg(test)]
            {
                cur.cold_native_reads += 1;
            }
            Ok(Some(store.read_history().map_err(load_fault)?.records))
        })
    }
    fn tree_page(&self, req: SessionTreeRequest) -> TreePageFuture<'_> {
        let (state, slot) = (Arc::clone(&self.state), Arc::clone(&self.store));
        Box::pin(async move {
            tokio::task::spawn_blocking(move || tree_page_blocking(&slot, &state, req))
                .await
                .map_err(|_| Fault::new(LoadErr, "tree worker failed"))?
        })
    }
    fn checkpoint_tree(&self, cp: TreeCheckpoint) -> BoxFuture<'_, ()> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let _ = tokio::task::spawn_blocking(move || -> Result<(), StorageError> {
                let cur = state.lock().unwrap();
                let (Some(j), Ok(store)) = (cur.journal.as_ref(), cur.store()) else {
                    return Ok(());
                };
                if !cur.tree_index_ready || j.positions().persisted != Some(cp.records_len) {
                    return Ok(());
                }
                if !cp.tail.is_empty() {
                    store.write_tree_page((cp.total_nodes - 1) / TREE_INDEX_PAGE_SIZE, &cp.tail)?;
                }
                store
                    .publish_tree_index(&TreeIndexMeta {
                        source: j.tree_index_source(),
                        records_len: cp.records_len,
                        total_nodes: cp.total_nodes,
                        selected: cp.selected,
                        selected_offset: cp.selected_offset,
                    })
                    .map(|_| ())
            })
            .await;
        })
    }
    fn read_saved_turn(
        &self,
        id: &TurnId,
        legacy: Option<LegacyExecutionBaseline>,
    ) -> LoadFuture<'_> {
        let id = id.clone();
        self.spawn(LoadErr, move |cur| {
            let store = cur.store()?;
            cur.maybe_block();
            match &cur.journal {
                Some(j) => saved_turn_records(j.loaded_records(), &id, legacy.as_ref()),
                None => saved_turn_records(
                    &store.read_history().map_err(load_fault)?.records,
                    &id,
                    legacy.as_ref(),
                ),
            }
        })
    }
    fn append<'a>(&'a self, entries: Vec<HistoryRecord>) -> SaveFuture<'a> {
        self.spawn(WriteErr, move |cur| {
            let store = cur.store()?;
            let journal = match &mut cur.journal {
                Some(j) => j,
                None => cur
                    .journal
                    .insert(store.open_journal().map_err(load_fault)?),
            };
            #[cfg(test)]
            if let Some(f) = cur.failure.take() {
                use crate::storage::testing::{AppendFailure as A, append_batch_with_failure};
                let f = match f {
                    TestAppendFault::NoWrite => A::BeforeWrite,
                    TestAppendFault::FullWrite => A::BeforeFileSync,
                    TestAppendFault::Prefix(n) => A::AfterPrefix(n),
                };
                return append_batch_with_failure(journal, entries, f)
                    .map(|_| ())
                    .map_err(write_fault);
            }
            journal.append_batch(entries).map_err(write_fault)?;
            Ok(())
        })
    }
    fn can_retry_append(&self) -> bool {
        let cur = self.state.lock().unwrap();
        cur.stale_stamp || cur.journal.as_ref().is_some_and(|j| !j.is_uncertain())
    }
    fn verify_and_reopen_for_retry(&self, confirmed_prefix: Vec<HistoryRecord>) -> SaveFuture<'_> {
        self.spawn(WriteErr, move |cur| {
            if cur.journal.as_ref().is_some_and(|j| j.is_ready()) {
                return Ok(());
            }
            if !cur.stale_stamp && !cur.journal.as_ref().is_some_and(|j| j.is_stale_stamp()) {
                return Err(Fault::new(
                    WriteErr,
                    "history write state is uncertain; refusing to overwrite or drop unsaved records",
                ));
            }
            let store = cur.store()?;
            cur.stale_stamp = true;
            drop(cur.journal.take());
            let reopened = store.open_journal().map_err(write_fault)?;
            if reopened.loaded_records() != confirmed_prefix.as_slice() {
                return Err(Fault::new(
                    WriteErr,
                    "history on disk no longer matches the confirmed prefix",
                ));
            }
            cur.tree_index_ready = false;
            cur.stale_stamp = false;
            cur.journal = Some(reopened);
            Ok(())
        })
    }
    fn unload(&self) {
        let mut cur = self.state.lock().unwrap();
        let journal = cur.journal.take();
        cur.stale_stamp = false;
        cur.tree_index_ready = false;
        drop((cur, journal));
    }
    fn release(&self) -> BoxFuture<'_, Result<(), Fault>> {
        self.spawn(WriteErr, |cur| {
            cur.stale_stamp = false;
            drop(cur.journal.take());
            drop(cur.store.write().unwrap().take());
            Ok(())
        })
    }
}

fn parse_tree(records: &[HistoryRecord]) -> Result<HistoryTree, Fault> {
    HistoryTree::from_records(records).map_err(|e| Fault::new(LoadErr, e.to_string()))
}

fn tree_page_blocking(
    slot: &RwLock<Option<SessionStore>>,
    state: &Mutex<JournalState>,
    req: SessionTreeRequest,
) -> Result<Option<TreeIndexPage>, Fault> {
    let page = |s: &SessionStore| s.read_tree_page(req.offset, req.limit).ok().flatten();
    if let Some(p) = page(slot.read().unwrap().as_ref().ok_or_else(retired_history)?) {
        return Ok(Some(p));
    }
    #[cfg_attr(not(test), allow(unused_mut))]
    let mut cur = state.lock().unwrap();
    let store = cur.store()?;
    if cur.journal.is_some() {
        return Ok(None);
    }
    if let Some(p) = page(&store) {
        return Ok(Some(p));
    }
    #[cfg(test)]
    {
        cur.tree_native_reads += 1;
    }
    let source = store.tree_index_source().map_err(load_fault)?;
    let records = store.read_history().map_err(load_fault)?.records;
    let tree = parse_tree(&records)?;
    let _ = tree.write_index(&store, source, records.len() as u64);
    let total = tree.nodes().len() as u64;
    let sel = tree
        .selected_offset()
        .unwrap_or(0)
        .saturating_sub(u64::from(req.limit) - 1);
    let start = req.offset.unwrap_or(sel).min(total);
    let end = start.saturating_add(u64::from(req.limit)).min(total);
    let meta = TreeIndexMeta {
        source,
        records_len: records.len() as u64,
        total_nodes: total,
        selected: tree.selected().cloned(),
        selected_offset: tree.selected_offset(),
    };
    let nodes = tree.index_nodes(start as usize, end as usize);
    Ok(Some(TreeIndexPage {
        meta,
        offset: start,
        nodes,
    }))
}

pub(crate) fn origin_for(agent_id: &AgentId, source: &AgentSource) -> HistoryExecutionOrigin {
    HistoryExecutionOrigin {
        agent_id: agent_id.clone(),
        source: source.clone(),
        usage_scope: UsageScope::for_source(source),
    }
}

pub(crate) fn resolve_record_execution(
    record: &HistoryRecord,
    legacy_origin: Option<&LegacyExecutionBaseline>,
) -> Option<HistoryExecutionOrigin> {
    record.execution.clone().or_else(|| {
        let legacy = legacy_origin.filter(|l| record.position < l.end_position_exclusive)?;
        Some(origin_for(&legacy.agent_id, &legacy.source))
    })
}

/// Saved-result views use the same stable branch-relative positions as history
/// pages and live events. The original on-disk envelopes are never rewritten.
fn saved_turn_records(
    records: &[HistoryRecord],
    id: &TurnId,
    legacy: Option<&LegacyExecutionBaseline>,
) -> Result<Vec<HistoryRecord>, Fault> {
    let tree = parse_tree(records)?;
    Ok(records
        .iter()
        .filter(|r| r.entry.turn_id() == Some(id))
        .map(|r| {
            let mut r = r.clone();
            if r.execution.is_none() {
                r.execution = resolve_record_execution(&r, legacy);
            }
            r.position = tree.position(r.position as usize) as u64;
            r
        })
        .collect())
}
fn retired_history() -> Fault {
    let kind = FaultKind::SessionLifecycleClosed;
    Fault::new(kind, "history resources were retired")
}
fn load_fault(error: StorageError) -> Fault {
    let pos = match &error {
        StorageError::InvalidHistory { position, .. } => Some(*position),
        StorageError::UnsupportedSchema { position, .. } => *position,
        _ => None,
    };
    let fault = Fault::new(LoadErr, error.to_string());
    let Some(p) = pos else { return fault };
    let d = HistoryLoadDetails {
        line: Some(p.line),
        byte_offset: Some(p.byte_offset),
    };
    fault
        .with_details(FaultDetails::HistoryLoad(d))
        .expect("valid history load position")
}
fn write_fault(error: StorageError) -> Fault {
    Fault::new(WriteErr, error.to_string())
}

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
            let guard = store.read().unwrap();
            assert!(guard.is_some());
            gate.block();
        })
    }
    pub(crate) fn tree_native_reads(&self) -> usize {
        self.state.lock().unwrap().tree_native_reads
    }
    pub(crate) fn cold_native_reads(&self) -> usize {
        self.state.lock().unwrap().cold_native_reads
    }
    pub(crate) fn gate_cold_read(&self, gate: Arc<TestReadGate>) {
        self.state.lock().unwrap().read_gate = Some(gate);
    }
    pub(crate) fn inject_next_append_fault(&self, failure: TestAppendFault) {
        self.state.lock().unwrap().failure = Some(failure);
    }
    pub(crate) fn overwrite_owned_history_for_test(&self, bytes: &[u8]) -> std::io::Result<()> {
        let mut s = self.state.lock().unwrap();
        let j = s
            .journal
            .as_mut()
            .ok_or_else(|| std::io::Error::other("requires live journal"))?;
        crate::storage::testing::overwrite_owned_history(j, bytes)
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::TestReadGate;
