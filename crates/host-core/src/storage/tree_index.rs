//! Rebuildable browsing pages, never a source of model context or execution.
//! A cold page reads only its small manifest and at most two 256-node pages. Native
//! history remains authoritative and is validated when loading execution.
use crate::storage::{SessionStore, StorageError, filesystem::Directory, journal::FileStamp};
use crate::{SessionTreeData, SessionTreeNode, session_tree::page_range};
use minicore_host_protocol::{OperationId, SessionTreeAnchor, SessionTreeRequest};
use serde::{Deserialize, Serialize};

pub const TREE_INDEX_PAGE_SIZE: u64 = 256;
const DIRECTORY: &str = "tree-index";
const MANIFEST: &str = "manifest.json";
const VERSION: u32 = 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TreeIndexSource {
    pub(crate) stamp: FileStamp,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TreeIndexMeta {
    pub source: TreeIndexSource,
    pub records_len: u64,
    pub total_nodes: u64,
    pub selected: Option<SessionTreeAnchor>,
    pub copy_anchor: Option<SessionTreeAnchor>,
    pub selected_offset: Option<u64>,
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    version: u32,
    meta: TreeIndexMeta,
}

impl SessionStore {
    pub fn tree_index_source(&self) -> Result<TreeIndexSource, StorageError> {
        source(&self.directory(false)?)
    }

    pub(crate) fn tree_index_node_count(&self) -> Result<Option<usize>, StorageError> {
        let directory = self.directory(false)?;
        if !directory.contains(DIRECTORY)? {
            return Ok(None);
        }
        let cache = directory.child(DIRECTORY, false)?;
        let current = source(&directory)?;
        Ok(read_cached::<Manifest>(&cache, MANIFEST)?
            .filter(|m| m.version == VERSION && m.meta.source == current)
            .and_then(|m| usize::try_from(m.meta.total_nodes).ok()))
    }

    /// Missing, stale or malformed derived data is a cache miss, not permission
    /// to use it for execution. The owner rebuilds through the native reader.
    pub fn read_tree_page(
        &self,
        offset: Option<u64>,
        limit: u16,
    ) -> Result<Option<SessionTreeData>, StorageError> {
        if limit == 0 || u64::from(limit) > TREE_INDEX_PAGE_SIZE {
            return Err(invalid("tree page limit must be 1..=256"));
        }
        let directory = self.directory(false)?;
        let before = source(&directory)?;
        if !directory.contains(DIRECTORY)? {
            return Ok(None);
        }
        let cache = directory.child(DIRECTORY, false)?;
        let Some(manifest) = read_cached::<Manifest>(&cache, MANIFEST)? else {
            return Ok(None);
        };
        let meta = manifest.meta;
        if manifest.version != VERSION
            || meta.source != before
            || meta
                .selected_offset
                .is_some_and(|index| index >= meta.total_nodes)
        {
            return Ok(None);
        }
        let range = page_range(
            SessionTreeRequest { offset, limit },
            meta.selected_offset,
            meta.total_nodes,
        );
        let (start, end) = (range.start, range.end);
        let mut nodes = Vec::with_capacity((end - start) as usize);
        let mut current = start;
        while current < end {
            let page = current / TREE_INDEX_PAGE_SIZE;
            let Some(cached) = read_cached::<Vec<SessionTreeNode>>(&cache, &page_name(page))?
            else {
                return Ok(None);
            };
            let base = page * TREE_INDEX_PAGE_SIZE;
            let expected = (meta.total_nodes - base).min(TREE_INDEX_PAGE_SIZE) as usize;
            if cached.len() != expected {
                return Ok(None);
            }
            let count = (end - current).min(TREE_INDEX_PAGE_SIZE - current % TREE_INDEX_PAGE_SIZE);
            nodes.extend(
                cached
                    .into_iter()
                    .skip((current - base) as usize)
                    .take(count as usize),
            );
            current += count;
        }
        if before != source(&directory)? {
            return Ok(None);
        }
        Ok(Some(SessionTreeData::page(
            meta.selected,
            meta.copy_anchor,
            start,
            meta.total_nodes,
            nodes,
        )))
    }

    /// Write one complete physical page. Rebuilds stream pages; appends replace
    /// only the tail page. Publish the manifest last with `publish_tree_index`.
    pub fn write_tree_page(
        &self,
        page: u64,
        nodes: &[SessionTreeNode],
    ) -> Result<(), StorageError> {
        if nodes.is_empty() || nodes.len() > TREE_INDEX_PAGE_SIZE as usize {
            return Err(invalid("tree cache page must contain 1..=256 nodes"));
        }
        let cache = self.directory(false)?.child(DIRECTORY, true)?;
        let bytes = serde_json::to_vec(nodes).map_err(|error| invalid(error.to_string()))?;
        cache.atomic_write(&page_name(page), &bytes)
    }

    /// Commit the cache watermark only after every changed page is written.
    /// A concurrent native append invalidates this candidate rather than
    /// publishing a stale preview as if it described the newer history.
    pub fn publish_tree_index(&self, meta: &TreeIndexMeta) -> Result<bool, StorageError> {
        let directory = self.directory(false)?;
        if meta.source != source(&directory)? {
            return Ok(false);
        }
        if meta
            .selected_offset
            .is_some_and(|index| index >= meta.total_nodes)
        {
            return Err(invalid("selected tree offset exceeds the node count"));
        }
        let cache = directory.child(DIRECTORY, true)?;
        let bytes = serde_json::to_vec(&Manifest {
            version: VERSION,
            meta: meta.clone(),
        })
        .map_err(|error| invalid(error.to_string()))?;
        cache.atomic_write(MANIFEST, &bytes)?;
        Ok(meta.source == source(&directory)?)
    }

    pub(crate) fn delete_tree_index(&self) -> Result<(), StorageError> {
        let directory = self.directory(false)?;
        if !directory.contains(DIRECTORY)? {
            return Ok(());
        }
        let cache = directory.child(DIRECTORY, false)?;
        let entries = cache.entries()?;
        if entries
            .iter()
            .any(|name| !is_cache_name(name) && !is_temporary_name(name))
        {
            return Err(StorageError::DirectoryNotEmpty);
        }
        for name in entries {
            cache.remove_file(&name)?;
        }
        drop(cache);
        directory.remove_empty_child(DIRECTORY)
    }
}

fn source(directory: &Directory) -> Result<TreeIndexSource, StorageError> {
    Ok(TreeIndexSource {
        // Metadata-only sharing must coexist with the live journal writer on
        // Windows too. This handle neither reads history nor acquires its lease.
        stamp: FileStamp::read(
            &directory.open_file("history.jsonl", false, false)?,
            &directory.path,
        )?,
    })
}

fn read_cached<T: serde::de::DeserializeOwned>(
    directory: &Directory,
    name: &str,
) -> Result<Option<T>, StorageError> {
    if !directory.contains(name)? {
        return Ok(None);
    }
    Ok(serde_json::from_slice(&directory.read_metadata(name)?).ok())
}

fn page_name(page: u64) -> String {
    format!("page-{page}.json")
}

fn is_page_name(name: &str) -> bool {
    name.strip_prefix("page-")
        .and_then(|name| name.strip_suffix(".json"))
        .and_then(|number| number.parse::<u64>().ok())
        .is_some_and(|page| page_name(page) == name)
}

fn is_cache_name(name: &str) -> bool {
    name == MANIFEST || is_page_name(name)
}

fn is_temporary_name(name: &str) -> bool {
    name.strip_prefix('.')
        .and_then(|name| name.strip_suffix(".tmp"))
        .and_then(|name| name.rsplit_once('.'))
        .is_some_and(|(target, nonce)| {
            is_cache_name(target) && nonce.parse::<OperationId>().is_ok()
        })
}

fn invalid(reason: impl Into<String>) -> StorageError {
    StorageError::InvalidObject {
        reason: reason.into(),
    }
}
