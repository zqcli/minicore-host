use crate::storage::{
    AgentRecord, AtomicWriteError, HostRecord, SCHEMA_VERSION, SESSION_SCHEMA_VERSION,
    SessionJournal, SessionRecord, StorageError, filesystem::Directory, strict_json,
};
use minicore_host_protocol::{AgentId, HostId, SessionId, StorageMode};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
};

struct Root {
    directory: Directory,
}
/// Exclusive ownership of an actual directory inode. Every child storage handle
/// retains this guard; dropping a caller cannot release an accepted save's lock.
#[derive(Clone)]
pub struct DataRoot {
    inner: Arc<Root>,
}
impl DataRoot {
    pub fn acquire(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Ok(Self {
            inner: Arc::new(Root {
                directory: Directory::root(path.as_ref())?,
            }),
        })
    }
    pub fn load_host<C: DeserializeOwned + Serialize>(
        &self,
    ) -> Result<Option<HostRecord<C>>, StorageError> {
        if !self.inner.directory.contains("host.json")? {
            for name in ["agents", "sessions"] {
                if self.inner.directory.contains(name)?
                    && !self
                        .inner
                        .directory
                        .child(name, false)?
                        .entries()?
                        .is_empty()
                {
                    return Err(StorageError::InvalidObject {
                        reason: "stored children have no Host identity".into(),
                    });
                }
            }
            return Ok(None);
        }
        let record: HostRecord<C> =
            read_object_version(&self.inner.directory, "host.json", SCHEMA_VERSION)?;
        record.data.configuration.validate()?;
        Ok(Some(record))
    }
    pub fn canonical_path(&self) -> &Path {
        &self.inner.directory.path
    }
    pub fn host(&self, host_id: HostId) -> HostStore {
        HostStore {
            root: self.clone(),
            host_id,
        }
    }
}

#[derive(Clone)]
pub struct HostStore {
    root: DataRoot,
    host_id: HostId,
}
/// One safely opened metadata snapshot used for both attribution and recovery.
pub(crate) struct StoredSessionFile {
    pub owner: AgentId,
    directory: Directory,
    bytes: Vec<u8>,
    value: serde_json::Value,
}
impl StoredSessionFile {
    pub(crate) fn restore(
        self,
        store: &SessionStore,
    ) -> Result<SessionRecord, (&'static str, StorageError)> {
        let record = decode_object(&self.bytes, self.value, SESSION_SCHEMA_VERSION)
            .and_then(|r| {
                store.validate(&r)?;
                Ok(r)
            })
            .map_err(|err| ("/session.json", err))?;
        self.directory
            .open_file("history.jsonl", false, false)
            .map_err(|err| ("/history.jsonl", err))?;
        Ok(record)
    }
}

/// Read-only query: unknown owners are never counted as belonging to this Agent.
#[derive(Debug)]
pub struct AgentSessionListing {
    pub sessions: Vec<SessionId>,
    pub unassigned_count: usize,
}
impl HostStore {
    pub fn id(&self) -> &HostId {
        &self.host_id
    }
    pub fn canonical_path(&self) -> &Path {
        self.root.canonical_path()
    }
    pub fn load_host<C: DeserializeOwned + Serialize>(
        &self,
    ) -> Result<HostRecord<C>, StorageError> {
        let record: HostRecord<C> =
            read_object_version(&self.root.inner.directory, "host.json", SCHEMA_VERSION)?;
        if record.id != self.host_id {
            return Err(StorageError::OwnershipMismatch);
        }
        record.data.configuration.validate()?;
        Ok(record)
    }
    pub fn save_host<C: Serialize>(&self, record: &HostRecord<C>) -> Result<(), StorageError> {
        check_schema_version(u64::from(record.schema_version), SCHEMA_VERSION)?;
        record.data.configuration.validate()?;
        if record.id != self.host_id {
            return Err(StorageError::OwnershipMismatch);
        }
        write_object(&self.root.inner.directory, "host.json", record)
    }
    pub fn agent(&self, agent_id: AgentId, mode: StorageMode) -> AgentStore {
        AgentStore {
            host: self.clone(),
            agent_id,
            mode,
        }
    }
    /// Discover canonical direct-child IDs without opening their entries. Each
    /// Agent's load checks its directory safety and authoritative ownership; one
    /// unsafe child must not prevent other Agents from being initialized.
    pub fn list_agents(&self) -> Result<Vec<AgentId>, StorageError> {
        self.check_host()?;
        if !self.root.inner.directory.contains("agents")? {
            return Ok(Vec::new());
        }
        self.root.inner.directory.child("agents", false)?.entries()?.into_iter().map(|name| {
            name.strip_suffix(".json").and_then(|stem| stem.parse().ok()).ok_or(StorageError::UnsafePath {
                reason: "Agent records must use <AgentId>.json; nested storage is unsupported",
            })
        }).collect()
    }
    pub fn session(&self, session_id: SessionId, mode: StorageMode) -> SessionStore {
        SessionStore {
            host: self.clone(),
            session_id,
            mode,
        }
    }
    pub fn discover_sessions(&self) -> Result<BTreeMap<AgentId, Vec<SessionId>>, StorageError> {
        let mut grouped: BTreeMap<AgentId, Vec<SessionId>> = BTreeMap::new();
        for (id, agent) in self.discover_all_sessions()? {
            grouped.entry(agent).or_default().push(id);
        }
        Ok(grouped)
    }
    /// Only discover identities here; individual loads validate the full metadata.
    pub fn discover_all_sessions(&self) -> Result<BTreeMap<SessionId, AgentId>, StorageError> {
        let agents: BTreeSet<_> = self.list_agents()?.into_iter().collect();
        let mut sessions = BTreeMap::new();
        self.visit_session_files(|id, file| {
            let file = file.map_err(|(_, err)| err)?;
            if !agents.contains(&file.owner) {
                return Err(StorageError::OwnershipMismatch);
            }
            sessions.insert(id, file.owner);
            Ok(())
        })?;
        Ok(sessions)
    }

    /// Caller already validated Host identity. Errors of the shared collection and
    /// errors of an individual canonical child have deliberately different scopes.
    pub(crate) fn visit_session_files(
        &self,
        mut visit: impl FnMut(
            SessionId,
            Result<StoredSessionFile, (&'static str, StorageError)>,
        ) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        let root = &self.root.inner.directory;
        if !root.contains("sessions")? {
            return Ok(());
        }
        let sessions = root.child("sessions", false)?;
        for id in list_ids::<SessionId>(&sessions)? {
            let file = (|| {
                let directory = sessions.child(id.as_str(), false).map_err(|e| ("", e))?;
                let bytes = directory
                    .read_metadata("session.json")
                    .map_err(|e| ("/session.json", e))?;
                let value = metadata_value(&bytes).map_err(|e| ("/session.json", e))?;
                let owner = value
                    .get("agent_id")
                    .and_then(|s| s.as_str())
                    .and_then(|s| s.parse::<AgentId>().ok())
                    .ok_or(("/session.json", StorageError::OwnershipMismatch))?;
                if value.get("id").and_then(|s| s.as_str()) != Some(id.as_str()) {
                    return Err(("/session.json", StorageError::OwnershipMismatch));
                }
                Ok(StoredSessionFile {
                    owner,
                    directory,
                    bytes,
                    value,
                })
            })();
            visit(id, file)?;
        }
        sessions.verify_attached()
    }
    fn check_host(&self) -> Result<(), StorageError> {
        // This operation needs the binding, not a decode/serialization of all configuration.
        let root = &self.root.inner.directory;
        let value = metadata_value(&root.read_metadata("host.json")?)?;
        check_stored_version(&value, SCHEMA_VERSION)?;
        if value.get("id").and_then(|v| v.as_str()) != Some(self.host_id.as_str()) {
            return Err(StorageError::OwnershipMismatch);
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct AgentStore {
    host: HostStore,
    agent_id: AgentId,
    mode: StorageMode,
}
impl AgentStore {
    pub fn id(&self) -> &AgentId {
        &self.agent_id
    }
    pub fn mode(&self) -> StorageMode {
        self.mode
    }
    fn directory(&self, create: bool) -> Result<Directory, StorageError> {
        if self.mode != StorageMode::Persistent {
            return Err(StorageError::InvalidStorageMode);
        }
        self.host.check_host()?;
        self.host.root.inner.directory.child("agents", create)
    }
    fn filename(&self) -> String {
        format!("{}.json", self.agent_id)
    }
    pub fn load_record(&self) -> Result<AgentRecord, StorageError> {
        if self.mode != StorageMode::Persistent {
            return Err(StorageError::InvalidStorageMode);
        }
        self.host.check_host()?;
        self.load_after_host_check()
    }
    pub(crate) fn load_after_host_check(&self) -> Result<AgentRecord, StorageError> {
        let directory = self.host.root.inner.directory.child("agents", false)?;
        let record: AgentRecord =
            read_object_version(&directory, &self.filename(), SCHEMA_VERSION)?;
        self.validate(&record)?;
        Ok(record)
    }
    pub fn load(&self) -> Result<AgentRecord, StorageError> {
        self.load_record()
    }
    fn validate(&self, record: &AgentRecord) -> Result<(), StorageError> {
        check_schema_version(u64::from(record.schema_version), SCHEMA_VERSION)?;
        if record.id != self.agent_id || record.host_id != self.host.host_id {
            return Err(StorageError::OwnershipMismatch);
        }
        if record.data.mode != self.mode {
            return Err(StorageError::InvalidStorageMode);
        }
        record.data.configuration.validate()?;
        Ok(())
    }
    pub fn save(&self, record: &AgentRecord) -> Result<(), StorageError> {
        self.validate(record)?;
        if self.mode == StorageMode::Memory {
            return Ok(());
        }
        let dir = self.directory(true)?;
        let filename = self.filename();
        write_object(&dir, &filename, record)
    }
    /// Explicit query for this Agent; startup uses one Host-wide discovery pass.
    pub fn list_sessions(&self) -> Result<AgentSessionListing, StorageError> {
        self.load_record()?;
        let mut result = AgentSessionListing {
            sessions: Vec::new(),
            unassigned_count: 0,
        };
        self.host.visit_session_files(|id, file| {
            match file {
                Ok(file) if file.owner == self.agent_id => result.sessions.push(id),
                Ok(_) => (),
                Err(_) => result.unassigned_count += 1,
            }
            Ok(())
        })?;
        Ok(result)
    }
    /// Unlike a read-only listing, deletion must account for every potential child.
    pub fn delete_empty(&self) -> Result<(), StorageError> {
        self.load_record()?;
        if self
            .host
            .discover_all_sessions()?
            .values()
            .any(|owner| owner == &self.agent_id)
        {
            return Err(StorageError::DirectoryNotEmpty);
        }
        self.directory(false)?.remove_file(&self.filename())
    }
}

#[derive(Clone)]
pub struct SessionStore {
    host: HostStore,
    session_id: SessionId,
    mode: StorageMode,
}
impl SessionStore {
    pub fn id(&self) -> &SessionId {
        &self.session_id
    }
    pub fn mode(&self) -> StorageMode {
        self.mode
    }
    pub fn canonical_path(&self) -> PathBuf {
        self.host
            .canonical_path()
            .join("sessions")
            .join(self.session_id.as_str())
    }
    pub(crate) fn directory(&self, create: bool) -> Result<Directory, StorageError> {
        if self.mode != StorageMode::Persistent {
            return Err(StorageError::InvalidStorageMode);
        }
        self.host.check_host()?;
        self.host
            .root
            .inner
            .directory
            .child("sessions", create)?
            .child(self.session_id.as_str(), create)
    }
    fn validate(&self, record: &SessionRecord) -> Result<(), StorageError> {
        check_schema_version(u64::from(record.schema_version), SESSION_SCHEMA_VERSION)?;
        if record.id != self.session_id {
            return Err(StorageError::OwnershipMismatch);
        }
        if record.data.mode != self.mode {
            return Err(StorageError::InvalidStorageMode);
        }
        if record.data.parent.is_some() && !record.data.origin.is_agent() {
            return Err(StorageError::InvalidObject {
                reason: "delegated session must have agent origin".into(),
            });
        }
        if let Some(creation) = &record.external_creation
            && (record.external_recovery.is_some()
                || !creation.source.is_external()
                || creation.scope.trim().is_empty())
        {
            return Err(StorageError::InvalidObject {
                reason: "invalid external creation reservation".into(),
            });
        }
        if let Some(recovery) = &record.external_recovery
            && (recovery.scope.trim().is_empty()
                || !recovery.reference.external_agent.is_external()
                || recovery.reference.session_id.trim().is_empty()
                || recovery.reference.session_id.contains('\0'))
        {
            return Err(StorageError::InvalidObject {
                reason: "invalid external recovery identity".into(),
            });
        }
        if record.data.last_activity_at < record.data.created_at {
            return Err(StorageError::InvalidObject {
                reason: "Session activity precedes its creation".into(),
            });
        }
        if record
            .data
            .title
            .as_ref()
            .is_some_and(|title| title.trim().is_empty())
        {
            return Err(StorageError::InvalidObject {
                reason: "Session title must not be blank".into(),
            });
        }
        record
            .data
            .effective_config
            .validate()
            .map_err(|e| StorageError::InvalidObject {
                reason: e.to_string(),
            })?;
        Ok(())
    }
    fn check_parent(&self, owner: &AgentId) -> Result<(), StorageError> {
        // The enclosing operation has already checked Host identity. Only the
        // persisted Agent binding is required here, not all of its configuration.
        let dir = self.host.root.inner.directory.child("agents", false)?;
        let value = metadata_value(&dir.read_metadata(&format!("{owner}.json"))?)?;
        check_stored_version(&value, SCHEMA_VERSION)?;
        if value["id"].as_str() != Some(owner.as_str())
            || value["host_id"].as_str() != Some(self.host.id().as_str())
        {
            return Err(StorageError::OwnershipMismatch);
        }
        if value["data"]["mode"].as_str() != Some("persistent") {
            return Err(StorageError::InvalidStorageMode);
        }
        Ok(())
    }
    pub fn load(&self) -> Result<SessionRecord, StorageError> {
        let dir = self.directory(false)?;
        let record = self.load_from_directory(&dir)?;
        // Missing histories are not silently recreated after an object exists.
        dir.open_file("history.jsonl", false, false)?;
        Ok(record)
    }
    pub(in crate::storage) fn load_from_directory(
        &self,
        dir: &Directory,
    ) -> Result<SessionRecord, StorageError> {
        let record = read_object_version(dir, "session.json", SESSION_SCHEMA_VERSION)?;
        self.validate(&record)?;
        self.check_parent(&record.agent_id)?;
        Ok(record)
    }
    /// Initial admission reserves the Session ID with an exclusive directory
    /// creation. Even an empty existing directory is a conflict, not a retry.
    pub fn create(&self, record: &SessionRecord) -> Result<(), StorageError> {
        self.create_with_history(record, Vec::new())
    }
    /// Publish a new Session only after its complete inherited native history
    /// is durable. A failed seed never leaves loadable Session metadata.
    pub fn create_with_history(
        &self,
        record: &SessionRecord,
        records: Vec<crate::storage::HistoryRecord>,
    ) -> Result<(), StorageError> {
        self.validate(record)?;
        if self.mode == StorageMode::Memory {
            return Ok(());
        }
        self.host.check_host()?;
        self.check_parent(&record.agent_id)?;
        let parent = self.host.root.inner.directory.child("sessions", true)?;
        let dir = parent.create_child(self.session_id.as_str())?;
        let history = dir.open_file("history.jsonl", true, true)?;
        crate::storage::filesystem::sync_file(
            &history,
            &dir.path.join("history.jsonl"),
            "sync initial history",
        )?;
        // Close the creation write handle before acquiring the exclusive
        // history lease; Windows rejects SHARE_READ | SHARE_DELETE while any
        // writable handle remains open.
        drop(history);
        dir.sync()?;
        if !records.is_empty() {
            let mut journal = SessionJournal::persistent(self.clone(), dir.clone())?;
            journal.append_batch(records)?;
        }
        write_object(&dir, "session.json", record)
    }
    /// Update an existing object. Missing metadata is an error, never creation.
    pub fn save(&self, record: &SessionRecord) -> Result<(), StorageError> {
        self.save_classified(record)
            .map_err(AtomicWriteError::into_storage_error)
    }
    pub(crate) fn save_classified(&self, record: &SessionRecord) -> Result<(), AtomicWriteError> {
        self.validate(record)?;
        if self.mode == StorageMode::Memory {
            return Ok(());
        }
        let dir = self.directory(false)?;
        self.check_parent(&record.agent_id)?;
        dir.open_file("session.json", false, false)?;
        let bytes = serde_json::to_vec(record).map_err(|e| StorageError::InvalidObject {
            reason: e.to_string(),
        })?;
        dir.atomic_write_classified("session.json", &bytes)
    }
    pub(crate) fn sync_dir(&self) -> Result<(), StorageError> {
        self.directory(false)?.sync_dir()
    }
    /// Open the persistent history writer. Memory Sessions have no disk journal.
    pub fn open_journal(&self) -> Result<SessionJournal, StorageError> {
        let dir = self.directory(false)?;
        self.load_from_directory(&dir)?;
        dir.verify_attached()?;
        SessionJournal::persistent(self.clone(), dir)
    }
    /// Explicit deletion only. No stop, close, unload, or Drop calls this method.
    /// Existing journal writers hold a file lock, so deletion fails until their
    /// save workers have actually released the file and root handles.
    pub fn delete_closed(&self) -> Result<(), StorageError> {
        let dir = self.directory(false)?;
        let record = self.load_from_directory(&dir)?;
        if record.data.closed.is_none() {
            return Err(StorageError::InvalidObject {
                reason: "Session is not closed".into(),
            });
        }
        if dir
            .entries()?
            .iter()
            .any(|s| s != "session.json" && s != "history.jsonl" && s != "tree-index")
        {
            return Err(StorageError::DirectoryNotEmpty);
        }
        self.delete_tree_index()?;
        if dir.contains("history.jsonl")? {
            let history = dir.open_history(true)?;
            let _history = crate::storage::journal::lock_history(history, &dir.path)?;
            dir.remove_file("history.jsonl")?;
        }
        dir.remove_file("session.json")?;
        drop(dir);
        self.host
            .root
            .inner
            .directory
            .child("sessions", false)?
            .remove_empty_child(self.session_id.as_str())
    }
}

fn list_ids<I: std::str::FromStr>(dir: &Directory) -> Result<Vec<I>, StorageError> {
    dir.entries()?
        .into_iter()
        .map(|name| {
            let id = name.parse().map_err(|_| StorageError::UnsafePath {
                reason: "object directory name is not a canonical ID",
            })?;
            // Never open or follow a child while enumerating its owner. A
            // canonical ID names the fault target even when its entry is a
            // symlink, non-directory or unsafe directory. Actual object reads
            // and writes still require Directory::child's no-follow checks.
            Ok(id)
        })
        .collect()
}
fn check_schema_version(version: u64, expected: u32) -> Result<(), StorageError> {
    if version != u64::from(expected) {
        Err(StorageError::UnsupportedSchema {
            found: version,
            supported: expected,
            position: None,
        })
    } else {
        Ok(())
    }
}
fn read_object_version<T: DeserializeOwned + Serialize>(
    dir: &Directory,
    name: &str,
    expected: u32,
) -> Result<T, StorageError> {
    let bytes = dir.read_metadata(name)?;
    let value = metadata_value(&bytes)?;
    decode_object(&bytes, value, expected)
}
fn metadata_value(bytes: &[u8]) -> Result<serde_json::Value, StorageError> {
    strict_json::value(bytes).map_err(|reason| StorageError::InvalidObject { reason })
}
fn check_stored_version(value: &serde_json::Value, expected: u32) -> Result<(), StorageError> {
    let version = value
        .get("schema_version")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| StorageError::InvalidObject {
            reason: "missing or invalid schema_version".into(),
        })?;
    check_schema_version(version, expected)
}
fn decode_object<T: DeserializeOwned + Serialize>(
    bytes: &[u8],
    value: serde_json::Value,
    expected: u32,
) -> Result<T, StorageError> {
    check_stored_version(&value, expected)?;
    // Value maps sort keys. Decode metadata from the original bytes so opaque
    // external-agent configurations keep their wire order across reads/saves.
    let record = serde_json::from_slice(bytes).map_err(|e| StorageError::InvalidObject {
        reason: e.to_string(),
    })?;
    strict_json::checked(value, record).map_err(|reason| StorageError::InvalidObject { reason })
}
fn write_object<T: Serialize>(dir: &Directory, name: &str, record: &T) -> Result<(), StorageError> {
    let bytes = serde_json::to_vec(record).map_err(|e| StorageError::InvalidObject {
        reason: e.to_string(),
    })?;
    dir.atomic_write(name, &bytes)
}
