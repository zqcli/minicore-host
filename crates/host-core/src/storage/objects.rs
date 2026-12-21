use crate::storage::{
    AgentRecord, AtomicWriteError, HostRecord, SCHEMA_VERSION, SessionJournal, SessionRecord,
    StorageError, filesystem::Directory, strict_json,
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
        let record: HostRecord<C> = read_object(&self.inner.directory, "host.json")?;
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
        let record: HostRecord<C> = read_object(&self.root.inner.directory, "host.json")?;
        if record.id != self.host_id {
            return Err(StorageError::OwnershipMismatch);
        }
        record.data.configuration.validate()?;
        Ok(record)
    }
    pub fn save_host<C: Serialize>(&self, record: &HostRecord<C>) -> Result<(), StorageError> {
        check_schema(record.schema_version)?;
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
        if !self.root.inner.directory.contains("sessions")? {
            return Ok(sessions);
        }
        let directory = self.root.inner.directory.child("sessions", false)?;
        for id in list_ids::<SessionId>(&directory)? {
            let child = directory.child(id.as_str(), false)?;
            let value = strict_json::value(&child.read_metadata("session.json")?)
                .map_err(|reason| StorageError::InvalidObject { reason })?;
            let stored_id: SessionId = serde_json::from_value(
                value.get("id").cloned().unwrap_or_default(),
            )
            .map_err(|error| StorageError::InvalidObject {
                reason: error.to_string(),
            })?;
            let agent: AgentId =
                serde_json::from_value(value.get("agent_id").cloned().unwrap_or_default())
                    .map_err(|error| StorageError::InvalidObject {
                        reason: error.to_string(),
                    })?;
            if stored_id != id || !agents.contains(&agent) {
                return Err(StorageError::OwnershipMismatch);
            }
            if sessions.insert(id, agent).is_some() {
                return Err(StorageError::InvalidObject {
                    reason: "duplicate Session ID".into(),
                });
            }
        }
        Ok(sessions)
    }
    fn check_host(&self) -> Result<(), StorageError> {
        // Only identity is needed here. The Host remains the owner of its actual
        // typed configuration and must load/validate that config during startup.
        let record: HostRecord<serde_json::Value> = self.load_host()?;
        check_schema(record.schema_version)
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
        let record: AgentRecord = read_object(&self.directory(false)?, &self.filename())?;
        self.validate(&record)?;
        Ok(record)
    }
    pub fn load(&self) -> Result<AgentRecord, StorageError> {
        self.load_record()
    }
    fn validate(&self, record: &AgentRecord) -> Result<(), StorageError> {
        check_schema(record.schema_version)?;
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
    pub fn list_sessions(&self) -> Result<Vec<SessionId>, StorageError> {
        self.load_record()?;
        Ok(self
            .host
            .discover_sessions()?
            .remove(&self.agent_id)
            .unwrap_or_default())
    }
    /// The direct owner has stopped the Agent and deleted its exact child scope.
    pub fn delete_empty(&self) -> Result<(), StorageError> {
        if !self.list_sessions()?.is_empty() {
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
        check_schema(record.schema_version)?;
        if record.id != self.session_id {
            return Err(StorageError::OwnershipMismatch);
        }
        if record.data.mode != self.mode {
            return Err(StorageError::InvalidStorageMode);
        }
        if self.mode == StorageMode::Persistent {
            self.host
                .agent(record.agent_id.clone(), self.mode)
                .load_record()?;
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
        let record = read_object(dir, "session.json")?;
        self.validate(&record)?;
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
pub(crate) fn check_schema(version: u32) -> Result<(), StorageError> {
    if version != SCHEMA_VERSION {
        Err(StorageError::UnsupportedSchema {
            found: u64::from(version),
            supported: SCHEMA_VERSION,
            position: None,
        })
    } else {
        Ok(())
    }
}
fn read_object<T: DeserializeOwned + Serialize>(
    dir: &Directory,
    name: &str,
) -> Result<T, StorageError> {
    let bytes = dir.read_metadata(name)?;
    let mut value =
        strict_json::value(&bytes).map_err(|reason| StorageError::InvalidObject { reason })?;
    let version = value
        .get("schema_version")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| StorageError::InvalidObject {
            reason: "missing or invalid schema_version".into(),
        })?;
    if version != u64::from(SCHEMA_VERSION) {
        return Err(StorageError::UnsupportedSchema {
            found: version,
            supported: SCHEMA_VERSION,
            position: None,
        });
    }
    // Value maps sort keys. Decode metadata from the original bytes so opaque
    // external-agent configurations keep their wire order across reads/saves.
    let bytes = decode_legacy_metadata(name, bytes, &mut value).map_err(|e| {
        StorageError::InvalidObject {
            reason: e.to_string(),
        }
    })?;
    let record = serde_json::from_slice(&bytes).map_err(|e| StorageError::InvalidObject {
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

// Migrate only retired fields in both the strict comparison and the wire input.
// Never reserialize opaque configuration through a sorted Value map.
fn decode_legacy_metadata(
    name: &str,
    bytes: Vec<u8>,
    value: &mut serde_json::Value,
) -> serde_json::Result<Vec<u8>> {
    use minicore_host_protocol::{BindingRevision, ExternalSessionRef};
    use serde::{Deserialize, de::Error as _};
    use serde_json::value::{RawValue, to_raw_value};

    if name == "session.json"
        && let Some(recovery) = value.get_mut("external_recovery")
        && let Some(fields) = recovery.as_object_mut()
        && let (Some(binding), Some(route)) = (
            fields.get("binding_revision"),
            fields.get("route_generation"),
        )
    {
        // 0.26.5 always wrote both coordinates. A partial pair remains invalid.
        BindingRevision::deserialize(binding)?;
        u64::deserialize(route)?;
        fields.remove("binding_revision");
        fields.remove("route_generation");
        let mut object: BTreeMap<String, &RawValue> = serde_json::from_slice(&bytes)?;
        let migrated = to_raw_value(recovery)?;
        object.insert("external_recovery".into(), &migrated);
        return serde_json::to_vec(&object);
    }
    let has_identity =
        value.get("external_recovery").is_some() || value.get("external_creation").is_some();
    let Some(data) = value
        .get_mut("data")
        .and_then(serde_json::Value::as_object_mut)
    else {
        return Ok(bytes);
    };
    let field = match name {
        "host.json" => return Ok(bytes),
        "session.json"
            if has_identity
                || ["binding_revision", "external_continuity", "legacy_origin"]
                    .iter()
                    .any(|k| data.contains_key(*k)) =>
        {
            return Ok(bytes);
        }
        "session.json" => "external_session",
        _ => "default_session_id",
    };
    let Some(old) = data.remove(field) else {
        return Ok(bytes);
    };
    let mut object: BTreeMap<String, &RawValue> = serde_json::from_slice(&bytes)?;
    let recovery;
    if field == "external_session" {
        let agy = data
            .get("effective_config")
            .and_then(|config| config.get("source"))
            .and_then(|s| s.as_str())
            == Some("agy");
        if let Some(reference) = Option::<ExternalSessionRef>::deserialize(&old)?
            && (agy || reference.external_agent.as_str() == "agy")
        {
            if reference.external_agent.as_str() != "agy"
                || reference.session_id.trim().is_empty()
                || reference.session_id.contains('\0')
            {
                return Err(serde_json::Error::custom("invalid legacy AGY identity"));
            }
            // 0.25 recorded identity only, without a profile or history proof.
            let saved = crate::storage::ExternalRecovery {
                scope: String::new(),
                reference,
            };
            value["external_recovery"]["reference"] = old;
            recovery = to_raw_value(&saved)?;
            object.insert("external_recovery".into(), &recovery);
        }
    } else {
        serde_json::from_value::<Option<SessionId>>(old)?;
    }
    let mut fields: BTreeMap<String, &RawValue> = serde_json::from_str(object["data"].get())?;
    fields.remove(field);
    let filtered = to_raw_value(&fields)?;
    object.insert("data".into(), &filtered);
    serde_json::to_vec(&object)
}
