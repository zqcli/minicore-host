//! Persist the v7 usage ledger and validate Session identities and rollup references.
use super::bucket::{ModelRollupKey, ModelRollupStats, ToolRollupKey, ToolRollupStats};
use super::tracker::{INDEX_SCHEMA_VERSION, SessionUsageEntry};
use crate::storage::strict_json::ObjectFields;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::{fs, path::Path};

type Sessions = BTreeMap<String, SessionUsageEntry>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UsageIndexFile<S = Sessions> {
    schema_version: u32,
    sessions: S,
    model_rollups: Vec<(String, ModelRollupKey, ModelRollupStats)>,
    tool_rollups: Vec<(String, ToolRollupKey, ToolRollupStats)>,
}

impl UsageIndexFile {
    pub(super) fn from_sessions<'a>(
        entries: impl Iterator<Item = (&'a String, &'a SessionUsageEntry)>,
    ) -> Self {
        let mut file = Self {
            schema_version: INDEX_SCHEMA_VERSION,
            sessions: Sessions::new(),
            model_rollups: Vec::new(),
            tool_rollups: Vec::new(),
        };
        for (key, entry) in entries {
            let mut persisted = entry.clone();
            if persisted.ephemeral || persisted.deleted {
                persisted.clear_labels();
            }
            file.model_rollups.extend(
                std::mem::take(&mut persisted.model_rollups)
                    .into_iter()
                    .map(|(k, v)| (key.clone(), k, v)),
            );
            file.tool_rollups.extend(
                std::mem::take(&mut persisted.tool_rollups)
                    .into_iter()
                    .map(|(k, v)| (key.clone(), k, v)),
            );
            file.sessions.insert(key.clone(), persisted);
        }
        file
    }
}

// ObjectFields rejects duplicate keys and defers entry decoding until the version is known.
impl UsageIndexFile<ObjectFields<'_>> {
    fn into_sessions(self) -> io::Result<Sessions> {
        if self.schema_version != INDEX_SCHEMA_VERSION {
            return Err(invalid(format!(
                "unsupported usage index schema version {} (expected {INDEX_SCHEMA_VERSION})",
                self.schema_version
            )));
        }
        let mut sessions = Sessions::new();
        for (key, raw) in self.sessions.0 {
            let mut entry: SessionUsageEntry = serde_json::from_str(raw.get()).map_err(corrupt)?;
            if key != entry.session_id.as_str() {
                return Err(invalid("usage Session key disagrees with identity"));
            }
            if entry.ephemeral || entry.deleted {
                entry.clear_labels();
            }
            sessions.insert(key, entry);
        }
        for (sk, key, stats) in self.model_rollups {
            let entry = sessions
                .get_mut(&sk)
                .ok_or_else(|| invalid("orphan model rollup"))?;
            if entry.model_rollups.insert(key, stats).is_some() {
                return Err(invalid("duplicate model rollup"));
            }
        }
        for (sk, key, stats) in self.tool_rollups {
            let entry = sessions
                .get_mut(&sk)
                .ok_or_else(|| invalid("orphan tool rollup"))?;
            if entry.tool_rollups.insert(key, stats).is_some() {
                return Err(invalid("duplicate tool rollup"));
            }
        }
        Ok(sessions)
    }
}

fn corrupt(error: serde_json::Error) -> io::Error {
    invalid(format!("corrupt usage index: {error}"))
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

pub(crate) fn read_index_file(root: &Path) -> io::Result<Option<Sessions>> {
    let bytes = match fs::read(root.join("usage/index.json")) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let file: UsageIndexFile<ObjectFields<'_>> = serde_json::from_slice(&bytes).map_err(corrupt)?;
    file.into_sessions().map(Some)
}

pub(crate) fn write_index_file(root: &Path, payload: &UsageIndexFile) -> io::Result<()> {
    let dir = root.join("usage");
    fs::create_dir_all(&dir)?;
    let mut tmp = tempfile::NamedTempFile::new_in(&dir)?;
    tmp.write_all(&serde_json::to_vec(payload)?)?;
    tmp.as_file().sync_all()?;
    tmp.persist(dir.join("index.json")).map_err(|e| e.error)?;
    #[cfg(unix)]
    fs::File::open(dir)?.sync_all()?;
    Ok(())
}
