//! Validate all Session identities and rollup foreign keys before publishing a migration.
use super::bucket::{ModelRollupKey, ModelRollupStats, ToolRollupKey, ToolRollupStats};
use super::tracker::{INDEX_SCHEMA_VERSION, SessionUsageEntry};
use crate::storage::strict_json::ObjectFields;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::{fs, path::Path};

type Sessions = BTreeMap<String, SessionUsageEntry>;

#[derive(Serialize, Deserialize)]
pub(crate) struct UsageIndexFile {
    schema_version: u32,
    #[serde(deserialize_with = "unique_sessions")]
    sessions: Sessions,
    model_rollups: Vec<(String, ModelRollupKey, ModelRollupStats)>,
    tool_rollups: Vec<(String, ToolRollupKey, ToolRollupStats)>,
}

// A plain map decoder would silently keep the last occurrence of a duplicate key.
fn unique_sessions<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Sessions, D::Error> {
    let ObjectFields(fields) = ObjectFields::deserialize(de)?;
    fields
        .into_iter()
        .map(|(key, raw)| {
            let entry = serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
            Ok((key, entry))
        })
        .collect()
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

    fn into_sessions(mut self) -> io::Result<Sessions> {
        for (sk, key, stats) in self.model_rollups {
            let entry = self
                .sessions
                .get_mut(&sk)
                .ok_or_else(|| invalid("orphan model rollup"))?;
            if entry.model_rollups.insert(key, stats).is_some() {
                return Err(invalid("duplicate model rollup"));
            }
        }
        for (sk, key, stats) in self.tool_rollups {
            let entry = self
                .sessions
                .get_mut(&sk)
                .ok_or_else(|| invalid("orphan tool rollup"))?;
            if entry.tool_rollups.insert(key, stats).is_some() {
                return Err(invalid("duplicate tool rollup"));
            }
        }
        let mut sessions = Sessions::new();
        for (key, mut entry) in self.sessions {
            let expected = if self.schema_version == 6 {
                format!("{}/{}", entry.agent_id, entry.session_id)
            } else {
                entry.session_id.to_string()
            };
            if key != expected {
                return Err(invalid("usage Session key disagrees with identity"));
            }
            if entry.ephemeral || entry.deleted {
                entry.clear_labels();
            }
            if sessions
                .insert(entry.session_id.to_string(), entry)
                .is_some()
            {
                return Err(invalid("duplicate usage Session ID"));
            }
        }
        Ok(sessions)
    }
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
    let file: UsageIndexFile =
        serde_json::from_slice(&bytes).map_err(|e| invalid(format!("corrupt usage index: {e}")))?;
    let migrate = match file.schema_version {
        6 => true,
        INDEX_SCHEMA_VERSION => false,
        other => {
            return Err(invalid(format!(
                "unsupported usage index schema version {other} (expected {INDEX_SCHEMA_VERSION})"
            )));
        }
    };
    let sessions = file.into_sessions()?;
    if migrate {
        write_index_file(root, &UsageIndexFile::from_sessions(sessions.iter()))?;
    }
    Ok(Some(sessions))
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
