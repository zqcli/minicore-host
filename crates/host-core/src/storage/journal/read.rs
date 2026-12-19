//! Read and decode actual saved history without repairing or resuming execution.
use super::FileStamp;
use crate::storage::{
    FilePosition, HISTORY_SCHEMA_VERSION, HistoryEntry, HistoryProblem, HistoryRecord,
    SessionStore, StorageError, file_handle::FileHandle, strict_json,
};
use minicore_host_protocol::SessionId;
use minicore_host_runtime::history::HistoryItem;
use std::io::Read;

pub(super) fn invalid(position: FilePosition, problem: HistoryProblem) -> StorageError {
    StorageError::InvalidHistory { position, problem }
}

pub(super) fn validate_envelope(
    record: &HistoryRecord,
    session: &SessionId,
    expected: u64,
    location: FilePosition,
) -> Result<(), StorageError> {
    if record.schema_version != HISTORY_SCHEMA_VERSION {
        return Err(StorageError::UnsupportedSchema {
            found: u64::from(record.schema_version),
            supported: HISTORY_SCHEMA_VERSION,
            position: Some(location),
        });
    }
    if &record.session_id != session {
        return Err(invalid(location, HistoryProblem::WrongSession));
    }
    if record.position < expected {
        return Err(invalid(
            location,
            HistoryProblem::DuplicatePosition {
                expected,
                found: record.position,
            },
        ));
    }
    if record.position > expected {
        return Err(invalid(
            location,
            HistoryProblem::UnexpectedPosition {
                expected,
                found: record.position,
            },
        ));
    }
    if matches!(
        record.entry,
        HistoryEntry::Runtime {
            item: HistoryItem::Summary(_),
            ..
        }
    ) {
        return Err(invalid(
            location,
            HistoryProblem::InvalidRecord("runtime entry cannot wrap a summary item".into()),
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq)]
pub struct LoadedHistory {
    pub records: Vec<HistoryRecord>,
    pub next_position: u64,
}
impl LoadedHistory {
    /// Original native transcript, never the compressed model projection.
    pub fn runtime_history(&self) -> Vec<HistoryItem> {
        self.records
            .iter()
            .filter_map(HistoryRecord::runtime_item)
            .collect()
    }
}

impl SessionStore {
    /// Internal full validation for load/resume, not public pagination. Never
    /// returns a prefix after an error and never writes or repairs the file.
    pub fn read_history(&self) -> Result<LoadedHistory, StorageError> {
        let dir = self.directory(false)?;
        self.load_from_directory(&dir)?;
        dir.verify_attached()?;
        let file = dir.open_history(false)?;
        let mut file = match FileHandle::shared(file) {
            Ok(file) => file,
            Err(std::fs::TryLockError::WouldBlock) => return Err(StorageError::HistoryInUse),
            Err(std::fs::TryLockError::Error(e)) => {
                return Err(crate::storage::error::io_error(
                    "lock history reader",
                    dir.path.join("history.jsonl"),
                    e,
                ));
            }
        };
        #[cfg(test)]
        crate::storage::lease_tests::after_lock(&file);
        let (_, _, loaded) =
            read_verified_history(&mut file, &dir.path, self.id(), "read history")?;
        Ok(loaded)
    }
}

pub(super) fn read_verified_history(
    file: &mut FileHandle,
    dir: &std::path::Path,
    session: &SessionId,
    action: &'static str,
) -> Result<(FileStamp, Vec<u8>, LoadedHistory), StorageError> {
    let before = FileStamp::read(file, dir)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|e| crate::storage::error::io_error(action, dir.join("history.jsonl"), e))?;
    let loaded = decode_history(&bytes, session)?;
    if before != FileStamp::read(file, dir)? {
        return Err(StorageError::UncertainWrite);
    }
    Ok((before, bytes, loaded))
}

pub(super) fn decode_history(
    bytes: &[u8],
    session: &SessionId,
) -> Result<LoadedHistory, StorageError> {
    let mut records = Vec::new();
    let mut offset = 0_u64;
    let mut next = 0_u64;
    for line in bytes.split_inclusive(|b| *b == b'\n') {
        let position = FilePosition {
            line: next.checked_add(1).ok_or(StorageError::PositionOverflow)?,
            byte_offset: offset,
        };
        if line.iter().all(u8::is_ascii_whitespace) {
            return Err(invalid(position, HistoryProblem::BlankRecord));
        }
        let value =
            strict_json::value(line).map_err(|e| invalid(position, HistoryProblem::Json(e)))?;
        let version = value
            .get("schema_version")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| {
                invalid(
                    position,
                    HistoryProblem::InvalidRecord("missing or invalid schema_version".into()),
                )
            })?;
        if version != u64::from(HISTORY_SCHEMA_VERSION) {
            return Err(StorageError::UnsupportedSchema {
                found: version,
                supported: HISTORY_SCHEMA_VERSION,
                position: Some(position),
            });
        }
        let record: HistoryRecord = strict_json::decode(value)
            .map_err(|e| invalid(position, HistoryProblem::InvalidRecord(e)))?;
        validate_envelope(&record, session, next, position)?;
        records.push(record);
        next = next.checked_add(1).ok_or(StorageError::PositionOverflow)?;
        offset = offset
            .checked_add(line.len() as u64)
            .ok_or(StorageError::PositionOverflow)?;
    }
    Ok(LoadedHistory {
        records,
        next_position: next,
    })
}
