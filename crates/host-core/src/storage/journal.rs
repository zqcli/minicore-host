//! Accepted history writes and original-range persistence confirmation.
mod read;

pub use read::LoadedHistory;
#[cfg(test)]
use read::decode_history;
use read::{invalid, read_verified_history, validate_envelope};

use crate::storage::{
    FilePosition, HistoryEntry, HistoryProblem, HistoryRecord, SaveRange, SessionStore,
    StorageError, file_handle::FileHandle, filesystem::Directory,
};
use minicore_host_protocol::SessionId;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::{
    fs::File,
    io::{Seek, SeekFrom, Write},
    path::Path,
};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SavePositions {
    /// Exclusive end of records committed by this writer.
    pub accepted: u64,
    /// Last confirmed disk position. Never advanced by an unconfirmed write.
    pub persisted: Option<u64>,
}
struct Persistent {
    // Drop the history lease before its directory and final root owner. All
    // accepted I/O must have finished before the owning worker drops this value.
    file: FileHandle,
    dir: Directory,
    _owner: SessionStore,
    stamp: FileStamp,
    ends_with_newline: bool,
}
impl Persistent {
    fn checked_stamp(&self, expected_len: u64) -> Result<FileStamp, StorageError> {
        self.dir.verify_attached()?;
        self.dir.verify_file_identity("history.jsonl", &self.file)?;
        let stamp = FileStamp::read(&self.file, &self.dir.path)?;
        if stamp.len != expected_len {
            return Err(StorageError::UncertainWrite);
        }
        Ok(stamp)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum JournalStatus {
    /// Open, verified, ready to append.
    Ready,
    /// Pre-write stamp check failed before any bytes were written;
    /// reopening is safe once disk matches the confirmed prefix.
    StaleStamp,
    /// Post-write rollback failed; on-disk state of the failed write is uncertain.
    Uncertain,
}

/// One persistent Session's single-owner incremental writer, not a business owner.
/// The caller keeps accepted work alive and invokes its synchronous methods in a
/// blocking worker, outside Host/Agent/Session state locks.
pub struct SessionJournal {
    session_id: SessionId,
    backend: Persistent,
    positions: SavePositions,
    loaded: LoadedHistory,
    status: JournalStatus,
    #[cfg(any(test, feature = "test-support"))]
    failure: Option<TestFailure>,
}
impl SessionJournal {
    /// Source identity of the last validated/confirmed native bytes, not a fresh
    /// filesystem observation that could accidentally bless an external edit.
    pub fn tree_index_source(&self) -> crate::storage::TreeIndexSource {
        crate::storage::TreeIndexSource {
            stamp: self.backend.stamp,
        }
    }

    pub(crate) fn persistent(owner: SessionStore, dir: Directory) -> Result<Self, StorageError> {
        let file = dir.open_history(true)?;
        let mut file = lock_history(file, &dir.path)?;
        let (before, bytes, loaded) =
            read_verified_history(&mut file, &dir.path, owner.id(), "load history")?;
        // A reload proves readable content, not the old operation's confirmation.
        // Establish this writer's baseline with a fresh explicit sync, without
        // reconstructing any previous Turn, queue, pending save, or tool work.
        file.sync_all().map_err(|e| {
            crate::storage::error::io_error(
                "sync loaded history baseline",
                dir.path.join("history.jsonl"),
                e,
            )
        })?;
        dir.sync()?;
        let session_id = owner.id().clone();
        Ok(Self {
            session_id,
            backend: Persistent {
                _owner: owner,
                dir,
                file,
                stamp: before,
                ends_with_newline: bytes.last() == Some(&b'\n'),
            },
            positions: SavePositions {
                accepted: loaded.next_position,
                persisted: Some(loaded.next_position),
            },
            loaded,
            status: JournalStatus::Ready,
            #[cfg(any(test, feature = "test-support"))]
            failure: None,
        })
    }
    pub fn positions(&self) -> SavePositions {
        self.positions
    }
    /// True when this journal handle is verified and ready for direct append.
    pub fn is_ready(&self) -> bool {
        self.status == JournalStatus::Ready
    }
    /// True when pre-write stamp verification failed before writing any bytes.
    pub fn is_stale_stamp(&self) -> bool {
        self.status == JournalStatus::StaleStamp
    }
    /// True once a post-write failure could not verify clean rollback and left
    /// the journal in an uncertain on-disk state.
    pub fn is_uncertain(&self) -> bool {
        self.status == JournalStatus::Uncertain
    }
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn append_batch_with_failure_for_test(
        &mut self,
        records: Vec<HistoryRecord>,
        failure: crate::storage::testing::AppendFailure,
    ) -> Result<SaveRange, StorageError> {
        if self.status != JournalStatus::Ready {
            return Err(StorageError::UncertainWrite);
        }
        if self.failure.is_some() {
            return Err(StorageError::InvalidObject {
                reason: "append fault fixture requires an unfaulted journal".into(),
            });
        }
        self.failure = Some(match failure {
            crate::storage::testing::AppendFailure::BeforeWrite => TestFailure::WritePrefix(0),
            crate::storage::testing::AppendFailure::AfterPrefix(length) => {
                TestFailure::WritePrefix(length)
            }
            crate::storage::testing::AppendFailure::BeforeFileSync => TestFailure::FileSync,
        });
        self.append_batch(records)
    }
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn overwrite_owned_history_for_test(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        let backend = &mut self.backend;
        let position = backend.file.stream_position()?;
        let result = (|| {
            backend.file.seek(SeekFrom::Start(0))?;
            backend.file.write_all(bytes)?;
            backend.file.set_len(bytes.len() as u64)
        })();
        // Restoration is attempted even if the deliberate mutation fails. No
        // journal state is advanced or reconstructed from the changed bytes.
        let restored = backend.file.seek(SeekFrom::Start(position));
        result.and(restored.map(|_| ()))
    }
    /// Borrow the full validated baseline loaded on open, not later appends.
    pub fn loaded_records(&self) -> &[HistoryRecord] {
        &self.loaded.records
    }
    /// Move the initial context to its Session owner exactly once.
    pub fn take_loaded_history(&mut self) -> LoadedHistory {
        std::mem::replace(
            &mut self.loaded,
            LoadedHistory {
                records: Vec::new(),
                next_position: self.positions.accepted,
            },
        )
    }
    /// Observation can race with load publication. In that window use the
    /// existing owned handle; do not open a second lock or retain a copy.
    pub(crate) fn read_confirmed_history(&mut self) -> Result<LoadedHistory, StorageError> {
        if !self.is_ready() {
            return Err(StorageError::UncertainWrite);
        }
        let backend = &mut self.backend;
        backend.dir.verify_attached()?;
        backend
            .dir
            .verify_file_identity("history.jsonl", &backend.file)?;
        backend.file.rewind().map_err(|error| {
            crate::storage::error::io_error(
                "rewind history reader",
                backend.dir.path.join("history.jsonl"),
                error,
            )
        })?;
        let (stamp, _, history) = read_verified_history(
            &mut backend.file,
            &backend.dir.path,
            &self.session_id,
            "read confirmed history",
        )?;
        if stamp != backend.stamp {
            return Err(StorageError::UncertainWrite);
        }
        Ok(history)
    }

    pub fn append_entries(
        &mut self,
        entries: Vec<HistoryEntry>,
    ) -> Result<SaveRange, StorageError> {
        let start = self.positions.accepted;
        let records = entries
            .into_iter()
            .enumerate()
            .map(|(index, entry)| {
                let offset = u64::try_from(index).map_err(|_| StorageError::PositionOverflow)?;
                let position = start
                    .checked_add(offset)
                    .ok_or(StorageError::PositionOverflow)?;
                Ok(HistoryRecord::new(self.session_id.clone(), position, entry))
            })
            .collect::<Result<Vec<_>, StorageError>>()?;
        self.append_batch(records)
    }

    /// Atomically append caller-supplied records with tail rollback on write or
    /// sync failure. Repeating an already committed range is an error.
    pub fn append_batch(&mut self, records: Vec<HistoryRecord>) -> Result<SaveRange, StorageError> {
        if self.status != JournalStatus::Ready {
            return Err(StorageError::UncertainWrite);
        }
        let start = self.positions.accepted;
        if records.is_empty() {
            return Ok(SaveRange { start, end: start });
        }
        let mut next = start;
        let mut bytes = Vec::new();
        if self.backend.stamp.len != 0 && !self.backend.ends_with_newline {
            bytes.push(b'\n');
        }
        for record in &records {
            let location = FilePosition {
                line: next.checked_add(1).ok_or(StorageError::PositionOverflow)?,
                byte_offset: 0,
            };
            validate_envelope(record, &self.session_id, next, location)?;
            let encoded = serde_json::to_vec(record)
                .map_err(|e| invalid(location, HistoryProblem::Json(e.to_string())))?;
            bytes.extend_from_slice(&encoded);
            bytes.push(b'\n');
            next = next.checked_add(1).ok_or(StorageError::PositionOverflow)?;
        }
        let end = next;
        let before = match self.backend.checked_stamp(self.backend.stamp.len) {
            Ok(stamp) if stamp == self.backend.stamp => stamp,
            Ok(_) => {
                self.status = JournalStatus::StaleStamp;
                return Err(StorageError::UncertainWrite);
            }
            Err(error) => {
                self.status = JournalStatus::StaleStamp;
                return Err(error);
            }
        };
        let write_result = {
            let backend = &mut self.backend;
            (|| {
                backend
                    .file
                    .seek(SeekFrom::Start(before.len))
                    .map_err(|e| {
                        crate::storage::error::io_error(
                            "seek history append",
                            backend.dir.path.join("history.jsonl"),
                            e,
                        )
                    })?;
                #[cfg(any(test, feature = "test-support"))]
                if let Some(TestFailure::WritePrefix(count)) = self.failure {
                    self.failure = None;
                    backend
                        .file
                        .write_all(&bytes[..count.min(bytes.len())])
                        .map_err(|e| {
                            crate::storage::error::io_error(
                                "injected prefix write",
                                backend.dir.path.join("history.jsonl"),
                                e,
                            )
                        })?;
                    return Err(crate::storage::error::io_error(
                        "injected history write failure",
                        backend.dir.path.join("history.jsonl"),
                        std::io::Error::from_raw_os_error(28),
                    ));
                }
                backend.file.write_all(&bytes).map_err(|e| {
                    crate::storage::error::io_error(
                        "append history",
                        backend.dir.path.join("history.jsonl"),
                        e,
                    )
                })?;
                #[cfg(any(test, feature = "test-support"))]
                if matches!(self.failure, Some(TestFailure::FileSync)) {
                    self.failure = None;
                    return Err(crate::storage::error::io_error(
                        "injected history sync failure",
                        backend.dir.path.join("history.jsonl"),
                        std::io::Error::from_raw_os_error(5),
                    ));
                }
                backend.file.sync_all().map_err(|e| {
                    crate::storage::error::io_error(
                        "sync history",
                        backend.dir.path.join("history.jsonl"),
                        e,
                    )
                })?;
                #[cfg(test)]
                test_after_sync(&mut self.failure, backend)?;
                let expected_len = before
                    .len
                    .checked_add(bytes.len() as u64)
                    .ok_or(StorageError::PositionOverflow)?;
                backend.checked_stamp(expected_len)
            })()
        };
        match write_result {
            Ok(stamp) => {
                self.backend.stamp = stamp;
                self.backend.ends_with_newline = true;
                self.positions.accepted = end;
                self.positions.persisted = Some(end);
                Ok(SaveRange { start, end })
            }
            Err(error) => {
                if self.backend.file.set_len(before.len).is_ok()
                    && self.backend.file.seek(SeekFrom::Start(before.len)).is_ok()
                    && self.backend.file.sync_all().is_ok()
                    && let Ok(rolled_back) = self.backend.checked_stamp(before.len)
                    && rolled_back.dev == before.dev
                    && rolled_back.ino == before.ino
                {
                    self.backend.stamp = rolled_back;
                } else {
                    self.status = JournalStatus::Uncertain;
                }
                Err(error)
            }
        }
    }
}

pub(crate) fn lock_history(file: File, directory: &Path) -> Result<FileHandle, StorageError> {
    match FileHandle::exclusive(file) {
        Ok(file) => {
            #[cfg(test)]
            crate::storage::lease_tests::after_lock(&file);
            Ok(file)
        }
        Err(std::fs::TryLockError::WouldBlock) => Err(StorageError::HistoryInUse),
        Err(std::fs::TryLockError::Error(e)) => Err(crate::storage::error::io_error(
            "lock history writer",
            directory.join("history.jsonl"),
            e,
        )),
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct FileStamp {
    dev: u64,
    ino: u64,
    len: u64,
    #[cfg(unix)]
    mtime: (i64, i64),
    #[cfg(unix)]
    ctime: (i64, i64),
    #[cfg(windows)]
    write_time: u64,
    #[cfg(windows)]
    creation_time: u64,
    #[cfg(windows)]
    attributes: u32,
}
impl FileStamp {
    #[cfg(unix)]
    pub(crate) fn read(file: &File, dir: &Path) -> Result<Self, StorageError> {
        let m = file.metadata().map_err(|e| {
            crate::storage::error::io_error("inspect history range", dir.join("history.jsonl"), e)
        })?;
        Ok(Self {
            dev: m.dev(),
            ino: m.ino(),
            len: m.len(),
            mtime: (m.mtime(), m.mtime_nsec()),
            ctime: (m.ctime(), m.ctime_nsec()),
        })
    }

    #[cfg(windows)]
    pub(crate) fn read(file: &File, dir: &Path) -> Result<Self, StorageError> {
        use std::os::windows::fs::MetadataExt;
        let metadata = file.metadata().map_err(|e| {
            crate::storage::error::io_error("inspect history range", dir.join("history.jsonl"), e)
        })?;
        let (dev, ino) = crate::storage::filesystem::identity(file)?;
        // The owned history lease denies FILE_SHARE_WRITE before this stamp is
        // read, excluding external write handles and writable mappings for its
        // lifetime. Filename replacement remains possible and is checked by ID.
        Ok(Self {
            dev,
            ino,
            len: metadata.len(),
            write_time: metadata.last_write_time(),
            creation_time: metadata.creation_time(),
            attributes: metadata.file_attributes(),
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Copy)]
enum TestFailure {
    WritePrefix(usize),
    FileSync,
    #[cfg(test)]
    ReplaceFileAfterSync,
    #[cfg(test)]
    ReplaceDirectoryAfterSync,
}

#[cfg(test)]
mod tests;

#[cfg(test)]
fn test_after_sync(
    failure: &mut Option<TestFailure>,
    backend: &Persistent,
) -> Result<(), StorageError> {
    match failure {
        Some(TestFailure::ReplaceFileAfterSync) => {
            *failure = None;
            let path = backend.dir.path.join("history.jsonl");
            std::fs::rename(&path, path.with_extension("detached")).unwrap();
            std::fs::write(&path, b"replacement").unwrap();
        }
        Some(TestFailure::ReplaceDirectoryAfterSync) => {
            *failure = None;
            let moved = std::fs::rename(
                &backend.dir.path,
                backend.dir.path.with_extension("detached"),
            );
            #[cfg(windows)]
            {
                let error = moved.expect_err("owned directory must reject replacement");
                assert!(matches!(error.raw_os_error(), Some(5 | 32)));
            }
            #[cfg(unix)]
            {
                moved.unwrap();
                std::fs::create_dir(&backend.dir.path).unwrap();
                std::fs::write(backend.dir.path.join("history.jsonl"), b"replacement").unwrap();
            }
        }
        _ => {}
    }
    Ok(())
}
