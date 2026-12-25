//! Windows storage uses NTFS handles with real directory flushes. Directory
//! handles deny delete sharing, so a checked component cannot be replaced while
//! a descendant operation still owns it. The root requests delete access while
//! denying delete sharing, making its handle the exclusive root lease without
//! blocking the write access used by an atomic rename into that directory.

use crate::storage::{StorageError, error::io_error, file_handle::FileHandle};
pub(crate) use atomic::AtomicWriteError;
pub(crate) use checks::identity;
use checks::{check_directory, check_directory_kind, check_file, check_ntfs, component};
use metadata::MetadataGates;
use std::{
    fs::{self, File, OpenOptions},
    io::Read,
    os::windows::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::Arc,
};

const BACKUP_SEMANTICS: u32 = 0x0200_0000;
const OPEN_REPARSE_POINT: u32 = 0x0020_0000;
const SHARE_READ: u32 = 1;
const SHARE_WRITE: u32 = 2;
const SHARE_DELETE: u32 = 4;
const GENERIC_READ: u32 = 0x8000_0000;
const GENERIC_WRITE: u32 = 0x4000_0000;
const DELETE_ACCESS: u32 = 0x0001_0000;

#[derive(Clone)]
pub(crate) struct Directory {
    pub file: Arc<FileHandle>,
    pub path: PathBuf,
    parent: Option<Arc<Directory>>,
    metadata: Arc<MetadataGates>,
    // All canonical ancestors remain attached as long as a root descendant is
    // live. Unlike Unix openat, the safe std Windows API opens child paths.
    _ancestors: Arc<Vec<File>>,
}

impl Directory {
    pub fn root(path: &Path) -> Result<Self, StorageError> {
        // The OS-created current user's profile is an explicit pre-existing
        // namespace boundary. Resolve and pin it before creating any data-root
        // ancestors; an environment variable or our own mkdir is not evidence
        // that this boundary already exists.
        let profile_path = winsafe::SHGetKnownFolderPath(
            &winsafe::co::KNOWNFOLDERID::Profile,
            winsafe::co::KF::DEFAULT,
            None,
        )
        .map_err(|e| {
            io_error(
                "locate current user profile",
                path,
                std::io::Error::other(e.to_string()),
            )
        })?;
        let profile_path = fs::canonicalize(profile_path)
            .map_err(|e| io_error("resolve current user profile", path, e))?;
        // If the existing Profile itself is the requested root, its initial
        // pin must already be the root lease. A separate no-delete pin would
        // prevent that lease's DELETE access; releasing it first would leave
        // an unguarded namespace window.
        // Decide against the real nearest existing ancestor (the requested root
        // need not exist and may have a junction in its path).
        let requested =
            std::path::absolute(path).map_err(|e| io_error("resolve data root", path, e))?;
        let mut ancestor = requested.as_path();
        let (under_profile, profile_is_root) = loop {
            match fs::canonicalize(ancestor) {
                Ok(real) => {
                    break (
                        real.starts_with(&profile_path),
                        ancestor == requested && real == profile_path,
                    );
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::NotFound && ancestor.parent().is_some() =>
                {
                    ancestor = ancestor.parent().unwrap();
                }
                Err(e) => return Err(io_error("resolve data root ancestor", ancestor, e)),
            }
        };
        let profile = if under_profile {
            let pin =
                open_directory(&profile_path, profile_is_root, profile_is_root).map_err(|e| {
                    if profile_is_root && matches!(e.raw_os_error(), Some(32 | 33)) {
                        StorageError::RootInUse
                    } else {
                        io_error("pin current user profile", &profile_path, e)
                    }
                })?;
            check_directory(&pin)?;
            Some(pin)
        } else {
            None
        };
        fs::create_dir_all(path).map_err(|e| io_error("create data root", path, e))?;
        let canonical =
            fs::canonicalize(path).map_err(|e| io_error("resolve data root", path, e))?;
        if profile_is_root != (canonical == profile_path)
            || under_profile != canonical.starts_with(&profile_path)
        {
            return Err(StorageError::UncertainWrite);
        }
        let file = if let Some(pin) = profile.as_ref().filter(|_| profile_is_root) {
            pin.try_clone()
                .map_err(|e| io_error("retain profile root lease", &canonical, e))?
        } else {
            open_directory(&canonical, true, true).map_err(|e| {
                if matches!(e.raw_os_error(), Some(32 | 33)) {
                    StorageError::RootInUse
                } else {
                    io_error("open and lease data root", &canonical, e)
                }
            })?
        };
        check_directory(&file)?;
        check_ntfs(&canonical, &file)?;
        let mut ancestors = Vec::new();
        for parent in canonical.ancestors().skip(1) {
            let needs_sync = !under_profile || parent.starts_with(&profile_path);
            let handle = open_directory(parent, needs_sync, false)
                .map_err(|e| io_error("open root ancestor", parent, e))?;
            check_directory_kind(&handle)?;
            if let Some(pin) = &profile
                && parent == profile_path
                && identity(&handle)? != identity(pin)?
            {
                return Err(StorageError::UncertainWrite);
            }
            ancestors.push(handle);
        }
        ancestors.extend(profile);
        sync_file(&file, &canonical, "sync data root")?;
        let root = Self {
            file: Arc::new(FileHandle::unlocked(file)),
            path: canonical,
            parent: None,
            metadata: Arc::default(),
            _ancestors: Arc::new(ancestors),
        };
        root.verify_attached()?;
        Ok(root)
    }

    pub fn child(&self, name: &str, create: bool) -> Result<Self, StorageError> {
        component(name)?;
        let path = self.path.join(name);
        if create {
            match fs::create_dir(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(io_error("create child directory", &path, e)),
            }
            self.sync()?;
        }
        let file = open_directory(&path, true, false)
            .map_err(|e| io_error("open child directory", &path, e))?;
        check_directory(&file)?;
        Ok(Self {
            file: Arc::new(FileHandle::unlocked(file)),
            path,
            parent: Some(Arc::new(self.clone())),
            metadata: self.metadata.clone(),
            _ancestors: self._ancestors.clone(),
        })
    }

    pub fn create_child(&self, name: &str) -> Result<Self, StorageError> {
        component(name)?;
        self.verify_attached()?;
        fs::create_dir(self.path.join(name)).map_err(|error| {
            io_error("reserve new Session directory", self.path.join(name), error)
        })?;
        self.sync()?;
        self.child(name, false)
    }

    pub fn contains(&self, name: &str) -> Result<bool, StorageError> {
        component(name)?;
        match fs::symlink_metadata(self.path.join(name)) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(io_error("inspect storage entry", self.path.join(name), e)),
        }
    }

    pub fn open_file(
        &self,
        name: &str,
        write: bool,
        create_new: bool,
    ) -> Result<File, StorageError> {
        component(name)?;
        let file = OpenOptions::new()
            .read(true)
            .write(write)
            .create_new(create_new)
            .custom_flags(OPEN_REPARSE_POINT | BACKUP_SEMANTICS)
            .open(self.path.join(name))
            .map_err(|e| io_error("open storage file", self.path.join(name), e))?;
        check_file(&file)?;
        Ok(file)
    }

    pub fn open_history(&self, write: bool) -> Result<File, StorageError> {
        // Sharing is checked by Windows against existing write handles and
        // writable file mappings, before we acquire the byte-range lock. Keep
        // delete sharing so a changed filename remains detectable by identity.
        // Metadata-only opens use open_file's ordinary sharing instead.
        let path = self.path.join("history.jsonl");
        let file = OpenOptions::new()
            .read(true)
            .write(write)
            .share_mode(SHARE_READ | SHARE_DELETE)
            .custom_flags(OPEN_REPARSE_POINT | BACKUP_SEMANTICS)
            .open(&path)
            .map_err(|e| {
                if matches!(e.raw_os_error(), Some(32 | 33)) {
                    StorageError::HistoryInUse
                } else {
                    io_error("open history lease", &path, e)
                }
            })?;
        check_file(&file)?;
        Ok(file)
    }

    pub fn read_metadata(&self, name: &str) -> Result<Vec<u8>, StorageError> {
        component(name)?;
        let gate = self.metadata.get(self.path.join(name))?;
        let _snapshot = gate.read()?;
        self.verify_attached()?;
        let mut file = self.open_file(name, false, false)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|e| io_error("read object snapshot", self.path.join(name), e))?;
        check_file(&file)?;
        self.verify_file_identity(name, &file)?;
        self.verify_attached()?;
        Ok(bytes)
    }

    pub fn entries(&self) -> Result<Vec<String>, StorageError> {
        let mut entries = Vec::new();
        let reader = fs::read_dir(&self.path)
            .map_err(|e| io_error("read storage directory", &self.path, e))?;
        for entry in reader {
            let entry =
                entry.map_err(|e| io_error("read storage directory entry", &self.path, e))?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| StorageError::UnsafePath {
                    reason: "non-UTF-8 storage entry",
                })?;
            component(&name)?;
            entries.push(name);
        }
        entries.sort();
        Ok(entries)
    }

    pub fn sync(&self) -> Result<(), StorageError> {
        sync_file(&self.file, &self.path, "sync storage directory")
    }

    fn replace(&self, temporary: &str, name: &str) -> Result<(), StorageError> {
        let target = self.path.join(name);
        fs::rename(self.path.join(temporary), &target)
            .map_err(|e| io_error("publish object file", target, e))
    }

    fn discard_temporary(&self, temporary: &str) {
        let _ = fs::remove_file(self.path.join(temporary));
    }

    pub fn remove_file(&self, name: &str) -> Result<(), StorageError> {
        self.open_file(name, false, false)?;
        fs::remove_file(self.path.join(name))
            .map_err(|e| io_error("delete owned file", self.path.join(name), e))?;
        self.sync()
    }

    pub fn remove_empty_child(&self, name: &str) -> Result<(), StorageError> {
        // Release this temporary no-delete handle before the legitimate delete.
        // A live journal/descendant retains its own handle and still prevents it.
        self.child(name, false)?;
        fs::remove_dir(self.path.join(name)).map_err(|e| {
            if e.kind() == std::io::ErrorKind::DirectoryNotEmpty {
                StorageError::DirectoryNotEmpty
            } else {
                io_error("delete empty owned directory", self.path.join(name), e)
            }
        })?;
        self.sync()
    }

    pub fn verify_attached(&self) -> Result<(), StorageError> {
        if let Some(parent) = &self.parent {
            parent.verify_attached()?;
        }
        // This short-lived reopen only compares identity. The retained root,
        // child and ancestor guards still deny delete sharing. Sharing DELETE
        // here is required to coexist with the root lease's DELETE access.
        let current = OpenOptions::new()
            .read(true)
            .share_mode(SHARE_READ | SHARE_WRITE | SHARE_DELETE)
            .custom_flags(BACKUP_SEMANTICS | OPEN_REPARSE_POINT)
            .open(&self.path)
            .map_err(|e| io_error("verify directory identity", &self.path, e))?;
        check_directory(&current)?;
        if identity(&self.file)? != identity(&current)? {
            return Err(StorageError::UncertainWrite);
        }
        Ok(())
    }

    pub fn verify_file_identity(&self, name: &str, file: &File) -> Result<(), StorageError> {
        let current = self.open_file(name, false, false)?;
        if identity(file)? != identity(&current)? {
            return Err(StorageError::UncertainWrite);
        }
        Ok(())
    }
}

fn open_directory(path: &Path, write: bool, exclusive: bool) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options
        .read(true)
        .write(write)
        .share_mode(SHARE_READ | SHARE_WRITE)
        .custom_flags(BACKUP_SEMANTICS | OPEN_REPARSE_POINT);
    if exclusive {
        // Denying WRITE would also reject the destination-directory open made
        // internally by an absolute-path rename. A second root owner requests
        // DELETE too, which this retained handle refuses to share. Ordinary
        // metadata publication can still acquire FILE_ADD_FILE on the parent.
        options.access_mode(GENERIC_READ | GENERIC_WRITE | DELETE_ACCESS);
    }
    options.open(path)
}

#[path = "filesystem/atomic.rs"]
mod atomic;
#[path = "filesystem/windows_checks.rs"]
mod checks;
#[path = "filesystem/metadata.rs"]
mod metadata;
#[cfg(test)]
#[path = "filesystem/windows_tests.rs"]
mod tests;

pub(crate) fn sync_file(
    file: &File,
    path: &Path,
    operation: &'static str,
) -> Result<(), StorageError> {
    #[cfg(test)]
    if check_test_sync_failure(path) {
        return Err(io_error(
            operation,
            path,
            std::io::Error::other("injected directory sync failure"),
        ));
    }
    // FlushFileBuffers requires write access. Every directory handle used here
    // was opened read/write, and root acquisition verified NTFS rather than
    // accepting another filesystem's successful no-op directory flush.
    file.sync_all().map_err(|e| io_error(operation, path, e))
}

#[cfg(test)]
fn check_test_sync_failure(path: &Path) -> bool {
    SYNC_TRACE.with(|trace| trace.borrow_mut().push(path.to_owned()));
    SYNC_FAILURE.with(|failure| {
        let matches = failure.borrow().as_deref() == Some(path);
        if matches {
            failure.borrow_mut().take();
        }
        matches
    })
}

#[cfg(test)]
thread_local! {
    static SYNC_FAILURE: std::cell::RefCell<Option<PathBuf>> = const { std::cell::RefCell::new(None) };
    static SYNC_TRACE: std::cell::RefCell<Vec<PathBuf>> = const { std::cell::RefCell::new(Vec::new()) };
}
