use std::{
    ffi::OsStr,
    fs::{self, File},
    io::{self, Read},
    path::{Component, Path, PathBuf},
    sync::Arc,
};

use minicore_host_protocol::WorkspaceRef;
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::workspace::{FileSnapshot, QueryContext, Result, WorkspaceError, context::blocking};

/// One resolved binding. Clone it at the Session/Turn boundary; later config
/// changes do not mutate this root. Binding never changes process-global cwd.
/// Clones share mutation ordering; independently opened bindings do not.
#[derive(Clone, Debug)]
pub struct Workspace {
    pub(crate) root: Arc<PathBuf>,
    mutations: Arc<Mutex<()>>,
}

/// An exclusive mutation operation on one Workspace binding, not an owner-state
/// lock. Keep it with the actual worker from source capture through commit and
/// after capture, including if the caller stops waiting for that worker.
#[derive(Debug)]
#[must_use = "dropping the guard releases the workspace mutation operation"]
pub struct WorkspaceMutation {
    _guard: OwnedMutexGuard<()>,
}

impl Workspace {
    pub async fn bind(selection: Option<&WorkspaceRef>) -> Result<Self> {
        let root = selection.ok_or(WorkspaceError::NotConfigured)?.path.clone();
        Self::open(root).await
    }

    pub async fn open(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        if !root.is_absolute() {
            return Err(WorkspaceError::InvalidRoot);
        }
        blocking(QueryContext::default(), move |_| {
            let root = fs::canonicalize(root)?;
            if !root.is_dir() {
                return Err(WorkspaceError::NotDirectory);
            }
            path_text(&root)?;
            Ok(Self {
                root: Arc::new(root),
                mutations: Arc::new(Mutex::new(())),
            })
        })
        .await
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Begin a mutation shared by this binding's clones. The caller may cancel
    /// while waiting, but must retain the returned guard until its actual file
    /// operation and observation finish. Do not wait while holding owner state.
    /// This does not coordinate separately opened roots, shell commands, or
    /// external processes; owners that need shared ordering must reuse a binding.
    pub async fn begin_mutation(&self) -> WorkspaceMutation {
        WorkspaceMutation {
            _guard: Arc::clone(&self.mutations).lock_owned().await,
        }
    }

    pub(crate) fn resolve(&self, path: &str, allow_root: bool) -> Result<PathBuf> {
        let relative = normalize(path, allow_root)?;
        let resolved = fs::canonicalize(self.root.join(relative))?;
        if !resolved.starts_with(self.root()) {
            return Err(WorkspaceError::OutsideWorkspace);
        }
        Ok(resolved)
    }

    pub(crate) fn directory(&self, path: &str) -> Result<PathBuf> {
        let resolved = self.resolve(path, true)?;
        if !resolved.is_dir() {
            return Err(WorkspaceError::NotDirectory);
        }
        Ok(resolved)
    }

    /// Checks all existing parents, including for a deleted or newly added
    /// path. The final symlink is left intact so Git can observe its link text.
    pub(crate) fn entry_path(&self, path: &str) -> Result<PathBuf> {
        let relative = normalize(path, false)?;
        let mut parent = relative.parent();
        while let Some(value) = parent {
            match self.resolve(path_text(value)?, true) {
                Ok(_) => return Ok(self.root.join(relative)),
                Err(WorkspaceError::NotFound) => parent = value.parent(),
                Err(error) => return Err(error),
            }
        }
        Err(WorkspaceError::NotFound)
    }

    pub(crate) fn scope(&self, parts: &[&str]) -> String {
        let mut hash = Sha256::new();
        for part in std::iter::once(self.root.to_str().expect("validated root"))
            .chain(parts.iter().copied())
        {
            hash.update(part.len().to_le_bytes());
            hash.update(part.as_bytes());
        }
        format!("{:x}", hash.finalize())
    }
}

pub(crate) fn is_git_metadata_name(name: &OsStr) -> bool {
    #[cfg(not(any(windows, target_os = "macos")))]
    {
        name == ".git"
    }
    #[cfg(any(windows, target_os = "macos"))]
    {
        name.to_str()
            .is_some_and(|name| name.eq_ignore_ascii_case(".git"))
    }
}

pub(crate) fn has_git_metadata_component(path: &Path) -> bool {
    path.components()
        .any(|component| matches!(component, Component::Normal(name) if is_git_metadata_name(name)))
}

#[cfg(any(windows, test))]
pub(crate) fn ordinary_windows_component(name: &str) -> bool {
    let stem = name
        .split('.')
        .next()
        .unwrap_or("")
        .trim_end_matches(' ')
        .to_ascii_lowercase();
    !name.is_empty()
        && !name.ends_with(['.', ' '])
        && !name.contains(['\\', '/', ':', '<', '>', '"', '|', '?', '*'])
        && !name.chars().any(|ch| ch.is_ascii_control())
        && !matches!(
            stem.as_str(),
            "con" | "nul" | "aux" | "prn" | "conin$" | "conout$"
        )
        && !["com", "lpt"].iter().any(|prefix| {
            stem.strip_prefix(prefix).is_some_and(|suffix| {
                matches!(
                    suffix,
                    "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                )
            })
        })
}

pub(crate) fn is_valid_windows_component(name: &OsStr) -> bool {
    #[cfg(windows)]
    {
        name.to_str().is_some_and(ordinary_windows_component)
    }
    #[cfg(not(windows))]
    {
        let _ = name;
        true
    }
}

pub(crate) fn normalize(path: &str, allow_root: bool) -> Result<PathBuf> {
    if path.contains('\0') {
        return Err(WorkspaceError::InvalidPath);
    }
    let mut result = PathBuf::new();
    for part in Path::new(path).components() {
        match part {
            Component::Normal(value) => {
                if !is_valid_windows_component(value) {
                    return Err(WorkspaceError::InvalidPath);
                }
                result.push(value);
            }
            Component::CurDir => (),
            _ => return Err(WorkspaceError::InvalidPath),
        }
    }
    if result.as_os_str().is_empty() && !allow_root {
        return Err(WorkspaceError::InvalidPath);
    }
    Ok(result)
}

pub(crate) fn path_text(path: &Path) -> Result<&str> {
    path.to_str().ok_or(WorkspaceError::NonUtf8Path)
}

pub(crate) fn relative_path_text(path: &Path) -> Result<String> {
    let text = path_text(path)?;
    #[cfg(windows)]
    return Ok(text.replace('\\', "/"));
    #[cfg(not(windows))]
    Ok(text.to_owned())
}

pub(crate) fn read_bytes(mut file: impl Read, context: &QueryContext) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut chunk = [0_u8; 64 * 1024];
    loop {
        context.check()?;
        let read = file.read(&mut chunk)?;
        if read == 0 {
            return Ok(bytes);
        }
        bytes.extend_from_slice(&chunk[..read]);
    }
}

pub(crate) enum SnapshotReadError<E> {
    Io(io::Error),
    NotFile,
    Changed,
    Stopped(E),
}

impl<E> From<io::Error> for SnapshotReadError<E> {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// TOCTOU-safe regular file snapshot reader shared across `workspace` and `local_tools`.
pub(crate) fn capture_file_snapshot<E>(
    path: &Path,
    mut check_stop: impl FnMut() -> std::result::Result<(), E>,
) -> std::result::Result<FileSnapshot, SnapshotReadError<E>> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(FileSnapshot::Missing),
        Err(error) => return Err(SnapshotReadError::Io(error)),
    };
    if !metadata.is_file() {
        return Err(SnapshotReadError::NotFile);
    }
    let mut file = File::open(path)?;
    let before = file.metadata()?;
    if !before.is_file() {
        return Err(SnapshotReadError::NotFile);
    }
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        check_stop().map_err(SnapshotReadError::Stopped)?;
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        bytes.extend_from_slice(&buffer[..count]);
    }
    let after = file.metadata()?;
    if before.len() != after.len() || before.modified().ok() != after.modified().ok() {
        return Err(SnapshotReadError::Changed);
    }
    Ok(FileSnapshot::Content(bytes))
}

/// Safely reads `<root>/AGENTS.md` enforcing canonical workspace containment,
/// regular-file check, NUL rejection, and UTF-8 boundary truncation at `max_bytes`.
pub(crate) fn read_agents_md_sync(root: &Path, max_bytes: usize) -> Option<(String, bool)> {
    let candidate = root.join("AGENTS.md");
    let canonical = fs::canonicalize(&candidate).ok()?;
    if !canonical.starts_with(root) {
        return None;
    }
    let metadata = fs::metadata(&canonical).ok()?;
    if !metadata.is_file() {
        return None;
    }
    let file = File::open(&canonical).ok()?;
    let mut buf = Vec::with_capacity(
        usize::try_from(metadata.len())
            .unwrap_or(max_bytes)
            .min(max_bytes + 1),
    );
    file.take((max_bytes + 1) as u64)
        .read_to_end(&mut buf)
        .ok()?;
    let truncated = buf.len() > max_bytes;
    if truncated {
        buf.truncate(max_bytes);
    }
    if buf.contains(&0) {
        return None;
    }
    let text = match std::str::from_utf8(&buf) {
        Ok(valid) => valid,
        Err(error) if truncated => std::str::from_utf8(&buf[..error.valid_up_to()]).ok()?,
        Err(_) => return None,
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some((trimmed.to_owned(), truncated))
}
