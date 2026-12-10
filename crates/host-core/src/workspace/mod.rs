//! Workspace bindings, mutation coordination, and read-only filesystem/Git observations.
//!
//! Session owners resolve and clone a binding before I/O. This crate does not
//! authorize a caller, choose a Session, change process cwd, or attribute Git
//! changes to tools. See the crate README for the edit-journal handoff.

mod binding;
mod context;
mod error;

pub(crate) use binding::{
    SnapshotReadError, capture_file_snapshot, has_git_metadata_component, is_git_metadata_name,
    is_valid_windows_component, normalize as normalize_relative_path, read_agents_md_sync,
};
pub use binding::{Workspace, WorkspaceMutation};
pub use context::QueryContext;
pub use error::{Result, WorkspaceError};

mod directories;
pub use directories::{DirectoryError, WorkspaceDirectories};

mod files;
pub use files::*;

mod git;
pub use git::{StatusEntry, StatusEntryKind, StatusResult};

mod changes;
pub use changes::*;

mod edits;
pub use edits::*;

mod diff;
pub use diff::*;
