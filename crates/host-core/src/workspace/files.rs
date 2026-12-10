use std::fs;

use ignore::WalkBuilder;
use serde::{Deserialize, Serialize};

use crate::workspace::{
    QueryContext, Result, Workspace, WorkspaceError,
    binding::{is_git_metadata_name, normalize, path_text, relative_path_text},
    context::blocking,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    File,
    Directory,
    Symlink,
    Other,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileEntry {
    pub path: String,
    pub kind: FileKind,
    pub size: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FilesRequest {
    /// Empty string selects the bound root.
    pub directory: String,
    pub recursive: bool,
    pub query: Option<String>,
    pub cursor: Option<FilesCursor>,
    /// Requested page size, not a Host-imposed maximum.
    pub limit: usize,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FilesCursor {
    pub scope: String,
    pub after_path: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FilesResult {
    pub entries: Vec<FileEntry>,
    pub next_cursor: Option<FilesCursor>,
    pub truncated: bool,
}

impl Workspace {
    pub async fn files(&self, request: FilesRequest, context: QueryContext) -> Result<FilesResult> {
        let workspace = self.clone();
        blocking(context, move |context| {
            if request.limit == 0 {
                return Err(WorkspaceError::InvalidRange);
            }
            let directory = normalize(&request.directory, true)?;
            let scope = workspace.scope(&[
                "files",
                path_text(&directory)?,
                if request.recursive {
                    "recursive"
                } else {
                    "one_level"
                },
                request.query.as_deref().unwrap_or(""),
            ]);
            if let Some(cursor) = &request.cursor {
                normalize(&cursor.after_path, false)?;
                if cursor.scope != scope {
                    return Err(WorkspaceError::InvalidCursor);
                }
            }
            let entries = workspace.walk(&request.directory, request.recursive, context)?;
            let mut selected = entries.into_iter().filter(|entry| {
                request
                    .query
                    .as_ref()
                    .is_none_or(|query| entry.path.contains(query))
                    && request
                        .cursor
                        .as_ref()
                        .is_none_or(|cursor| entry.path > cursor.after_path)
            });
            let entries: Vec<_> = selected.by_ref().take(request.limit).collect();
            let truncated = selected.next().is_some();
            let next_cursor = truncated.then(|| FilesCursor {
                scope,
                after_path: entries.last().expect("positive limit").path.clone(),
            });
            Ok(FilesResult {
                entries,
                next_cursor,
                truncated,
            })
        })
        .await
    }

    fn walk(
        &self,
        directory: &str,
        recursive: bool,
        context: &QueryContext,
    ) -> Result<Vec<FileEntry>> {
        let directory = self.directory(directory)?;
        let mut builder = WalkBuilder::new(directory);
        builder
            .current_dir(self.root())
            .hidden(false)
            .parents(false)
            .git_global(false)
            .require_git(false)
            .follow_links(false)
            .max_depth((!recursive).then_some(1))
            .filter_entry(|entry| !is_git_metadata_name(entry.file_name()));
        let mut entries = Vec::new();
        for entry in builder.build() {
            context.check()?;
            let entry = entry.map_err(|error| WorkspaceError::Io(std::io::Error::other(error)))?;
            if entry.depth() == 0 {
                continue;
            }
            let relative = entry
                .path()
                .strip_prefix(self.root())
                .map_err(|_| WorkspaceError::OutsideWorkspace)?;
            let metadata = fs::symlink_metadata(entry.path())?;
            let kind = if metadata.is_symlink() {
                FileKind::Symlink
            } else if metadata.is_file() {
                FileKind::File
            } else if metadata.is_dir() {
                FileKind::Directory
            } else {
                FileKind::Other
            };
            entries.push(FileEntry {
                path: relative_path_text(relative)?,
                kind,
                size: metadata.is_file().then_some(metadata.len()),
            });
        }
        entries.sort_by(|left, right| left.path.cmp(&right.path));
        Ok(entries)
    }
}
