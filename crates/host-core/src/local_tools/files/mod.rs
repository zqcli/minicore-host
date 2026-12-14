use std::{
    fs::{self, File},
    io::{self, BufRead, BufReader},
    path::{Component, Path, PathBuf},
    sync::Arc,
};

use crate::local_tools::{Binding, check, completed};
use crate::workspace::{Workspace, is_valid_windows_component};
use minicore_host_runtime::tools::{ToolContext, ToolError, ToolExecutionOutcome};
use serde::Deserialize;
use serde_json::{Value, json};

mod patch;
#[cfg(windows)]
mod windows;
mod write_edit;

pub(crate) use patch::parse_patch;
pub(crate) use write_edit::{apply_patch, edit, write};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReadInput {
    path: String,
    #[serde(default = "first")]
    offset: usize,
    #[serde(default = "default_limit")]
    limit: usize,
}
fn first() -> usize {
    1
}
/// A page size, not a truncation: the result reports `next_offset` when more remain.
pub(crate) const DEFAULT_READ_LIMIT: usize = 2000;
fn default_limit() -> usize {
    DEFAULT_READ_LIMIT
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EditInput {
    pub(super) path: String,
    pub(super) old_text: String,
    pub(super) new_text: String,
    #[serde(default)]
    pub(super) replace_all: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WriteInput {
    pub(super) path: String,
    pub(super) content: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PatchInput<T = String> {
    pub(crate) patch: T,
}

pub(super) enum Failure {
    Io(io::Error),
    Invalid(&'static str),
    Conflict(&'static str),
    Control(ToolError),
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<ToolError> for Failure {
    fn from(error: ToolError) -> Self {
        Self::Control(error)
    }
}

impl Failure {
    pub(super) fn value(&self) -> Value {
        match self {
            Self::Io(error) => json!({"code":"filesystem","message":error.to_string()}),
            Self::Invalid(message) => json!({"code":"invalid_path_or_content","message":message}),
            Self::Conflict(message) => json!({"code":"conflict","message":message}),
            Self::Control(error) => json!({"code":"stopped","message":error.to_string()}),
        }
    }

    pub(super) fn result(self) -> Result<ToolExecutionOutcome, ToolError> {
        match self {
            Self::Control(error) => Err(error),
            other => crate::local_tools::failed(json!({"status":"failed","error":other.value()})),
        }
    }
}

/// Resolved path classified against the bound workspace root for approval policy.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedPolicyPath {
    pub path: PathBuf,
    pub in_workspace: bool,
}

pub(crate) fn canonicalize_best_effort(candidate: &Path) -> PathBuf {
    if let Ok(real) = fs::canonicalize(candidate) {
        return real;
    }
    let mut comps: Vec<Component<'_>> = candidate.components().collect();
    let mut tail: Vec<Component<'_>> = Vec::new();
    while let Some(last) = comps.pop() {
        tail.push(last);
        if comps.is_empty() {
            break;
        }
        let prefix: PathBuf = comps.iter().collect();
        if let Ok(mut real) = fs::canonicalize(&prefix) {
            for comp in tail.into_iter().rev() {
                match comp {
                    Component::Normal(part) => real.push(part),
                    Component::ParentDir => {
                        real.pop();
                    }
                    Component::CurDir | Component::RootDir | Component::Prefix(_) => {}
                }
            }
            return real;
        }
    }
    let mut out = PathBuf::new();
    for comp in candidate.components() {
        match comp {
            Component::Prefix(prefix) => out.push(prefix.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(part) => out.push(part),
        }
    }
    out
}

/// Resolve a tool path argument relative to `workspace_root` (or directly if
/// absolute) and report whether its canonical target stays inside the workspace.
pub fn resolve_policy_path(
    workspace_root: &Path,
    raw: &str,
) -> Result<ResolvedPolicyPath, &'static str> {
    if raw.contains('\0') {
        return Err("path contains NUL");
    }
    let canonical_root = canonicalize_best_effort(workspace_root);
    let candidate = if Path::new(raw).is_absolute() {
        PathBuf::from(raw)
    } else {
        canonical_root.join(raw)
    };
    let path = canonicalize_best_effort(&candidate);
    let in_workspace = path.starts_with(&canonical_root);
    Ok(ResolvedPolicyPath { path, in_workspace })
}

pub(super) fn validate_path_str(path: &str, allow_empty: bool) -> Result<(), &'static str> {
    if path.contains('\0') {
        return Err("path contains NUL");
    }
    if path.is_empty() && !allow_empty {
        return Err("file path is empty");
    }
    #[cfg(windows)]
    for part in Path::new(path).components() {
        if let Component::Normal(name) = part
            && !is_valid_windows_component(name)
        {
            return Err("alternate streams and ambiguous Windows paths are not supported");
        }
    }
    #[cfg(not(windows))]
    let _ = is_valid_windows_component;
    Ok(())
}

pub(crate) fn directory(workspace: &Workspace, path: &str) -> io::Result<PathBuf> {
    validate_path_str(path, true).map_err(io::Error::other)?;
    let candidate = if Path::new(path).is_absolute() {
        PathBuf::from(path)
    } else {
        workspace.root().join(path)
    };
    let target = fs::canonicalize(candidate)?;
    if !target.is_dir() {
        return Err(io::Error::other("cwd must be an existing directory"));
    }
    Ok(target)
}

pub(crate) async fn read(
    binding: Arc<Binding>,
    input: ReadInput,
    context: ToolContext,
) -> Result<ToolExecutionOutcome, ToolError> {
    if input.offset == 0 || input.limit == 0 {
        return crate::local_tools::rejected(
            "invalid_arguments",
            "offset and limit must be at least 1",
        );
    }
    let result =
        tokio::task::spawn_blocking(move || read_sync(&binding.workspace, input, &context))
            .await
            .map_err(|err| {
                ToolError::internal(if err.is_panic() {
                    "file read worker panicked"
                } else {
                    "file read worker cancelled unexpectedly"
                })
            })?;
    match result {
        Ok(value) => completed(value),
        Err(error) => error.result(),
    }
}

fn read_sync(
    workspace: &Workspace,
    input: ReadInput,
    context: &ToolContext,
) -> Result<Value, Failure> {
    check(context)?;
    validate_path_str(&input.path, true).map_err(Failure::Invalid)?;
    let candidate = if Path::new(&input.path).is_absolute() {
        PathBuf::from(&input.path)
    } else {
        workspace.root().join(&input.path)
    };
    let target = fs::canonicalize(candidate)?;
    let metadata = fs::metadata(&target)?;
    if metadata.is_dir() {
        let mut entries = Vec::new();
        for entry in fs::read_dir(target)? {
            check(context)?;
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| Failure::Invalid("directory contains a non-UTF-8 name"))?;
            let kind = entry.file_type()?;
            entries.push((
                name,
                if kind.is_dir() {
                    "directory"
                } else if kind.is_file() {
                    "file"
                } else if kind.is_symlink() {
                    "symlink"
                } else {
                    "other"
                },
            ));
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        let total = entries.len();
        let selected: Vec<_> = entries
            .into_iter()
            .skip(input.offset - 1)
            .take(input.limit)
            .map(|(name, kind)| json!({"name":name,"kind":kind}))
            .collect();
        let next = (input.offset - 1).saturating_add(selected.len());
        return Ok(
            json!({"status":"ok","kind":"directory","path":input.path,"offset":input.offset,
            "entries":selected,"next_offset":(next < total).then_some(next + 1),"total_entries":total}),
        );
    }
    if !metadata.is_file() {
        return Err(Failure::Invalid("path is not a regular file or directory"));
    }
    let file = File::open(target)?;
    let before = file.metadata()?;
    if !before.is_file() {
        return Err(Failure::Invalid("path is not a regular file"));
    }
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    let mut text = String::new();
    let mut number = 1usize;
    let mut returned = 0usize;
    let mut eof = false;
    loop {
        check(context)?;
        if returned == input.limit {
            break;
        }
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            eof = true;
            break;
        }
        if number >= input.offset {
            let content = std::str::from_utf8(&line)
                .map_err(|_| Failure::Invalid("requested content is not UTF-8"))?;
            if content.contains('\0') {
                return Err(Failure::Invalid("requested content is binary"));
            }
            text.push_str(content);
            returned += 1;
        }
        number = number
            .checked_add(1)
            .ok_or(Failure::Invalid("line number overflow"))?;
    }
    if !eof {
        eof = reader.fill_buf()?.is_empty();
    }
    let after = reader.get_ref().metadata()?;
    if before.len() != after.len() || before.modified().ok() != after.modified().ok() {
        return Err(Failure::Conflict("file changed during read"));
    }
    Ok(
        json!({"status":"ok","kind":"file","path":input.path,"offset":input.offset,
        "lines":returned,"text":text,"next_offset":(!eof).then_some(number),"eof":eof}),
    )
}

#[cfg(not(any(unix, windows)))]
pub(crate) fn unsupported_command() -> Result<ToolExecutionOutcome, ToolError> {
    crate::local_tools::business_error(
        "unsupported_platform",
        "bash execution is supported only on Unix and Windows",
    )
}
