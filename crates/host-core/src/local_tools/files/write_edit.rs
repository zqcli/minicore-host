#[cfg(windows)]
use super::windows;
use super::{EditInput, Failure, WriteInput, canonicalize_best_effort, validate_path_str};
use crate::local_tools::{Binding, check, completed};
use crate::workspace::{
    EditOutcome, FileSnapshot, SnapshotReadError, Workspace, capture_file_snapshot,
    has_git_metadata_component, is_git_metadata_name, normalize_relative_path,
};
use minicore_host_runtime::{
    ToolCallId,
    tools::{ToolContext, ToolError, ToolExecutionOutcome},
};
use serde_json::{Value, json};
#[cfg(not(windows))]
use std::fs::File;
use std::{
    fs,
    io::{self, Write},
    path::{Component, Path, PathBuf},
    sync::Arc,
};

pub(crate) async fn edit(
    binding: Arc<Binding>,
    id: ToolCallId,
    input: EditInput,
    context: ToolContext,
) -> Result<ToolExecutionOutcome, ToolError> {
    if input.old_text.is_empty() {
        return Err(ToolError::invalid_invocation("old_text must not be empty"));
    }
    if input.old_text.contains('\0') || input.new_text.contains('\0') {
        return Err(ToolError::invalid_invocation(
            "edit text must not contain NUL bytes",
        ));
    }
    mutate(binding, id, Mutation::Edit(input), context).await
}

pub(crate) async fn write(
    binding: Arc<Binding>,
    id: ToolCallId,
    input: WriteInput,
    context: ToolContext,
) -> Result<ToolExecutionOutcome, ToolError> {
    if input.content.contains('\0') {
        return Err(ToolError::invalid_invocation(
            "content must not contain NUL bytes",
        ));
    }
    mutate(binding, id, Mutation::Write(input), context).await
}

enum Mutation {
    Edit(EditInput),
    Write(WriteInput),
}

impl Mutation {
    fn path(&self) -> &str {
        match self {
            Self::Edit(input) => &input.path,
            Self::Write(input) => &input.path,
        }
    }
}

async fn mutate(
    binding: Arc<Binding>,
    id: ToolCallId,
    input: Mutation,
    context: ToolContext,
) -> Result<ToolExecutionOutcome, ToolError> {
    let guard = tokio::select! {
        biased;
        _ = context.cancellation.cancelled() => return Err(ToolError::Cancelled),
        _ = tokio::time::sleep_until(context.deadline.into()) => return Err(ToolError::TimedOut),
        guard = binding.workspace.begin_mutation() => guard,
    };
    check(&context)?;
    tokio::task::spawn_blocking(move || {
        // The file worker owns the whole source/commit/observation boundary,
        // even if its async waiter is dropped. Other Workspace clones wait.
        let _guard = guard;
        mutate_sync(&binding, &id, input, &context)
    })
    .await
    .map_err(|err| {
        ToolError::internal(if err.is_panic() {
            "file mutation worker panicked"
        } else {
            "file mutation worker cancelled unexpectedly"
        })
    })?
}

struct WriteTarget {
    display_path: String,
    target: PathBuf,
}

fn check_writable_file(path: &Path) -> Result<(), Failure> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if is_link(&metadata) => Err(Failure::Invalid(
            "writes through symlinks are not supported",
        )),
        Ok(metadata) if !metadata.is_file() => {
            Err(Failure::Invalid("target is not a regular file"))
        }
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn validate_in_workspace_write(
    workspace: &Workspace,
    relative: &Path,
) -> Result<WriteTarget, Failure> {
    if relative.as_os_str().is_empty() {
        return Err(Failure::Invalid("target is not a regular file"));
    }
    let full = workspace.root().join(relative);
    let mut target = workspace.root().to_path_buf();
    for component in relative.components() {
        let Component::Normal(name) = component else {
            return Err(Failure::Invalid("invalid path component"));
        };
        if is_git_metadata_name(name) {
            return Err(Failure::Invalid("writes to Git metadata are not supported"));
        }
        target.push(name);
        match fs::symlink_metadata(&target) {
            Ok(metadata) if is_link(&metadata) => {
                return Err(Failure::Invalid(
                    "writes through symlinks are not supported",
                ));
            }
            Ok(metadata) if target != full && !metadata.is_dir() => {
                return Err(Failure::Invalid("parent is not a directory"));
            }
            Ok(metadata) if target == full && !metadata.is_file() => {
                return Err(Failure::Invalid("target is not a regular file"));
            }
            Ok(_) => (),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
    }
    let path = relative
        .to_str()
        .ok_or(Failure::Invalid("non-UTF-8 path"))?;
    #[cfg(windows)]
    let path = path.replace('\\', "/");
    Ok(WriteTarget {
        display_path: path.to_owned(),
        target,
    })
}

fn write_target(workspace: &Workspace, path: &str) -> Result<WriteTarget, Failure> {
    validate_path_str(path, false).map_err(Failure::Invalid)?;
    if let Ok(relative) = normalize_relative_path(path, false) {
        return validate_in_workspace_write(workspace, &relative);
    }
    if has_git_metadata_component(Path::new(path)) {
        return Err(Failure::Invalid("writes to Git metadata are not supported"));
    }
    let candidate = if Path::new(path).is_absolute() {
        PathBuf::from(path)
    } else {
        workspace.root().join(path)
    };
    check_writable_file(&candidate)?;
    let target = canonicalize_best_effort(&candidate);
    if target.parent().is_none() {
        return Err(Failure::Invalid("target is not a regular file"));
    }
    if has_git_metadata_component(&target) {
        return Err(Failure::Invalid("writes to Git metadata are not supported"));
    }
    if let Ok(relative) = target.strip_prefix(workspace.root()) {
        return validate_in_workspace_write(workspace, relative);
    }
    check_writable_file(&target)?;
    for ancestor in target.ancestors().skip(1) {
        match fs::symlink_metadata(ancestor) {
            Ok(metadata) if !metadata.is_dir() => {
                return Err(Failure::Invalid("parent is not a directory"));
            }
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
    }
    let display_path = target
        .to_str()
        .ok_or(Failure::Invalid("non-UTF-8 path"))?
        .to_owned();
    Ok(WriteTarget {
        display_path,
        target,
    })
}

fn is_link(metadata: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
    #[cfg(not(windows))]
    metadata.is_symlink()
}

fn capture(path: &Path, context: Option<&ToolContext>) -> Result<FileSnapshot, Failure> {
    capture_file_snapshot(path, || context.map_or(Ok(()), check)).map_err(|error| match error {
        SnapshotReadError::Io(err) => Failure::Io(err),
        SnapshotReadError::NotFile => Failure::Invalid("target is not a regular file"),
        SnapshotReadError::Changed => Failure::Conflict("file changed during capture"),
        SnapshotReadError::Stopped(err) => Failure::Control(err),
    })
}

fn mutate_sync(
    binding: &Binding,
    id: &ToolCallId,
    input: Mutation,
    context: &ToolContext,
) -> Result<ToolExecutionOutcome, ToolError> {
    check(context)?;
    let raw_path = input.path().to_owned();
    let WriteTarget {
        display_path: path,
        target,
    } = match write_target(&binding.workspace, &raw_path) {
        Ok(value) => value,
        Err(error) => return error.result(),
    };
    let Some(record_path) = target.to_str() else {
        return Failure::Invalid("non-UTF-8 path").result();
    };
    let record_path = record_path.to_owned();
    let before = match capture(&target, Some(context)) {
        Ok(value) => value,
        Err(error) => return error.result(),
    };
    let mut applied = false;
    let result = (|| -> Result<Value, Failure> {
        let (bytes, replacements) = match input {
            Mutation::Write(input) => (input.content.into_bytes(), None),
            Mutation::Edit(input) => {
                let FileSnapshot::Content(bytes) = &before else {
                    return Err(Failure::Invalid("edit target does not exist"));
                };
                let source = std::str::from_utf8(bytes)
                    .map_err(|_| Failure::Invalid("edit target is not UTF-8"))?;
                if source.contains('\0') {
                    return Err(Failure::Invalid("edit target is binary"));
                }
                let count = source.match_indices(&input.old_text).count();
                if count == 0 {
                    return Err(Failure::Conflict(
                        "old_text was not found; read the file again and copy the exact text",
                    ));
                }
                if count > 1 && !input.replace_all {
                    return Err(Failure::Conflict(
                        "old_text matches more than once; add surrounding context or set replace_all",
                    ));
                }
                let bytes = source
                    .replace(&input.old_text, &input.new_text)
                    .into_bytes();
                (bytes, Some(count))
            }
        };
        check(context)?;
        let parent = target.parent().expect("validated file has a parent");
        fs::create_dir_all(parent)?;
        let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
        if matches!(before, FileSnapshot::Content(_)) {
            #[cfg(not(windows))]
            temporary
                .as_file()
                .set_permissions(fs::metadata(&target)?.permissions())?;
            #[cfg(windows)]
            windows::preserve_permissions(&target, &temporary)?;
        }
        for chunk in bytes.chunks(64 * 1024) {
            check(context)?;
            temporary.write_all(chunk)?;
        }
        temporary.as_file().sync_all()?;
        check(context)?;
        // Detect a changed target before committing. No cross-process lock or
        // hostile concurrent filesystem mutation is claimed by this local tool.
        write_target(&binding.workspace, &raw_path)?;
        if capture(&target, Some(context))? != before {
            return Err(Failure::Conflict(
                "target changed before atomic replacement",
            ));
        }
        check(context)?;
        temporary
            .persist(&target)
            .map_err(|error| Failure::Io(error.error))?;
        applied = true;
        #[cfg(not(windows))]
        File::open(parent)?.sync_all()?;
        #[cfg(windows)]
        windows::sync_directory(parent)?;
        Ok(json!({"status":"applied","path":path,"bytes":bytes.len(),"replacements":replacements}))
    })();
    // Retain the resolved target even if it is outside the workspace or the
    // Session later changes its workspace. Approval happens before execution.
    // Cancellation cannot erase an already committed replacement.
    let after = capture(&target, None).unwrap_or(FileSnapshot::Unknown);
    binding
        .sink
        .edit(
            id,
            record_path,
            before,
            after,
            if applied {
                EditOutcome::Applied
            } else {
                EditOutcome::NotApplied
            },
        )
        .map_err(|_| ToolError::internal("failed to record captured file edit"))?;
    match result {
        Ok(value) => completed(value),
        Err(Failure::Control(error)) => Err(error),
        Err(error) => crate::local_tools::failed(
            json!({"status":"failed","write_outcome":if applied { "applied" } else { "not_applied" },"error":error.value()}),
        ),
    }
}
