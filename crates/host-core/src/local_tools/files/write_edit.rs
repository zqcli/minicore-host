#[cfg(windows)]
use super::windows;
use super::{
    EditInput, Failure, PatchInput, WriteInput, canonicalize_best_effort, parse_patch,
    validate_path_str,
};
use crate::local_tools::{Binding, check, completed, failed};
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
    collections::HashSet,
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
    mutate(binding, context, move |binding, context| {
        mutate_sync(binding, &id, Mutation::Edit(input), context)
    })
    .await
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
    mutate(binding, context, move |binding, context| {
        mutate_sync(binding, &id, Mutation::Write(input), context)
    })
    .await
}

pub(crate) async fn apply_patch(
    binding: Arc<Binding>,
    id: ToolCallId,
    input: PatchInput,
    context: ToolContext,
) -> Result<ToolExecutionOutcome, ToolError> {
    mutate(binding, context, move |binding, context| {
        patch_sync(binding, &id, &input.patch, context)
    })
    .await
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
    context: ToolContext,
    run: impl FnOnce(&Binding, &ToolContext) -> Result<ToolExecutionOutcome, ToolError> + Send + 'static,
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
        run(&binding, &context)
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

struct FileChange<'a> {
    path: &'a str,
    destination: WriteTarget,
    before: FileSnapshot,
}

impl<'a> FileChange<'a> {
    fn capture(
        workspace: &Workspace,
        path: &'a str,
        context: &ToolContext,
    ) -> Result<Self, Failure> {
        check(context)?;
        let destination = write_target(workspace, path)?;
        if destination.target.to_str().is_none() {
            return Err(Failure::Invalid("non-UTF-8 path"));
        }
        let before = capture(&destination.target, Some(context))?;
        Ok(Self {
            path,
            destination,
            before,
        })
    }

    // The commit point precedes directory sync. If sync fails, report the
    // error but still record the replacement/deletion that really happened.
    fn commit(
        &self,
        workspace: &Workspace,
        bytes: Option<&[u8]>,
        context: &ToolContext,
        applied: &mut bool,
    ) -> Result<(), Failure> {
        check(context)?;
        let target = &self.destination.target;
        let parent = target.parent().expect("validated file has a parent");
        let temporary = if let Some(bytes) = bytes {
            fs::create_dir_all(parent)?;
            let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
            if matches!(self.before, FileSnapshot::Content(_)) {
                #[cfg(not(windows))]
                temporary
                    .as_file()
                    .set_permissions(fs::metadata(target)?.permissions())?;
                #[cfg(windows)]
                windows::preserve_permissions(target, &temporary)?;
            }
            for chunk in bytes.chunks(64 * 1024) {
                check(context)?;
                temporary.write_all(chunk)?;
            }
            temporary.as_file().sync_all()?;
            Some(temporary)
        } else {
            None
        };
        check(context)?;
        // This detects changed targets, not hostile cross-process races.
        if write_target(workspace, self.path)?.target != *target
            || capture(target, Some(context))? != self.before
        {
            return Err(Failure::Conflict("target changed before commit"));
        }
        check(context)?;
        if let Some(temp) = temporary {
            if self.before == FileSnapshot::Missing {
                temp.persist_noclobber(target)
            } else {
                temp.persist(target)
            }
            .map_err(|error| Failure::Io(error.error))?;
        } else {
            fs::remove_file(target)?;
        }
        *applied = true;
        #[cfg(not(windows))]
        File::open(parent)?.sync_all()?;
        #[cfg(windows)]
        windows::sync_directory(parent)?;
        Ok(())
    }

    // Cancellation cannot erase an already committed edit. The journal always
    // identifies the actual absolute path, even outside the workspace.
    fn observe(self, binding: &Binding, id: &ToolCallId, applied: bool) -> Result<(), ToolError> {
        let target = self.destination.target;
        let after = capture(&target, None).unwrap_or(FileSnapshot::Unknown);
        binding
            .sink
            .edit(
                id,
                target
                    .into_os_string()
                    .into_string()
                    .expect("validated UTF-8 target"),
                self.before,
                after,
                if applied {
                    EditOutcome::Applied
                } else {
                    EditOutcome::NotApplied
                },
            )
            .map_err(|_| ToolError::internal("failed to record captured file edit"))
    }
}

fn mutate_sync(
    binding: &Binding,
    id: &ToolCallId,
    input: Mutation,
    context: &ToolContext,
) -> Result<ToolExecutionOutcome, ToolError> {
    let raw_path = input.path().to_owned();
    let file = match FileChange::capture(&binding.workspace, &raw_path, context) {
        Ok(value) => value,
        Err(error) => return error.result(),
    };
    let mut applied = false;
    let result = (|| -> Result<Value, Failure> {
        let (bytes, replacements) = match input {
            Mutation::Write(input) => (input.content.into_bytes(), None),
            Mutation::Edit(input) => {
                let FileSnapshot::Content(bytes) = &file.before else {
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
        file.commit(&binding.workspace, Some(&bytes), context, &mut applied)?;
        Ok(
            json!({"status":"applied","path":file.destination.display_path,"bytes":bytes.len(),"replacements":replacements}),
        )
    })();
    file.observe(binding, id, applied)?;
    match result {
        Ok(value) => completed(value),
        Err(Failure::Control(error)) => Err(error),
        Err(error) => failed(
            json!({"status":"failed","write_outcome":if applied { "applied" } else { "not_applied" },"error":error.value()}),
        ),
    }
}

fn patch_sync(
    binding: &Binding,
    id: &ToolCallId,
    patch: &str,
    context: &ToolContext,
) -> Result<ToolExecutionOutcome, ToolError> {
    let files = match parse_patch(patch) {
        Ok(files) => files,
        Err(reason) => return Failure::Invalid(reason).result(),
    };
    // Finish every read and match under the same workspace guard before
    // creating any directories, temporary files or journal records.
    let mut plan = Vec::with_capacity(files.len());
    for file in files {
        let path = file.path;
        let prepared = FileChange::capture(&binding.workspace, path, context).and_then(|change| {
            let bytes = file.replacement(&change.before, context)?;
            Ok((change, bytes))
        });
        match prepared {
            Ok(item) => plan.push(item),
            Err(Failure::Control(error)) => return Err(error),
            Err(error) => {
                return failed(
                    json!({"status":"failed","failed":path,"applied":[],"error":error.value()}),
                );
            }
        }
    }
    let targets: HashSet<_> = plan
        .iter()
        .map(|(file, _)| file.destination.target.as_path())
        .collect();
    if targets.len() != plan.len()
        || targets.iter().any(|path| {
            path.ancestors()
                .skip(1)
                .any(|parent| targets.contains(parent))
        })
    {
        return Failure::Invalid("patch paths must be distinct and cannot contain another target")
            .result();
    }
    let mut applied = Vec::with_capacity(plan.len());
    let mut remaining = plan.into_iter();
    while let Some((file, bytes)) = remaining.next() {
        let path = file.path;
        let mut committed = false;
        let result = file.commit(
            &binding.workspace,
            bytes.as_deref(),
            context,
            &mut committed,
        );
        file.observe(binding, id, committed)?;
        if committed {
            applied.push(path);
        }
        if let Err(error) = result {
            if let Failure::Control(error) = error {
                return Err(error);
            }
            let unattempted: Vec<_> = remaining.map(|(file, _)| file.path).collect();
            return failed(
                json!({"status":"failed","applied":applied,"failed":path,"unattempted":unattempted,"error":error.value()}),
            );
        }
    }
    completed(json!({"status":"applied","applied":applied}))
}
