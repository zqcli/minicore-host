use minicore_host_runtime::tools::ToolSpec;
use serde_json::{Value, json};
use std::sync::LazyLock;

/// The declaration used both by registration and by each bound implementation.
pub fn local_tool_specs() -> Vec<ToolSpec> {
    LOCAL_TOOL_SPECS.to_vec()
}

pub(crate) fn local_tool_spec(name: &str) -> Option<ToolSpec> {
    LOCAL_TOOL_SPECS
        .iter()
        .find(|spec| spec.name().as_str() == name)
        .cloned()
}

pub(crate) fn is_local_tool_name(name: &str) -> bool {
    LOCAL_TOOL_SPECS
        .iter()
        .any(|spec| spec.name().as_str() == name)
}

static LOCAL_TOOL_SPECS: LazyLock<[ToolSpec; 5]> = LazyLock::new(|| {
    [
        spec(
            "read",
            "Read a line range from a UTF-8 file, or a sorted range of directory entries. Accepts workspace-relative paths or outside-workspace paths (absolute or '..'; outside-workspace reads require approval in ask mode). limit defaults to 2000; next_offset reports the remaining range, so nothing is hidden.",
            json!({
                "path":{"type":"string"},
                "offset":{"type":"integer","minimum":1,"default":1},
                "limit":{"type":"integer","minimum":1,"default":2000,"description":"Number of lines or directory entries requested."}
            }),
            &["path"],
        ),
        spec(
            "edit",
            "Replace exact literal UTF-8 text in one existing file (workspace-relative or outside-workspace path). Multiple matches require replace_all. The replacement is atomic; conflicts are reported without a write.",
            json!({
                "path":{"type":"string","minLength":1},
                "old_text":{"type":"string","minLength":1},
                "new_text":{"type":"string"},
                "replace_all":{"type":"boolean","default":false}
            }),
            &["path", "old_text", "new_text"],
        ),
        spec(
            "write",
            "Atomically write UTF-8 content to a file (workspace-relative or outside-workspace path), creating missing parent directories. Returns the actual write outcome.",
            json!({
                "path":{"type":"string","minLength":1},
                "content":{"type":"string"}
            }),
            &["path", "content"],
        ),
        spec(
            "apply_patch",
            "Apply one exact UTF-8 patch to one or more distinct files. Wrap the patch in *** Begin Patch and *** End Patch lines. Use *** Add File: path with +lines, *** Delete File: path, or *** Update File: path with one or more @@ hunks (space for exact context, - for removal, + for insertion). Use unique context; no moves or fuzzy matching. All targets are checked first; writes commit per file in order.",
            json!({"patch":{"type":"string","minLength":1}}),
            &["patch"],
        ),
        spec(
            "bash",
            "Run Bash (Unix Bash or Windows Git Bash), defaulting to the bound workspace directory. Long stdout/stderr streams over 16 KiB return an 8 KiB head + 8 KiB tail to the model and automatically save the complete raw output to a log file you can inspect with read(path, offset, limit). Cancellation stops and waits for the process group or job. Arbitrary shell file changes are unknown, not inferred from Git.",
            json!({
                "command":{"type":"string","minLength":1},
                "cwd":{"type":"string","default":".","description":"Working directory (workspace-relative or outside-workspace path)."},
                "timeout_seconds":{"type":"integer","minimum":1,"description":"Optional shorter deadline; omission uses the Runtime tool deadline."}
            }),
            &["command"],
        ),
    ]
});

fn spec(name: &str, description: &str, properties: Value, required: &[&str]) -> ToolSpec {
    ToolSpec::new(
        name.parse().expect("static tool name"),
        description,
        json!({
            "type":"object","properties":properties,"required":required,"additionalProperties":false
        }),
    )
    .expect("static local tool declaration")
}
