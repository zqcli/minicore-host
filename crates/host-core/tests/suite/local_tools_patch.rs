use crate::support::local_tools::{fixture, invoke};
use minicore_host_core::local_tools::{
    CommandResult, InheritCommandEnvironment, LocalToolSink, LocalTools, RecordError,
};
use minicore_host_core::workspace::{EditOutcome, FileSnapshot, Workspace};
use minicore_host_runtime::ToolCallId;
use serde_json::json;
use std::{fs, path::PathBuf, sync::Arc};

#[tokio::test]
async fn apply_patch_preflight_rejects_the_whole_batch_before_creating_parents() {
    let (root, tools, records) = fixture().await;
    fs::write(root.path().join("file"), "dup\nnext\ndup\n").unwrap();
    fs::write(root.path().join("binary"), b"abc\0def").unwrap();
    for invalid in [
        "*** Update File: file\n@@\n-absent\n+new",
        "*** Update File: file\n@@\n-dup\n+new",
        "*** Update File: file\n@@\n-next\n+new\n@@\n-new\n+again",
        "*** Update File: file\n*** Move to: moved\n@@\n-next\n+new",
        "*** Update File: file\n@@\n- next\n+new",
        "*** Delete File: absent",
        "*** Delete File: binary",
        "*** Add File: file\n+overwrite",
        "*** Add File: .git/config\n+bad",
        "*** Add File: ./dir/new\n+duplicate",
        "*** Add File: dir\n+collision",
    ] {
        let patch =
            format!("*** Begin Patch\n*** Add File: dir/new\n+text\n{invalid}\n*** End Patch");
        let output = invoke(&tools, "apply_patch", json!({"patch":patch}))
            .await
            .unwrap();
        assert_eq!(output["status"], "failed", "{invalid}");
        assert!(!root.path().join("dir").exists(), "{invalid}");
    }
    tools.finish().await;
    assert!(records.edits.lock().unwrap().is_empty());
    assert_eq!(
        fs::read(root.path().join("file")).unwrap(),
        b"dup\nnext\ndup\n"
    );
    assert_eq!(fs::read(root.path().join("binary")).unwrap(), b"abc\0def");
}

#[tokio::test]
async fn apply_patch_uses_original_lines_for_ordered_hunks_and_preserves_endings() {
    let (root, tools, _) = fixture().await;
    let file = root.path().join("file");
    fs::write(&file, "repeat\r\nhead\r\nold\r\nmiddle\nrepeat").unwrap();
    let patch = "*** Begin Patch\r\n*** Update File: file\r\n@@ head\r\n-old\r\n+replaced\r\n middle\r\n@@\r\n repeat\r\n+tail\r\n*** End of File\r\n*** End Patch\r\n";
    let result = invoke(&tools, "apply_patch", json!({"patch":patch}))
        .await
        .unwrap();
    assert_eq!(result["status"], "applied");
    assert_eq!(
        fs::read(file).unwrap(),
        b"repeat\r\nhead\r\nreplaced\r\nmiddle\nrepeat\r\ntail"
    );
    tools.finish().await;
}

// Simulate a real external writer between commits without a timing race.
struct ExternalWriter(PathBuf);
impl LocalToolSink for ExternalWriter {
    fn edit(
        &self,
        _: &ToolCallId,
        path: String,
        _: FileSnapshot,
        _: FileSnapshot,
        outcome: EditOutcome,
    ) -> Result<(), RecordError> {
        if path.ends_with("first") && outcome == EditOutcome::Applied {
            fs::write(&self.0, "external").unwrap();
        }
        Ok(())
    }
    fn command(&self, _: &ToolCallId, _: &CommandResult) -> Result<(), RecordError> {
        unreachable!()
    }
}

#[tokio::test]
async fn apply_patch_stops_at_a_changed_target_without_claiming_rollback() {
    let root = tempfile::tempdir().unwrap();
    let second = root.path().join("second");
    fs::write(&second, "original").unwrap();
    let tools = LocalTools::new(
        Workspace::open(root.path()).await.unwrap(),
        Arc::new(ExternalWriter(second.clone())),
        Arc::new(InheritCommandEnvironment),
    );
    let patch = "*** Begin Patch\n*** Add File: first\n+first\n*** Delete File: second\n*** Add File: third\n+third\n*** End Patch";
    let result = invoke(&tools, "apply_patch", json!({"patch":patch}))
        .await
        .unwrap();
    assert_eq!(result["status"], "failed");
    assert_eq!(result["applied"], json!(["first"]));
    assert_eq!(result["failed"], "second");
    assert_eq!(result["unattempted"], json!(["third"]));
    assert_eq!(fs::read(root.path().join("first")).unwrap(), b"first\n");
    assert_eq!(fs::read(second).unwrap(), b"external");
    assert!(!root.path().join("third").exists());
    tools.finish().await;
}
