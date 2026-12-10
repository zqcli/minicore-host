use minicore_host_core::workspace::*;
use minicore_host_protocol::WorkspaceRef;
use std::{
    fs,
    time::{Duration, Instant},
};
use tempfile::TempDir;

fn files(directory: &str, recursive: bool, limit: usize) -> FilesRequest {
    FilesRequest {
        directory: directory.into(),
        recursive,
        query: None,
        cursor: None,
        limit,
    }
}

#[tokio::test]
async fn binds_only_explicit_existing_directory_without_chdir() {
    let cwd = std::env::current_dir().unwrap();
    assert!(matches!(
        Workspace::bind(None).await,
        Err(WorkspaceError::NotConfigured)
    ));
    assert!(matches!(
        Workspace::open("relative").await,
        Err(WorkspaceError::InvalidRoot)
    ));
    let root = TempDir::new().unwrap();
    assert!(matches!(
        Workspace::open(root.path().join("missing")).await,
        Err(WorkspaceError::NotFound)
    ));
    fs::write(root.path().join("file"), "text").unwrap();
    assert!(matches!(
        Workspace::open(root.path().join("file")).await,
        Err(WorkspaceError::NotDirectory)
    ));
    let binding = Workspace::bind(Some(&WorkspaceRef {
        path: root.path().to_str().unwrap().into(),
    }))
    .await
    .unwrap();
    assert_eq!(binding.root(), root.path().canonicalize().unwrap());
    assert_eq!(std::env::current_dir().unwrap(), cwd);
}

#[tokio::test]
async fn files_are_sorted_scoped_ignore_aware_and_page_without_limits() {
    let root = TempDir::new().unwrap();
    fs::create_dir(root.path().join("src")).unwrap();
    #[cfg(any(windows, target_os = "macos"))]
    let git_metadata = ".GiT";
    #[cfg(not(any(windows, target_os = "macos")))]
    let git_metadata = ".git";
    fs::create_dir(root.path().join(git_metadata)).unwrap();
    fs::write(root.path().join(git_metadata).join("secret"), "private").unwrap();
    fs::write(root.path().join(".gitignore"), "ignored\n").unwrap();
    for path in ["src/中文.rs", "src/a.rs", "z.txt", "ignored", ".hidden"] {
        fs::write(root.path().join(path), "text").unwrap();
    }
    let ws = Workspace::open(root.path()).await.unwrap();
    let first = ws
        .files(files("src", true, 1), QueryContext::default())
        .await
        .unwrap();
    assert_eq!(first.entries[0].path, "src/a.rs");
    assert!(first.truncated);
    let mut next = files("src", true, 2);
    next.cursor = first.next_cursor.clone();
    let last = ws.files(next, QueryContext::default()).await.unwrap();
    assert_eq!(last.entries[0].path, "src/中文.rs");
    assert!(!last.truncated);
    assert!(last.next_cursor.is_none());
    let mut wrong = files("", true, 2);
    wrong.cursor = first.next_cursor;
    assert!(matches!(
        ws.files(wrong, QueryContext::default()).await,
        Err(WorkspaceError::InvalidCursor)
    ));
    let all = ws
        .files(files("", true, usize::MAX), QueryContext::default())
        .await
        .unwrap();
    assert!(all.entries.iter().any(|entry| entry.path == ".hidden"));
    assert!(
        all.entries
            .iter()
            .all(|entry| !entry.path.starts_with(&format!("{git_metadata}/"))
                && entry.path != git_metadata
                && entry.path != "ignored")
    );
    let top = ws
        .files(files("", false, 2000), QueryContext::default())
        .await
        .unwrap();
    assert!(top.entries.iter().all(|entry| !entry.path.contains('/')));
    assert!(
        top.entries
            .iter()
            .any(|entry| entry.kind == FileKind::Directory)
    );
    let mut filtered = files("", true, 2000);
    filtered.query = Some("中文".into());
    assert_eq!(
        ws.files(filtered, QueryContext::default())
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
}

#[tokio::test]
async fn common_files_errors_are_not_empty_success() {
    let root = TempDir::new().unwrap();
    fs::write(root.path().join("binary"), [0, 0xff, 0x80]).unwrap();
    let ws = Workspace::open(root.path()).await.unwrap();
    assert!(matches!(
        ws.files(files("binary", false, 20), QueryContext::default())
            .await,
        Err(WorkspaceError::NotDirectory)
    ));
}

#[tokio::test]
async fn cancellation_and_caller_deadline_are_explicit() {
    let root = TempDir::new().unwrap();
    let ws = Workspace::open(root.path()).await.unwrap();
    let context = QueryContext::default();
    context.cancellation.cancel();
    assert!(matches!(
        ws.files(files("", true, 1), context.clone()).await,
        Err(WorkspaceError::Cancelled)
    ));
    assert!(matches!(
        ws.status(context).await,
        Err(WorkspaceError::Cancelled)
    ));
    let context = QueryContext {
        deadline: Some(Instant::now() - Duration::from_millis(1)),
        ..QueryContext::default()
    };
    assert!(matches!(
        ws.files(files("", true, 1), context).await,
        Err(WorkspaceError::Deadline)
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn symlinks_cannot_escape_and_directory_links_are_not_walked() {
    use std::os::unix::fs::symlink;
    let root = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    fs::write(outside.path().join("secret"), "secret").unwrap();
    fs::write(root.path().join("local"), "local").unwrap();
    symlink(outside.path(), root.path().join("escape")).unwrap();
    symlink(root.path().join("local"), root.path().join("inside")).unwrap();
    symlink(root.path(), root.path().join("cycle")).unwrap();
    let ws = Workspace::open(root.path()).await.unwrap();
    assert!(matches!(
        ws.capture("escape/missing".into(), QueryContext::default())
            .await,
        Err(WorkspaceError::OutsideWorkspace)
    ));
    assert!(matches!(
        ws.files(files("escape", true, 20), QueryContext::default())
            .await,
        Err(WorkspaceError::OutsideWorkspace)
    ));
    let entries = ws
        .files(files("", true, 20), QueryContext::default())
        .await
        .unwrap();
    assert_eq!(entries.entries.len(), 4);
    assert_eq!(
        entries
            .entries
            .iter()
            .filter(|entry| entry.kind == FileKind::Symlink)
            .count(),
        3
    );
}

#[cfg(windows)]
#[tokio::test]
async fn junctions_cannot_escape_and_are_not_recursively_walked() {
    let root = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    fs::write(outside.path().join("secret"), "secret").unwrap();
    fs::write(root.path().join("local"), "local").unwrap();
    for (name, destination) in [("escape", outside.path()), ("cycle", root.path())] {
        let output = std::process::Command::new("cmd.exe")
            .args(["/D", "/C", "mklink", "/J"])
            .arg(root.path().join(name))
            .arg(destination)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    }
    let ws = Workspace::open(root.path()).await.unwrap();
    assert!(matches!(
        ws.capture("escape/missing".into(), QueryContext::default())
            .await,
        Err(WorkspaceError::OutsideWorkspace)
    ));
    assert!(matches!(
        ws.files(files("escape", true, 20), QueryContext::default())
            .await,
        Err(WorkspaceError::OutsideWorkspace)
    ));
    let entries = ws
        .files(files("", true, 20), QueryContext::default())
        .await
        .unwrap();
    assert_eq!(entries.entries.len(), 3);
    assert_eq!(
        entries
            .entries
            .iter()
            .filter(|entry| entry.kind == FileKind::Symlink)
            .count(),
        2
    );
    for name in ["escape", "cycle"] {
        fs::remove_dir(root.path().join(name)).unwrap();
    }
}
