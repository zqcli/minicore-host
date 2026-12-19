//! Canonical workspace query routing, real filesystem/Git sources, tool edits, and query budgets.
use crate::common;
use crate::compaction_common::{self, input, reply, settled};
use crate::workspace_common::*;
use minicore_host::HostClient;
use minicore_host_core::runtime_resources::{HostCredentials, HostResourceBuilder};
use minicore_host_core::workspace::*;
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_provider::SecretApiKey;
use serde_json::json;
use std::{
    fs,
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readonly_clients_read_files_status_and_diffs_on_all_transports() {
    let mut http = HttpFixture::start(vec![]).await;
    let host = host(&http, vec![]).await;
    let operator = host.connect().unwrap();
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    fs::write(first.path().join("a.txt"), "Aé中Z\nmatch é\nmatch 中\n").unwrap();
    fs::write(first.path().join("b.bin"), b"\0binary").unwrap();
    fs::write(second.path().join("different"), "selected second workspace").unwrap();
    let target = create(&host, &operator.caller(), Some(first.path()), vec![]).await;
    let other = create(&host, &operator.caller(), Some(second.path()), vec![]).await;
    let peers = Clients::new(host.clone(), compaction_common::KEY, options()).await;
    for client in &peers.clients {
        assert!(!client.initial_info().can_operate);
        let session = client.session(target.clone());
        let mut request = files();
        request.limit = 1;
        let page = session
            .workspace_files(request.clone(), options())
            .await
            .unwrap();
        assert_eq!(page.source.host_id, client.initial_info().host_id);
        assert_eq!(
            page.source.host_incarnation,
            client.initial_info().host_incarnation
        );
        assert_eq!(
            page.source.agent_id,
            session.info(options()).await.unwrap().agent_id
        );
        assert_eq!(page.source.session_id, target.session_id);
        assert_eq!(page.config_revision, Some(0));
        assert_eq!(page.data.entries[0].path, "a.txt");
        request.cursor = page.data.next_cursor;
        let next = session
            .workspace_files(request.clone(), options())
            .await
            .unwrap();
        assert_eq!(next.data.entries[0].path, "b.bin");
        assert!(next.data.next_cursor.is_none());
        assert_eq!(
            fault(
                client
                    .session(other.clone())
                    .workspace_files(request, options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionWorkspaceCursorInvalid)
        );
        assert!(
            !session
                .workspace_status(options())
                .await
                .unwrap()
                .data
                .repo_available
        );
    }
    http.no_request();
    peers.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_and_wrong_targets_never_fall_back_and_raw_wire_rejects_extra_fields() {
    let http = HttpFixture::start(vec![]).await;
    let host = host(&http, vec![]).await;
    let operator = host.connect().unwrap();
    let root = tempfile::tempdir().unwrap();
    let target = create(&host, &operator.caller(), Some(root.path()), vec![]).await;
    let other = create(&host, &operator.caller(), None, vec![]).await;
    let foreign_host = crate::workspace_common::host(&http, vec![]).await;
    let foreign_operator = foreign_host.connect().unwrap();
    let foreign = create(
        &foreign_host,
        &foreign_operator.caller(),
        Some(root.path()),
        vec![],
    )
    .await;
    let peers = Clients::new(host, compaction_common::KEY, options()).await;
    for client in &peers.clients {
        assert_eq!(
            fault(
                client
                    .session(other.clone())
                    .workspace_files(files(), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionWorkspaceUnavailable)
        );
        assert_eq!(
            fault(
                client
                    .session(SessionId::new().unwrap())
                    .workspace_status(options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::AgentSessionNotFound)
        );
        assert_eq!(
            fault(
                client
                    .session(foreign.clone())
                    .workspace_status(options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::AgentSessionNotFound)
        );
    }
    let mut raw = peers.tls.raw().await;
    raw.initialize(compaction_common::KEY).await;
    let result = raw
        .request(
            2,
            "workspace.files",
            json!({"target": target, "request": files(), "internal": true}),
        )
        .await;
    assert_eq!(result["error"]["code"], -32602);
    peers.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn git_status_and_diffs_are_actual_workspace_facts_and_keep_live_cursor_semantics() {
    let http = HttpFixture::start(vec![]).await;
    let host = host(&http, vec![]).await;
    let operator = host.connect().unwrap();
    let root = tempfile::tempdir().unwrap();
    repository(root.path());
    fs::write(root.path().join("file"), "before\n").unwrap();
    git(root.path(), &["add", "file"]);
    git(root.path(), &["commit", "-qm", "fixture"]);
    fs::write(root.path().join("file"), "after é中\n").unwrap();
    fs::write(root.path().join("unrelated"), "external\n").unwrap();
    let target = create(&host, &operator.caller(), Some(root.path()), vec![]).await;
    let peers = Clients::new(host, compaction_common::KEY, options()).await;
    for client in &peers.clients {
        let session = client.session(target.clone());
        let status = session.workspace_status(options()).await.unwrap();
        assert!(status.data.repo_available);
        assert_eq!(status.data.entries.len(), 2);
        assert!(
            session
                .changes_list(list(ChangeScope::Session), options())
                .await
                .unwrap()
                .data
                .records
                .is_empty()
        );
        let mut request = list(ChangeScope::Workspace);
        request.limit = 1;
        let changes = session
            .changes_list(request.clone(), options())
            .await
            .unwrap();
        assert_eq!(
            changes.data.records[0].origin,
            ChangeOrigin::WorkspaceUnknown
        );
        assert_eq!(changes.data.records[0].path, "file");
        request.cursor = changes.data.next_cursor;
        assert_eq!(
            session
                .changes_list(request, options())
                .await
                .unwrap()
                .data
                .records[0]
                .path,
            "unrelated"
        );
        let mut request = diff(
            changes.data.records[0].change_ref.clone(),
            DiffComparison::HeadToWorktree,
        );
        request.max_bytes = 4;
        let first = session
            .changes_diff(request.clone(), options())
            .await
            .unwrap();
        assert_eq!(first.data.origin, ChangeOrigin::WorkspaceUnknown);
        assert!(first.data.next_cursor.is_some());
        request.cursor = first.data.next_cursor;
        assert!(
            !session
                .changes_diff(request.clone(), options())
                .await
                .unwrap()
                .data
                .hunks
                .is_empty()
        );
        fs::write(root.path().join("file"), "changed again\n").unwrap();
        assert_eq!(
            fault(session.changes_diff(request, options()).await.unwrap_err()).kind(),
            Some(FaultKind::SessionWorkspaceCursorInvalid)
        );
        fs::write(root.path().join("file"), "after é中\n").unwrap();
    }
    peers.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nonrepo_corrupt_repo_and_external_filter_have_distinct_real_outcomes() {
    let http = HttpFixture::start(vec![]).await;
    let host = host(&http, vec![]).await;
    let operator = host.connect().unwrap();
    let plain = tempfile::tempdir().unwrap();
    let broken = tempfile::tempdir().unwrap();
    fs::create_dir(broken.path().join(".git")).unwrap();
    fs::write(broken.path().join(".git/HEAD"), "damaged\n").unwrap();
    let filter = tempfile::tempdir().unwrap();
    repository(filter.path());
    fs::write(filter.path().join("file"), "old\n").unwrap();
    git(filter.path(), &["add", "file"]);
    git(filter.path(), &["commit", "-qm", "fixture"]);
    fs::write(filter.path().join("file"), "modified\n").unwrap();
    fs::write(
        filter.path().join(".gitattributes"),
        "file filter=observe\n",
    )
    .unwrap();
    git(
        filter.path(),
        &[
            "config",
            "filter.observe.clean",
            "touch filter-executed; cat",
        ],
    );
    let plain = create(&host, &operator.caller(), Some(plain.path()), vec![]).await;
    let broken = create(&host, &operator.caller(), Some(broken.path()), vec![]).await;
    let filtered = create(&host, &operator.caller(), Some(filter.path()), vec![]).await;
    let peers = Clients::new(host, compaction_common::KEY, options()).await;
    for client in &peers.clients {
        let session = client.session(plain.clone());
        assert!(
            !session
                .workspace_status(options())
                .await
                .unwrap()
                .data
                .repo_available
        );
        assert_eq!(
            fault(
                session
                    .changes_list(list(ChangeScope::Workspace), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionWorkspaceNotRepository)
        );
        assert_eq!(
            fault(
                client
                    .session(broken.clone())
                    .workspace_status(options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionWorkspaceReadFailed)
        );
        assert_eq!(
            fault(
                client
                    .session(filtered.clone())
                    .workspace_status(options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionWorkspaceUnsupported)
        );
        assert!(!filter.path().join("filter-executed").exists());
    }
    peers.finish().await;
}

fn added(result: &DiffResult) -> String {
    result
        .hunks
        .iter()
        .flat_map(|hunk| &hunk.lines)
        .filter(|line| line.kind == DiffLineKind::Added)
        .map(|line| line.text.as_str())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspace_change_refs_reject_other_or_reconfigured_roots_but_accept_same_root() {
    let http = HttpFixture::start(vec![]).await;
    let host = host(&http, vec![]).await;
    let operator = host.connect().unwrap();
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    repository(a.path());
    repository(b.path());
    fs::write(a.path().join("file"), "origin A\n").unwrap();
    fs::write(b.path().join("file"), "unrelated B\n").unwrap();
    let target_a = create(&host, &operator.caller(), Some(a.path()), vec![]).await;
    let target_b = create(&host, &operator.caller(), Some(b.path()), vec![]).await;
    let same_root = create(&host, &operator.caller(), Some(a.path()), vec![]).await;
    let peers = Clients::new(host.clone(), compaction_common::KEY, options()).await;
    let mut references = Vec::new();
    for client in &peers.clients {
        let listed = client
            .session(target_a.clone())
            .changes_list(list(ChangeScope::Workspace), options())
            .await
            .unwrap();
        let reference = listed.data.records[0].change_ref.clone();
        for target in [&target_a, &same_root] {
            let actual = client
                .session(target.clone())
                .changes_diff(
                    diff(reference.clone(), DiffComparison::HeadToWorktree),
                    options(),
                )
                .await
                .unwrap();
            assert_eq!(actual.source.session_id, target.session_id);
            assert_eq!(actual.data.change_ref, reference);
            assert_eq!(added(&actual.data), "origin A\n");
            assert!(!actual.data.stale);
        }
        assert_eq!(
            fault(
                client
                    .session(target_b.clone())
                    .changes_diff(
                        diff(reference.clone(), DiffComparison::HeadToWorktree),
                        options(),
                    )
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionChangeNotFound)
        );
        references.push(reference);
    }
    host.session_update(
        &operator.caller(),
        SessionUpdateRequest {
            binding: BindingExpectation::Current {},
            target: target_a.clone(),
            operation_id: OperationId::new().unwrap(),
            expected_config_revision: 0,
            changes: SessionUpdateChanges {
                reset_remote: false,
                config: SessionConfigPatch {
                    workspace: NullablePatch::Set(WorkspaceRef {
                        path: b.path().to_string_lossy().into_owned(),
                    }),
                    ..Default::default()
                },
                ..Default::default()
            },
        },
    )
    .await
    .unwrap();
    for (client, reference) in peers.clients.iter().zip(&references) {
        let session = client.session(target_a.clone());
        assert_eq!(
            fault(
                session
                    .changes_diff(
                        diff(reference.clone(), DiffComparison::HeadToWorktree),
                        options(),
                    )
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionChangeNotFound)
        );
        let current = session
            .changes_list(list(ChangeScope::Workspace), options())
            .await
            .unwrap();
        let actual = session
            .changes_diff(
                diff(
                    current.data.records[0].change_ref.clone(),
                    DiffComparison::HeadToWorktree,
                ),
                options(),
            )
            .await
            .unwrap();
        assert_eq!(actual.config_revision, Some(1));
        assert_eq!(added(&actual.data), "unrelated B\n");
        let retained_root = client
            .session(same_root.clone())
            .changes_diff(
                diff(reference.clone(), DiffComparison::HeadToWorktree),
                options(),
            )
            .await
            .unwrap();
        assert_eq!(added(&retained_root.data), "origin A\n");
    }
    peers.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn actual_edits_remain_bound_to_original_tool_while_workspace_config_changes() {
    let gate = Arc::new(Semaphore::new(0));
    let outside = tempfile::tempdir().unwrap();
    let outside_file = outside.path().join("outside.txt");
    fs::write(&outside_file, "outside before\n").unwrap();
    let mut http = HttpFixture::start(vec![
        tool_reply(
            "original-write",
            "write",
            json!({"path":"file","content":"é中 first\n"}),
        ),
        tool_reply(
            "original-edit",
            "edit",
            json!({"path":"file","old_text":"first","new_text":"second"}),
        ),
        tool_reply(
            "outside-edit",
            "edit",
            json!({"path": outside_file, "old_text":"before","new_text":"after"}),
        ),
        compaction_common::gated("finished original Turn", &gate),
    ])
    .await;
    let host = host(&http, selection(&["write", "edit"])).await;
    let operator = host.connect().unwrap();
    let original = tempfile::tempdir().unwrap();
    repository(original.path());
    let current = tempfile::tempdir().unwrap();
    repository(current.path());
    fs::write(current.path().join("file"), "current workspace only\n").unwrap();
    let mut creation = request(Some(original.path()), selection(&["write", "edit"]));
    creation.config.session_defaults.execution.approval = ApprovalMode::Auto;
    let receipt = host
        .create_agent_async(&operator.caller(), creation)
        .await
        .unwrap();
    let target = SessionTarget {
        session_id: receipt.session_id.unwrap(),
    };
    let other = create(&host, &operator.caller(), Some(current.path()), vec![]).await;
    let observer = HostClient::in_process(host.clone())
        .unwrap()
        .session(target.clone());
    host.send(
        &operator.caller(),
        SendMessage::new(
            input("make actual edits", MessageMode::FollowUp),
            target.clone(),
        ),
    )
    .unwrap();
    for _ in 0..4 {
        http.request().await;
    }
    let turn = observer
        .state(options())
        .await
        .unwrap()
        .data
        .active_turn_id
        .unwrap();
    assert_eq!(
        fs::read_to_string(original.path().join("file")).unwrap(),
        "é中 second\n"
    );
    assert_eq!(
        fs::read_to_string(&outside_file).unwrap(),
        "outside after\n"
    );
    fs::write(&outside_file, "unrelated later content\n").unwrap();
    fs::write(original.path().join("unrelated"), "external edit\n").unwrap();
    let updated = host
        .session_update(
            &operator.caller(),
            SessionUpdateRequest {
                binding: BindingExpectation::Current {},
                target: target.clone(),
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: 0,
                changes: SessionUpdateChanges {
                    reset_remote: false,
                    config: SessionConfigPatch {
                        workspace: NullablePatch::Set(WorkspaceRef {
                            path: current.path().to_string_lossy().into_owned(),
                        }),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(
        updated.result,
        MetadataUpdateResult::Committed { config_revision: 1 }
    );
    let peers = Clients::new(host.clone(), compaction_common::KEY, options()).await;
    for client in &peers.clients {
        let session = client.session(target.clone());
        let listed = session.workspace_files(files(), options()).await.unwrap();
        assert_eq!(listed.config_revision, Some(1));
        assert_eq!(listed.data.entries[0].path, "file");
        let git = session
            .changes_list(list(ChangeScope::Workspace), options())
            .await
            .unwrap();
        assert_eq!(git.config_revision, Some(1));
        assert_eq!(git.data.records.len(), 1);
        assert_eq!(git.data.records[0].origin, ChangeOrigin::WorkspaceUnknown);
        let mut request = list(ChangeScope::Turn {
            turn_id: turn.clone(),
        });
        request.limit = 1;
        let first = session
            .changes_list(request.clone(), options())
            .await
            .unwrap();
        assert_eq!(first.config_revision, None);
        assert_eq!(first.data.records.len(), 1);
        assert_eq!(
            first.data.records[0].edit_outcome,
            Some(EditOutcome::Applied)
        );
        assert_eq!(first.data.records[0].origin, ChangeOrigin::Tool);
        assert_eq!(
            first.data.records[0].path,
            fs::canonicalize(original.path().join("file"))
                .unwrap()
                .to_str()
                .unwrap()
        );
        request.cursor = first.data.next_cursor;
        let second = session
            .changes_list(request.clone(), options())
            .await
            .unwrap();
        assert_eq!(second.data.records.len(), 1);
        request.cursor = second.data.next_cursor;
        let third = session.changes_list(request, options()).await.unwrap();
        assert_eq!(third.data.records.len(), 1);
        assert!(third.data.next_cursor.is_none());
        assert_eq!(
            third.data.records[0].path,
            fs::canonicalize(&outside_file).unwrap().to_str().unwrap()
        );
        let outside_diff = session
            .changes_diff(
                diff(
                    third.data.records[0].change_ref.clone(),
                    DiffComparison::ToolBeforeAfter,
                ),
                options(),
            )
            .await
            .unwrap();
        let outside_lines: Vec<_> = outside_diff
            .data
            .hunks
            .iter()
            .flat_map(|hunk| &hunk.lines)
            .map(|line| line.text.as_str())
            .collect();
        assert_eq!(outside_lines, ["outside before\n", "outside after\n"]);
        assert_ne!(
            first.data.records[0].change_ref,
            second.data.records[0].change_ref
        );
        let request = diff(
            second.data.records[0].change_ref.clone(),
            DiffComparison::ToolBeforeAfter,
        );
        let actual = session
            .changes_diff(request.clone(), options())
            .await
            .unwrap();
        assert_eq!(actual.config_revision, None);
        assert_eq!(actual.source.session_id, target.session_id);
        let lines = actual
            .data
            .hunks
            .iter()
            .flat_map(|hunk| &hunk.lines)
            .collect::<Vec<_>>();
        assert!(
            lines
                .iter()
                .any(|line| line.kind == DiffLineKind::Removed && line.text == "é中 first\n")
        );
        assert!(
            lines
                .iter()
                .any(|line| line.kind == DiffLineKind::Added && line.text == "é中 second\n")
        );
        assert!(!actual.data.stale);
        assert!(actual.data.complete);
        assert_eq!(
            fault(
                client
                    .session(other.clone())
                    .changes_diff(request, options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionChangeNotFound)
        );
        assert_eq!(
            session
                .changes_list(list(ChangeScope::Session), options())
                .await
                .unwrap()
                .data
                .records
                .len(),
            3
        );
        assert_eq!(
            fault(
                session
                    .changes_list(
                        list(ChangeScope::Turn {
                            turn_id: TurnId::new().unwrap()
                        }),
                        options(),
                    )
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionTurnNotFound)
        );
    }
    gate.add_permits(1);
    settled(&observer, 1).await;
    host.session_unload(
        &operator.caller(),
        SessionControlRequest {
            binding: BindingExpectation::Current {},
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while observer.state(options()).await.unwrap().data.residency != Residency::Unloaded {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        observer
            .changes_list(list(ChangeScope::Session), options())
            .await
            .unwrap()
            .data
            .records
            .len(),
        3
    );
    host.session_close(
        &operator.caller(),
        SessionCloseRequest {
            binding: BindingExpectation::Current {},
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match observer
                .changes_list(list(ChangeScope::Session), options())
                .await
            {
                Err(error) => {
                    assert!(matches!(
                        fault(error).kind(),
                        Some(FaultKind::AgentSessionNotFound | FaultKind::HostAgentNotFound)
                    ));
                    break;
                }
                Ok(_) => tokio::task::yield_now().await,
            }
        }
    })
    .await
    .unwrap();
    peers.finish().await;
}

async fn persistent(data: &std::path::Path, http: &HttpFixture) -> Arc<Host> {
    let prepared = candidate(http, selection(&["write"])).await;
    let config = prepared.config().clone();
    Host::open_configured(data, config, |config| async {
        let credentials = HostCredentials {
            provider_keys: [(
                config.models[0].provider.clone(),
                SecretApiKey::new("task044-fixture-only-key").unwrap(),
            )]
            .into_iter()
            .collect(),
            remote_access_key: Some(compaction_common::KEY.into()),
        };
        HostResourceBuilder::builtins()
            .unwrap()
            .prepare_with_credentials(config, credentials)
            .await
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reopened_sessions_expose_missing_edit_coverage_but_current_turn_edits_are_queryable() {
    let mut http = HttpFixture::start(vec![
        tool_reply(
            "old-write",
            "write",
            json!({"path":"file", "content":"before restart"}),
        ),
        reply("first done"),
        tool_reply(
            "new-write",
            "write",
            json!({"path":"file", "content":"after restart"}),
        ),
        reply("second done"),
    ])
    .await;
    let data = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let host = persistent(data.path(), &http).await;
    let first = HostClient::in_process(host.clone()).unwrap();
    let mut create = request(Some(root.path()), selection(&["write"]));
    create.config.session_defaults.execution.approval = ApprovalMode::Auto;
    create.mode = StorageMode::Persistent;
    let receipt = first.create_agent(create, options()).await.unwrap();
    let target = SessionTarget {
        session_id: receipt.session_id.unwrap(),
    };
    let session = first.session(target.clone());
    session
        .send(
            BindingExpectation::Current {},
            input("first incarnation", MessageMode::FollowUp),
            options(),
        )
        .await
        .unwrap();
    http.request().await;
    http.request().await;
    settled(&session, 1).await;
    let old_turn = session
        .state(options())
        .await
        .unwrap()
        .data
        .last_result
        .unwrap()
        .turn_id;
    let old_ref = session
        .changes_list(list(ChangeScope::Session), options())
        .await
        .unwrap()
        .data
        .records[0]
        .change_ref
        .clone();
    first
        .shutdown(
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Graceful,
            },
            options(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while first.info(options()).await.unwrap().lifecycle != HostLifecycle::Stopped {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let reopened = persistent(data.path(), &http).await;
    let operator = HostClient::in_process(reopened.clone()).unwrap();
    assert_eq!(
        first.initial_info().host_id,
        operator.initial_info().host_id
    );
    assert_ne!(
        first.initial_info().host_incarnation,
        operator.initial_info().host_incarnation
    );
    let peers = Clients::new(reopened, compaction_common::KEY, options()).await;
    for client in &peers.clients {
        let session = client.session(target.clone());
        assert_eq!(
            fault(
                session
                    .changes_list(list(ChangeScope::Session), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionChangeSourceUnavailable)
        );
        assert_eq!(
            fault(
                session
                    .changes_list(
                        list(ChangeScope::Turn {
                            turn_id: old_turn.clone()
                        }),
                        options(),
                    )
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionTurnNotFound)
        );
        assert_eq!(
            fault(
                session
                    .changes_diff(
                        diff(old_ref.clone(), DiffComparison::ToolBeforeAfter),
                        options(),
                    )
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionChangeNotFound)
        );
    }
    let current = operator.session(target.clone());
    current
        .send(
            BindingExpectation::Current {},
            input("new incarnation", MessageMode::FollowUp),
            options(),
        )
        .await
        .unwrap();
    http.request().await;
    http.request().await;
    settled(&current, 1).await;
    let turn = current
        .state(options())
        .await
        .unwrap()
        .data
        .last_result
        .unwrap()
        .turn_id;
    for client in &peers.clients {
        let session = client.session(target.clone());
        assert_eq!(
            fault(
                session
                    .changes_list(list(ChangeScope::Session), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionChangeSourceUnavailable)
        );
        let records = session
            .changes_list(
                list(ChangeScope::Turn {
                    turn_id: turn.clone(),
                }),
                options(),
            )
            .await
            .unwrap()
            .data
            .records;
        assert_eq!(records.len(), 1);
        let actual = session
            .changes_diff(
                diff(
                    records[0].change_ref.clone(),
                    DiffComparison::ToolBeforeAfter,
                ),
                options(),
            )
            .await
            .unwrap();
        assert!(
            actual
                .data
                .hunks
                .iter()
                .flat_map(|hunk| &hunk.lines)
                .any(|line| line.kind == DiffLineKind::Removed && line.text == "before restart")
        );
        assert!(
            actual
                .data
                .hunks
                .iter()
                .flat_map(|hunk| &hunk.lines)
                .any(|line| line.kind == DiffLineKind::Added && line.text == "after restart")
        );
    }
    peers.finish().await;
}

struct Release(Option<mpsc::Sender<()>>);
impl Drop for Release {
    fn drop(&mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.send(());
        }
    }
}

#[test]
fn query_timeout_disconnect_and_context_cancellation_leave_real_turn_running() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let finish = Arc::new(Semaphore::new(0));
            let mut http = HttpFixture::start(vec![compaction_common::gated(
                "actual completed Turn",
                &finish,
            )])
            .await;
            let host = host(&http, vec![]).await;
            let operator = host.connect().unwrap();
            let caller = operator.caller();
            let old = tempfile::tempdir().unwrap();
            let new = tempfile::tempdir().unwrap();
            fs::write(old.path().join("old.txt"), "original query source").unwrap();
            fs::write(new.path().join("new.txt"), "new committed source").unwrap();
            let target = create(&host, &caller, Some(old.path()), vec![]).await;
            host.send(
                &caller,
                SendMessage::new(
                    input("continue until released", MessageMode::FollowUp),
                    target.clone(),
                ),
            )
            .unwrap();
            http.request().await;
            let observer = HostClient::in_process(host.clone())
                .unwrap()
                .session(target.clone());
            let turn = observer
                .state(options())
                .await
                .unwrap()
                .data
                .active_turn_id
                .unwrap();
            let peers = Clients::new(host.clone(), compaction_common::KEY, options()).await;

            let cancelled = QueryContext::default();
            cancelled.cancellation.cancel();
            assert_eq!(
                host.workspace_files(&caller, &target, files(), cancelled)
                    .await
                    .unwrap_err()
                    .kind(),
                Some(FaultKind::SessionWorkspaceQueryCancelled)
            );
            let deadline = QueryContext {
                deadline: Some(Instant::now()),
                ..Default::default()
            };
            assert_eq!(
                host.workspace_status(&caller, &target, deadline)
                    .await
                    .unwrap_err()
                    .kind(),
                Some(FaultKind::SessionWorkspaceQueryDeadline)
            );

            let (release, wait) = mpsc::channel();
            let release = Release(Some(release));
            let (started, ready) = tokio::sync::oneshot::channel();
            let blocking = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv().unwrap();
            });
            ready.await.unwrap();
            let mut captured =
                Box::pin(host.workspace_files(&caller, &target, files(), QueryContext::default()));
            assert!(futures_util::poll!(captured.as_mut()).is_pending());
            let mut update = Box::pin(host.session_update(
                &caller,
                SessionUpdateRequest {
                    binding: BindingExpectation::Current {},
                    target: target.clone(),
                    operation_id: OperationId::new().unwrap(),
                    expected_config_revision: 0,
                    changes: SessionUpdateChanges {
                        reset_remote: false,
                        config: SessionConfigPatch {
                            workspace: NullablePatch::Set(WorkspaceRef {
                                path: new.path().to_string_lossy().into_owned(),
                            }),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                },
            ));
            assert!(futures_util::poll!(update.as_mut()).is_pending());
            host.session_pause(
                &caller,
                SessionControlRequest {
                    binding: BindingExpectation::Current {},
                    target: target.clone(),
                    operation_id: OperationId::new().unwrap(),
                },
            )
            .unwrap();
            host.session_resume(
                &caller,
                SessionControlRequest {
                    binding: BindingExpectation::Current {},
                    target: target.clone(),
                    operation_id: OperationId::new().unwrap(),
                },
            )
            .unwrap();
            for client in &peers.clients {
                let error = client
                    .session(target.clone())
                    .workspace_files(
                        files(),
                        CallOptions {
                            wait_timeout_ms: Some(10),
                        },
                    )
                    .await
                    .unwrap_err();
                assert!(matches!(error, CallError::WaitTimeout { .. }));
                assert_eq!(
                    client.info(options()).await.unwrap().host_id,
                    operator.initial_info().host_id
                );
                assert_eq!(
                    client
                        .session(target.clone())
                        .state(options())
                        .await
                        .unwrap()
                        .data
                        .active_turn_id
                        .as_ref(),
                    Some(&turn)
                );
            }
            for client in &peers.clients {
                client.close();
            }
            drop(release);
            blocking.await.unwrap();
            update.await.unwrap();
            let actual = captured.await.unwrap();
            assert_eq!(actual.config_revision, Some(0));
            assert_eq!(actual.data.entries[0].path, "old.txt");
            assert_eq!(
                observer
                    .workspace_files(files(), options())
                    .await
                    .unwrap()
                    .data
                    .entries[0]
                    .path,
                "new.txt"
            );
            assert_eq!(
                observer.state(options()).await.unwrap().data.active_turn_id,
                Some(turn)
            );
            finish.add_permits(1);
            settled(&observer, 1).await;
            peers.finish_disconnected().await;
        });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_binding_and_invalid_edit_continuations_are_faults_not_empty_pages() {
    let http = HttpFixture::start(vec![]).await;
    let host = host(&http, vec![]).await;
    let operator = host.connect().unwrap();
    let root = tempfile::tempdir().unwrap();
    let target = create(&host, &operator.caller(), Some(root.path()), vec![]).await;
    let peers = Clients::new(host.clone(), compaction_common::KEY, options()).await;
    let missing_root = root.path().join("removed");
    fs::create_dir(&missing_root).unwrap();
    host.session_update(
        &operator.caller(),
        SessionUpdateRequest {
            binding: BindingExpectation::Current {},
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
            expected_config_revision: 0,
            changes: SessionUpdateChanges {
                reset_remote: false,
                config: SessionConfigPatch {
                    workspace: NullablePatch::Set(WorkspaceRef {
                        path: missing_root.to_string_lossy().into_owned(),
                    }),
                    ..Default::default()
                },
                ..Default::default()
            },
        },
    )
    .await
    .unwrap();
    fs::remove_dir(&missing_root).unwrap();
    for client in &peers.clients {
        let session = client.session(target.clone());
        assert_eq!(
            fault(
                session
                    .workspace_files(files(), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::SessionWorkspacePathNotFound)
        );
        let mut empty = list(ChangeScope::Session);
        empty.limit = 0;
        assert_eq!(
            fault(session.changes_list(empty, options()).await.unwrap_err()).kind(),
            Some(FaultKind::SessionWorkspaceRangeInvalid)
        );
        let mut invalid = list(ChangeScope::Session);
        invalid.cursor = Some(ChangesCursor::Tool {
            session_id: target.session_id.clone(),
            turn_id: None,
            after_index: 0,
        });
        assert_eq!(
            fault(session.changes_list(invalid, options()).await.unwrap_err()).kind(),
            Some(FaultKind::SessionWorkspaceCursorInvalid)
        );
        assert!(
            session
                .changes_list(list(ChangeScope::Session), options())
                .await
                .unwrap()
                .data
                .records
                .is_empty()
        );
    }
    peers.finish().await;
    let _ = common::op_id();
}
