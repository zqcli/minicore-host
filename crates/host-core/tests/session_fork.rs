//! Independent copies use real owners, storage and Runtime with a scripted model.
//! These checks do not call a live provider or launch the TUI.
#[path = "../../../tests/support/input_context.rs"]
mod input_context;
use futures_util::stream;
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{
        Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelMessage,
        ModelRequest, ModelStartFuture, ModelStream, ReasoningPreference as RuntimeReasoning,
        Usage,
    },
    prompt::DefaultPromptProvider,
    tools::ToolSet,
};
use minicore_host_storage::SessionRecord;
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

struct FixtureModel {
    descriptor: ModelDescriptor,
    seen: Arc<Mutex<Vec<ModelRequest>>>,
    reported_usage: Usage,
}
impl Model for FixtureModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn start<'a>(&'a self, request: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        self.seen.lock().unwrap().push(request);
        let usage = self.reported_usage;
        Box::pin(async move {
            Ok(Box::pin(stream::iter([
                Ok(ModelEvent::text_delta("fixture reply")),
                Ok(ModelEvent::Usage { usage }),
                Ok(ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                }),
            ])) as ModelStream)
        })
    }
}
struct Resources {
    model: Arc<dyn Model>,
}
impl ResourceResolver for Resources {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        config
            .validate()
            .map_err(|error| Fault::new(FaultKind::SessionConfigInvalid, error.to_string()))
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            Ok(BoundResources {
                execution: ExecutionConfig::new(
                    self.model.clone(),
                    RuntimeReasoning::Auto,
                    ToolSet::default(),
                    None,
                    Arc::new(DefaultPromptProvider::new(None)),
                )
                .unwrap(),
                options: ExecutionOptions::default(),
            })
        })
    }
}
fn resources() -> (Arc<dyn ResourceResolver>, Arc<Mutex<Vec<ModelRequest>>>) {
    resources_with_usage(Usage::new(10, 4, 2).with_provider_total_tokens(Some(16)))
}
fn resources_with_usage(
    reported_usage: Usage,
) -> (Arc<dyn ResourceResolver>, Arc<Mutex<Vec<ModelRequest>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let model = FixtureModel {
        descriptor: ModelDescriptor::new(
            "test/model".parse().unwrap(),
            128_000,
            BTreeSet::from([RuntimeReasoning::Auto]),
            true,
        )
        .unwrap(),
        seen: seen.clone(),
        reported_usage,
    };
    (
        Arc::new(Resources {
            model: Arc::new(model),
        }),
        seen,
    )
}
async fn open(path: &Path, resources: Arc<dyn ResourceResolver>) -> Arc<Host> {
    Host::open_persistent(
        path,
        HostSettings {
            name: "fork fixture".into(),
        },
        resources,
    )
    .await
    .unwrap()
}
async fn create(host: &Arc<Host>, caller: &CallerContext, mode: StorageMode) -> SessionRef {
    let mut config = AgentConfig::default();
    config.session_defaults.model = "test/model".parse().unwrap();
    config.session_defaults.execution.compaction.target_percent = 1;
    config.instructions = "copied current configuration".into();
    let receipt = host
        .create_agent_async(
            caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "fork fixture".into(),
                mode,
                config,
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    }
}
async fn until(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("owner work must settle");
}
async fn send(host: &Host, caller: &CallerContext, target: &SessionRef, text: &str) -> TurnId {
    let count = host.turns(caller, target).unwrap().len();
    host.send(
        caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::Steer,
                text: text.into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
    until(|| host.turns(caller, target).unwrap().len() > count).await;
    let id = host
        .turns(caller, target)
        .unwrap()
        .last()
        .unwrap()
        .id
        .clone();
    let result = host.wait_turn(caller, target, &id).await.unwrap();
    assert_eq!(result.info.outcome, Some(TurnOutcome::Completed));
    until(|| {
        let state = host.session_state(caller, target).unwrap().data;
        state.active_turn_id.is_none() && !state.metadata_saving
    })
    .await;
    id
}
async fn copy(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
    turn_id: Option<TurnId>,
    placement: SessionForkPlacement,
) -> SessionRef {
    host.session_fork(
        caller,
        target,
        SessionForkRequest {
            operation_id: OperationId::new().unwrap(),
            turn_id,
            placement,
        },
    )
    .await
    .unwrap()
    .data
}
async fn history(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Vec<HistoryRecordData> {
    host.history_read(
        caller,
        target,
        &HistoryReadRequest {
            cursor: None,
            limit: 1000,
            direction: HistoryDirection::Forward,
        },
    )
    .await
    .unwrap()
    .data
    .items
}
async fn usage(host: &Host, caller: &CallerContext) -> u64 {
    host.usage_query(caller, UsageQueryRequest::default())
        .await
        .unwrap()
        .tokens
        .total
        .unwrap_or(0)
}
async fn stop(host: &Arc<Host>, caller: &CallerContext) {
    stop_with_strategy(host, caller, HostShutdownStrategy::Graceful).await;
}
async fn stop_with_strategy(
    host: &Arc<Host>,
    caller: &CallerContext,
    strategy: HostShutdownStrategy,
) {
    host.shutdown(
        caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy,
        },
    )
    .unwrap();
    until(|| host.info(caller).unwrap().lifecycle == HostLifecycle::Stopped).await;
}
fn prompts(request: &ModelRequest) -> Vec<String> {
    request
        .messages()
        .iter()
        .filter_map(|message| match message {
            ModelMessage::User(text) => Some(input_context::decode(text).1.to_owned()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn memory_copy_keeps_selected_native_context_but_starts_fresh_execution_and_usage() {
    let (resources, seen) = resources();
    let host = Host::memory(resources).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let source = create(&host, &caller, StorageMode::Memory).await;
    let observer = host.connect().unwrap();
    let denied = host
        .session_fork(
            &observer.caller(),
            &source,
            SessionForkRequest {
                operation_id: OperationId::new().unwrap(),
                turn_id: Some(TurnId::new().unwrap()),
                placement: SessionForkPlacement::Child,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(denied.kind(), Some(FaultKind::HostAccessReadOnly));
    let first = send(&host, &caller, &source, "first path").await;
    send(&host, &caller, &source, "later source work").await;
    assert_eq!(usage(&host, &caller).await, 32);

    let child = copy(
        &host,
        &caller,
        &source,
        Some(first.clone()),
        SessionForkPlacement::Child,
    )
    .await;
    let info = host.session_info(&caller, &child).unwrap();
    assert_eq!(info.tree_parent.as_ref(), Some(&source));
    assert_eq!(
        info.forked_from.unwrap(),
        SessionForkOrigin {
            session: source.clone(),
            turn_id: Some(first.clone())
        }
    );
    assert_eq!(info.first_user_preview.as_deref(), Some("first path"));
    assert!(info.delegated_by.is_none() && info.delegation_root.is_none());
    assert_eq!(
        info.config,
        host.session_info(&caller, &source).unwrap().config
    );
    let state = host.session_state(&caller, &child).unwrap().data;
    assert!(
        state.active_turn_id.is_none() && state.next_step.is_empty() && state.next_turn.is_empty()
    );
    assert!(state.delegation.is_none() && state.pending_interactions.is_empty());
    assert!(host.turns(&caller, &child).unwrap().is_empty());
    assert_eq!(
        seen.lock().unwrap().len(),
        2,
        "copying never reruns a model or tool"
    );
    assert_eq!(usage(&host, &caller).await, 32);

    let sibling = copy(
        &host,
        &caller,
        &child,
        Some(first),
        SessionForkPlacement::Sibling,
    )
    .await;
    let info = host.session_info(&caller, &sibling).unwrap();
    assert_eq!(info.tree_parent.as_ref(), Some(&source));
    assert_eq!(info.forked_from.unwrap().session, child);
    let empty = copy(&host, &caller, &source, None, SessionForkPlacement::Sibling).await;
    assert!(
        host.session_info(&caller, &empty)
            .unwrap()
            .tree_parent
            .is_none()
    );
    assert!(history(&host, &caller, &empty).await.is_empty());
    assert_eq!(usage(&host, &caller).await, 32);

    send(&host, &caller, &child, "independent continuation").await;
    assert_eq!(
        prompts(seen.lock().unwrap().last().unwrap()),
        ["first path", "independent continuation"]
    );
    assert_eq!(usage(&host, &caller).await, 48);
    let sibling_history = history(&host, &caller, &sibling).await;
    assert!(!format!("{sibling_history:?}").contains("independent continuation"));
}

#[tokio::test]
async fn persistent_copy_survives_restart_and_source_deletion_without_recounting_usage() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, seen) = resources();
    let host = open(directory.path(), resources.clone()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let source = create(&host, &caller, StorageMode::Persistent).await;
    let first = send(&host, &caller, &source, "durable first").await;
    send(&host, &caller, &source, "excluded later").await;
    let child = copy(
        &host,
        &caller,
        &source,
        Some(first),
        SessionForkPlacement::Child,
    )
    .await;
    let child_dir = directory
        .path()
        .join("sessions")
        .join(child.session_id.as_str());
    let record: SessionRecord =
        serde_json::from_slice(&std::fs::read(child_dir.join("session.json")).unwrap()).unwrap();
    assert!(record.data.inherited_history_len > 0);
    assert!(record.data.parent.is_none() && record.data.delegation_root.is_none());
    let copied = std::fs::read_to_string(child_dir.join("history.jsonl")).unwrap();
    assert!(copied.contains("durable first"));
    assert!(!copied.contains("excluded later"));
    assert_eq!(usage(&host, &caller).await, 32);
    stop(&host, &caller).await;
    drop(connection);
    drop(host);
    // Force rebuilding the derived cache, so inherited exclusion must be durable.
    let _ = std::fs::remove_file(directory.path().join("usage/index.json"));
    let host = open(directory.path(), resources).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(usage(&host, &caller).await, 32);
    assert_eq!(
        host.session_info(&caller, &child).unwrap().tree_parent,
        Some(source.clone())
    );
    host.session_delete(
        &caller,
        &source,
        SessionDeleteRequest {
            operation_id: OperationId::new().unwrap(),
            close: true,
        },
    )
    .unwrap();
    until(|| host.session_info(&caller, &source).is_err()).await;
    let totals = host
        .usage_query(&caller, UsageQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(totals.tokens.total, Some(32));
    assert!(
        totals.top_sessions.is_empty(),
        "deleted source is not a session row"
    );
    let scoped = host
        .usage_query(
            &caller,
            UsageQueryRequest {
                session: Some(source.clone()),
                ..UsageQueryRequest::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(scoped.tokens.total, None);
    assert!(scoped.top_sessions.is_empty());
    let retained = std::fs::read_to_string(directory.path().join("usage/ephemeral.jsonl")).unwrap();
    assert!(!retained.contains("durable first") && !retained.contains("excluded later"));
    assert!(child_dir.join("history.jsonl").exists());
    let records = history(&host, &caller, &child).await;
    assert!(format!("{records:?}").contains("durable first"));
    send(&host, &caller, &child, "after source deletion").await;
    assert_eq!(
        prompts(seen.lock().unwrap().last().unwrap()),
        ["durable first", "after source deletion"]
    );
    assert_eq!(
        usage(&host, &caller).await,
        48,
        "two deleted-source requests plus only the fork's new request"
    );
    stop(&host, &caller).await;
    drop(connection);
    drop(host);
    std::fs::remove_file(directory.path().join("usage/index.json")).unwrap();
    let (resources, _) = self::resources();
    let host = open(directory.path(), resources).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let totals = host
        .usage_query(&caller, UsageQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(totals.tokens.total, Some(48));
    assert_eq!(totals.top_sessions.len(), 1);
    assert_eq!(totals.top_sessions[0].session_id, child.session_id);
    stop(&host, &caller).await;
}

#[tokio::test]
async fn deletion_retains_usage_without_a_previous_usage_query() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, _) = resources();
    let host = open(directory.path(), resources).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    for mode in [StorageMode::Memory, StorageMode::Persistent] {
        let target = create(&host, &caller, mode).await;
        send(&host, &caller, &target, "do not keep this prompt").await;
        host.session_delete(
            &caller,
            &target,
            SessionDeleteRequest {
                operation_id: OperationId::new().unwrap(),
                close: true,
            },
        )
        .unwrap();
        until(|| host.session_info(&caller, &target).is_err()).await;
    }
    let totals = host
        .usage_query(&caller, UsageQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(totals.tokens.total, Some(32));
    assert_eq!(totals.requests_total, 2);
    assert!(totals.top_sessions.is_empty());
    assert!(
        !std::fs::read_to_string(directory.path().join("usage/ephemeral.jsonl"))
            .unwrap()
            .contains("do not keep this prompt")
    );
    stop(&host, &caller).await;
}

#[tokio::test]
async fn deletion_retains_usage_after_an_interrupted_ledger_append() {
    use std::io::Write as _;

    for partial_tail in [
        b"{\"agent_id\":\"partial".as_slice(),
        b"{\"agent_id\":\"\xe4\xb8",
    ] {
        let directory = tempfile::tempdir().unwrap();
        let (resources, _) = resources();
        let host = open(directory.path(), resources.clone()).await;
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        for i in 0..2 {
            let target = create(&host, &caller, StorageMode::Persistent).await;
            send(&host, &caller, &target, "billable work").await;
            host.session_delete(
                &caller,
                &target,
                SessionDeleteRequest {
                    operation_id: OperationId::new().unwrap(),
                    close: true,
                },
            )
            .unwrap();
            until(|| host.session_info(&caller, &target).is_err()).await;
            if i == 0 {
                std::fs::OpenOptions::new()
                    .append(true)
                    .open(directory.path().join("usage/ephemeral.jsonl"))
                    .unwrap()
                    .write_all(partial_tail)
                    .unwrap();
            }
        }
        stop(&host, &caller).await;

        let reopened = open(directory.path(), resources).await;
        let reopened_connection = reopened.connect().unwrap();
        let reopened_caller = reopened_connection.caller();
        let totals = reopened
            .usage_query(&reopened_caller, UsageQueryRequest::default())
            .await
            .unwrap();
        assert_eq!(totals.tokens.total, Some(32), "tail: {partial_tail:?}");
        assert_eq!(totals.requests_total, 2);
        assert!(totals.top_sessions.is_empty());
        stop(&reopened, &reopened_caller).await;
    }
}

#[tokio::test]
async fn usage_query_reports_cold_history_failure_only_in_the_requested_scope() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, _) = resources();
    let host = open(directory.path(), resources.clone()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let healthy = create(&host, &caller, StorageMode::Persistent).await;
    let broken = create(&host, &caller, StorageMode::Persistent).await;
    send(&host, &caller, &healthy, "healthy billable work").await;
    send(&host, &caller, &broken, "broken billable work").await;
    stop(&host, &caller).await;
    drop(connection);
    drop(host);
    let broken_dir = directory
        .path()
        .join("sessions")
        .join(broken.session_id.as_str());
    std::fs::write(
        broken_dir.join("history.jsonl"),
        b"invalid history record\n",
    )
    .unwrap();

    for belongs_to_healthy in [false, true] {
        if belongs_to_healthy {
            // Exercise actual persisted delegation metadata after restart.
            let file = broken_dir.join("session.json");
            let mut record: SessionRecord =
                serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
            record.data.parent = Some(healthy.clone());
            record.data.delegation_root = Some(healthy.clone());
            std::fs::write(file, serde_json::to_vec(&record).unwrap()).unwrap();
        }
        let reopened = open(directory.path(), resources.clone()).await;
        let connection = reopened.connect().unwrap();
        let caller = connection.caller();
        let fault = reopened
            .usage_query(&caller, UsageQueryRequest::default())
            .await
            .unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryLoadFailed));
        assert_eq!(fault.code(), 3302);
        let exact = reopened
            .usage_query(
                &caller,
                UsageQueryRequest {
                    session: Some(healthy.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(exact.tokens.total, Some(16));
        let tree = reopened
            .usage_query(
                &caller,
                UsageQueryRequest {
                    root_session: Some(healthy.clone()),
                    ..Default::default()
                },
            )
            .await;
        if belongs_to_healthy {
            assert_eq!(
                tree.unwrap_err().kind(),
                Some(FaultKind::SessionHistoryLoadFailed)
            );
        } else {
            assert_eq!(tree.unwrap().tokens.total, Some(16));
        }
        let own = reopened
            .usage_query(
                &caller,
                UsageQueryRequest {
                    root_session: Some(healthy.clone()),
                    include_delegated: false,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(own.tokens.total, Some(16));
        stop(&reopened, &caller).await;
    }
}

#[tokio::test]
async fn usage_query_reports_retained_ledger_corruption_and_can_read_after_repair() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, _) = resources();
    let host = open(directory.path(), resources).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let usage_dir = directory.path().join("usage");
    std::fs::create_dir_all(&usage_dir).unwrap();
    let ledger = usage_dir.join("ephemeral.jsonl");
    for broken in [
        b"invalid complete record\n".as_slice(),
        b"invalid unframed record",
        b"{\"agent_id\":\"private-invalid-value\"}\n",
    ] {
        std::fs::write(&ledger, broken).unwrap();
        let fault = host
            .usage_query(&caller, UsageQueryRequest::default())
            .await
            .unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::HostStorageUnavailable));
        assert!(fault.message().contains("line 1"));
        assert!(!fault.message().contains("private-invalid-value"));
    }
    // A failed load is not cached as an empty successful load.
    std::fs::write(&ledger, b"").unwrap();
    assert_eq!(
        host.usage_query(&caller, UsageQueryRequest::default())
            .await
            .unwrap()
            .requests_total,
        0
    );
    stop(&host, &caller).await;
}

async fn compact(host: &Host, caller: &CallerContext, target: &SessionRef) {
    host.session_compact(
        caller,
        target,
        CompactRequest {
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    until(|| {
        matches!(
            host.session_state(caller, target)
                .unwrap()
                .data
                .compaction
                .as_deref(),
            Some(CompactionActivity {
                state: CompactionState::Finished { .. },
                ..
            })
        )
    })
    .await;
    assert!(matches!(
        host.session_state(caller, target)
            .unwrap()
            .data
            .compaction
            .as_deref(),
        Some(CompactionActivity {
            state: CompactionState::Finished {
                result: CompactionOutcome::Compacted { .. }
            },
            ..
        })
    ));
}

#[tokio::test]
async fn copied_compaction_belongs_to_the_selected_route_and_keeps_its_native_coverage() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, seen) = resources();
    let host = open(directory.path(), resources.clone()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let source = create(&host, &caller, StorageMode::Persistent).await;
    let first = send(&host, &caller, &source, &"ancestor A ".repeat(1500)).await;
    let second = send(&host, &caller, &source, "excluded branch B").await;
    compact(&host, &caller, &source).await;
    let early = copy(
        &host,
        &caller,
        &source,
        Some(first.clone()),
        SessionForkPlacement::Child,
    )
    .await;
    assert!(
        !history(&host, &caller, &early)
            .await
            .iter()
            .any(|row| matches!(row.item, HistoryItemData::Compaction { .. }))
    );
    let after = copy(
        &host,
        &caller,
        &source,
        Some(second),
        SessionForkPlacement::Child,
    )
    .await;
    assert!(
        history(&host, &caller, &after)
            .await
            .iter()
            .any(|row| matches!(row.item, HistoryItemData::Compaction { .. }))
    );

    host.session_tree_select(
        &caller,
        &source,
        SessionTreeSelectRequest {
            turn_id: Some(first),
            edit_prompt: false,
        },
    )
    .await
    .unwrap();
    let other = send(&host, &caller, &source, "independent branch C").await;
    compact(&host, &caller, &source).await;
    let before = usage(&host, &caller).await;
    let fork = copy(
        &host,
        &caller,
        &source,
        Some(other),
        SessionForkPlacement::Child,
    )
    .await;
    assert_eq!(usage(&host, &caller).await, before);
    let file = directory
        .path()
        .join("sessions")
        .join(fork.session_id.as_str())
        .join("history.jsonl");
    let content = std::fs::read_to_string(file).unwrap();
    assert!(!content.contains("excluded branch B"));
    let native: Vec<minicore_host_storage::HistoryRecord> = content
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let markers: Vec<_> = native
        .iter()
        .filter(|row| {
            matches!(
                row.entry,
                minicore_host_storage::HistoryEntry::Compaction { .. }
            )
        })
        .collect();
    assert_eq!(
        markers.len(),
        1,
        "the earlier branch's summary is not inherited"
    );
    let minicore_host_storage::HistoryEntry::Compaction {
        source_position,
        covered_items,
        ..
    } = markers[0].entry
    else {
        unreachable!()
    };
    assert_eq!(source_position, markers[0].position);
    // Stop Host before reading raw history.jsonl directly so Windows mandatory
    // byte-range locks held by the loaded source session are released.
    stop(&host, &caller).await;
    drop(connection);
    drop(host);
    let source_content = std::fs::read_to_string(
        directory
            .path()
            .join("sessions")
            .join(source.session_id.as_str())
            .join("history.jsonl"),
    )
    .unwrap();
    let source_marker = source_content
        .lines()
        .rev()
        .find_map(|line| {
            let record: minicore_host_storage::HistoryRecord = serde_json::from_str(line).unwrap();
            match record.entry {
                minicore_host_storage::HistoryEntry::Compaction {
                    source_position,
                    covered_items,
                    ..
                } => Some((source_position, covered_items)),
                _ => None,
            }
        })
        .unwrap();
    assert!(
        source_marker.0 > source_position,
        "physical positions are rebased in the copy"
    );
    assert_eq!(
        covered_items, source_marker.1,
        "selected summary coverage is retained"
    );

    let host = open(directory.path(), resources).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    send(&host, &caller, &fork, "continue copied summary").await;
    {
        let seen = seen.lock().unwrap();
        let request = seen.last().unwrap();
        assert!(
            !serde_json::to_string(request.messages())
                .unwrap()
                .contains("excluded branch B")
        );
        assert_eq!(
            prompts(request),
            ["independent branch C", "continue copied summary"]
        );
    }
    stop(&host, &caller).await;
}

#[tokio::test]
async fn retired_memory_usage_survives_without_an_earlier_query() {
    for finish in [
        None,
        Some(HostShutdownStrategy::Graceful),
        Some(HostShutdownStrategy::Force),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let (resources, _) =
            resources_with_usage(Usage::new(3000, 0, 0).with_provider_total_tokens(Some(3000)));
        let host = open(directory.path(), resources.clone()).await;
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let primary = create(&host, &caller, StorageMode::Persistent).await;
        let temporary = create(&host, &caller, StorageMode::Memory).await;
        let memory_agent = AgentRef {
            host_id: host.info(&caller).unwrap().host_id,
            agent_id: temporary.agent_id.clone(),
        };
        host.session_update(
            &caller,
            &temporary,
            SessionUpdateRequest {
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: 0,
                changes: SessionUpdateChanges {
                    title: NullablePatch::Set("private runtime-only title".into()),
                    config: Default::default(),
                },
            },
        )
        .await
        .unwrap();
        assert_eq!(
            host.session_info(&caller, &temporary)
                .unwrap()
                .title
                .as_deref(),
            Some("private runtime-only title")
        );
        send(&host, &caller, &primary, "3k durable session").await;
        for text in ["private first", "private second", "private third"] {
            send(&host, &caller, &temporary, text).await;
        }
        let usage_dir = directory.path().join("usage");
        assert!(!usage_dir.join("ephemeral.jsonl").exists());
        if let Some(strategy) = finish {
            stop_with_strategy(&host, &caller, strategy).await;
        } else {
            host.session_close(
                &caller,
                &temporary,
                SessionCloseRequest {
                    operation_id: OperationId::new().unwrap(),
                },
            )
            .unwrap();
            until(|| host.session_info(&caller, &temporary).is_err()).await;
            until(|| host.agent_info(&caller, &memory_agent).is_err()).await;
            stop(&host, &caller).await;
        }
        drop(connection);
        drop(host);
        let ledger = std::fs::read_to_string(usage_dir.join("ephemeral.jsonl")).unwrap();
        assert_eq!(ledger.lines().count(), 1, "one frozen snapshot");
        assert!(!ledger.contains("private first") && !ledger.contains("private second"));
        assert!(!ledger.contains("private runtime-only title"));
        let reopened = open(directory.path(), resources).await;
        let connection = reopened.connect().unwrap();
        let caller = connection.caller();
        assert_eq!(usage(&reopened, &caller).await, 12000);
        let exact = reopened
            .usage_query(
                &caller,
                UsageQueryRequest {
                    session: Some(temporary.clone()),
                    ..UsageQueryRequest::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(exact.tokens.total, Some(9000));
        assert_eq!(exact.requests_total, 3);
        assert_eq!(exact.top_sessions.len(), 1);
        let row = &exact.top_sessions[0];
        assert!(row.title.is_none() && row.preview.is_none() && row.member_name.is_none());
        let index = std::fs::read_to_string(usage_dir.join("index.json")).unwrap();
        assert!(!index.contains(temporary.session_id.as_str()));
        stop(&reopened, &caller).await;
    }
}

#[tokio::test]
async fn retention_write_failure_logs_without_poisoning_unrelated_usage() {
    use minicore_host_diagnostics::{Options, Output, ShutdownOutcome};
    use tracing::instrument::WithSubscriber;

    let directory = tempfile::tempdir().unwrap();
    let logs = tempfile::NamedTempFile::new().unwrap();
    let mut options = Options::new("usage-retention-fixture");
    options.level = tracing::Level::TRACE;
    options.output = Output::File(logs.path().into());
    let (dispatch, guard) = minicore_host_diagnostics::prepare(options).unwrap();
    async {
        let (resources, _) =
            resources_with_usage(Usage::new(3000, 0, 0).with_provider_total_tokens(Some(3000)));
        let host = open(directory.path(), resources).await;
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let primary = create(&host, &caller, StorageMode::Persistent).await;
        let temporary = create(&host, &caller, StorageMode::Memory).await;
        send(&host, &caller, &primary, "3k stays queryable").await;
        for text in ["9k total part 1", "9k total part 2", "9k total part 3"] {
            send(&host, &caller, &temporary, text).await;
        }
        let usage_dir = directory.path().join("usage");
        std::fs::create_dir_all(usage_dir.join("index.json.tmp")).unwrap();
        assert_eq!(usage(&host, &caller).await, 12000);
        assert_eq!(usage(&host, &caller).await, 12000);
        std::fs::create_dir(usage_dir.join("ephemeral.jsonl")).unwrap();
        host.session_close(
            &caller,
            &temporary,
            SessionCloseRequest {
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
        until(|| host.session_info(&caller, &temporary).is_err()).await;
        assert_eq!(usage(&host, &caller).await, 3000);
        let exact = host
            .usage_query(
                &caller,
                UsageQueryRequest {
                    session: Some(temporary),
                    ..UsageQueryRequest::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(exact.tokens.total, None);
        stop(&host, &caller).await;
    }
    .with_subscriber(dispatch)
    .await;
    assert_eq!(
        guard.shutdown(Duration::from_secs(2)),
        ShutdownOutcome::Flushed
    );
    let log = std::fs::read_to_string(logs.path()).unwrap();
    let rows: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for event in ["usage.index_save_failed", "usage.retention_failed"] {
        let matches: Vec<_> = rows.iter().filter(|row| row["event"] == event).collect();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0]["fault_code"], 1101);
    }
}
