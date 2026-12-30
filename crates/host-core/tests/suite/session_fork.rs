//! Independent copies use real owners, storage and Runtime with a scripted model.
//! These checks do not call a live provider or launch the TUI.
use crate::support::input_context;
use crate::support::owners;
use futures_util::stream;
use minicore_host_core::storage::SessionRecord;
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
                replay_origin: None,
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
    let finished = crate::support::all_history(host, caller, target)
        .await
        .unwrap();
    let mut before_count = 0usize;
    for row in finished {
        if let HistoryItemData::TurnFinished { .. } = row.item
            && let Some(turn_id) = row.turn_id
            && host
                .turn_result_snapshot(caller, &SessionTarget::from(target), &turn_id)
                .await
                .is_ok_and(|snap| snap.info().is_some())
        {
            before_count += 1;
        }
    }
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
    let infos = crate::support::settled_turn_infos(host, caller, target, before_count + 1).await;
    let info = infos.last().unwrap();
    let id = info.id.clone();
    assert_eq!(info.outcome, Some(TurnOutcome::Completed));
    until(|| {
        let state = host
            .session_state(caller, &SessionTarget::from(target))
            .unwrap()
            .data;
        state.active_turn_id.is_none()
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
        &SessionTarget::from(target),
        SessionForkRequest {
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            anchor: turn_id.map(minicore_host_protocol::SessionTreeAnchor::Turn),
            placement,
        },
    )
    .await
    .unwrap()
    .data
    .session
}
async fn history(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Vec<HistoryRecordData> {
    host.history_read(
        caller,
        &SessionTarget::from(target),
        &HistoryReadRequest {
            anchor_turn_id: None,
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
            &SessionTarget::from(&source),
            SessionForkRequest {
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(
                    TurnId::new().unwrap(),
                )),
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
    let info = host
        .session_info(&caller, &SessionTarget::from(&child))
        .unwrap();
    assert_eq!(info.tree_parent.as_ref(), Some(&source));
    assert!(
        serde_json::to_value(&info)
            .unwrap()
            .get("delegation_root")
            .is_none()
    );
    assert_eq!(
        info.forked_from.unwrap(),
        SessionForkOrigin {
            session: source.clone(),
            anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(
                first.clone()
            ))
        }
    );
    assert_eq!(info.first_user_preview.as_deref(), Some("first path"));
    assert!(info.created_by_session_id.is_none());
    assert_eq!(
        info.config,
        host.session_info(&caller, &SessionTarget::from(&source))
            .unwrap()
            .config
    );
    let state = host
        .session_state(&caller, &SessionTarget::from(&child))
        .unwrap()
        .data;
    assert!(
        state.active_turn_id.is_none() && state.next_step.is_empty() && state.next_turn.is_empty()
    );
    assert!(state.delegation.is_none() && state.pending_interactions.is_empty());
    assert!(
        host.turn_result_snapshot(&caller, &SessionTarget::from(&child), &first)
            .await
            .unwrap()
            .info()
            .is_none()
    );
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
    let info = host
        .session_info(&caller, &SessionTarget::from(&sibling))
        .unwrap();
    assert_eq!(info.tree_parent.as_ref(), Some(&source));
    assert_eq!(info.forked_from.unwrap().session, child);
    let empty = copy(&host, &caller, &source, None, SessionForkPlacement::Sibling).await;
    assert!(
        host.session_info(&caller, &SessionTarget::from(&empty))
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
async fn retired_fork_turn_id_is_isolated_on_restart_without_rewriting_metadata() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, _) = resources();
    let host = open(directory.path(), resources.clone()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let source = create(&host, &caller, StorageMode::Persistent).await;
    let turn = send(&host, &caller, &source, "persistent source").await;
    let child = copy(
        &host,
        &caller,
        &source,
        Some(turn.clone()),
        SessionForkPlacement::Child,
    )
    .await;
    stop(&host, &caller).await;
    drop(connection);
    drop(host);

    let path = directory
        .path()
        .join("sessions")
        .join(child.session_id.as_str())
        .join("session.json");
    let mut old: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let origin = old["data"]["forked_from"].as_object_mut().unwrap();
    let anchor = origin.remove("anchor").unwrap();
    assert_eq!(anchor, serde_json::json!(turn));
    origin.insert("turn_id".into(), anchor);
    let bytes = serde_json::to_vec(&old).unwrap();
    std::fs::write(&path, &bytes).unwrap();

    let host = open(directory.path(), resources).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let agent = AgentRef {
        host_id: host.info(&caller).unwrap().host_id,
        agent_id: source.agent_id.clone(),
    };
    let failures = host.session_load_failures(&caller, &agent).unwrap();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].session_id, child.session_id);
    assert_eq!(
        failures[0].fault.message(),
        format!(
            "sessions/{}/session.json: invalid session metadata",
            child.session_id
        )
    );
    assert!(
        host.session_info(&caller, &SessionTarget::from(&child))
            .is_err()
    );
    assert!(
        history(&host, &caller, &source)
            .await
            .iter()
            .any(|row| row.turn_id.as_ref() == Some(&turn))
    );
    stop(&host, &caller).await;
    assert_eq!(std::fs::read(path).unwrap(), bytes);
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
    assert!(record.data.created_by_session_id.is_none());
    assert!(
        serde_json::to_value(&record.data)
            .unwrap()
            .get("delegation_root")
            .is_none()
    );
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
        host.session_info(&caller, &SessionTarget::from(&child))
            .unwrap()
            .tree_parent,
        Some(source.clone())
    );
    host.session_delete(
        &caller,
        SessionDeleteRequest {
            target: source.session_id.clone().into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            close: true,
        },
    )
    .unwrap();
    until(|| {
        host.session_info(&caller, &SessionTarget::from(&source))
            .is_err()
    })
    .await;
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
                session: Some(source.session_id.clone()),
                ..UsageQueryRequest::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(scoped.tokens.total, None);
    assert!(scoped.top_sessions.is_empty());
    let retained = std::fs::read_to_string(directory.path().join("usage/index.json")).unwrap();
    let index: serde_json::Value = serde_json::from_str(&retained).unwrap();
    let source_key = source.session_id.to_string();
    assert!(!retained.contains("excluded later"));
    assert_eq!(index["sessions"][&source_key]["deleted"], true);
    assert!(index["sessions"][&source_key]["first_user_preview"].is_null());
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
            SessionDeleteRequest {
                target: target.session_id.clone().into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                close: true,
            },
        )
        .unwrap();
        until(|| {
            host.session_info(&caller, &SessionTarget::from(&target))
                .is_err()
        })
        .await;
    }
    let totals = host
        .usage_query(&caller, UsageQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(totals.tokens.total, Some(32));
    assert_eq!(totals.requests_total, 2);
    assert!(totals.top_sessions.is_empty());
    assert!(
        !std::fs::read_to_string(directory.path().join("usage/index.json"))
            .unwrap()
            .contains("do not keep this prompt")
    );
    stop(&host, &caller).await;
}

#[tokio::test]
async fn deletion_retains_usage_after_an_interrupted_ledger_replacement() {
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
                SessionDeleteRequest {
                    target: target.session_id.clone().into(),
                    binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                    close: true,
                },
            )
            .unwrap();
            until(|| {
                host.session_info(&caller, &SessionTarget::from(&target))
                    .is_err()
            })
            .await;
            if i == 0 {
                use std::io::Write;
                let mut tmp =
                    tempfile::NamedTempFile::new_in(directory.path().join("usage")).unwrap();
                tmp.write_all(partial_tail).unwrap();
                // Simulate a crash before persist: the incomplete file remains beside the ledger.
                drop(tmp.keep().unwrap());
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
async fn usage_query_reports_retained_ledger_corruption_and_can_read_after_repair() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, _) = resources();
    let host = open(directory.path(), resources).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let usage_dir = directory.path().join("usage");
    std::fs::create_dir_all(&usage_dir).unwrap();
    let ledger = usage_dir.join("index.json");
    std::fs::create_dir(&ledger).unwrap();
    let fault = host
        .usage_query(&caller, UsageQueryRequest::default())
        .await
        .unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::HostStorageUnavailable));
    // A failed load is not cached as an empty successful load.
    std::fs::remove_dir(&ledger).unwrap();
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
        CompactRequest {
            target: target.session_id.clone().into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    let activity = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let context = host
                .session_context(caller, &SessionTarget::from(target))
                .await
                .unwrap();
            if context
                .data
                .compaction
                .as_ref()
                .is_some_and(|work| work.state.finished())
            {
                return context.data.compaction;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("compaction work must settle");
    assert!(matches!(
        activity,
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
        &SessionTarget::from(&source),
        SessionTreeSelectRequest {
            binding: BindingExpectation::Current {},
            anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(first)),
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
    let native: Vec<minicore_host_core::storage::HistoryRecord> = content
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let markers: Vec<_> = native
        .iter()
        .filter(|row| {
            matches!(
                row.entry,
                minicore_host_core::storage::HistoryEntry::Compaction { .. }
            )
        })
        .collect();
    assert_eq!(
        markers.len(),
        1,
        "the earlier branch's summary is not inherited"
    );
    let minicore_host_core::storage::HistoryEntry::Compaction {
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
            let record: minicore_host_core::storage::HistoryRecord =
                serde_json::from_str(line).unwrap();
            match record.entry {
                minicore_host_core::storage::HistoryEntry::Compaction {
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
            SessionUpdateRequest {
                target: temporary.session_id.clone().into(),
                binding: BindingExpectation::Current {},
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
            host.session_info(&caller, &SessionTarget::from(&temporary))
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
        if let Some(strategy) = finish {
            stop_with_strategy(&host, &caller, strategy).await;
        } else {
            owners::close_session(&host, &caller, &temporary).unwrap();
            until(|| {
                host.session_info(&caller, &SessionTarget::from(&temporary))
                    .is_err()
            })
            .await;
            until(|| host.agent_info(&caller, &memory_agent).is_err()).await;
            stop(&host, &caller).await;
        }
        drop(connection);
        drop(host);
        let ledger = std::fs::read_to_string(usage_dir.join("index.json")).unwrap();
        let index: serde_json::Value = serde_json::from_str(&ledger).unwrap();
        assert_eq!(index["schema_version"], 9);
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
                    session: Some(temporary.session_id.clone()),
                    ..UsageQueryRequest::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(exact.tokens.total, Some(9000));
        assert_eq!(exact.requests_total, 3);
        assert_eq!(exact.top_sessions.len(), 1);
        let row = &exact.top_sessions[0];
        assert!(row.title.is_none() && row.preview.is_none());
        assert!(
            serde_json::to_value(row)
                .unwrap()
                .get("member_name")
                .is_none()
        );
        stop(&reopened, &caller).await;
    }
}

const RETENTION_SUBPROCESS_ENV: &str = "MINICORE_USAGE_RETENTION_CHILD";

#[test]
fn retention_write_failure_logs_without_poisoning_unrelated_usage() {
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("session_fork::retention_write_failure_logs_child")
        .arg("--nocapture")
        .env(RETENTION_SUBPROCESS_ENV, "1")
        .status()
        .unwrap();
    assert!(status.success(), "child status: {status:?}");
}

#[tokio::test]
async fn retention_write_failure_logs_child() {
    if std::env::var_os(RETENTION_SUBPROCESS_ENV).is_none() {
        return;
    }
    use minicore_host_runtime::diagnostics::{Options, Output, ShutdownOutcome};

    let directory = tempfile::tempdir().unwrap();
    let logs = tempfile::NamedTempFile::new().unwrap();
    let mut options = Options::new("usage-retention-fixture");
    options.level = tracing::Level::TRACE;
    options.output = Output::File(logs.path().into());
    let guard = minicore_host_runtime::diagnostics::install(options).unwrap();
    {
        let (resources, _) =
            resources_with_usage(Usage::new(3000, 0, 0).with_provider_total_tokens(Some(3000)));
        let host = open(directory.path(), resources).await;
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        // Initialize the empty ledger before blocking atomic replacement of its destination.
        host.usage_query(&caller, UsageQueryRequest::default())
            .await
            .unwrap();
        let usage_dir = directory.path().join("usage");
        std::fs::create_dir_all(usage_dir.join("index.json")).unwrap();
        let primary = create(&host, &caller, StorageMode::Persistent).await;
        let temporary = create(&host, &caller, StorageMode::Memory).await;
        send(&host, &caller, &primary, "3k stays queryable").await;
        for text in ["9k total part 1", "9k total part 2", "9k total part 3"] {
            send(&host, &caller, &temporary, text).await;
        }
        assert_eq!(usage(&host, &caller).await, 12000);
        owners::close_session(&host, &caller, &temporary).unwrap();
        until(|| {
            host.session_info(&caller, &SessionTarget::from(&temporary))
                .is_err()
        })
        .await;
        assert_eq!(usage(&host, &caller).await, 12000);
        let primary_usage = host
            .usage_query(
                &caller,
                UsageQueryRequest {
                    session: Some(primary.session_id),
                    ..UsageQueryRequest::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(primary_usage.tokens.total, Some(3000));
        stop(&host, &caller).await;
    }
    assert_eq!(
        guard.shutdown(Duration::from_secs(2)),
        ShutdownOutcome::Flushed
    );
    let log = std::fs::read_to_string(logs.path()).unwrap();
    let rows: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let matches: Vec<_> = rows
        .iter()
        .filter(|row| row["event"] == "usage.retention_failed")
        .collect();
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0]["fault_code"], 1101);
}

#[tokio::test]
async fn send_before_usage_query_after_missing_index_still_bootstraps_cold_history() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, _) = resources();
    let host = open(directory.path(), resources.clone()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let first = create(&host, &caller, StorageMode::Persistent).await;
    let second = create(&host, &caller, StorageMode::Persistent).await;
    send(&host, &caller, &first, "historical turn before index loss").await;
    assert_eq!(usage(&host, &caller).await, 16);
    stop(&host, &caller).await;
    drop(connection);
    drop(host);

    // Delete usage/index.json and reopen. Send to `second` BEFORE calling usage_query.
    std::fs::remove_file(directory.path().join("usage/index.json")).unwrap();
    let reopened = open(directory.path(), resources).await;
    let conn = reopened.connect().unwrap();
    let caller = conn.caller();
    send(
        &reopened,
        &caller,
        &second,
        "new turn before querying usage",
    )
    .await;

    assert_eq!(
        usage(&reopened, &caller).await,
        32,
        "sending before usage_query must not skip bootstrapping existing cold history"
    );
    stop(&reopened, &caller).await;
}

#[tokio::test]
async fn usage_recovery_isolates_bad_history_and_catches_up_later_sessions() {
    for missing in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let index = directory.path().join("usage/index.json");
        let (resources, _) = resources();
        let host = open(directory.path(), resources.clone()).await;
        let caller = host.connect().unwrap();
        let c = caller.caller();
        let mut targets = [
            create(&host, &c, StorageMode::Persistent).await,
            create(&host, &c, StorageMode::Persistent).await,
        ];
        // Startup scans Agents in id order, not creation order.
        targets.sort_by(|a, b| a.agent_id.cmp(&b.agent_id));
        let [bad, healthy] = targets;
        send(&host, &c, &healthy, "already indexed").await;
        stop(&host, &c).await;
        let stale = std::fs::read(&index).unwrap();

        let host = open(directory.path(), resources.clone()).await;
        let caller = host.connect().unwrap();
        let c = caller.caller();
        send(&host, &c, &bad, "unindexed A").await;
        send(&host, &c, &healthy, "unindexed B").await;
        stop(&host, &c).await;
        if missing {
            std::fs::remove_file(&index).unwrap();
        } else {
            std::fs::write(&index, stale).unwrap();
        }
        let history = directory
            .path()
            .join("sessions")
            .join(bad.session_id.as_str())
            .join("history.jsonl");
        let original = std::fs::read(&history).unwrap();
        std::fs::write(&history, b"{invalid\n").unwrap();

        let host = open(directory.path(), resources).await;
        let caller = host.connect().unwrap();
        let c = caller.caller();
        let scoped = |target: &SessionRef| UsageQueryRequest {
            session: Some(target.session_id.clone()),
            ..Default::default()
        };
        let fault = host
            .usage_query(&c, UsageQueryRequest::default())
            .await
            .unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryLoadFailed));
        assert!(fault.diagnostic_id().is_some());
        assert_eq!(host.usage_query(&c, scoped(&bad)).await.unwrap_err(), fault);
        assert_eq!(
            host.usage_query(&c, scoped(&healthy))
                .await
                .unwrap()
                .tokens
                .total,
            Some(32)
        );
        assert_eq!(std::fs::read(&history).unwrap(), b"{invalid\n");

        // Repair alone is not evidence of recovery: the owner's next load reconciles it.
        std::fs::write(&history, original).unwrap();
        send(&host, &c, &bad, "after repair").await;
        assert_eq!(usage(&host, &c).await, 64);
        stop(&host, &c).await;
    }
}

#[tokio::test]
async fn first_title_update_after_reopen_advances_the_persisted_usage_clock() {
    let directory = tempfile::tempdir().unwrap();
    let index = directory.path().join("usage/index.json");
    let (resources, _) = resources();
    let host = open(directory.path(), resources.clone()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, StorageMode::Persistent).await;
    send(&host, &caller, &target, "indexed response").await;
    stop(&host, &caller).await;
    drop(connection);
    drop(host);
    let read =
        || serde_json::from_slice::<serde_json::Value>(&std::fs::read(&index).unwrap()).unwrap();
    let mut saved = read();
    let key = target.session_id.to_string();
    assert_eq!(saved["schema_version"], 9);
    saved["sessions"][&key]["metadata_revision"] = 90_000.into();
    std::fs::write(&index, serde_json::to_vec(&saved).unwrap()).unwrap();

    let host = open(directory.path(), resources).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let session = SessionTarget::from(&target);
    host.session_update(
        &caller,
        SessionUpdateRequest {
            expected_config_revision: host
                .session_info(&caller, &session)
                .unwrap()
                .config_revision,
            target: session,
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            changes: SessionUpdateChanges {
                title: NullablePatch::Set("updated on reopen".into()),
                config: SessionConfigPatch::default(),
            },
        },
    )
    .await
    .unwrap();
    let totals = host
        .usage_query(&caller, UsageQueryRequest::default())
        .await
        .unwrap();
    let row = totals
        .top_sessions
        .iter()
        .find(|row| row.session_id == target.session_id)
        .unwrap();
    assert_eq!(row.title.as_deref(), Some("updated on reopen"));
    stop(&host, &caller).await;
    let saved = read();
    assert_eq!(saved["sessions"][&key]["title"], "updated on reopen");
    assert!(
        saved["sessions"][&key]["metadata_revision"]
            .as_u64()
            .unwrap()
            > 90_000
    );
}

#[tokio::test]
async fn restart_and_deletion_reconcile_usage_when_activity_timestamp_already_matches() {
    let directory = tempfile::tempdir().unwrap();
    let index_path = directory.path().join("usage/index.json");
    let (resources, _) = resources();
    let host = open(directory.path(), resources.clone()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, StorageMode::Persistent).await;
    send(&host, &caller, &target, "first indexed response").await;
    stop(&host, &caller).await;
    drop(connection);
    drop(host);
    let mut stale: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&index_path).unwrap()).unwrap();

    let host = open(directory.path(), resources.clone()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    send(
        &host,
        &caller,
        &target,
        "confirmed response after index snapshot",
    )
    .await;
    stop(&host, &caller).await;
    drop(connection);
    drop(host);
    let current: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&index_path).unwrap()).unwrap();
    let key = target.session_id.to_string();
    assert!(
        stale["sessions"][&key]["ingested_records"]
            .as_u64()
            .unwrap()
            < current["sessions"][&key]["ingested_records"]
                .as_u64()
                .unwrap()
    );
    // A later input label can be persisted before an earlier response append.
    // Keep the old usage watermark while making its activity label current.
    stale["sessions"][&key]["last_activity_ms"] =
        current["sessions"][&key]["last_activity_ms"].clone();
    std::fs::write(&index_path, serde_json::to_vec(&stale).unwrap()).unwrap();

    let host = open(directory.path(), resources.clone()).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    assert_eq!(
        host.session_state(&caller, &SessionTarget::from(&target))
            .unwrap()
            .data
            .residency,
        Residency::Unloaded,
        "usage recovery must not load a Runner"
    );
    assert_eq!(usage(&host, &caller).await, 32);
    stop(&host, &caller).await;
    drop(connection);
    drop(host);

    // Prevent startup reconciliation, then repair the file while the Host is
    // open. Deletion itself must fill the known entry's missing confirmed tail.
    std::fs::write(&index_path, b"{invalid index").unwrap();
    let host = open(directory.path(), resources).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    std::fs::write(&index_path, serde_json::to_vec(&stale).unwrap()).unwrap();
    host.session_delete(
        &caller,
        SessionDeleteRequest {
            target: target.session_id.clone().into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            close: true,
        },
    )
    .unwrap();
    until(|| {
        host.session_info(&caller, &SessionTarget::from(&target))
            .is_err()
    })
    .await;
    assert_eq!(usage(&host, &caller).await, 32);
    stop(&host, &caller).await;
}

#[tokio::test]
async fn corrupt_and_unsupported_usage_index_fail_explicitly_without_overwriting() {
    for payload in [
        b"{not valid json".as_slice(),
        br#"{"schema_version":4,"sessions":{},"model_rollups":[],"tool_rollups":[]}"#.as_slice(),
        br#"{"schema_version":5,"sessions":{},"model_rollups":[],"tool_rollups":[]}"#.as_slice(),
        br#"{"schema_version":8,"sessions":{},"model_rollups":[],"tool_rollups":[]}"#.as_slice(),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let (resources, _) = resources();
        let host = open(directory.path(), resources.clone()).await;
        let conn = host.connect().unwrap();
        let caller = conn.caller();
        let target = create(&host, &caller, StorageMode::Persistent).await;
        send(&host, &caller, &target, "initial work").await;
        stop(&host, &caller).await;
        drop(conn);
        drop(host);

        let index_path = directory.path().join("usage/index.json");
        std::fs::write(&index_path, payload).unwrap();

        let reopened = open(directory.path(), resources).await;
        let conn = reopened.connect().unwrap();
        let caller = conn.caller();
        // Sending triggers live sync_labels / record_records, which must NOT overwrite disk.
        send(&reopened, &caller, &target, "work while index is damaged").await;
        let err = reopened
            .usage_query(&caller, UsageQueryRequest::default())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), Some(FaultKind::HostStorageUnavailable));
        stop(&reopened, &caller).await;

        assert_eq!(
            std::fs::read(&index_path).unwrap(),
            payload,
            "corrupt or unsupported usage/index.json must be preserved untouched"
        );
    }
}
