use super::*;
use crate::UnusedResources;
use crate::storage::HistoryEntry;
use minicore_host_runtime::{
    AssistantHistory, HistoryItem, LoopId,
    model::{ModelFinishReason, ReasoningPreference, Usage},
};
use std::{sync::Condvar, time::Duration};
use tokio::sync::Semaphore;

pub(crate) struct UsageWriteGate {
    entered: Semaphore,
    released: Mutex<bool>,
    release: Condvar,
}
impl UsageWriteGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: Semaphore::new(0),
            released: Mutex::new(false),
            release: Condvar::new(),
        })
    }
    pub(super) fn wait(&self) {
        self.entered.add_permits(1);
        let mut released = self.released.lock().unwrap();
        while !*released {
            released = self.release.wait(released).unwrap();
        }
    }
    fn open(&self) {
        *self.released.lock().unwrap() = true;
        self.release.notify_all();
    }
    async fn entered(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
}
struct ReleaseOnDrop(Arc<UsageWriteGate>);
impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

async fn fixture() -> (
    tempfile::TempDir,
    Arc<Host>,
    ConnectionHandle,
    SessionUsageLabels,
) {
    let root = tempfile::tempdir().unwrap();
    let host = Host::open_persistent(
        root.path(),
        HostSettings {
            name: "usage persistence fixture".into(),
        },
        Arc::new(UnusedResources(
            "usage persistence fixture does not execute a model",
        )),
    )
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let mut config = AgentConfig::default();
    config.session_defaults.model = "test/model".parse().unwrap();
    let created = host
        .create_agent_async(
            &connection.caller(),
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "usage fixture".into(),
                mode: StorageMode::Persistent,
                config,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let target = SessionTarget::from(created.session_id.unwrap());
    let session = host.session(&connection.caller(), &target).unwrap();
    assert_eq!(session.agent_id(), created.agent_id.unwrap());
    host.ensure_usage_ready_owned().await.unwrap();
    host.flush_usage_barrier().await.unwrap();
    let labels = session.usage_retention_labels().unwrap();
    (root, host, connection, labels)
}

fn stored_title(root: &std::path::Path, labels: &SessionUsageLabels) -> String {
    let index: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("usage/index.json")).unwrap()).unwrap();
    assert_eq!(index["schema_version"], 9);
    index["sessions"][UsageLedger::session_key(&labels.session_id)]["title"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn persistent_creator_deletion_requires_a_successful_bridge_flush() {
    let (root, host, connection, labels) = fixture().await;
    let target = SessionTarget::from(&labels.session_id);
    let session = host.session(&connection.caller(), &target).unwrap();
    let mut child = labels.clone();
    child.session_id = SessionId::new().unwrap();
    child.created_by_session_id = Some(labels.session_id.clone());
    host.ledger().sync_labels(&child);
    host.flush_usage_barrier().await.unwrap();

    // Block atomic replacement after startup. This creator has no model calls.
    let path = root.path().join("usage/index.json");
    std::fs::rename(&path, root.path().join("original-index.json")).unwrap();
    std::fs::create_dir(&path).unwrap();
    let fault = host
        .retain_deleted_session_usage(&session)
        .await
        .unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::SessionDeleteFailed));
    assert!(host.ledger().dirty);
    std::fs::remove_dir(&path).unwrap();
    host.retain_deleted_session_usage(&session).await.unwrap();
    let saved = read_index_file(root.path()).unwrap().unwrap();
    assert!(saved[labels.session_id.as_str()].deleted);
    assert!(!host.ledger().dirty);
}

#[tokio::test]
async fn unchanged_startup_catchup_does_not_submit_an_index_write() {
    let (_root, host, _connection, _labels) = fixture().await;
    assert!(!host.ledger().dirty);
    let gate = UsageWriteGate::new();
    let _release = ReleaseOnDrop(gate.clone());
    *host.usage_write_gate.lock().unwrap() = Some(gate.clone());

    tokio::time::timeout(Duration::from_secs(5), host.initialize_usage_on_open())
        .await
        .expect("unchanged confirmed history must not wait for an index writer");

    assert!(gate.entered.try_acquire().is_err());
    assert!(!host.ledger().dirty);
}

#[tokio::test]
async fn cancelled_flush_waiter_keeps_writer_serialized_and_queries_read_memory() {
    let (root, host, connection, mut labels) = fixture().await;
    labels.metadata_revision += 1;
    labels.title = Some("accepted before cancellation".into());
    let record = HistoryRecord::at(
        labels.session_id.clone(),
        0,
        Timestamp::now(),
        HistoryEntry::Runtime {
            turn_id: TurnId::new().unwrap(),
            response_index: 0,
            item: HistoryItem::Assistant(AssistantHistory {
                loop_id: LoopId::new().unwrap(),
                request_index: 0,
                model: "test/model".parse().unwrap(),
                reasoning: ReasoningPreference::Auto,
                content: Vec::new(),
                provider_replay: None,
                finish_reason: ModelFinishReason::Stop,
                usage: Usage::new(10, 5, 0).with_provider_total_tokens(Some(15)),
                timing: None,
            }),
        },
    );
    host.ledger().record_records(&labels, &[record]);
    let gate = UsageWriteGate::new();
    let _release = ReleaseOnDrop(gate.clone());
    *host.usage_write_gate.lock().unwrap() = Some(gate.clone());
    let writer = {
        let host = host.clone();
        tokio::spawn(async move { host.flush_usage_barrier().await })
    };
    gate.entered().await;
    writer.abort();
    assert!(writer.await.unwrap_err().is_cancelled());
    assert!(host.usage_io_lock.try_lock().is_err());
    assert!(host.ledger().dirty, "cancelled wait cannot confirm a flush");
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        host.usage_query(&connection.caller(), UsageQueryRequest::default()),
    )
    .await
    .expect("query must not wait for the blocked index writer")
    .unwrap();
    assert_eq!(result.tokens.total, Some(15));
    assert_eq!(result.requests_total, 1);
    assert_eq!(result.top_sessions[0].title, labels.title);

    *host.usage_write_gate.lock().unwrap() = None;
    gate.open();
    host.flush_usage_barrier().await.unwrap();
    assert_eq!(stored_title(root.path(), &labels), labels.title.unwrap());
    assert!(!host.ledger().dirty);
}

#[tokio::test]
async fn flush_barrier_returns_after_accepted_snapshot_and_leaves_new_mutations_dirty() {
    let (root, host, _connection, mut labels) = fixture().await;
    labels.metadata_revision += 1;
    labels.title = Some("first snapshot".into());
    host.ledger().sync_labels(&labels);
    let gate = UsageWriteGate::new();
    let _release = ReleaseOnDrop(gate.clone());
    *host.usage_write_gate.lock().unwrap() = Some(gate.clone());
    let writer = {
        let host = host.clone();
        tokio::spawn(async move { host.flush_usage_barrier().await })
    };
    gate.entered().await;
    labels.metadata_revision += 1;
    labels.title = Some("later mutation".into());
    host.ledger().sync_labels(&labels);
    gate.open();
    writer.await.unwrap().unwrap();
    assert_eq!(stored_title(root.path(), &labels), "first snapshot");
    assert!(host.ledger().dirty, "later work belongs to the next pass");
    host.flush_usage_barrier().await.unwrap();
    assert_eq!(stored_title(root.path(), &labels), "later mutation");
    assert!(!host.ledger().dirty);
}
