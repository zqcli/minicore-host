//! Independent acceptance checks: production Host/Journal/Runtime with a
//! deterministic in-process model fixture; no live provider or TUI coverage.
use crate::support::session_update;
use futures_util::{StreamExt, stream};
use minicore_host_core::storage::testing::read_history_bytes;
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{
        Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelRequest,
        ModelStartFuture, ModelStream, ReasoningPreference,
    },
    prompt::DefaultPromptProvider,
    tools::ToolSet,
};
use session_update::commit_session_config;
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

struct ModelFixture {
    descriptor: ModelDescriptor,
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
    calls: Arc<AtomicUsize>,
}
impl Model for ModelFixture {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn start<'a>(&'a self, _: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.add_permits(1);
        let release = self.release.clone();
        Box::pin(async move {
            let tail = stream::once(async move {
                release.acquire_owned().await.unwrap().forget();
                stream::iter([
                    Ok(ModelEvent::text_delta("actual audited result")),
                    Ok(ModelEvent::Finish {
                        reason: ModelFinishReason::Stop,
                    }),
                ])
            })
            .flatten();
            Ok(Box::pin(tail) as ModelStream)
        })
    }
}
struct Resources {
    model: Arc<ModelFixture>,
}
impl ResourceResolver for Resources {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        config
            .validate()
            .map_err(|e| Fault::new(FaultKind::SessionConfigInvalid, e.to_string()))
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            Ok(BoundResources {
                replay_origin: None,
                execution: ExecutionConfig::new(
                    self.model.clone(),
                    ReasoningPreference::Auto,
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
fn resources() -> (
    Arc<dyn ResourceResolver>,
    Arc<Semaphore>,
    Arc<Semaphore>,
    Arc<AtomicUsize>,
) {
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let model = Arc::new(ModelFixture {
        descriptor: ModelDescriptor::new(
            "audit/model".parse().unwrap(),
            128_000,
            BTreeSet::from([ReasoningPreference::Auto]),
            true,
        )
        .unwrap(),
        entered: entered.clone(),
        release: release.clone(),
        calls: calls.clone(),
    });
    (Arc::new(Resources { model }), entered, release, calls)
}
fn settings() -> HostSettings {
    HostSettings {
        name: "independent shutdown audit".into(),
    }
}
fn request(mode: StorageMode) -> AgentCreate {
    let mut config = AgentConfig::default();
    config.session_defaults.model = "audit/model".parse().unwrap();
    AgentCreate {
        operation_id: OperationId::new().unwrap(),
        name: "audit Agent".into(),
        mode,
        config,
        initial_message: None,
    }
}
fn input(text: &str) -> MessageInput {
    MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::FollowUp,
        text: text.into(),
        in_reply_to: None,
    }
}
async fn until<T>(mut f: impl FnMut() -> Option<T>) -> T {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(value) = f() {
                return value;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("deterministic acceptance condition did not settle")
}
async fn create(host: &Arc<Host>, caller: &CallerContext, mode: StorageMode) -> SessionRef {
    let result = host
        .create_agent_async(caller, request(mode))
        .await
        .unwrap();
    assert!(result.result.steps.agent.succeeded());
    assert!(result.result.steps.session.succeeded());
    SessionRef {
        agent_id: result.agent_id.unwrap(),
        session_id: result.session_id.unwrap(),
    }
}

fn resume_session(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<SessionControlReceipt, Fault> {
    host.session_resume(
        caller,
        SessionControlRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
        },
    )
}
fn unload_session(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<SessionControlReceipt, Fault> {
    host.session_unload(
        caller,
        SessionControlRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
        },
    )
}

#[tokio::test]
async fn audit_explicit_resume_reloads_history_after_write_failure_without_rerun() {
    let dir = tempfile::tempdir().unwrap();
    let (resources, entered, release, calls) = resources();
    let host = Host::open_persistent(dir.path(), settings(), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, StorageMode::Persistent).await;
    host.send(
        &caller,
        SendMessage::new(input("one original request"), target.clone()),
    )
    .unwrap();
    entered.acquire().await.unwrap().forget();
    let path = dir
        .path()
        .join("sessions")
        .join(target.session_id.to_string())
        .join("history.jsonl");
    let saved_path = path.with_extension("audit-original");
    // Production Journal is already opened by load. Replace its path, not its
    // file bytes, so first append fails identity verification before writing.
    std::fs::rename(&path, &saved_path).unwrap();
    std::fs::write(&path, b"").unwrap();
    let failed_turn = host
        .session_state(&caller, &SessionTarget::from(&target))
        .unwrap()
        .data
        .active_turn_id
        .unwrap();
    release.add_permits(1);
    let blocked = until(|| {
        host.session_state(&caller, &SessionTarget::from(&target))
            .ok()
            .filter(|s| s.data.active_turn_id.is_none())
            .and_then(|s| s.data.block_reason)
            .filter(|b| {
                b.fault
                    .as_ref()
                    .is_some_and(|f| f.kind() == Some(FaultKind::SessionHistoryWriteFailed))
            })
    })
    .await;
    assert_eq!(
        blocked.fault.as_ref().unwrap().kind(),
        Some(FaultKind::SessionHistoryWriteFailed)
    );
    assert!(!blocked.resolution.is_empty());
    assert!(read_history_bytes(&saved_path).unwrap().is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    std::fs::remove_file(&path).unwrap();
    std::fs::rename(&saved_path, &path).unwrap();
    resume_session(&host, &caller, &target)
        .expect("explicit resume must flush unsaved history after write failure");
    until(|| {
        let state = host
            .session_state(&caller, &SessionTarget::from(&target))
            .unwrap()
            .data;
        state.block_reason.is_none().then_some(())
    })
    .await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "continuation must never rerun model"
    );
    assert!(
        crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap()
            .iter()
            .any(|row| matches!(
                &row.item,
                HistoryItemData::Assistant { response }
                    if response.content.iter().any(|p| matches!(
                        p,
                        minicore_host_runtime::model::AssistantPart::Text(t)
                            if t.as_ref() == "actual audited result"
                    ))
            )),
        "resuming after write failure must flush and preserve original output"
    );
    unload_session(&host, &caller, &target).unwrap();
    host.send(
        &caller,
        SendMessage::new(input("a genuinely new Turn"), target.clone()),
    )
    .unwrap();
    entered.acquire().await.unwrap().forget();
    let next_state = host
        .session_state(&caller, &SessionTarget::from(&target))
        .unwrap()
        .data;
    let next_id = next_state.active_turn_id.unwrap();
    assert_ne!(next_id, failed_turn);
    assert_eq!(
        host.turn_cancel(
            &caller,
            TurnCancelRequest {
                binding: BindingExpectation::Current {},
                target: target.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
                turn_id: failed_turn,
                keep_inbox: false,
            }
        )
        .unwrap_err()
        .kind(),
        Some(FaultKind::SessionTurnNotFound)
    );
    resume_session(&host, &caller, &target).unwrap();
    assert_eq!(
        host.session_state(&caller, &SessionTarget::from(&target))
            .unwrap()
            .data
            .active_turn_id,
        Some(next_id.clone())
    );
    release.add_permits(1);
    let next = tokio::time::timeout(
        Duration::from_secs(3),
        crate::support::wait_turn(&host, &caller, &target, &next_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        next.info().cloned().unwrap().outcome,
        Some(TurnOutcome::Completed)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        crate::support::settled_turn_infos(&host, &caller, &target, 1)
            .await
            .len(),
        1
    );
    assert_eq!(
        crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap()
            .iter()
            .filter(|row| matches!(row.item, HistoryItemData::TurnFinished { .. }))
            .count(),
        2
    );
}

fn session_directory(root: &std::path::Path, target: &SessionRef) -> std::path::PathBuf {
    root.join("sessions").join(target.session_id.as_str())
}
#[tokio::test]
async fn failed_metadata_write_preserves_old_config_and_subsequent_update_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let (resources, _, _, calls) = resources();
    let host = Host::open_persistent(dir.path(), settings(), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, StorageMode::Persistent).await;
    let path = session_directory(dir.path(), &target).join("session.json");
    let original = host
        .session_info(&caller, &SessionTarget::from(&target))
        .unwrap();
    std::fs::rename(&path, path.with_extension("original")).unwrap();
    std::fs::create_dir(&path).unwrap();
    let role = Role {
        name: "original candidate".into(),
        description: String::new(),
        instructions: "saved exact candidate".into(),
    };
    assert!(
        commit_session_config(
            &host,
            &caller,
            &target,
            original.config_revision,
            &SessionConfigPatch {
                role: Some(role.clone()),
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    assert_eq!(
        host.session_info(&caller, &SessionTarget::from(&target))
            .unwrap()
            .config,
        original.config
    );
    assert_eq!(
        host.session_info(&caller, &SessionTarget::from(&target))
            .unwrap()
            .config_revision,
        original.config_revision
    );
    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(path.with_extension("original"), &path).unwrap();
    let saved = commit_session_config(
        &host,
        &caller,
        &target,
        original.config_revision,
        &SessionConfigPatch {
            role: Some(role.clone()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(saved.config_revision, original.config_revision + 1);
    assert_eq!(saved.config.role, role);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}
