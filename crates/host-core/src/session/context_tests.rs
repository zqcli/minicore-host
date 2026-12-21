//! Session save boundaries and Host routing across rebind and fork. The gated
//! backend wraps the real journal, including its original-range reconciliation.
use super::*;
use crate::extensions::ExternalResumeDomain;
use crate::session::runner::external_agent::ExternalCheckpoint;
use crate::storage::testing::read_history_bytes;
use crate::storage::{AgentData, AgentRecord, DataRoot, HostRecord, SessionData};
use crate::{
    BoundExternalAgentResources, ExternalAgentCapabilities, ExternalAgentCompactionFuture,
    ExternalAgentCompactionResult, ExternalAgentResourceFuture, ExternalAgentRunner,
    ExternalAgentTurnRequest, ExternalPrepareOutcome, ExternalTurnHistoryMode,
    ExternalTurnSettlement, PreparedTurnBinding, RemoteContinuityEvidence,
    backend::{JournalHistory, TestAppendFault},
};
use futures_util::future::BoxFuture;
use minicore_host_runtime::{
    AssistantHistory,
    model::{
        Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelMessage,
        ModelRequest, ModelStartFuture, ModelStream, ReasoningPreference as RuntimeReasoning,
        Usage,
    },
    prompt::DefaultPromptProvider,
    tools::ToolSet,
};
use std::{collections::BTreeSet, sync::atomic::AtomicUsize, time::Duration};
use tokio::sync::Semaphore;

fn agy() -> AgentSource {
    AgentSource::External("agy".parse().unwrap())
}

const REAP_FAILURE: usize = 2;
const PANIC_AFTER_REAP_FAILURE: usize = 3;
const REAP_DIAGNOSTIC: &str = "scripted-reap-failure";

#[derive(Clone, Copy, Default)]
enum CreationReply {
    #[default]
    Created,
    Rejected,
    Disconnected,
    Crashed,
}

struct ScriptedModel {
    source: AgentSource,
    resume_domain: ExternalResumeDomain,
    fail_cleanup: bool,
    descriptor: ModelDescriptor,
    ordinary: AtomicUsize,
    utility: AtomicUsize,
    external_turns: AtomicUsize,
    recovery_scope: Mutex<Option<&'static str>>,
    creation_reply: Mutex<CreationReply>,
    creations: AtomicUsize,
    missing_resume: AtomicBool,
    instance: Mutex<Option<u64>>,
    mismatched_prepare: AtomicBool,
    conflicting_callback: AtomicBool,
    mismatched_reply: AtomicBool,
    last_dispatch: Mutex<Option<(u64, ExternalTurnHistoryMode)>>,
    last_prompt: Mutex<String>,
    driver_missing: AtomicBool,
    closed: AtomicUsize,
    cancel_compaction: AtomicBool,
    fail_compaction: AtomicUsize,
    cleanup_reported: Semaphore,
    compact_entered: Semaphore,
    compact_release: Semaphore,
}
impl Model for ScriptedModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn start<'a>(&'a self, request: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        let utility = matches!(request.messages().first(), Some(ModelMessage::System(text))
            if text.starts_with("Summarize historical conversation data"));
        let text = if utility {
            self.utility.fetch_add(1, Ordering::SeqCst);
            "Committed scripted summary of prior tasks.".to_owned()
        } else {
            self.ordinary.fetch_add(1, Ordering::SeqCst);
            "long ordinary scripted answer ".repeat(100)
        };
        Box::pin(async move {
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::text_delta(text)),
                Ok(ModelEvent::Usage {
                    usage: Usage::from_optional(Some(if utility { 123 } else { 44 }), None, None),
                }),
                Ok(ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                }),
            ])) as ModelStream)
        })
    }
}
fn reported_response(loop_id: LoopId, prompt_tokens: u64) -> HistoryItem {
    HistoryItem::Assistant(AssistantHistory {
        loop_id,
        request_index: 0,
        model: "test/model".parse().unwrap(),
        reasoning: RuntimeReasoning::Auto,
        content: vec![minicore_host_runtime::model::AssistantPart::Text(
            Arc::from("ok"),
        )],
        provider_replay: None,
        finish_reason: ModelFinishReason::Stop,
        usage: Usage::new(10, 4, 0).with_provider_token_parts(Some(prompt_tokens), Some(5)),
        timing: None,
    })
}

impl ExternalAgentRunner for ScriptedModel {
    fn recovery_scope(&self) -> Option<&str> {
        *self.recovery_scope.lock().unwrap()
    }
    fn extension_instance_id(&self) -> Option<u64> {
        *self.instance.lock().unwrap()
    }
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn usage_source(&self) -> Option<&minicore_host_runtime::model::ModelUsageSource> {
        None
    }
    fn prepare_session<'a>(
        &'a self,
        request: &'a ExternalAgentTurnRequest,
    ) -> BoxFuture<'a, ExternalPrepareOutcome> {
        Box::pin(async move {
            assert!(request.prompt_text.is_empty());
            if self.recovery_scope().is_some() {
                if self.missing_resume.load(Ordering::SeqCst)
                    && matches!(request.history_mode, ExternalTurnHistoryMode::Resume { .. })
                {
                    return ExternalPrepareOutcome::RemoteSessionNotFound {
                        reason: "fixture resume unavailable".into(),
                    };
                }
                return ExternalPrepareOutcome::Ready;
            }
            if matches!(self.resume_domain, ExternalResumeDomain::Unscoped) {
                let mut reference = self.reference(&request.history_mode);
                if self.mismatched_prepare.load(Ordering::SeqCst) {
                    reference.session_id.push_str("-other");
                }
                request.sink.register_provisional_remote(reference);
            }
            ExternalPrepareOutcome::Ready
        })
    }
    fn run_turn(&self, request: ExternalAgentTurnRequest) -> BoxFuture<'_, ExternalTurnSettlement> {
        Box::pin(async move {
            let mut reference = self.reference(&request.history_mode);
            if self.recovery_scope().is_some()
                && let Err(fault) = self.bind_remote(&request, &mut reference).await
            {
                return ExternalTurnSettlement::not_dispatched(fault);
            }
            if self.conflicting_callback.load(Ordering::SeqCst) {
                let mut other = reference.clone();
                other.session_id.push_str("-other");
                request.sink.register_provisional_remote(other);
                request.sink.register_provisional_remote(reference.clone());
            }
            if self.mismatched_reply.load(Ordering::SeqCst) {
                reference.session_id.push_str("-other");
            }
            let result = self.run_script(request).await;
            let delivered = result.is_ok();
            ExternalTurnSettlement {
                result,
                delivery: if delivered {
                    RemoteDeliveryState::Delivered
                } else if self.recovery_scope().is_some() {
                    // The independently observed dispatch must win over this stale report.
                    RemoteDeliveryState::NotDispatched
                } else {
                    RemoteDeliveryState::UncertainOrInterrupted
                },
                continuity: if delivered
                    && matches!(self.resume_domain, ExternalResumeDomain::Unscoped)
                {
                    RemoteContinuityEvidence::Confirmed {
                        reference,
                        capability: self.capabilities().resume_capability,
                    }
                } else {
                    RemoteContinuityEvidence::None
                },
            }
        })
    }
}

impl ScriptedModel {
    async fn bind_remote(
        &self,
        request: &ExternalAgentTurnRequest,
        reference: &mut ExternalSessionRef,
    ) -> Result<(), Fault> {
        if matches!(request.history_mode, ExternalTurnHistoryMode::Resume { .. }) {
            if self.conflicting_callback.load(Ordering::SeqCst) {
                request.sink.begin_remote_creation().await?;
            }
            if self.mismatched_prepare.load(Ordering::SeqCst) {
                reference.session_id.push_str("-other");
                request.sink.persist_recovery(reference.clone()).await?;
            }
            return Ok(());
        }
        request.sink.begin_remote_creation().await?;
        let number = self.creations.fetch_add(1, Ordering::SeqCst) + 1;
        let reply = std::mem::take(&mut *self.creation_reply.lock().unwrap());
        if !matches!(reply, CreationReply::Created) {
            self.compact_entered.add_permits(1);
            self.compact_release.acquire().await.unwrap().forget();
        }
        match reply {
            CreationReply::Rejected => {
                request.sink.abort_remote_creation().await?;
                return Err(err(FaultKind::TurnModelRequestFailed, "new rejected"));
            }
            CreationReply::Disconnected => {
                return Err(err(FaultKind::TurnModelRequestFailed, "new reply lost"));
            }
            CreationReply::Crashed => panic!("driver crashed during new"),
            CreationReply::Created => {
                reference.session_id = format!("fixture-remote-{number}");
            }
        }
        request.sink.persist_recovery(reference.clone()).await
    }

    fn capabilities(&self) -> ExternalAgentCapabilities {
        ExternalAgentCapabilities {
            resume_capability: if self.extension_instance_id().is_some() {
                ExternalResumeCapability::ProcessLocal
            } else {
                ExternalResumeCapability::Durable
            },
            separate_session_prepare: true,
            compaction: true,
            ..Default::default()
        }
    }
    fn reference(&self, mode: &ExternalTurnHistoryMode) -> ExternalSessionRef {
        match mode {
            ExternalTurnHistoryMode::Resume { reference } => reference.clone(),
            ExternalTurnHistoryMode::Fresh
            | ExternalTurnHistoryMode::StructuredBootstrap { .. }
            | ExternalTurnHistoryMode::TextBootstrap { .. } => ExternalSessionRef {
                resume_domain: None,
                external_agent: self.source.clone(),
                session_id: "fixture-external-session".into(),
            },
        }
    }

    async fn run_script(&self, request: ExternalAgentTurnRequest) -> Result<(), Fault> {
        *self.last_prompt.lock().unwrap() = request.prompt_text;
        *self.last_dispatch.lock().unwrap() =
            Some((request.remote_generation, request.history_mode));
        let sink = request.sink;
        sink.mark_business_input_dispatched();
        if self.recovery_scope().is_some()
            || matches!(self.resume_domain, ExternalResumeDomain::Required(_))
        {
            self.external_turns.fetch_add(1, Ordering::SeqCst);
            sink.begin_model_step();
            sink.report_context_usage(1200, Some(8000));
            self.compact_entered.add_permits(1);
            let result = tokio::select! {
                _ = request.cancellation.cancelled() => Err(Fault::new(FaultKind::TurnModelRequestFailed, "fixture Turn interrupted")),
                permit = self.compact_release.acquire() => {
                    permit.unwrap().forget();
                    sink.commit_history_items(vec![reported_response(request.loop_id, 1200)])
                        .await?;
                    assert!(sink.try_complete_turn().await?.is_none());
                    Ok(())
                }
            };
            if self.fail_cleanup {
                let fault = Fault::new(FaultKind::HostLifecycleUnavailable, "unconfirmed exit");
                sink.record_unconfirmed_cleanup(fault.clone());
                return Err(fault);
            }
            return result;
        }
        sink.begin_model_step();
        match self.external_turns.fetch_add(1, Ordering::SeqCst) {
            0 => {}
            1 => {
                sink.report_external_title("Fixture External Title".into());
                sink.report_context_usage(278_862, Some(512_000));
            }
            2 => {
                sink.report_context_usage(90_000, Some(512_000));
                sink.report_external_compaction();
                self.compact_entered.add_permits(1);
                self.compact_release.acquire().await.unwrap().forget();
            }
            3 => {
                // The final report, including zero, wins at settlement.
                sink.report_context_usage(1, Some(512_000));
                sink.report_context_usage(0, Some(512_000));
            }
            _ => unreachable!("unexpected fixture Turn"),
        }
        sink.commit_history_items(vec![reported_response(request.loop_id, 1_820_000)])
            .await?;
        assert!(sink.try_complete_turn().await?.is_none());
        Ok(())
    }
}

fn other_driver() -> AgentSource {
    AgentSource::External("other".parse().unwrap())
}

struct Resources(Arc<ScriptedModel>);
impl ResourceResolver for Resources {
    fn external_recovery_scope(
        &self,
        config: &SessionConfig,
        _: &crate::ToolEnvironmentExclusions,
    ) -> Result<Option<String>, Fault> {
        Ok(if config.source == agy() {
            self.0.recovery_scope().map(str::to_owned)
        } else {
            None
        })
    }
    fn external_resume_binding(
        &self,
        _: &AgentSource,
    ) -> Option<(ExternalAgentCapabilities, Option<u64>)> {
        Some((self.0.capabilities(), self.0.extension_instance_id()))
    }
    fn external_resume_domain(&self, _: &AgentSource) -> ExternalResumeDomain {
        self.0.resume_domain.clone()
    }
    fn ensure_driver(&self, source: &AgentSource) -> Result<(), Fault> {
        if source.is_native()
            || *source == other_driver()
            || (*source == agy() && !self.0.driver_missing.load(Ordering::SeqCst))
        {
            Ok(())
        } else {
            Err(err(
                FaultKind::SessionResourceMissing,
                "missing fixture driver",
            ))
        }
    }
    fn close_external_session_generation(&self, _: &SessionId, _: u64) {
        self.0.closed.fetch_add(1, Ordering::SeqCst);
    }
    fn classify_config_change(
        &self,
        _: &SessionConfig,
        new: &SessionConfig,
    ) -> crate::extensions::ExternalConfigChangeEffect {
        use crate::extensions::ExternalConfigChangeEffect::*;
        if new.instructions == "reset remote" {
            InvalidateRemote
        } else {
            PreserveRemote
        }
    }
    fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
        Ok(())
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            Ok(BoundResources {
                replay_origin: None,
                execution: ExecutionConfig::new(
                    self.0.clone(),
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
    fn resolve_for_external_agent<'a>(
        &'a self,
        config: &'a SessionConfig,
        _: PreparedTurnBinding,
    ) -> ExternalAgentResourceFuture<'a> {
        Box::pin(async move {
            let runner = if config.source == other_driver() {
                scripted_model(other_driver(), ExternalResumeDomain::Unscoped, false)
            } else {
                self.0.clone()
            };
            Ok(Some(BoundExternalAgentResources {
                resume_domain: runner.resume_domain.clone(),
                capabilities: runner.capabilities(),
                tools: None,
                runner,
                options: ExecutionOptions::default(),
            }))
        })
    }
    fn prepare_external_compaction(
        &self,
        request: crate::ExternalAgentCompactionRequest,
    ) -> crate::ExternalCompactionPreparation<'_> {
        Box::pin(async move {
            self.validate(&request.config)?;
            let mut prepared = crate::PreparedExternalCompaction::new(request);
            prepared.recovery_scope = self.0.recovery_scope().map(str::to_owned);
            Ok(prepared)
        })
    }
    fn compact_external_session(
        self: Arc<Self>,
        prepared: crate::PreparedExternalCompaction,
    ) -> ExternalAgentCompactionFuture {
        let request = prepared.into_request();
        Box::pin(async move {
            self.0.compact_entered.add_permits(1);
            self.0.compact_release.acquire().await.unwrap().forget();
            let fail_mode = self.0.fail_compaction.swap(0, Ordering::SeqCst);
            if matches!(fail_mode, REAP_FAILURE | PANIC_AFTER_REAP_FAILURE) {
                let kind = if fail_mode == REAP_FAILURE {
                    FaultKind::SessionConfigInvalid
                } else {
                    FaultKind::HostLifecycleUnavailable
                };
                request.record_unconfirmed_cleanup(
                    Fault::new(kind, "extension process kill or reap failed")
                        .with_diagnostic_id(REAP_DIAGNOSTIC),
                );
                self.0.cleanup_reported.add_permits(1);
                if fail_mode == PANIC_AFTER_REAP_FAILURE {
                    panic!("scripted panic after reporting cleanup failure");
                }
            }
            if fail_mode > 0 {
                return Err(Fault::new(
                    FaultKind::SessionCompactionFailed,
                    "scripted external compaction failure",
                ));
            }
            // This boundary double reports an already committed checkpoint,
            // including when the caller requested cancellation meanwhile.
            Ok(ExternalAgentCompactionResult {
                outcome: if self.0.cancel_compaction.load(Ordering::SeqCst) {
                    CompactionOutcome::Cancelled {}
                } else {
                    CompactionOutcome::ExternalCompacted {
                        compaction: ExternalCompaction {
                            compaction_id: "confirmed-fixture-checkpoint".into(),
                            summary: Some("Confirmed external summary".into()),
                            context_tokens: None,
                        },
                    }
                },
                context: Some(ExternalContextSnapshot {
                    model: request.config.model,
                    external_session_id: request.external_session.session_id,
                    used_tokens: 200,
                    window_tokens: Some(4096),
                }),
                usage: None,
                usage_source: None,
            })
        })
    }
}
struct GatedJournal {
    inner: Arc<JournalHistory>,
    fail_next_load: AtomicBool,
    armed: AtomicBool,
    gated_once: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
    loads: AtomicUsize,
    appends: AtomicUsize,
}
impl HistoryBackend for GatedJournal {
    fn mode(&self) -> StorageMode {
        StorageMode::Persistent
    }
    fn load(&self) -> LoadFuture<'_> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        if self.fail_next_load.swap(false, Ordering::SeqCst) {
            return Box::pin(async {
                Err(Fault::new(
                    FaultKind::SessionHistoryLoadFailed,
                    "injected history load failure",
                ))
            });
        }
        self.inner.load()
    }
    fn append<'a>(&'a self, entries: Vec<crate::storage::HistoryRecord>) -> SaveFuture<'a> {
        self.appends.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if self.armed.load(Ordering::SeqCst) {
                if !self.gated_once.swap(true, Ordering::SeqCst) {
                    self.entered.add_permits(1);
                    self.release.acquire().await.unwrap().forget();
                }
                self.inner
                    .inject_next_append_fault(TestAppendFault::FullWrite);
            }
            self.inner.append(entries).await
        })
    }
    fn can_retry_append(&self) -> bool {
        self.inner.can_retry_append()
    }
    fn verify_and_reopen_for_retry(
        &self,
        confirmed_prefix: Vec<crate::storage::HistoryRecord>,
    ) -> SaveFuture<'_> {
        self.inner.verify_and_reopen_for_retry(confirmed_prefix)
    }
}
struct Fixture {
    _directory: tempfile::TempDir,
    connection: crate::ConnectionHandle,
    session: Arc<SessionController>,
    backend: Arc<GatedJournal>,
    model: Arc<ScriptedModel>,
    store: SessionStore,
}
fn fixture() -> Fixture {
    fixture_for(AgentSource::Native)
}

fn fixture_for(source: AgentSource) -> Fixture {
    scripted_fixture(source, ExternalResumeDomain::Unscoped, false)
}

fn scripted_fixture(
    source: AgentSource,
    resume_domain: ExternalResumeDomain,
    fail_cleanup: bool,
) -> Fixture {
    let directory = tempfile::tempdir().unwrap();
    let root = DataRoot::acquire(directory.path()).unwrap();
    let host_id = HostId::new().unwrap();
    let host = root.host(host_id.clone());
    host.save_host(&HostRecord::new(
        host_id.clone(),
        crate::HostConfig::default(),
        0,
    ))
    .unwrap();
    let incarnation = HostIncarnation::new().unwrap();
    let access = ConnectionRegistry::new(host_id.clone(), incarnation.clone());
    let connection = access.connect().unwrap();
    let agent_id = AgentId::new().unwrap();
    let agent = host.agent(agent_id.clone(), StorageMode::Persistent);
    let mut config = AgentConfig {
        source,
        ..AgentConfig::default()
    };
    config.session_defaults.model = "test/model".parse().unwrap();
    config.session_defaults.execution.compaction = CompactionSettings {
        enabled: false,
        trigger_percent: 50,
        target_percent: 20,
    };
    agent
        .save(&AgentRecord::new(
            agent_id.clone(),
            host_id.clone(),
            AgentData {
                configuration: crate::storage::AgentConfiguration::Inline {
                    name: "gated save fixture".into(),
                    config: config.clone(),
                },
                mode: StorageMode::Persistent,
                config_revision: 0,
            },
        ))
        .unwrap();
    let id = SessionId::new().unwrap();
    let store = host.session(id.clone(), StorageMode::Persistent);
    let record = SessionRecord::new(
        id,
        agent_id,
        SessionData {
            tree_parent: None,
            forked_from: None,
            inherited_history_len: 0,
            created_at: minicore_host_protocol::Timestamp::now(),
            last_activity_at: minicore_host_protocol::Timestamp::now(),
            title: None,
            first_user_preview: None,
            last_outcome: None,
            mode: StorageMode::Persistent,
            agent_config_revision: 0,
            config_revision: 0,
            prompt_inheritance: Default::default(),
            effective_config: SessionConfig::from_agent(&config, &SessionOverrides::default())
                .unwrap(),
            parent: None,
            delegation_root: None,
            closed: None,
            binding_revision: 0,
            legacy_origin: None,
            external_continuity: ExternalContinuity::None {},
            external_context: None,
        },
    );
    store.create(&record).unwrap();
    let model = scripted_model(agy(), resume_domain, fail_cleanup);
    let backend = Arc::new(GatedJournal {
        inner: Arc::new(JournalHistory::new(store.clone())),
        fail_next_load: AtomicBool::new(false),
        armed: AtomicBool::new(false),
        gated_once: AtomicBool::new(false),
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
        loads: AtomicUsize::new(0),
        appends: AtomicUsize::new(0),
    });
    let mut session = SessionController::from_record(
        record,
        store.clone(),
        host_id,
        incarnation,
        access,
        Arc::new(Resources(model.clone())),
        Arc::new(AtomicBool::new(true)),
        0,
        false, // This fixture has just created the durable record.
    );
    // Fixture construction only, before publication and before any execution.
    Arc::get_mut(&mut session).unwrap().backend = backend.clone();
    session.publish_initial();
    Fixture {
        _directory: directory,
        connection,
        session,
        backend,
        model,
        store,
    }
}

fn scripted_model(
    source: AgentSource,
    resume_domain: ExternalResumeDomain,
    fail_cleanup: bool,
) -> Arc<ScriptedModel> {
    Arc::new(ScriptedModel {
        source,
        resume_domain,
        fail_cleanup,
        descriptor: ModelDescriptor::new(
            "test/model".parse().unwrap(),
            4096,
            BTreeSet::from([RuntimeReasoning::Auto]),
            true,
        )
        .unwrap(),
        ordinary: AtomicUsize::new(0),
        utility: AtomicUsize::new(0),
        external_turns: AtomicUsize::new(0),
        recovery_scope: Mutex::new(None),
        creation_reply: Mutex::default(),
        creations: AtomicUsize::new(0),
        missing_resume: AtomicBool::new(false),
        instance: Mutex::new(None),
        mismatched_prepare: AtomicBool::new(false),
        conflicting_callback: AtomicBool::new(false),
        mismatched_reply: AtomicBool::new(false),
        last_dispatch: Mutex::new(None),
        last_prompt: Mutex::new(String::new()),
        driver_missing: AtomicBool::new(false),
        closed: AtomicUsize::new(0),
        cancel_compaction: AtomicBool::new(false),
        fail_compaction: AtomicUsize::new(0),
        cleanup_reported: Semaphore::new(0),
        compact_entered: Semaphore::new(0),
        compact_release: Semaphore::new(0),
    })
}

fn send(fixture: &Fixture) {
    send_text(
        &fixture.session,
        &fixture.connection.caller(),
        "ordinary task details ".repeat(100),
    );
}

fn send_text(session: &Arc<SessionController>, caller: &CallerContext, text: String) {
    session
        .send(
            caller,
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text,
                in_reply_to: None,
            },
        )
        .unwrap();
}
async fn read(fixture: &Fixture) -> SessionContextSnapshot {
    fixture
        .session
        .context(&fixture.connection.caller())
        .await
        .unwrap()
}
async fn until(
    fixture: &Fixture,
    condition: impl Fn(&SessionContextSnapshot) -> bool,
) -> SessionContextSnapshot {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = read(fixture).await;
            if condition(&snapshot) {
                return snapshot;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}
async fn gate(fixture: &Fixture) {
    tokio::time::timeout(Duration::from_secs(5), fixture.backend.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
}

#[tokio::test]
async fn failed_turn_save_sets_block_reason_and_resume_reloads_validated_history() {
    let fixture = fixture();
    send(&fixture);
    until(&fixture, |context| {
        context.data.active_turn.is_none()
            && context
                .data
                .history
                .as_ref()
                .is_some_and(|h| h.raw_items == 2)
    })
    .await;
    // Wait for Turn 1's asynchronous flushes to commit on disk.
    tokio::time::timeout(
        Duration::from_secs(5),
        fixture.session.wait_quiescent_owned(),
    )
    .await
    .unwrap();
    assert!(fixture.backend.appends.load(Ordering::SeqCst) >= 2);
    let turn1_bytes =
        read_history_bytes(fixture.store.canonical_path().join("history.jsonl")).unwrap();
    assert!(!turn1_bytes.is_empty());

    fixture.backend.armed.store(true, Ordering::SeqCst);
    send(&fixture);
    gate(&fixture).await;
    let pending = read(&fixture).await;
    assert!(pending.data.block_reason.is_none());
    assert!(pending.data.history.as_ref().unwrap().raw_items >= 3);
    fixture.backend.release.add_permits(1);
    let failed = until(&fixture, |context| {
        context.data.active_turn.is_none() && context.data.block_reason.is_some()
    })
    .await;
    assert_eq!(
        failed.data.block_reason.unwrap().kind(),
        Some(FaultKind::SessionHistoryWriteFailed)
    );
    let bytes = read_history_bytes(fixture.store.canonical_path().join("history.jsonl")).unwrap();
    assert_eq!(bytes, turn1_bytes);
    assert_eq!(fixture.backend.loads.load(Ordering::SeqCst), 1);
    fixture.backend.armed.store(false, Ordering::SeqCst);
    fixture
        .session
        .resume(&fixture.connection.caller())
        .unwrap();
    let settled = until(&fixture, |context| {
        context.data.active_turn.is_none() && context.data.block_reason.is_none()
    })
    .await;
    assert_eq!(settled.data.history.as_ref().unwrap().raw_items, 4);
    assert_eq!(fixture.backend.loads.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.model.ordinary.load(Ordering::SeqCst), 2);
    let after_bytes =
        read_history_bytes(fixture.store.canonical_path().join("history.jsonl")).unwrap();
    assert!(after_bytes.len() > turn1_bytes.len());
}

#[tokio::test]
async fn compaction_candidate_is_not_a_committed_projection_during_pending_or_failed_save() {
    let fixture = fixture();
    for count in 1..=3 {
        send(&fixture);
        until(&fixture, |context| {
            context.data.active_turn.is_none()
                && context
                    .data
                    .history
                    .as_ref()
                    .is_some_and(|history| history.raw_items == count * 2)
        })
        .await;
    }
    fixture.session.pause(&fixture.connection.caller()).unwrap();
    fixture.backend.armed.store(true, Ordering::SeqCst);
    fixture
        .session
        .compact(
            &fixture.connection.caller(),
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: (&fixture.session.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    gate(&fixture).await;
    let pending = read(&fixture).await;
    assert_eq!(pending.data.history.as_ref().unwrap().raw_items, 6);
    assert!(pending.data.history.as_ref().unwrap().projection.is_none());
    assert!(pending.data.block_reason.is_none());
    assert!(matches!(
        pending.data.compaction.unwrap().state,
        CompactionState::Committing { .. }
    ));
    fixture.backend.release.add_permits(1);
    let failed = until(&fixture, |context| {
        context.data.active_turn.is_none() && context.data.block_reason.is_some()
    })
    .await;
    assert!(failed.data.history.as_ref().unwrap().projection.is_none());
    assert!(matches!(
        failed.data.compaction.unwrap().state,
        CompactionState::Finished {
            result: CompactionOutcome::Failed { .. }
        }
    ));
    let utilities = fixture.model.utility.load(Ordering::SeqCst);
    for _ in 0..10 {
        assert!(
            read(&fixture)
                .await
                .data
                .history
                .as_ref()
                .unwrap()
                .projection
                .is_none()
        );
    }
    fixture.backend.armed.store(false, Ordering::SeqCst);
    fixture
        .session
        .resume(&fixture.connection.caller())
        .unwrap();
    let resumed = until(&fixture, |context| context.data.block_reason.is_none()).await;
    assert_eq!(resumed.data.history.as_ref().unwrap().raw_items, 6);
    assert!(resumed.data.history.as_ref().unwrap().projection.is_none());
    assert_eq!(fixture.model.utility.load(Ordering::SeqCst), utilities);
    assert_eq!(fixture.model.ordinary.load(Ordering::SeqCst), 3);

    fixture
        .session
        .compact(
            &fixture.connection.caller(),
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: (&fixture.session.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    let committed = until(&fixture, |context| {
        context.data.history.as_ref().unwrap().projection.is_some()
            && context.data.block_reason.is_none()
    })
    .await;
    assert_eq!(committed.data.history.as_ref().unwrap().raw_items, 6);
    assert!(
        committed
            .data
            .history
            .as_ref()
            .unwrap()
            .projection
            .as_ref()
            .unwrap()
            .summary
            .content
            .as_str()
            .contains("Committed scripted summary")
    );
    assert_eq!(
        committed
            .data
            .history
            .as_ref()
            .unwrap()
            .latest_response
            .as_ref()
            .unwrap()
            .usage
            .input_tokens(),
        Some(44)
    );
    assert_eq!(fixture.model.utility.load(Ordering::SeqCst), utilities + 1);
    assert_eq!(fixture.model.ordinary.load(Ordering::SeqCst), 3);
}

#[test]
fn compacted_native_suffix_is_not_current_occupancy_until_a_new_request() {
    let fixture = fixture();
    let state = fixture.session.state.lock().unwrap();
    let summary = minicore_host_runtime::SummaryHistory {
        content: Text::new("summary of the covered prefix"),
    };
    let mut raw = vec![
        HistoryItem::Summary(summary.clone()),
        reported_response(LoopId::new().unwrap(), 400),
    ];
    let history = context_history(2, &raw, &AgentSource::Native, "test/model", None);
    let occupancy = context_occupancy(&state, None, "test/model", Some(&history));
    assert_eq!(occupancy.source, ContextOccupancySource::LastRequest);
    assert_eq!(occupancy.used_tokens, Some(400));

    let projection = ProjectionAtSource {
        marker: crate::storage::CompactionProjection::new(2, 1, summary),
        source_items: 2,
    };
    let history = context_history(
        3,
        &raw,
        &AgentSource::Native,
        "test/model",
        Some(&projection),
    );
    let latest = history.latest_response.as_ref().unwrap();
    assert!(!latest.covered_by_compaction);
    assert!(!latest.valid_for_current_context);
    let occupancy = context_occupancy(&state, None, "test/model", Some(&history));
    assert_eq!(occupancy.source, ContextOccupancySource::Unknown);
    assert_eq!(occupancy.used_tokens, None);

    raw.push(reported_response(LoopId::new().unwrap(), 250));
    let history = context_history(
        4,
        &raw,
        &AgentSource::Native,
        "test/model",
        Some(&projection),
    );
    assert!(
        history
            .latest_response
            .as_ref()
            .unwrap()
            .valid_for_current_context
    );
    let occupancy = context_occupancy(&state, None, "test/model", Some(&history));
    assert_eq!(occupancy.source, ContextOccupancySource::LastRequest);
    assert_eq!(occupancy.used_tokens, Some(250));
}

fn last_delivery(f: &Fixture) -> RemoteDeliveryState {
    let state = f.session.lock();
    let records = state.transcript.records.as_ref().unwrap();
    let HistoryEntry::TurnFinished {
        remote_delivery, ..
    } = &records.last().unwrap().entry
    else {
        panic!("expected terminal record");
    };
    remote_delivery.unwrap()
}

async fn close_session(session: Arc<SessionController>, backend: Arc<GatedJournal>) {
    drop(backend);
    session.begin_host_shutdown_owned(true);
    tokio::time::timeout(Duration::from_secs(5), session.wait_quiescent_owned())
        .await
        .unwrap();
    session.release_host_resources_owned().await.unwrap();
}

async fn reopen_host(
    f: Fixture,
    before_open: impl FnOnce(&SessionStore),
) -> (tempfile::TempDir, Arc<crate::Host>) {
    close_session(f.session, f.backend).await;
    before_open(&f.store);
    drop(f.store);
    let host = crate::Host::open_persistent(
        f._directory.path(),
        HostSettings {
            name: "reopened".into(),
        },
        Arc::new(Resources(f.model)),
    )
    .await
    .unwrap();
    (f._directory, host)
}

async fn reopen_session(
    session: Arc<SessionController>,
    backend: Arc<GatedJournal>,
    store: &SessionStore,
) -> Arc<SessionController> {
    let host_id = session.host_id.clone();
    let incarnation = session.incarnation.clone();
    let access = session.access.clone();
    let resources = session.resources_owned().unwrap();
    close_session(session, backend).await;
    SessionController::from_record(
        store.load().unwrap(),
        store.clone(),
        host_id,
        incarnation,
        access,
        resources,
        Arc::new(AtomicBool::new(true)),
        0,
        true,
    )
}

fn assert_resumed(model: &ScriptedModel, reference: &ExternalSessionRef) {
    assert_eq!(
        model.last_dispatch.lock().unwrap().as_ref().unwrap().1,
        ExternalTurnHistoryMode::Resume {
            reference: reference.clone()
        }
    );
}

#[tokio::test]
async fn only_explicit_rejection_allows_another_creation_hot_and_after_reopen() {
    for reply in [
        CreationReply::Rejected,
        CreationReply::Disconnected,
        CreationReply::Crashed,
    ] {
        let rejected = matches!(reply, CreationReply::Rejected);
        for cold in [false, true] {
            let f = fixture_for(agy());
            *f.model.recovery_scope.lock().unwrap() = Some("profile-a");
            *f.model.creation_reply.lock().unwrap() = reply;
            send(&f);
            tokio::time::timeout(Duration::from_secs(5), f.model.compact_entered.acquire())
                .await
                .unwrap()
                .unwrap()
                .forget();
            let creating = f.store.load().unwrap().external_creation.unwrap();
            assert_eq!(creating.source, agy());
            assert_eq!(creating.scope, "profile-a");
            assert_eq!(
                creating.turn_id,
                read(&f).await.data.active_turn.unwrap().turn_id
            );
            f.model.compact_release.add_permits(2);
            f.session.wait_quiescent_owned().await;
            let saved = f.store.load().unwrap();
            assert_eq!(saved.external_creation, (!rejected).then_some(creating));
            assert!(saved.external_recovery.is_none());
            let delivery = if matches!(reply, CreationReply::Crashed) {
                RemoteDeliveryState::UncertainOrInterrupted
            } else {
                RemoteDeliveryState::NotDispatched
            };
            assert_eq!(last_delivery(&f), delivery);
            if !rejected {
                assert_reset_blocked(&f).await;
            }
            assert_eq!(f.model.creations.load(Ordering::SeqCst), 1);
            assert_eq!(f.model.external_turns.load(Ordering::SeqCst), 0);
            let session = if cold {
                reopen_session(f.session, f.backend, &f.store).await
            } else {
                f.session
            };
            send_text(&session, &f.connection.caller(), "retry".into());
            session.wait_quiescent_owned().await;
            if rejected {
                assert_eq!(f.model.creations.load(Ordering::SeqCst), 2);
                assert_eq!(f.model.external_turns.load(Ordering::SeqCst), 1);
                assert!(matches!(
                    f.store.load().unwrap().data.external_continuity,
                    ExternalContinuity::Confirmed { reference, .. } if reference.session_id == "fixture-remote-2"
                ));
            } else {
                assert_eq!(
                    session.lock().runner.last_outcome,
                    Some(TurnOutcome::Failed)
                );
                assert_eq!(f.model.creations.load(Ordering::SeqCst), 1);
                assert_eq!(f.model.external_turns.load(Ordering::SeqCst), 0);
                assert_eq!(
                    f.store.load().unwrap().external_creation,
                    saved.external_creation
                );
            }
        }
    }
}

async fn interrupted_session(previous_turn: bool) -> (Fixture, ExternalSessionRef) {
    let f = fixture_for(agy());
    *f.model.recovery_scope.lock().unwrap() = Some("profile-a");
    if previous_turn {
        f.model.compact_release.add_permits(1);
        send(&f);
        f.session.wait_quiescent_owned().await;
        f.model.compact_entered.try_acquire().unwrap().forget();
        assert!(matches!(
            f.store.load().unwrap().data.external_continuity,
            ExternalContinuity::Confirmed { .. }
        ));
    }
    send(&f);
    tokio::time::timeout(Duration::from_secs(5), f.model.compact_entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let saved = f.store.load().unwrap();
    assert_eq!(saved.data.external_continuity, ExternalContinuity::None {});
    assert!(saved.data.external_context.is_none());
    assert!(saved.external_creation.is_none());
    let reference = saved.external_recovery.unwrap().reference;
    assert_eq!(reference.session_id, "fixture-remote-1");
    let caller = f.connection.caller();
    let id = read(&f).await.data.active_turn.unwrap().turn_id;
    f.session
        .cancel(
            &caller,
            Some(&id),
            true,
            None,
            BindingExpectation::Current {},
        )
        .unwrap();
    f.session.wait_quiescent_owned().await;
    assert_eq!(
        last_delivery(&f),
        RemoteDeliveryState::UncertainOrInterrupted
    );
    assert_eq!(f.model.closed.load(Ordering::SeqCst), 1);
    (f, reference)
}

#[tokio::test]
async fn interrupted_same_session_resumes_only_new_input_hot_and_after_reopen() {
    for cold in [false, true] {
        let (f, reference) = interrupted_session(!cold).await;
        let session = if cold {
            reopen_session(f.session, f.backend, &f.store).await
        } else {
            f.session
        };
        let model = f.model;
        let before = model.external_turns.load(Ordering::SeqCst);
        model.compact_release.add_permits(1);
        send_text(&session, &f.connection.caller(), "continue".into());
        session.wait_quiescent_owned().await;
        assert_eq!(model.external_turns.load(Ordering::SeqCst), before + 1);
        assert_eq!(*model.last_prompt.lock().unwrap(), "continue");
        assert_resumed(&model, &reference);
        assert_eq!(model.creations.load(Ordering::SeqCst), 1);
        assert!(matches!(
            f.store.load().unwrap().data.external_continuity,
            ExternalContinuity::Confirmed {
                reference: resumed,
                coverage: ExternalHistoryCoverage::Unknown {},
                ..
            } if resumed == reference
        ));
    }
}

#[tokio::test]
async fn cold_host_resumes_legacy_ids_but_never_recreates_a_lost_remote() {
    for (lost, unscoped) in [(false, true), (false, false), (true, false)] {
        let (f, reference) = interrupted_session(false).await;
        let id = f.session.id.clone();
        let model = f.model.clone();
        let (_directory, host) = reopen_host(f, |store| {
            // Exercise the strict metadata reader with the actual previous on-disk shapes.
            let path = store.canonical_path().join("session.json");
            let mut raw: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            if unscoped {
                // The 0.25 metadata reader preserves the ID without a profile.
                raw["external_recovery"]["scope"] = "".into();
            } else if lost {
                raw.as_object_mut()
                    .unwrap()
                    .remove("external_recovery")
                    .unwrap();
            } else {
                raw["external_recovery"]["binding_revision"] = 0.into();
                raw["external_recovery"]["route_generation"] = 0.into();
            }
            std::fs::write(path, serde_json::to_vec(&raw).unwrap()).unwrap();
        })
        .await;
        let connection = host.connect().unwrap();
        let session = host.lookup_session(&id).unwrap();
        model.compact_release.add_permits(1);
        send_text(&session, &connection.caller(), "continue".into());
        session.wait_quiescent_owned().await;
        assert_eq!(model.creations.load(Ordering::SeqCst), 1);
        let turn = session.turns(&connection.caller()).unwrap().pop().unwrap();
        if lost {
            assert_eq!(turn.outcome, Some(TurnOutcome::Failed));
            assert_eq!(
                turn.fault.unwrap().kind(),
                Some(FaultKind::SessionConfigConflict)
            );
            assert_eq!(model.external_turns.load(Ordering::SeqCst), 1);
        } else {
            assert_eq!(turn.outcome, Some(TurnOutcome::Completed));
            assert_resumed(&model, &reference);
            assert_eq!(*model.last_prompt.lock().unwrap(), "continue");
            assert_eq!(
                session.lock().external.recovery.as_ref().unwrap().scope,
                "profile-a"
            );
        }
    }
}

#[tokio::test]
async fn failed_same_session_resume_preserves_id_and_rejects_reset() {
    let f = fixture_for(agy());
    *f.model.recovery_scope.lock().unwrap() = Some("profile-a");
    f.model.compact_release.add_permits(4);
    send(&f);
    f.session.wait_quiescent_owned().await;
    let original = f.store.load().unwrap();
    assert!(matches!(
        original.data.external_continuity,
        ExternalContinuity::Confirmed { .. }
    ));
    let recovery = original.external_recovery.unwrap();
    assert_eq!(recovery.scope, "profile-a");
    for (missing, conflict) in [(true, false), (false, true), (false, false)] {
        f.model.missing_resume.store(missing, Ordering::SeqCst);
        f.model
            .conflicting_callback
            .store(conflict, Ordering::SeqCst);
        f.model
            .mismatched_prepare
            .store(!missing && !conflict, Ordering::SeqCst);
        send(&f);
        f.session.wait_quiescent_owned().await;
        assert_eq!(f.model.external_turns.load(Ordering::SeqCst), 1);
        assert_eq!(
            f.session.lock().runner.last_outcome,
            Some(TurnOutcome::Failed)
        );
        let saved = f.store.load().unwrap();
        assert_eq!(saved.external_recovery.as_ref(), Some(&recovery));
        assert_eq!(
            saved.data.external_continuity,
            original.data.external_continuity
        );
        assert_eq!(saved.data.external_context, original.data.external_context);
        assert_eq!(last_delivery(&f), RemoteDeliveryState::NotDispatched);
    }
    assert_reset_blocked(&f).await;
    let saved = f.store.load().unwrap();
    assert_eq!(saved.external_recovery.as_ref(), Some(&recovery));
    assert_eq!(
        saved.data.external_continuity,
        original.data.external_continuity
    );
    f.model.mismatched_prepare.store(false, Ordering::SeqCst);
    send(&f);
    f.session.wait_quiescent_owned().await;
    assert_resumed(&f.model, &recovery.reference);
    assert_eq!(f.model.creations.load(Ordering::SeqCst), 1);
}

fn reset_request(id: &SessionId, expected_config_revision: ConfigRevision) -> SessionUpdateRequest {
    SessionUpdateRequest {
        binding: BindingExpectation::Current {},
        operation_id: OperationId::new().unwrap(),
        target: id.into(),
        expected_config_revision,
        changes: SessionUpdateChanges {
            reset_remote: true,
            ..Default::default()
        },
    }
}

async fn assert_reset_blocked(f: &Fixture) {
    let reset = f
        .session
        .update_control(&f.connection.caller(), reset_request(&f.session.id, 0))
        .await;
    assert_eq!(
        reset.unwrap_err().kind(),
        Some(FaultKind::SessionConfigInvalid)
    );
    assert_eq!(f.store.load().unwrap().data.config_revision, 0);
}

#[tokio::test]
async fn enabling_scope_protects_existing_confirmed_id_before_first_resume() {
    let f = external_fixture_with_occupancy().await;
    let original = f.store.load().unwrap();
    assert!(original.external_recovery.is_none());
    let ExternalContinuity::Confirmed { reference, .. } = original.data.external_continuity else {
        panic!("expected a pre-scope checkpoint");
    };
    *f.model.recovery_scope.lock().unwrap() = Some("profile-a");
    assert_reset_blocked(&f).await;
    f.model.compact_release.add_permits(1);
    send(&f);
    f.session.wait_quiescent_owned().await;
    assert_resumed(&f.model, &reference);
    assert_eq!(f.model.creations.load(Ordering::SeqCst), 0);
    assert_eq!(
        f.store.load().unwrap().external_recovery.unwrap().reference,
        reference
    );
}

async fn rebind(
    host: &Arc<crate::Host>,
    caller: &CallerContext,
    target: &SessionTarget,
    target_agent_id: AgentId,
) {
    let preview = host
        .session_rebind_preview(
            caller,
            SessionRebindPreviewRequest {
                target: target.clone(),
                target_agent_id,
                overrides: Default::default(),
            },
        )
        .await
        .unwrap();
    host.session_rebind(
        caller,
        SessionRebindRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
            target_agent_id: preview.target_agent_id,
            binding: BindingExpectation::Revision {
                binding_revision: preview.binding_revision,
            },
            expected_host_incarnation: preview.host_incarnation,
            expected_host_config_revision: preview.host_config_revision,
            expected_session_config_revision: preview.session_config_revision,
            expected_target_agent_config_revision: preview.target_agent_config_revision,
            expected_route_generation: preview.route_generation,
            expected_history_position: preview.history_position,
            overrides: preview.overrides,
        },
    )
    .await
    .unwrap();
}

async fn completed_turn(host: &crate::Host, caller: &CallerContext, target: &SessionTarget) {
    host.send(
        caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: "continue".into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
    let session = host.lookup_session(&target.session_id).unwrap();
    session.wait_quiescent_owned().await;
    assert_eq!(
        session.lock().runner.last_outcome,
        Some(TurnOutcome::Completed)
    );
}

#[tokio::test]
async fn scoped_remote_follows_host_session_across_rebind_but_not_fork_or_duplicate() {
    let directory = tempfile::tempdir().unwrap();
    let model = scripted_model(agy(), ExternalResumeDomain::Unscoped, false);
    *model.recovery_scope.lock().unwrap() = Some("profile-a");
    model.compact_release.add_permits(Semaphore::MAX_PERMITS);
    let host = crate::Host::open_persistent(
        directory.path(),
        HostSettings {
            name: "recovery".into(),
        },
        Arc::new(Resources(model.clone())),
    )
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let create = |name: &str, source| {
        let mut config = AgentConfig {
            source,
            ..Default::default()
        };
        config.session_defaults.model = "test/model".parse().unwrap();
        config.session_defaults.execution.compaction.enabled = false;
        host.create_agent_async(
            &caller,
            AgentCreate {
                name: name.into(),
                mode: StorageMode::Persistent,
                config,
                operation_id: OperationId::new().unwrap(),
                initial_message: None,
            },
        )
    };
    let a = create("first", agy()).await.unwrap();
    let b = create("second", agy()).await.unwrap();
    let native = create("native", AgentSource::Native).await.unwrap();
    let other = create("other", other_driver()).await.unwrap();
    let target = SessionTarget::from(a.session_id.unwrap());
    let load = |target: &SessionTarget| -> SessionRecord {
        let session = host.lookup_session(&target.session_id).unwrap();
        session.store_owned().unwrap().load().unwrap()
    };
    completed_turn(&host, &caller, &target).await;
    let original = load(&target).external_recovery.unwrap();
    for agent_id in [b.agent_id, native.agent_id, other.agent_id, a.agent_id] {
        rebind(&host, &caller, &target, agent_id.unwrap()).await;
        completed_turn(&host, &caller, &target).await;
        let saved = load(&target);
        assert_eq!(saved.external_recovery.as_ref(), Some(&original));
        if saved.data.effective_config.source == agy() {
            assert_resumed(&model, &original.reference);
        } else if saved.data.effective_config.source.is_native() {
            assert_eq!(model.ordinary.load(Ordering::SeqCst), 1);
        } else {
            assert!(
                matches!(saved.data.external_continuity, ExternalContinuity::Confirmed { reference, .. } if reference.external_agent == other_driver())
            );
            host.session_update(
                &caller,
                reset_request(&target.session_id, saved.data.config_revision),
            )
            .await
            .unwrap();
            let reset = load(&target);
            assert_eq!(reset.data.external_continuity, ExternalContinuity::None {});
            assert_eq!(reset.external_recovery.as_ref(), Some(&original));
        }
    }
    assert_eq!(model.creations.load(Ordering::SeqCst), 1);
    let tree = async || {
        host.session_tree(&caller, &target, Default::default())
            .await
            .unwrap()
            .data
    };
    let before = tree().await;
    assert!(before.selected.is_some());
    for reset_remote in [false, true] {
        let result = host
            .session_tree_select(
                &caller,
                &target,
                SessionTreeSelectRequest {
                    binding: BindingExpectation::Current {},
                    reset_remote,
                    turn_id: None,
                    edit_prompt: false,
                },
            )
            .await;
        assert_eq!(
            result.unwrap_err().kind(),
            Some(FaultKind::SessionTreeUnsupported)
        );
        assert_eq!(tree().await, before);
        assert_eq!(load(&target).external_recovery.as_ref(), Some(&original));
    }
    let mut ids = BTreeSet::from([original.reference.session_id.clone()]);
    for placement in [SessionForkPlacement::Child, SessionForkPlacement::Sibling] {
        let copy = host
            .session_fork(
                &caller,
                &target,
                SessionForkRequest {
                    binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                    turn_id: before.selected.clone(),
                    placement,
                },
            )
            .await
            .unwrap()
            .data;
        let copy = SessionTarget::from(copy);
        assert_ne!(copy.session_id, target.session_id);
        let saved = load(&copy);
        assert!(saved.data.inherited_history_len > 0);
        assert!(saved.external_recovery.is_none());
        assert!(saved.external_creation.is_none());
        assert_eq!(saved.data.external_continuity, ExternalContinuity::None {});
        completed_turn(&host, &caller, &copy).await;
        let reference = load(&copy).external_recovery.unwrap().reference;
        assert!(ids.insert(reference.session_id.clone()));
        completed_turn(&host, &caller, &copy).await;
        assert_resumed(&model, &reference);
    }
    completed_turn(&host, &caller, &target).await;
    assert_resumed(&model, &original.reference);
    assert_eq!(model.creations.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn remote_identity_conflicts_cannot_confirm_even_after_coordinator_completion() {
    for callback in [false, true] {
        let f = fixture_for(agy());
        f.model
            .conflicting_callback
            .store(callback, Ordering::SeqCst);
        f.model.mismatched_reply.store(!callback, Ordering::SeqCst);
        send(&f);
        f.session.wait_quiescent_owned().await;
        assert_eq!(
            f.session.lock().runner.last_outcome,
            Some(TurnOutcome::Completed)
        );
        assert!(matches!(
            f.session.lock().external.current(),
            ExternalContinuity::None {}
        ));
        assert!(matches!(
            f.store.load().unwrap().data.external_continuity,
            ExternalContinuity::None {}
        ));
        assert_eq!(f.model.closed.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn resume_prepare_identity_mismatch_closes_generation_before_business_dispatch() {
    let f = fixture_for(agy());
    send(&f);
    f.session.wait_quiescent_owned().await;
    assert!(matches!(
        f.session.lock().external.current(),
        ExternalContinuity::Confirmed { .. }
    ));
    f.model.mismatched_prepare.store(true, Ordering::SeqCst);
    send(&f);
    f.session.wait_quiescent_owned().await;
    assert_eq!(f.model.external_turns.load(Ordering::SeqCst), 1);
    assert_eq!(
        f.session.lock().runner.last_outcome,
        Some(TurnOutcome::Failed)
    );
    assert!(matches!(
        f.store.load().unwrap().data.external_continuity,
        ExternalContinuity::None {}
    ));
    assert_eq!(f.model.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn process_local_context_and_compaction_reject_replacement_before_next_turn() {
    let f = fixture_for(agy());
    *f.model.instance.lock().unwrap() = Some(41);
    for _ in 0..2 {
        send(&f);
        f.session.wait_quiescent_owned().await;
    }
    let occupancy = read(&f).await.data.occupancy.unwrap();
    assert_eq!(occupancy.source, ContextOccupancySource::ExternalReported);
    assert_eq!(occupancy.used_tokens, Some(278_862));
    assert_eq!(
        ExternalCheckpoint::current(&f.session.lock()).instance,
        Some(41)
    );
    for instance in [Some(42), None] {
        *f.model.instance.lock().unwrap() = instance;
        assert!(read(&f).await.data.occupancy.is_none());
        let fault = f
            .session
            .compact(
                &f.connection.caller(),
                CompactRequest {
                    binding: BindingExpectation::Current {},
                    target: (&f.session.id).into(),
                    operation_id: OperationId::new().unwrap(),
                },
            )
            .unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::SessionConfigInvalid));
        assert!(f.session.lock().compactor.active.is_none());
        assert_eq!(f.model.compact_entered.available_permits(), 0);
    }
}

async fn external_fixture_with_occupancy() -> Fixture {
    let fixture = fixture_for(agy());
    for _ in 0..2 {
        send(&fixture);
        fixture.session.wait_quiescent_owned().await;
    }
    let saved = fixture.store.load().unwrap();
    assert!(matches!(
        saved.data.external_continuity,
        ExternalContinuity::Confirmed { .. }
    ));
    assert_eq!(saved.data.external_context.unwrap().used_tokens, 278_862);
    fixture
}

fn request_external_compaction(fixture: &Fixture) {
    fixture
        .session
        .compact(
            &fixture.connection.caller(),
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: (&fixture.session.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
}

#[tokio::test]
async fn changed_or_missing_scope_blocks_resume_and_compaction() {
    let f = fixture_for(agy());
    *f.model.recovery_scope.lock().unwrap() = Some("profile-a");
    f.model.compact_release.add_permits(5);
    send(&f);
    f.session.wait_quiescent_owned().await;
    let original = f.store.load().unwrap();
    f.model.compact_entered.try_acquire().unwrap().forget();
    for scope in [Some("profile-b"), None] {
        *f.model.recovery_scope.lock().unwrap() = scope;
        request_external_compaction(&f);
        f.session.wait_quiescent_owned().await;
        assert_eq!(f.model.compact_entered.available_permits(), 0);
        send(&f);
        f.session.wait_quiescent_owned().await;
        assert_eq!(f.model.external_turns.load(Ordering::SeqCst), 1);
        assert_eq!(last_delivery(&f), RemoteDeliveryState::NotDispatched);
        let saved = f.store.load().unwrap();
        assert_eq!(saved.external_recovery, original.external_recovery);
        assert_eq!(
            saved.data.external_continuity,
            original.data.external_continuity
        );
    }
    *f.model.recovery_scope.lock().unwrap() = Some("profile-a");
    send(&f);
    f.session.wait_quiescent_owned().await;
    assert_resumed(&f.model, &original.external_recovery.unwrap().reference);
    assert_eq!(f.model.creations.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn failed_same_session_compaction_keeps_only_recovery_identity() {
    for legacy in [false, true] {
        let f = external_fixture_with_occupancy().await;
        assert!(f.store.load().unwrap().external_recovery.is_none());
        *f.model.recovery_scope.lock().unwrap() = Some("profile-a");
        f.model.compact_release.add_permits(3);
        if !legacy {
            send(&f);
            f.session.wait_quiescent_owned().await;
        }
        let original = f.store.load().unwrap();
        assert_eq!(original.external_recovery.is_none(), legacy);
        let ExternalContinuity::Confirmed { reference, .. } = original.data.external_continuity
        else {
            panic!("expected confirmed checkpoint");
        };
        let before = f.model.external_turns.load(Ordering::SeqCst);
        f.model.fail_compaction.store(1, Ordering::SeqCst);
        request_external_compaction(&f);
        f.session.wait_quiescent_owned().await;
        let saved = f.store.load().unwrap();
        let recovery = saved.external_recovery.as_ref().unwrap();
        assert_eq!(recovery.scope, "profile-a");
        assert_eq!(recovery.reference, reference);
        assert_eq!(saved.data.external_continuity, ExternalContinuity::None {});
        assert!(saved.data.external_context.is_none());
        assert_eq!(f.session.lock().external.recovery, saved.external_recovery);
        f.model.missing_resume.store(true, Ordering::SeqCst);
        send(&f);
        f.session.wait_quiescent_owned().await;
        assert_eq!(last_delivery(&f), RemoteDeliveryState::NotDispatched);
        assert_eq!(f.model.external_turns.load(Ordering::SeqCst), before);
        let after = f.store.load().unwrap();
        assert_eq!(after.external_recovery, saved.external_recovery);
        assert_eq!(after.data.external_continuity, ExternalContinuity::None {});
    }
}

#[tokio::test]
async fn cancelled_external_compaction_cannot_restore_reported_occupancy() {
    let fixture = external_fixture_with_occupancy().await;
    fixture
        .model
        .cancel_compaction
        .store(true, Ordering::SeqCst);
    fixture.model.compact_release.add_permits(1);
    request_external_compaction(&fixture);
    fixture.session.wait_quiescent_owned().await;
    assert!(matches!(
        read(&fixture).await.data.compaction.unwrap().state,
        CompactionState::Finished {
            result: CompactionOutcome::Cancelled {}
        }
    ));
    assert!(fixture.session.lock().external.context.is_none());
    let saved = fixture.store.load().unwrap().data;
    assert_eq!(saved.external_continuity, ExternalContinuity::None {});
    assert!(saved.external_context.is_none());
}

#[tokio::test]
async fn missing_driver_keeps_cold_history_readable_but_rejects_execution() {
    let fixture = external_fixture_with_occupancy().await;
    let target = SessionTarget::from(&fixture.session.id);
    fixture.model.driver_missing.store(true, Ordering::SeqCst);
    let (_directory, host) = reopen_host(fixture, |_| {}).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let session = host.session(&caller, &target).unwrap();
    let page = session
        .history_read(
            &caller,
            &HistoryReadRequest {
                cursor: None,
                limit: 32,
                direction: HistoryDirection::Forward,
            },
        )
        .await
        .unwrap();
    assert!(!page.data.items.is_empty());
    let send = session
        .send(
            &caller,
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: "reject before enqueue".into(),
                in_reply_to: None,
            },
        )
        .unwrap_err();
    let compact = session
        .compact(
            &caller,
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: target.clone(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap_err();
    let fork = host
        .session_fork(
            &caller,
            &target,
            SessionForkRequest {
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                turn_id: None,
                placement: SessionForkPlacement::Child,
            },
        )
        .await
        .unwrap_err();
    let create = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: AgentRef {
                    host_id: host.info(&caller).unwrap().host_id,
                    agent_id: session.agent_id(),
                },
                mode: None,
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap_err();
    for fault in [send, compact, fork, create] {
        assert_eq!(fault.kind(), Some(FaultKind::SessionResourceMissing));
    }
    assert!(!session.lock().inbox.has_any_input());
}

#[tokio::test]
async fn driver_classifies_remote_binding_changes_before_durable_commit() {
    let fixture = external_fixture_with_occupancy().await;
    let session = &fixture.session;
    let original = fixture.store.load().unwrap().data;
    let epoch = session.lock().binding_epoch;
    for (instructions, invalidate) in [("preserve remote", false), ("reset remote", true)] {
        let revision = session.lock().info.config_revision;
        session
            .update_control(
                &fixture.connection.caller(),
                SessionUpdateRequest {
                    binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                    target: (&session.id).into(),
                    expected_config_revision: revision,
                    changes: SessionUpdateChanges {
                        config: SessionConfigPatch {
                            instructions: Some(instructions.into()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                },
            )
            .await
            .unwrap();
        let saved = fixture.store.load().unwrap().data;
        assert_eq!(
            saved.external_continuity,
            if invalidate {
                ExternalContinuity::None {}
            } else {
                original.external_continuity.clone()
            }
        );
        assert_eq!(
            saved.external_context,
            (!invalidate).then(|| original.external_context.clone().unwrap())
        );
        let state = session.lock();
        assert_eq!(state.external.continuity, saved.external_continuity);
        assert_eq!(state.external.context, saved.external_context);
        assert_eq!(state.binding_epoch, epoch + u64::from(invalidate));
        assert_eq!(
            fixture.model.closed.load(Ordering::SeqCst),
            usize::from(invalidate)
        );
    }
}

async fn start_unbound_turn(domain: Option<String>, fail_cleanup: bool) -> Fixture {
    let fixture = scripted_fixture(agy(), ExternalResumeDomain::Required(domain), fail_cleanup);
    send(&fixture);
    tokio::time::timeout(
        Duration::from_secs(5),
        fixture.model.compact_entered.acquire(),
    )
    .await
    .unwrap()
    .unwrap()
    .forget();
    fixture
}

#[tokio::test]
async fn external_cleanup_failure_preserves_outcome_and_blocks_reloaded_driver() {
    for outcome in [TurnOutcome::Cancelled, TurnOutcome::Completed] {
        let fixture = start_unbound_turn(None, true).await;
        let caller = fixture.connection.caller();
        let id = read(&fixture).await.data.active_turn.unwrap().turn_id;
        if outcome == TurnOutcome::Cancelled {
            fixture
                .session
                .cancel(
                    &caller,
                    Some(&id),
                    true,
                    None,
                    BindingExpectation::Current {},
                )
                .unwrap();
        } else {
            fixture.model.compact_release.add_permits(1);
        }
        until(&fixture, |ctx| {
            ctx.data.block_reason.is_some() && !fixture.session.lock().runner.driver_running
        })
        .await;
        send(&fixture);
        let replacement = fixture_for(agy());
        *fixture.session.resources.lock().unwrap() =
            Some(replacement.session.resources_owned().unwrap());
        send(&fixture);
        assert_eq!(read(&fixture).await.data.queued_inputs.next_turn, 2);
        assert!(!fixture.session.lock().runner.driver_running);
        assert_eq!(fixture.model.external_turns.load(Ordering::SeqCst), 1);
        assert_eq!(replacement.model.external_turns.load(Ordering::SeqCst), 0);
        let turns = fixture.session.turns(&caller).unwrap();
        assert_eq!(turns.len(), 1);
        let turn = &turns[0];
        assert_eq!(turn.id, id);
        assert_eq!(turn.state, TurnState::Finalizing);
        assert_eq!(turn.outcome, Some(outcome));
        assert!(turn.fault.is_none());
        assert_eq!(turn.cleanup_faults.len(), 1);
        let fault = &turn.cleanup_faults[0];
        assert_eq!(fault.kind(), Some(FaultKind::HostLifecycleUnavailable));
        assert!(fault.diagnostic_id().is_some());
        let busy = fixture
            .session
            .compact(
                &caller,
                CompactRequest {
                    binding: BindingExpectation::Current {},
                    target: (&fixture.session.id).into(),
                    operation_id: OperationId::new().unwrap(),
                },
            )
            .unwrap_err();
        assert_eq!(busy.kind(), Some(FaultKind::SessionBusy));
    }
}

#[tokio::test]
async fn external_compaction_reap_failure_blocks_reloaded_turn_and_second_compaction() {
    let fixture = fixture_for(agy());
    let caller = fixture.connection.caller();
    let session = &fixture.session;
    send(&fixture);
    session.wait_quiescent_owned().await;
    assert_eq!(fixture.model.external_turns.load(Ordering::SeqCst), 1);

    // Ordinary compaction 3702 failure does not block subsequent work.
    fixture.model.fail_compaction.store(1, Ordering::SeqCst);
    fixture.model.compact_release.add_permits(1);
    session
        .compact(
            &caller,
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: (&session.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    let ordinary = until(&fixture, |ctx| {
        ctx.data
            .compaction
            .as_ref()
            .is_some_and(|a| matches!(a.state, CompactionState::Finished { .. }))
    })
    .await;
    fixture
        .model
        .compact_entered
        .acquire()
        .await
        .unwrap()
        .forget();
    assert!(ordinary.data.block_reason.is_none());
    assert!(matches!(
        ordinary.data.compaction.unwrap().state,
        CompactionState::Finished {
            result: CompactionOutcome::Failed { ref fault }
        } if fault.kind() == Some(FaultKind::SessionCompactionFailed)
    ));

    // A failed dispatch invalidates the remote. Establish a new checkpoint first.
    session.wait_quiescent_owned().await;
    assert_eq!(
        fixture.store.load().unwrap().data.external_continuity,
        ExternalContinuity::None {}
    );
    send(&fixture);
    session.wait_quiescent_owned().await;
    assert!(matches!(
        fixture.model.last_dispatch.lock().unwrap().as_ref(),
        Some((_, ExternalTurnHistoryMode::TextBootstrap { .. }))
    ));
    check_reap_failure(fixture, REAP_FAILURE).await;
}

#[tokio::test]
async fn external_compaction_panic_preserves_reported_cleanup_failure() {
    let fixture = fixture_for(agy());
    send(&fixture);
    fixture.session.wait_quiescent_owned().await;
    check_reap_failure(fixture, PANIC_AFTER_REAP_FAILURE).await;
}

async fn check_reap_failure(fixture: Fixture, fail_mode: usize) {
    let session = &fixture.session;
    let caller = fixture.connection.caller();
    fixture
        .model
        .fail_compaction
        .store(fail_mode, Ordering::SeqCst);
    session
        .compact(
            &caller,
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: (&session.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        fixture.model.compact_entered.acquire(),
    )
    .await
    .unwrap()
    .unwrap()
    .forget();
    let replacement = fixture_for(agy());
    *session.resources.lock().unwrap() = Some(replacement.session.resources_owned().unwrap());
    let metadata = session.metadata_lock.lock().await;
    fixture.model.compact_release.add_permits(1);
    tokio::time::timeout(
        Duration::from_secs(5),
        fixture.model.cleanup_reported.acquire(),
    )
    .await
    .unwrap()
    .unwrap()
    .forget();
    let pending = read(&fixture).await.data;
    let snapshot = session.snapshot(&caller).unwrap().data;
    assert_eq!(pending.controller_revision, snapshot.controller_revision);
    assert!(pending.block_reason.is_none());
    assert!(snapshot.block_reason.is_none());
    assert!(matches!(
        pending.compaction.unwrap().state,
        CompactionState::Summarizing {}
    ));
    assert!(matches!(
        snapshot.owned_work.compaction.unwrap().state,
        CompactionState::Summarizing {}
    ));
    drop(metadata);
    let blocked = until(&fixture, |ctx| {
        ctx.data.block_reason.is_some()
            && ctx
                .data
                .compaction
                .as_ref()
                .is_some_and(|a| matches!(a.state, CompactionState::Finished { .. }))
    })
    .await;
    let snapshot = session.snapshot(&caller).unwrap().data;
    assert!(blocked.data.controller_revision > pending.controller_revision);
    assert_eq!(
        blocked.data.controller_revision,
        snapshot.controller_revision
    );
    assert!(snapshot.owned_work.compaction.is_none());
    let block = blocked.data.block_reason.unwrap();
    assert_eq!(block.kind(), Some(FaultKind::HostLifecycleUnavailable));
    assert_eq!(block.diagnostic_id(), Some(REAP_DIAGNOSTIC));
    assert_eq!(block.message(), "extension process kill or reap failed");
    let published = snapshot.block_reason.unwrap().fault.unwrap();
    assert_eq!(published.kind(), block.kind());
    assert_eq!(published.diagnostic_id(), block.diagnostic_id());
    assert!(matches!(
        blocked.data.compaction.unwrap().state,
        CompactionState::Finished {
            result: CompactionOutcome::Failed { ref fault }
        } if fault.kind() == Some(FaultKind::SessionCompactionFailed)
    ));
    send(&fixture);
    assert_eq!(read(&fixture).await.data.queued_inputs.next_turn, 1);
    assert!(!session.lock().runner.driver_running);
    assert_eq!(replacement.model.external_turns.load(Ordering::SeqCst), 0);
    let assert_blocked = |fault: &Fault| {
        assert_eq!(fault.kind(), Some(FaultKind::HostLifecycleUnavailable));
        assert_eq!(fault.diagnostic_id(), block.diagnostic_id());
    };
    fixture.backend.fail_next_load.store(true, Ordering::SeqCst);
    for expected in [Residency::Unloaded, Residency::Loaded] {
        assert_blocked(&session.resume(&caller).unwrap_err());
        session
            .control(
                &caller,
                SessionControlRequest {
                    binding: BindingExpectation::Current {},
                    target: (&session.id).into(),
                    operation_id: OperationId::new().unwrap(),
                },
                SessionControlAction::Load,
            )
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), session.wait_quiescent_owned())
            .await
            .unwrap();
        let state = session.lock();
        assert!(!state.runner.preparing);
        assert_eq!(state.lifecycle.residency, expected);
        assert_blocked(state.lifecycle.block_reason.as_ref().unwrap());
        assert!(!state.runner.driver_running);
        assert_eq!(replacement.model.external_turns.load(Ordering::SeqCst), 0);
    }
    assert_eq!(read(&fixture).await.data.queued_inputs.next_turn, 1);
    let err = session
        .compact(
            &caller,
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: (&session.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap_err();
    assert_blocked(&err);
}

#[tokio::test]
async fn live_external_usage_precedes_remote_binding_but_saved_usage_requires_matching_domain() {
    for domain in [Some("domain-a".into()), None] {
        let fixture = start_unbound_turn(domain, false).await;
        assert_eq!(
            fixture.session.lock().external.current(),
            &ExternalContinuity::None {}
        );
        let live = read(&fixture).await.data;
        let turn = live.active_turn.unwrap();
        assert_eq!(turn.context_used_tokens, Some(1200));
        assert_eq!(turn.context_window_tokens, Some(8000));
        let occupancy = live.occupancy.unwrap();
        assert_eq!(occupancy.source, ContextOccupancySource::ExternalReported);
        assert_eq!(occupancy.used_tokens, Some(1200));
        assert_eq!(occupancy.window_tokens, Some(8000));
        fixture.model.compact_release.add_permits(1);
        fixture.session.wait_quiescent_owned().await;
        let record = fixture.store.load().unwrap();
        assert!(record.data.external_context.is_none());

        let saved = external_fixture_with_occupancy().await;
        *saved.session.resources.lock().unwrap() = Some(fixture.session.resources_owned().unwrap());
        for domain in [None, Some("domain-b".into())] {
            {
                let mut state = saved.session.lock();
                let ExternalContinuity::Confirmed { reference, .. } =
                    &mut state.external.continuity
                else {
                    panic!("missing confirmed remote");
                };
                reference.resume_domain = domain;
            }
            assert!(read(&saved).await.data.occupancy.is_none());
        }
    }
}

#[tokio::test]
async fn wrong_remote_source_is_rejected_before_dispatch_to_that_remote() {
    let fixture = fixture_for(agy());
    send(&fixture);
    fixture.session.wait_quiescent_owned().await;
    let generation = {
        let mut state = fixture.session.lock();
        let ExternalContinuity::Confirmed { reference, .. } = &mut state.external.continuity else {
            panic!("missing confirmed remote");
        };
        reference.external_agent = AgentSource::External("other".parse().unwrap());
        state.external.next_remote_generation
    };
    let fault = fixture
        .session
        .compact(
            &fixture.connection.caller(),
            CompactRequest {
                target: (&fixture.session.id).into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::SessionConfigInvalid));
    assert_eq!(fixture.model.compact_entered.available_permits(), 0);

    // A Turn can rebind from local history, but must never resume the wrong source.
    send(&fixture);
    fixture.session.wait_quiescent_owned().await;
    assert_eq!(fixture.model.closed.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.model.external_turns.load(Ordering::SeqCst), 2);
    assert!(
        matches!(fixture.model.last_dispatch.lock().unwrap().as_ref(),
        Some((next, ExternalTurnHistoryMode::TextBootstrap { .. })) if *next > generation)
    );
    assert_eq!(
        fixture.session.turns(&fixture.connection.caller()).unwrap()[1].outcome,
        Some(TurnOutcome::Completed)
    );
}

#[tokio::test]
async fn external_compaction_clears_durable_occupancy_before_dispatch() {
    let fixture = external_fixture_with_occupancy().await;
    request_external_compaction(&fixture);
    tokio::time::timeout(
        Duration::from_secs(5),
        fixture.model.compact_entered.acquire(),
    )
    .await
    .unwrap()
    .unwrap()
    .forget();
    let saved = fixture.store.load().unwrap().data;
    assert_eq!(saved.external_continuity, ExternalContinuity::None {});
    assert!(saved.external_context.is_none());
    assert_eq!(
        read(&fixture).await.data.occupancy.unwrap().source,
        ContextOccupancySource::Unknown
    );
    fixture.model.compact_release.add_permits(1);
    fixture.session.wait_quiescent_owned().await;
    assert_eq!(
        fixture
            .store
            .load()
            .unwrap()
            .data
            .external_context
            .unwrap()
            .used_tokens,
        200
    );
}

#[tokio::test]
async fn external_compaction_metadata_failure_prevents_dispatch() {
    let fixture = external_fixture_with_occupancy().await;
    let path = fixture.store.canonical_path().join("session.json");
    let backup = fixture._directory.path().join("original-session.json");
    std::fs::rename(&path, &backup).unwrap();
    std::fs::create_dir(&path).unwrap();
    fixture.model.compact_release.add_permits(1);
    request_external_compaction(&fixture);
    tokio::time::timeout(
        Duration::from_secs(5),
        fixture.session.wait_quiescent_owned(),
    )
    .await
    .unwrap();
    assert_eq!(fixture.model.compact_entered.available_permits(), 0);
    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(&backup, &path).unwrap();
    let data = read(&fixture).await.data;
    assert!(
        matches!(data.compaction.unwrap().state, CompactionState::Finished {
        result: CompactionOutcome::Failed { fault }
    } if fault.kind() == Some(FaultKind::SessionHistoryWriteFailed))
    );
    assert_eq!(data.occupancy.unwrap().used_tokens, Some(278_862));
}

#[tokio::test]
async fn external_compaction_preserves_facts_after_model_update_or_late_cancel() {
    for update_model in [true, false] {
        let fixture = fixture_for(agy());
        let caller = fixture.connection.caller();
        let session = &fixture.session;
        send(&fixture);
        session.wait_quiescent_owned().await;
        let before = read(&fixture).await;
        let history_path = fixture.store.canonical_path().join("history.jsonl");
        let original = read_history_bytes(&history_path).unwrap();
        let operation_id = OperationId::new().unwrap();
        session
            .compact(
                &caller,
                CompactRequest {
                    binding: BindingExpectation::Current {},
                    target: (&session.id).into(),
                    operation_id: operation_id.clone(),
                },
            )
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            fixture.model.compact_entered.acquire(),
        )
        .await
        .unwrap()
        .unwrap()
        .forget();
        if update_model {
            session
                .update_control(
                    &caller,
                    SessionUpdateRequest {
                        binding: BindingExpectation::Current {},
                        target: (&session.id).into(),
                        operation_id: OperationId::new().unwrap(),
                        expected_config_revision: before.data.config_revision,
                        changes: SessionUpdateChanges {
                            config: SessionConfigPatch {
                                model: Some("test/other-model".parse().unwrap()),
                                ..Default::default()
                            },
                            ..Default::default()
                        },
                    },
                )
                .await
                .unwrap();
        } else {
            let receipt = session
                .compact_cancel(
                    &caller,
                    CompactCancelRequest {
                        binding: BindingExpectation::Current {},
                        target: (&session.id).into(),
                        operation_id: OperationId::new().unwrap(),
                        target_operation_id: operation_id,
                    },
                )
                .unwrap();
            assert!(receipt.result.cancel_claimed);
        }
        fixture.model.compact_release.add_permits(1);
        let after =
            until(&fixture, |context| {
                context.data.compaction.as_ref().is_some_and(|activity| {
                    matches!(activity.state, CompactionState::Finished { .. })
                })
            })
            .await;
        let activity = after.data.compaction.unwrap();
        assert!(matches!(
            activity.state,
            CompactionState::Finished {
                result: CompactionOutcome::ExternalCompacted { .. }
            }
        ));
        assert_eq!(activity.cancellation_requested, !update_model);
        assert_eq!(
            after.data.occupancy.unwrap().used_tokens,
            (!update_model).then_some(200)
        );
        session.wait_quiescent_owned().await;
        let stored = fixture.store.load().unwrap();
        assert_eq!(stored.data.external_context.is_none(), update_model);
        if update_model {
            assert_eq!(
                stored.data.effective_config.model.as_str(),
                "test/other-model"
            );
        }
        let saved = read_history_bytes(history_path).unwrap();
        assert!(saved.starts_with(&original));
        let marker: HistoryRecord = serde_json::from_slice(&saved[original.len()..]).unwrap();
        assert!(matches!(
            marker.entry,
            HistoryEntry::ExternalCompaction { .. }
        ));
    }
}

#[tokio::test]
async fn external_checkpoint_save_failure_preserves_confirmed_id_for_explicit_retry() {
    let fixture = external_fixture_with_occupancy().await;
    let session = &fixture.session;
    let _io = session.metadata_lock.lock().await;
    let checkpoint = ExternalCheckpoint::current(&session.lock());
    session
        .save_external_checkpoint(ExternalCheckpoint::unconfirmed(None))
        .await
        .unwrap();
    let path = fixture.store.canonical_path().join("session.json");
    let backup = fixture._directory.path().join("original-session.json");
    std::fs::rename(&path, &backup).unwrap();
    std::fs::create_dir(&path).unwrap();

    let fault = session
        .save_external_checkpoint(checkpoint.clone())
        .await
        .unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryWriteFailed));
    {
        let state = session.lock();
        assert_eq!(state.external.current(), &ExternalContinuity::None {});
        assert!(state.external.context.is_none());
        let saved = &state.metadata.record_base.as_ref().unwrap().data;
        assert_eq!(saved.external_continuity, ExternalContinuity::None {});
        assert!(saved.external_context.is_none());
    }

    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(&backup, &path).unwrap();
    session
        .save_external_checkpoint(checkpoint.clone())
        .await
        .unwrap();
    let saved = fixture.store.load().unwrap().data;
    assert_eq!(saved.external_continuity, checkpoint.continuity);
    assert_eq!(saved.external_context, checkpoint.context);
    assert_eq!(
        session.lock().external.current(),
        &saved.external_continuity
    );
}

#[tokio::test]
async fn external_occupancy_uses_only_reports_and_survives_reopen_until_model_change() {
    let fixture = fixture_for(agy());
    let caller = fixture.connection.caller();
    for (index, expected) in [None, Some(278_862), None, Some(0)].into_iter().enumerate() {
        send(&fixture);
        if index == 2 {
            tokio::time::timeout(
                Duration::from_secs(5),
                fixture.model.compact_entered.acquire(),
            )
            .await
            .unwrap()
            .unwrap()
            .forget();
            let saved = fixture.store.load().unwrap().data;
            assert_eq!(saved.external_continuity, ExternalContinuity::None {});
            assert!(saved.external_context.is_none());
            assert!(matches!(
                fixture.model.last_dispatch.lock().unwrap().as_ref(),
                Some((_, ExternalTurnHistoryMode::Resume { .. }))
            ));
            let live = read(&fixture).await.data;
            assert_eq!(live.active_turn.unwrap().context_used_tokens, None);
            assert_eq!(
                live.occupancy.unwrap().source,
                ContextOccupancySource::Unknown
            );
            fixture.model.compact_release.add_permits(1);
        }
        let settled = until(&fixture, |context| {
            context.data.active_turn.is_none()
                && context
                    .data
                    .history
                    .as_ref()
                    .is_some_and(|history| history.raw_items == 2 * (index as u64 + 1))
        })
        .await;
        assert_eq!(settled.data.source, agy());
        let latest = settled.data.history.unwrap().latest_response.unwrap();
        assert_eq!(latest.prompt_tokens, Some(1_820_000));
        assert_eq!(latest.scope, UsageScope::TurnAggregate);
        assert!(!latest.valid_for_current_context);
        let occupancy = settled.data.occupancy.unwrap();
        assert_eq!(occupancy.used_tokens, expected);
        assert_eq!(occupancy.window_tokens, expected.map(|_| 512_000));
        assert_eq!(
            occupancy.source,
            if expected.is_some() {
                ContextOccupancySource::ExternalReported
            } else {
                ContextOccupancySource::Unknown
            }
        );
        tokio::time::timeout(
            Duration::from_secs(5),
            fixture.session.wait_quiescent_owned(),
        )
        .await
        .unwrap();
        let saved = fixture.store.load().unwrap();
        if index >= 1 {
            assert_eq!(saved.data.title.as_deref(), Some("Fixture External Title"));
        }
        assert_eq!(
            saved
                .data
                .external_context
                .map(|snapshot| snapshot.used_tokens),
            expected
        );
    }

    let fault = fixture
        .session
        .tree_select(
            &caller,
            SessionTreeSelectRequest {
                binding: BindingExpectation::Current {},
                turn_id: None,
                edit_prompt: false,
                reset_remote: false,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::SessionTreeUnsupported));

    let store = fixture.store;
    let reopened = reopen_session(fixture.session, fixture.backend, &store).await;
    let cold = reopened.context(&caller).await.unwrap();
    assert!(cold.data.history.is_none());
    assert_eq!(
        cold.data.occupancy.unwrap(),
        ContextOccupancy {
            used_tokens: Some(0),
            window_tokens: Some(512_000),
            source: ContextOccupancySource::ExternalReported,
        }
    );
    let page = reopened
        .history_read(
            &caller,
            &HistoryReadRequest {
                cursor: None,
                limit: 32,
                direction: HistoryDirection::Forward,
            },
        )
        .await
        .unwrap();
    let responses = page
        .data
        .items
        .iter()
        .filter_map(|row| match &row.item {
            crate::HistoryItemData::Assistant { response } => Some(response),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(responses.len(), 4);
    for response in responses {
        assert_eq!(response.usage_scope, UsageScope::TurnAggregate);
        assert_eq!(response.prompt_tokens, Some(1_820_000));
        assert_eq!(response.generated_tokens, Some(5));
    }

    let history_path = store.canonical_path().join("history.jsonl");
    let history_before = read_history_bytes(&history_path).unwrap();
    reopened
        .update_control(
            &caller,
            SessionUpdateRequest {
                binding: BindingExpectation::Current {},
                target: (&reopened.id).into(),
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: cold.data.config_revision,
                changes: SessionUpdateChanges {
                    config: SessionConfigPatch {
                        model: Some("test/other-model".parse().unwrap()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(
        reopened
            .context(&caller)
            .await
            .unwrap()
            .data
            .occupancy
            .unwrap(),
        ContextOccupancy {
            used_tokens: None,
            window_tokens: None,
            source: ContextOccupancySource::Unknown,
        }
    );
    assert!(store.load().unwrap().data.external_context.is_none());
    assert_eq!(read_history_bytes(history_path).unwrap(), history_before);
}
