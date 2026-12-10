use super::*;
use crate::persistence::disk;
use futures_util::FutureExt;
use minicore_host_diagnostics::Context;
use minicore_host_storage::{
    AgentConfiguration, AgentData, HistoryRecord, SessionData, SessionRecord,
};
use std::panic::AssertUnwindSafe;
use tokio::sync::oneshot;
use tracing::{Instrument, instrument::WithSubscriber};

#[derive(Clone, Copy)]
enum CreationOrigin {
    SessionRequest,
    AgentCreation,
    ConfigurationCreation,
}
struct PreparedSession {
    configuration_creation: bool,
    id: SessionId,
    mode: StorageMode,
    config: SessionConfig,
    agent_revision: ConfigRevision,
    sync_role_on_compaction: bool,
    sync_instructions_on_compaction: bool,
    fork: Option<SessionForkSeed>,
}
struct SessionForkSeed {
    config: SessionConfig,
    agent_revision: ConfigRevision,
    sync_role_on_compaction: bool,
    sync_instructions_on_compaction: bool,
    tree_parent: Option<SessionRef>,
    origin: SessionForkOrigin,
    records: Vec<HistoryRecord>,
}
impl AgentOwner {
    pub(crate) async fn fork_session(
        self: &Arc<Self>,
        caller: &CallerContext,
        source: &SessionId,
        request: SessionForkRequest,
    ) -> Result<SessionRef, Fault> {
        let session = self
            .access
            .accept_business(caller, || self.session(source))?;
        let info = session.info(caller)?;
        let records = session
            .export_for_fork(caller, request.turn_id.clone())
            .await?;
        let operation = request.operation_id.clone();
        let placement = request.placement;
        let origin_session_id = source.clone();
        let origin_turn_id = request.turn_id.clone();
        let records_len = records.len();
        let source = SessionRef {
            agent_id: self.id.clone(),
            session_id: source.clone(),
        };
        let (sync_role_on_compaction, sync_instructions_on_compaction) =
            session.compaction_prompt_sync_flags();
        let fork = SessionForkSeed {
            config: info.config,
            agent_revision: info.agent_config_revision,
            sync_role_on_compaction,
            sync_instructions_on_compaction,
            tree_parent: match placement {
                SessionForkPlacement::Child => Some(source.clone()),
                SessionForkPlacement::Sibling => info.tree_parent,
            },
            origin: SessionForkOrigin {
                session: source,
                turn_id: request.turn_id,
            },
            records,
        };
        let context = Context {
            operation_id: Some(operation.clone()),
            ..self.diagnostic_context()
        };
        let mut span = Some(context.span());
        let receiver = self.access.accept_business(caller, || {
            self.accept_session_creation(
                request.operation_id,
                SessionOptions {
                    mode: Some(info.mode),
                    overrides: None,
                },
                None,
                CreationOrigin::SessionRequest,
                Some(fork),
                context,
                &mut span,
            )
        })?;
        let receipt = receiver.await.map_err(|_| {
            Fault::new(
                FaultKind::AgentInternalUnexpected,
                "Session copy owner ended without a receipt",
            )
        })?;
        if let CreateStep::Failed { error } = receipt.result.steps.session {
            return Err(error);
        }
        let session_id = receipt.session_id.ok_or_else(|| {
            Fault::new(
                FaultKind::AgentInternalUnexpected,
                "Session copy finished without a Session",
            )
        })?;
        self.session_forked_record(
            &session_id,
            &origin_session_id,
            origin_turn_id.as_ref(),
            placement,
            records_len,
            &operation,
        )
        .emit();
        Ok(SessionRef {
            agent_id: self.id.clone(),
            session_id,
        })
    }
    pub(crate) fn begin_initial_creation(&self) {
        let mut state = self.state.lock().expect("Agent mutex poisoned");
        state.creation_committed = false;
        if state.info.lifecycle == AgentLifecycle::Active {
            state.info.lifecycle = AgentLifecycle::Creating;
        }
    }
    pub(crate) fn finish_initial_creation(&self) {
        let mut state = self.state.lock().expect("Agent mutex poisoned");
        state.creation_committed = true;
        if state.info.lifecycle == AgentLifecycle::Creating {
            state.info.lifecycle = AgentLifecycle::Active;
        }
        self.changed.notify_waiters();
    }
    pub(crate) fn creation_receipt(
        &self,
        caller: &CallerContext,
        operation: &OperationId,
    ) -> Result<SessionCreateReceipt, Fault> {
        let mut receipts = self.creation_receipts(caller, operation)?.into_iter();
        let receipt = receipts.next().ok_or_else(|| {
            Fault::new(
                FaultKind::HostReceiptNotFound,
                "no retained Session creation receipt for this operation",
            )
        })?;
        if receipts.next().is_some() {
            return Err(Fault::new(
                FaultKind::HostReceiptAmbiguous,
                "operation_id matches multiple invocations; use session_creation_receipts",
            ));
        }
        Ok(receipt)
    }
    pub(crate) fn creation_receipts(
        &self,
        caller: &CallerContext,
        operation: &OperationId,
    ) -> Result<Vec<SessionCreateReceipt>, Fault> {
        self.access.read(caller, || {
            Ok(self
                .state
                .lock()
                .expect("Agent mutex poisoned")
                .creations
                .values()
                .filter(|receipt| &receipt.operation_id == operation)
                .cloned()
                .collect())
        })
    }
    pub(crate) async fn create_session_async(
        self: &Arc<Self>,
        caller: &CallerContext,
        request: SessionCreate,
    ) -> Result<SessionCreateReceipt, Fault> {
        let context = Context {
            operation_id: Some(request.operation_id.clone()),
            message_id: request
                .initial_message
                .as_ref()
                .map(|input| input.message_id.clone()),
            in_reply_to: request
                .initial_message
                .as_ref()
                .and_then(|input| input.in_reply_to.clone()),
            ..self.diagnostic_context()
        };
        let mode = self
            .state
            .lock()
            .expect("Agent mutex poisoned")
            .info
            .mode
            .session_mode(request.mode)
            .ok();
        let mut span = Some(context.span());
        let options = SessionOptions {
            mode: request.mode,
            overrides: request.overrides,
        };
        let accepted = self.access.accept_business(caller, || {
            self.accept_session_creation(
                request.operation_id,
                options,
                request.initial_message,
                CreationOrigin::SessionRequest,
                None,
                context.clone(),
                &mut span,
            )
        });
        if let Err(fault) = &accepted {
            self.session_creation_record(context, mode, "admission", Some(fault))
                .emit();
        }
        let receiver = accepted?;
        receiver.await.map_err(|_| {
            Fault::new(
                FaultKind::AgentInternalUnexpected,
                "Session creation owner ended without a receipt",
            )
        })
    }
    pub(crate) async fn create_default_session_owned(
        self: &Arc<Self>,
        operation: OperationId,
        options: SessionOptions,
        message: Option<MessageInput>,
        configuration_creation: bool,
    ) -> Result<SessionCreateReceipt, Fault> {
        let context = Context {
            operation_id: Some(operation.clone()),
            message_id: message.as_ref().map(|input| input.message_id.clone()),
            in_reply_to: message.as_ref().and_then(|input| input.in_reply_to.clone()),
            ..self.diagnostic_context()
        };
        let mode = self
            .state
            .lock()
            .expect("Agent mutex poisoned")
            .info
            .mode
            .session_mode(options.mode)
            .ok();
        let mut span = Some(context.span());
        let accepted = self.accept_session_creation(
            operation,
            options,
            message,
            if configuration_creation {
                CreationOrigin::ConfigurationCreation
            } else {
                CreationOrigin::AgentCreation
            },
            None,
            context.clone(),
            &mut span,
        );
        if let Err(fault) = &accepted {
            self.session_creation_record(context, mode, "admission", Some(fault))
                .emit();
        }
        let receiver = accepted?;
        receiver.await.map_err(|_| {
            Fault::new(
                FaultKind::AgentInternalUnexpected,
                "Session creation owner ended without a receipt",
            )
        })
    }
    #[allow(clippy::too_many_arguments)]
    fn accept_session_creation(
        self: &Arc<Self>,
        operation: OperationId,
        options: SessionOptions,
        message: Option<MessageInput>,
        origin: CreationOrigin,
        fork: Option<SessionForkSeed>,
        context: Context,
        span: &mut Option<tracing::Span>,
    ) -> Result<oneshot::Receiver<SessionCreateReceipt>, Fault> {
        let make_default = !matches!(origin, CreationOrigin::SessionRequest);
        let configuration_creation = matches!(origin, CreationOrigin::ConfigurationCreation);
        if !configuration_creation {
            self.access.ensure_execution_owned()?;
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
            Fault::new(
                FaultKind::AgentLifecycleUnavailable,
                "creation requires a live Tokio runtime",
            )
        })?;
        let id = SessionId::new()
            .map_err(|error| Fault::new(FaultKind::AgentInternalUnexpected, error.to_string()))?;
        let mut state = self.state.lock().expect("Agent mutex poisoned");
        // This private origin finishes already accepted directory metadata.
        // Force still forbids business execution and all ordinary creation.
        if configuration_creation
            && (message.is_some()
                || state.creation_committed
                || state.info.mode != StorageMode::Persistent
                || state.info.configuration_source.is_none())
        {
            return Err(Fault::new(
                FaultKind::AgentConfigConflict,
                "configuration creation requires its original persistent Agent and no message",
            ));
        }
        if state.info.lifecycle != AgentLifecycle::Active
            && !(make_default && state.info.lifecycle == AgentLifecycle::Creating)
            && !(configuration_creation
                && state.info.lifecycle == AgentLifecycle::Stopping
                && state.host_shutdown_strategy == Some(HostShutdownStrategy::Force))
        {
            return Err(Fault::new(
                FaultKind::AgentLifecycleUnavailable,
                "Agent is not accepting Session creation",
            ));
        }
        let mode = state
            .info
            .mode
            .session_mode(options.mode)
            .map_err(|error| Fault::new(FaultKind::AgentConfigInvalid, error.to_string()))?;
        let overrides = options.overrides.unwrap_or_default();
        let (config, sync_role_on_compaction, sync_instructions_on_compaction) = match &fork {
            Some(fork) => (
                fork.config.clone(),
                fork.sync_role_on_compaction,
                fork.sync_instructions_on_compaction,
            ),
            None => (
                SessionConfig::from_agent(&state.info.config, &overrides).map_err(|error| {
                    Fault::new(FaultKind::SessionConfigInvalid, error.to_string())
                })?,
                overrides.0.role.is_none(),
                overrides.0.instructions.is_none(),
            ),
        };
        let prepared = PreparedSession {
            configuration_creation,
            id: id.clone(),
            mode,
            config,
            agent_revision: fork
                .as_ref()
                .map_or(state.info.config_revision, |seed| seed.agent_revision),
            sync_role_on_compaction,
            sync_instructions_on_compaction,
            fork,
        };
        let initial = SessionCreateReceipt {
            kind: SessionCreateKind::SessionCreate,
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            operation_id: operation.clone(),
            agent_id: self.id.clone(),
            session_id: None,
            message_id: message.as_ref().map(|value| value.message_id.clone()),
            result: SessionCreateResult::without_delivery(SessionCreateSteps {
                session: CreateStep::Running,
                message: message.as_ref().map(|_| CreateStep::Pending),
            }),
        };
        state.creating += 1;
        state.executor = Some(runtime.clone());
        state.creations.insert(id.clone(), initial);
        if !make_default {
            state.public_creations.insert(id.clone());
        }
        let (sender, receiver) = oneshot::channel();
        let owner = Arc::clone(self);
        let task_id = id.clone();
        let mode = prepared.mode;
        let task = runtime.spawn(
            async move {
                let mut phase = "resources";
                let result = AssertUnwindSafe(owner.create_session_work(
                    &task_id,
                    prepared,
                    message,
                    make_default,
                    &context,
                    &mut phase,
                ))
                .catch_unwind()
                .await;
                let result = result.unwrap_or_else(|_| {
                    Err(Fault::new(
                        FaultKind::AgentInternalUnexpected,
                        "accepted Session creation failed unexpectedly",
                    ))
                });
                let mut state = owner.state.lock().expect("Agent mutex poisoned");
                let receipt = state
                    .creations
                    .get_mut(&task_id)
                    .expect("accepted creation registered");
                let diagnostic = result.as_ref().err().map(|fault| {
                    owner.session_creation_record(
                        Context {
                            session_id: receipt.session_id.clone(),
                            ..context
                        },
                        Some(mode),
                        phase,
                        Some(fault),
                    )
                });
                if let Err(error) = result {
                    let mut steps = receipt.result.steps.clone();
                    if !steps.session.succeeded() {
                        steps.session = CreateStep::Failed { error };
                        if steps.message.is_some() {
                            steps.message = Some(CreateStep::NotAttempted);
                        }
                    } else if steps.message.is_some() {
                        steps.message = Some(CreateStep::Failed { error });
                    }
                    receipt.result = SessionCreateResult::without_delivery(steps);
                }
                let receipt = receipt.clone();
                state.creating -= 1;
                state.create_tasks.remove(&task_id);
                owner.changed.notify_waiters();
                drop(state);
                owner.try_retire_empty_owned(Some(&receipt.operation_id));
                drop(owner);
                crate::diagnostics::emit(diagnostic);
                let _ = sender.send(receipt);
            }
            .instrument(span.take().expect("accepted operation span"))
            .with_current_subscriber(),
        );
        state.create_tasks.insert(id, task);
        Ok(receiver)
    }
    async fn create_session_work(
        self: &Arc<Self>,
        work_id: &SessionId,
        mut prepared: PreparedSession,
        message: Option<MessageInput>,
        make_default: bool,
        context: &Context,
        phase: &mut &'static str,
    ) -> Result<(), Fault> {
        if !prepared.configuration_creation {
            self.access.ensure_execution_owned()?;
        }
        let resources = self.resources_owned()?;
        let config = prepared.config.clone();
        // The accepted creation owner retains this join independently from the
        // client's wait. Validation stays pure and outside all owner locks.
        tokio::task::spawn_blocking(move || resources.validate(&config))
            .await
            .map_err(|_| {
                Fault::new(
                    FaultKind::AgentInternalUnexpected,
                    "Session validation task terminated unexpectedly",
                )
            })??;
        if !prepared.configuration_creation {
            self.access.ensure_execution_owned()?;
        }
        if let Some(fork) = &mut prepared.fork {
            for record in &mut fork.records {
                record.session_id = prepared.id.clone();
                // The transcript is copied, not a live task association or a
                // second publication of the source's delegation observations.
                record.delegations.clear();
            }
        }
        let session = if prepared.mode == StorageMode::Persistent {
            *phase = "session_metadata_save";
            let store = self
                .store()
                .as_ref()
                .ok_or_else(|| {
                    Fault::new(
                        FaultKind::HostStorageUnavailable,
                        "Agent has no persistent storage",
                    )
                })?
                .session(prepared.id.clone(), prepared.mode)
                .map_err(|error| {
                    Fault::new(FaultKind::SessionHistoryWriteFailed, error.to_string())
                })?;
            let created_at = Timestamp::now();
            let record = SessionRecord::new(
                prepared.id.clone(),
                self.id.clone(),
                SessionData {
                    tree_parent: prepared
                        .fork
                        .as_ref()
                        .and_then(|seed| seed.tree_parent.clone()),
                    forked_from: prepared.fork.as_ref().map(|seed| seed.origin.clone()),
                    inherited_history_len: prepared
                        .fork
                        .as_ref()
                        .map_or(0, |seed| seed.records.len() as u64),
                    created_at,
                    last_activity_at: created_at,
                    title: None,
                    first_user_preview: prepared
                        .fork
                        .as_ref()
                        .and_then(|seed| SessionController::history_preview(&seed.records)),
                    last_outcome: prepared
                        .fork
                        .as_ref()
                        .and_then(|seed| SessionController::history_last_outcome(&seed.records)),
                    mode: prepared.mode,
                    agent_config_revision: prepared.agent_revision,
                    config_revision: 0,
                    effective_config: prepared.config,
                    parent: None,
                    delegation_root: None,
                    external_session: None,
                    external_context: None,
                    closed: None,
                },
            );
            let save_store = store.clone();
            let save_record = record.clone();
            let inherited = prepared
                .fork
                .as_mut()
                .map(|seed| std::mem::take(&mut seed.records))
                .unwrap_or_default();
            disk(FaultKind::SessionHistoryWriteFailed, move || {
                save_store.create_with_history(&save_record, inherited)
            })
            .await?;
            SessionController::from_record(
                record,
                store,
                self.host_id.clone(),
                self.incarnation.clone(),
                Arc::clone(&self.access),
                self.resources_owned()?,
                Arc::clone(&self.enabled),
                false, // This Session was just created, not reopened.
            )
        } else {
            let session = SessionController::new(
                prepared.id.clone(),
                self.id.clone(),
                self.host_id.clone(),
                self.incarnation.clone(),
                prepared.config,
                Arc::clone(&self.access),
                self.resources_owned()?,
                Arc::new(MemoryHistory),
                Vec::new(),
                Arc::clone(&self.enabled),
            );
            match prepared.fork {
                Some(fork) => session
                    .with_fork_origin(fork.tree_parent, fork.origin)
                    .with_fork_history(fork.records)?,
                None => session,
            }
        };
        let session = session
            .hold_root(self.root_lease())
            .notify_parent_on_change(Arc::clone(&self.changed));
        session.set_source_revision(prepared.agent_revision);
        session.attach_agent_prompts(
            Arc::clone(&self.agent_prompts),
            prepared.sync_role_on_compaction,
            prepared.sync_instructions_on_compaction,
        );
        if !self.access.execution_allowed_owned() {
            session.begin_host_shutdown_owned(true);
        }
        // Default publication is ordered after Session files, and before exposing
        // the default Session. A failed phase retains actual disk artifacts; it
        // does not publish a usable reference or invent a rollback.
        if make_default && let Some(store) = self.store() {
            *phase = "default_metadata_save";
            let info = self
                .state
                .lock()
                .expect("Agent mutex poisoned")
                .info
                .clone();
            let record = AgentRecord::new(
                self.id.clone(),
                self.host_id.clone(),
                AgentData {
                    configuration: AgentConfiguration::from_values(
                        info.name,
                        info.config,
                        info.configuration_source,
                    )
                    .map_err(|error| {
                        Fault::new(FaultKind::AgentConfigInvalid, error.to_string())
                    })?,
                    mode: info.mode,
                    config_revision: info.config_revision,
                    default_session_id: (prepared.mode == StorageMode::Persistent)
                        .then(|| prepared.id.clone()),
                },
            );
            let store = store.clone();
            let saved = record.clone();
            disk(FaultKind::HostStorageUnavailable, move || {
                store.save(&saved)
            })
            .await?;
            self.state.lock().expect("Agent mutex poisoned").record_base = Some(record);
        }
        let shutdown_strategy = {
            let mut state = self.state.lock().expect("Agent mutex poisoned");
            // A stop accepted after creation does not erase the accepted object.
            // It is published disabled, and initial input is then truthfully refused.
            state
                .sessions
                .insert(prepared.id.clone(), Arc::clone(&session));
            if make_default {
                state.info.default_session_id = Some(prepared.id.clone());
            }
            let receipt = state
                .creations
                .get_mut(work_id)
                .expect("registered creation");
            receipt.session_id = Some(prepared.id);
            receipt.result.steps.session = CreateStep::Succeeded;
            if receipt.result.steps.message.is_some() {
                receipt.result.steps.message = Some(CreateStep::Running);
            }
            state.host_shutdown_strategy
        };
        // Publication and the shutdown scan share the Agent boundary. If the
        // scan won, the new child must accept its phase before creation settles;
        // if publication won, the scan includes this child. Keep child calls
        // outside the Agent lock and retain the creation barrier through handoff.
        if let Some(strategy) = shutdown_strategy {
            session.begin_host_shutdown_owned(strategy == HostShutdownStrategy::Force);
        }
        self.session_creation_record(
            Context {
                session_id: Some(session.id.clone()),
                ..context.clone()
            },
            Some(prepared.mode),
            "published",
            None,
        )
        .emit();
        session.publish_initial();
        *phase = "input_delivery";
        if let Some(message) = message {
            let delivered = session.send_owned(message);
            let mut state = self.state.lock().expect("Agent mutex poisoned");
            let receipt = state
                .creations
                .get_mut(work_id)
                .expect("registered creation");
            receipt.result = match delivered {
                Ok(accepted) => SessionCreateResult::accepted(
                    SessionCreateSteps {
                        session: CreateStep::Succeeded,
                        message: Some(CreateStep::Succeeded),
                    },
                    accepted.result,
                )
                .expect("accepted creation"),
                Err(error) => SessionCreateResult::without_delivery(SessionCreateSteps {
                    session: CreateStep::Succeeded,
                    message: Some(CreateStep::Failed { error }),
                }),
            };
        }
        self.changed.notify_waiters();
        Ok(())
    }
}
