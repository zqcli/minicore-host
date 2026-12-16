use super::fork::SessionForkSeed;
use super::*;
use futures_util::FutureExt;
use minicore_host_runtime::diagnostics::Context;
use std::panic::AssertUnwindSafe;
use tokio::sync::oneshot;
use tracing::{Instrument, instrument::WithSubscriber};

#[derive(Clone, Copy)]
pub(super) enum CreationOrigin {
    SessionRequest,
    AgentCreation,
    ConfigurationCreation,
}

struct PreparedSession {
    cfg_creation: bool,
    id: SessionId,
    mode: StorageMode,
    config: SessionConfig,
    agent_revision: ConfigRevision,
    prompt_inheritance: PromptInheritance,
    fork: Option<SessionForkSeed>,
}

fn err(kind: FaultKind, msg: impl Into<String>) -> Fault {
    Fault::new(kind, msg)
}

impl AgentOwner {
    pub(crate) fn begin_initial_creation(&self) {
        let mut s = self.lock_state();
        s.creation_committed = false;
        if s.info.lifecycle == AgentLifecycle::Active {
            s.info.lifecycle = AgentLifecycle::Creating;
        }
    }
    pub(crate) fn finish_initial_creation(&self) {
        let mut s = self.lock_state();
        s.creation_committed = true;
        if s.info.lifecycle == AgentLifecycle::Creating {
            s.info.lifecycle = AgentLifecycle::Active;
        }
        self.changed.notify_waiters();
    }
    pub(crate) async fn create_session_async(
        self: &Arc<Self>,
        c: &CallerContext,
        req: SessionCreate,
    ) -> Result<SessionCreateReceipt, Fault> {
        let opts = SessionOptions {
            mode: req.mode,
            overrides: req.overrides,
        };
        self.create_session_internal(
            Some(c),
            req.operation_id,
            opts,
            req.initial_message,
            CreationOrigin::SessionRequest,
            None,
        )
        .await
    }
    pub(crate) async fn create_default_session_owned(
        self: &Arc<Self>,
        op: OperationId,
        opts: SessionOptions,
        msg: Option<MessageInput>,
        cfg_creation: bool,
    ) -> Result<SessionCreateReceipt, Fault> {
        let origin = if cfg_creation {
            CreationOrigin::ConfigurationCreation
        } else {
            CreationOrigin::AgentCreation
        };
        self.create_session_internal(None, op, opts, msg, origin, None)
            .await
    }
    pub(super) async fn create_session_internal(
        self: &Arc<Self>,
        caller: Option<&CallerContext>,
        op: OperationId,
        opts: SessionOptions,
        msg: Option<MessageInput>,
        origin: CreationOrigin,
        fork: Option<SessionForkSeed>,
    ) -> Result<SessionCreateReceipt, Fault> {
        let m = msg.as_ref();
        let ctx = Context {
            operation_id: Some(op.clone()),
            message_id: m.map(|i| i.message_id.clone()),
            in_reply_to: m.and_then(|i| i.in_reply_to.clone()),
            ..self.diagnostic_context()
        };
        let (mode, source) = {
            let state = self.lock_state();
            (
                state.info.mode.session_mode(opts.mode).ok(),
                state.info.config.source.clone(),
            )
        };
        let mut span = Some(ctx.span());
        let accepted = (|| {
            if fork.is_none() && source.is_external() {
                self.resources_owned()?.ensure_driver(&source)?;
            }
            let accept = || {
                self.accept_session_creation(
                    op,
                    opts,
                    msg,
                    origin,
                    fork,
                    &source,
                    ctx.clone(),
                    &mut span,
                )
            };
            match caller {
                Some(c) => self.access.accept_business(c, accept),
                None => accept(),
            }
        })();
        if let Err(f) = &accepted {
            self.session_creation_record(ctx, mode, "admission", Some(f))
                .emit();
        }
        accepted?.await.map_err(|_| {
            err(
                FaultKind::AgentInternalUnexpected,
                "Session creation owner ended without receipt",
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn accept_session_creation(
        self: &Arc<Self>,
        op: OperationId,
        opts: SessionOptions,
        msg: Option<MessageInput>,
        origin: CreationOrigin,
        fork: Option<SessionForkSeed>,
        source: &AgentSource,
        ctx: Context,
        span: &mut Option<tracing::Span>,
    ) -> Result<oneshot::Receiver<SessionCreateReceipt>, Fault> {
        let make_default = !matches!(origin, CreationOrigin::SessionRequest);
        let cfg_creation = matches!(origin, CreationOrigin::ConfigurationCreation);
        if !cfg_creation {
            self.access.ensure_execution_owned()?;
        }
        let rt = tokio::runtime::Handle::try_current().map_err(|_| {
            err(
                FaultKind::AgentLifecycleUnavailable,
                "creation requires live Tokio runtime",
            )
        })?;
        let id =
            SessionId::new().map_err(|e| err(FaultKind::AgentInternalUnexpected, e.to_string()))?;
        let mut s = self.lock_state();
        if cfg_creation
            && (msg.is_some()
                || s.creation_committed
                || s.info.mode != StorageMode::Persistent
                || s.info.configuration_source.is_none())
        {
            return Err(err(
                FaultKind::AgentConfigConflict,
                "config creation requires original persistent Agent without message",
            ));
        }
        if s.info.lifecycle != AgentLifecycle::Active
            && !(make_default && s.info.lifecycle == AgentLifecycle::Creating)
            && !(cfg_creation
                && s.info.lifecycle == AgentLifecycle::Stopping
                && s.host_shutdown_strategy == Some(HostShutdownStrategy::Force))
        {
            return Err(err(
                FaultKind::AgentLifecycleUnavailable,
                "Agent is not accepting Session creation",
            ));
        }
        let mode = s
            .info
            .mode
            .session_mode(opts.mode)
            .map_err(|e| err(FaultKind::AgentConfigInvalid, e.to_string()))?;
        let ov = opts.overrides.unwrap_or_default();
        if fork.is_none() && source != &s.info.config.source {
            return Err(err(
                FaultKind::AgentConfigConflict,
                "Agent source changed during Session creation",
            ));
        }
        let (config, prompt_inheritance) = match &fork {
            Some(f) => (f.config.clone(), f.prompt_inheritance),
            None => (
                SessionConfig::from_agent(&s.info.config, &ov)
                    .map_err(|e| err(FaultKind::SessionConfigInvalid, e.to_string()))?,
                PromptInheritance {
                    role: ov.0.role.is_none(),
                    instructions: ov.0.instructions.is_none(),
                },
            ),
        };
        let prep = PreparedSession {
            cfg_creation,
            id: id.clone(),
            mode,
            config,
            agent_revision: fork
                .as_ref()
                .map_or(s.info.config_revision, |x| x.agent_revision),
            prompt_inheritance,
            fork,
        };
        let steps = SessionCreateSteps {
            session: CreateStep::Running,
            message: msg.as_ref().map(|_| CreateStep::Pending),
        };
        let initial = SessionCreateReceipt {
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            operation_id: op,
            agent_id: self.id.clone(),
            session_id: None,
            message_id: msg.as_ref().map(|v| v.message_id.clone()),
            result: SessionCreateResult::without_delivery(steps),
        };
        s.creating += 1;
        s.executor = Some(rt.clone());
        s.creations.insert(id.clone(), initial);
        let ((tx, rx), owner, tid) = (oneshot::channel(), Arc::clone(self), id.clone());
        let task = rt.spawn(
            async move {
                let res = AssertUnwindSafe(owner.create_session_work(
                    &tid,
                    prep,
                    msg,
                    make_default,
                    &ctx,
                ))
                .catch_unwind()
                .await
                .unwrap_or_else(|_| {
                    Err((
                        "resources",
                        err(
                            FaultKind::AgentInternalUnexpected,
                            "accepted Session creation panicked",
                        ),
                    ))
                });
                owner.finish_session_creation(&tid, mode, ctx, res, tx);
            }
            .instrument(span.take().expect("span"))
            .with_current_subscriber(),
        );
        s.create_tasks.insert(id, task);
        Ok(rx)
    }

    fn finish_session_creation(
        self: &Arc<Self>,
        tid: &SessionId,
        mode: StorageMode,
        ctx: Context,
        res: Result<(), (&'static str, Fault)>,
        tx: oneshot::Sender<SessionCreateReceipt>,
    ) {
        let (receipt, diag) = {
            let mut s = self.lock_state();
            let r = s
                .creations
                .get_mut(tid)
                .expect("accepted creation registered");
            let diag = res.as_ref().err().map(|(phase, f)| {
                self.session_creation_record(
                    Context {
                        session_id: r.session_id.clone(),
                        ..ctx
                    },
                    Some(mode),
                    phase,
                    Some(f),
                )
            });
            if let Err((_, error)) = res {
                let mut steps = r.result.steps.clone();
                if !steps.session.succeeded() {
                    steps.session = CreateStep::Failed { error };
                    if steps.message.is_some() {
                        steps.message = Some(CreateStep::NotAttempted);
                    }
                } else if steps.message.is_some() {
                    steps.message = Some(CreateStep::Failed { error });
                }
                r.result = SessionCreateResult::without_delivery(steps);
            }
            let r = r.clone();
            if shutdown::creation_save_fault(&r.result.steps.session).is_none() {
                s.creations.remove(tid);
            }
            s.creating -= 1;
            s.create_tasks.remove(tid);
            self.changed.notify_waiters();
            (r, diag)
        };
        self.try_retire_empty_owned(Some(&receipt.operation_id));
        crate::diagnostics::emit(diag);
        let _ = tx.send(receipt);
    }

    async fn create_session_work(
        self: &Arc<Self>,
        work_id: &SessionId,
        mut prep: PreparedSession,
        msg: Option<MessageInput>,
        make_default: bool,
        ctx: &Context,
    ) -> Result<(), (&'static str, Fault)> {
        if !prep.cfg_creation {
            self.access
                .ensure_execution_owned()
                .map_err(|f| ("resources", f))?;
        }
        let res = self.resources_owned().map_err(|f| ("resources", f))?;
        let is_fork = prep.fork.is_some();
        prep.config = tokio::task::spawn_blocking(move || {
            if is_fork {
                res.validate(&prep.config)?;
                Ok(prep.config)
            } else {
                res.prepare_session_config(prep.config)
            }
        })
        .await
        .map_err(|_| {
            (
                "resources",
                err(
                    FaultKind::AgentInternalUnexpected,
                    "Session validation panicked",
                ),
            )
        })?
        .map_err(|f| ("resources", f))?;
        if !prep.cfg_creation {
            self.access
                .ensure_execution_owned()
                .map_err(|f| ("resources", f))?;
        }
        if let Some(fork) = &mut prep.fork {
            for r in &mut fork.records {
                r.session_id = prep.id.clone();
                r.delegations.clear();
            }
        }
        let mode = prep.mode;
        let reason = if prep.fork.is_some() {
            crate::SessionCreateReason::Forked
        } else {
            crate::SessionCreateReason::Created
        };
        let save_phase = if mode == StorageMode::Persistent {
            "session_metadata_save"
        } else {
            "resources"
        };
        let session = self
            .persist_new_session(
                &prep.id,
                mode,
                prep.agent_revision,
                prep.config,
                prep.prompt_inheritance,
                prep.fork,
            )
            .await
            .map_err(|f| (save_phase, f))?
            .hold_root(self.root_lease())
            .notify_parent_on_change(Arc::clone(&self.changed));
        session.set_source_revision(prep.agent_revision);
        session.attach_agent_prompts(Arc::clone(&self.agent_prompts), prep.prompt_inheritance);
        if let Some(sink) = self.usage_sink() {
            session.attach_usage_sink(sink);
        }
        if !self.access.execution_allowed_owned() {
            session.begin_host_shutdown_owned(true);
        }
        if make_default && self.store().is_some() {
            self.save_default_on_create(
                (mode == StorageMode::Persistent).then(|| session.id.clone()),
            )
            .await
            .map_err(|f| ("default_metadata_save", f))?;
        }
        let strategy = {
            let mut s = self.lock_state();
            s.sessions.insert(session.id.clone(), Arc::clone(&session));
            if make_default {
                s.info.default_session_id = Some(session.id.clone());
            }
            let r = s.creations.get_mut(work_id).expect("registered creation");
            r.session_id = Some(session.id.clone());
            r.result.steps.session = CreateStep::Succeeded;
            if r.result.steps.message.is_some() {
                r.result.steps.message = Some(CreateStep::Running);
            }
            s.host_shutdown_strategy
        };
        if let Some(st) = strategy {
            session.begin_host_shutdown_owned(st == HostShutdownStrategy::Force);
        }
        self.session_creation_record(
            Context {
                session_id: Some(session.id.clone()),
                ..ctx.clone()
            },
            Some(mode),
            "published",
            None,
        )
        .emit();
        session.publish_created(reason);
        if let Some(m) = msg {
            let delivered = session.send_owned(m);
            let mut s = self.lock_state();
            let r = s.creations.get_mut(work_id).expect("registered creation");
            r.result = match delivered {
                Ok(a) => SessionCreateResult::accepted(
                    SessionCreateSteps {
                        session: CreateStep::Succeeded,
                        message: Some(CreateStep::Succeeded),
                    },
                    a.result,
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
