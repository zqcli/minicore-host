use super::fork::SessionForkSeed;
use super::*;
use crate::runtime_resources::external_agent_config::{ConfigValidation, normalize_session};
use crate::{CreateAliasReservation, InitialDelegation};
use futures_util::FutureExt;
use minicore_host_runtime::diagnostics::Context;
use std::panic::AssertUnwindSafe;
use tokio::sync::oneshot;
use tracing::{Instrument, instrument::WithSubscriber};

pub(super) enum CreationOrigin {
    SessionRequest,
    Initial {
        validation: ConfigValidation,
        cfg_creation: bool,
    },
}

struct PreparedSession {
    validation: ConfigValidation,
    initial: bool,
    session_origin: SessionOrigin,
    created_by_session_id: Option<SessionId>,
    initial_delegation: Option<InitialDelegation>,
    alias_reservation: Option<CreateAliasReservation>,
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
        self.create_session_with_delegation(c, req, None, None)
            .await
    }
    pub(crate) async fn create_session_with_delegation(
        self: &Arc<Self>,
        c: &CallerContext,
        req: SessionCreate,
        delegation: Option<InitialDelegation>,
        alias_reservation: Option<CreateAliasReservation>,
    ) -> Result<SessionCreateReceipt, Fault> {
        let creator = match c.source() {
            MessageSource::Agent { source, .. } => Some(source.session_id),
            _ => None,
        };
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
            c.session_origin(),
            None,
            creator,
            delegation,
            alias_reservation,
        )
        .await
    }
    pub(crate) async fn create_initial_session_owned(
        self: &Arc<Self>,
        op: OperationId,
        validation: ConfigValidation,
        msg: Option<MessageInput>,
        cfg_creation: bool,
        session_origin: SessionOrigin,
    ) -> Result<SessionCreateReceipt, Fault> {
        let origin = CreationOrigin::Initial {
            validation,
            cfg_creation,
        };
        self.create_session_internal(
            None,
            op,
            SessionOptions::default(),
            msg,
            origin,
            session_origin,
            None,
            None,
            None,
            None,
        )
        .await
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn create_session_internal(
        self: &Arc<Self>,
        caller: Option<&CallerContext>,
        op: OperationId,
        opts: SessionOptions,
        msg: Option<MessageInput>,
        origin: CreationOrigin,
        session_origin: SessionOrigin,
        fork: Option<SessionForkSeed>,
        created_by_session_id: Option<SessionId>,
        mut initial_delegation: Option<InitialDelegation>,
        mut alias_reservation: Option<CreateAliasReservation>,
    ) -> Result<SessionCreateReceipt, Fault> {
        let m = msg
            .as_ref()
            .or_else(|| initial_delegation.as_ref().map(|d| &d.input));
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
            if let Some(policy) = caller.and_then(CallerContext::automation_policy)
                && (!policy.allows_agent(&self.id)
                    || opts.overrides.as_ref().is_some_and(|ov| !ov.0.is_empty())
                    || msg.is_some())
            {
                return Err(forbidden("automation cannot create this Session"));
            }
            let (validation, initial, cfg_creation) = match origin {
                CreationOrigin::SessionRequest => (
                    ConfigValidation::acquire(self.resources_owned()?)?,
                    false,
                    false,
                ),
                CreationOrigin::Initial {
                    validation,
                    cfg_creation,
                } => (validation, true, cfg_creation),
            };
            if !cfg_creation && fork.is_none() && source.is_external() {
                validation.resolver.ensure_driver(&source)?;
            }
            let accept = || {
                self.accept_session_creation(
                    op,
                    opts,
                    msg,
                    validation,
                    initial,
                    cfg_creation,
                    session_origin,
                    fork,
                    created_by_session_id,
                    &mut initial_delegation,
                    &mut alias_reservation,
                    &source,
                    ctx.clone(),
                    &mut span,
                )
            };
            match caller {
                Some(c) => {
                    self.access
                        .accept_business_allowed(c, AutomationMethod::SessionCreate, accept)
                }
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
        validation: ConfigValidation,
        initial: bool,
        cfg_creation: bool,
        session_origin: SessionOrigin,
        fork: Option<SessionForkSeed>,
        created_by_session_id: Option<SessionId>,
        initial_delegation: &mut Option<InitialDelegation>,
        alias_reservation: &mut Option<CreateAliasReservation>,
        source: &AgentSource,
        ctx: Context,
        span: &mut Option<tracing::Span>,
    ) -> Result<oneshot::Receiver<SessionCreateReceipt>, Fault> {
        validation.check_current(FaultKind::SessionConfigConflict)?;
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
                || fork.is_some()
                || opts != SessionOptions::default()
                || s.creation_committed
                || s.info.config_revision != 0
                || s.info.mode != StorageMode::Persistent
                || s.info.configuration_source.is_none())
        {
            return Err(err(
                FaultKind::AgentConfigConflict,
                "directory creation requires the original persistent Agent and default Session",
            ));
        }
        if s.info.lifecycle != AgentLifecycle::Active
            && !(initial && s.info.lifecycle == AgentLifecycle::Creating)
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
        // Admission can fail under the connection gate. Keep the reservation
        // in the caller until all fallible checks have completed so its Drop
        // never re-enters the collaboration registry under the gate.
        let message_id = msg
            .as_ref()
            .or_else(|| initial_delegation.as_ref().map(|d| &d.input))
            .map(|m| m.message_id.clone());
        let prep = PreparedSession {
            created_by_session_id,
            initial_delegation: initial_delegation.take(),
            alias_reservation: alias_reservation.take(),
            validation,
            initial,
            session_origin,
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
            session: CreateStep::Running {},
            message: message_id.as_ref().map(|_| CreateStep::Pending {}),
        };
        let initial = SessionCreateReceipt {
            host_id: self.host_id.clone(),
            host_incarnation: self.incarnation.clone(),
            operation_id: op,
            agent_id: self.id.clone(),
            session_id: None,
            message_id,
            result: SessionCreateResult::without_delivery(steps),
        };
        s.creating += 1;
        s.executor = Some(rt.clone());
        s.creations.insert(id.clone(), initial);
        let ((tx, rx), owner, tid) = (oneshot::channel(), Arc::clone(self), id.clone());
        let task = rt.spawn(
            async move {
                let res = AssertUnwindSafe(owner.create_session_work(&tid, prep, msg, &ctx))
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
        self: Arc<Self>,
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
                        steps.message = Some(CreateStep::NotAttempted {});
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
        // Sending wakes the caller on another worker. Release this task's
        // Agent (and its data-root lease) before the caller can reopen it.
        drop(self);
        crate::diagnostics::emit(diag);
        let _ = tx.send(receipt);
    }

    async fn create_session_work(
        self: &Arc<Self>,
        work_id: &SessionId,
        mut prep: PreparedSession,
        msg: Option<MessageInput>,
        ctx: &Context,
    ) -> Result<(), (&'static str, Fault)> {
        if !prep.cfg_creation {
            self.access
                .ensure_execution_owned()
                .map_err(|f| ("resources", f))?;
        }
        let host = self.access.host_owned().map_err(|f| ("resources", f))?;
        let validation = prep.validation;
        // Directory preflight validated this exact default Session on the pinned
        // snapshot. Finishing its metadata write must not require a live process.
        if !prep.cfg_creation {
            if !prep.initial {
                normalize_session(validation.extensions.as_deref(), &mut prep.config)
                    .await
                    .map_err(|f| ("resources", f))?;
            }
            let resolver = validation.resolver.clone();
            prep.config =
                tokio::task::spawn_blocking(move || resolver.prepare_session_config(prep.config))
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
        validation
            .check_current(FaultKind::SessionConfigConflict)
            .map_err(|f| ("resources", f))?;
        let session = self
            .persist_new_session(
                &prep.id,
                mode,
                prep.agent_revision,
                prep.config,
                prep.prompt_inheritance,
                prep.session_origin,
                prep.created_by_session_id.clone(),
                prep.initial_delegation
                    .as_ref()
                    .and_then(|d| d.input.text.trim().lines().next())
                    .map(|first| {
                        first
                            .chars()
                            .filter(|c| !c.is_control())
                            .take(60)
                            .collect::<String>()
                    })
                    .filter(|title| !title.trim().is_empty()),
                prep.fork,
            )
            .await
            .map_err(|f| (save_phase, f))?
            .hold_root(self.root_lease())
            .notify_parent_on_change(Arc::clone(&self.changed));
        session.set_source_revision(prep.agent_revision);
        session.attach_agent_prompts(Arc::clone(&self.agent_prompts), prep.prompt_inheritance);
        session.attach_usage_sink(
            Arc::downgrade(&host) as std::sync::Weak<dyn crate::usage::SessionUsageSink>
        );
        if !self.access.execution_allowed_owned() {
            session.begin_host_shutdown_owned(true);
        }
        let managed = mode == StorageMode::Memory && prep.created_by_session_id.is_some();
        let has_initial = msg.is_some() || prep.initial_delegation.is_some();
        session.set_initial_delivery_pending(has_initial);
        let initial = prep.initial_delegation.map(|d| {
            let result = session.enqueue_delegation_owned(
                BindingExpectation::Current {},
                d.input,
                d.source,
                d.delegation,
                true,
                None,
            );
            (d.reservation, result)
        });
        if mode == StorageMode::Memory
            && let Some((_, Err(fault))) = &initial
        {
            return Err(("resources", fault.clone()));
        }
        let strategy = {
            let mut s = self.lock_state();
            host.register_session(Arc::clone(&session));
            let r = s.creations.get_mut(work_id).expect("registered creation");
            r.session_id = Some(session.id.clone());
            r.result.steps.session = CreateStep::Succeeded {};
            if r.result.steps.message.is_some() {
                r.result.steps.message = Some(CreateStep::Running {});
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
        // Flush pre-enqueued task acceptance only once the Session is addressable,
        // before its initial state and before releasing the first-Turn gate.
        session.publish_created(reason);
        if let Some(alias) = prep.alias_reservation {
            alias.confirm(session.id.clone());
        }
        let delivered = if let Some((reservation, result)) = initial {
            Some(result.map(|(accepted, at, record)| {
                record.emit();
                host.confirm_delegation(reservation, accepted.receiver(), at);
                accepted
            }))
        } else {
            msg.map(|m| session.send_owned(m))
        };
        if let Some(delivered) = delivered {
            session.set_initial_delivery_pending(false);
            session.wake_owned();
            let mut s = self.lock_state();
            let r = s.creations.get_mut(work_id).expect("registered creation");
            r.result = match delivered {
                Ok(a) => SessionCreateResult::accepted(
                    SessionCreateSteps {
                        session: CreateStep::Succeeded {},
                        message: Some(CreateStep::Succeeded {}),
                    },
                    a.result,
                )
                .expect("accepted creation"),
                Err(error) => SessionCreateResult::without_delivery(SessionCreateSteps {
                    session: CreateStep::Succeeded {},
                    message: Some(CreateStep::Failed { error }),
                }),
            };
        }
        if managed {
            host.collaboration
                .register_memory_managed(session.id.clone());
        }
        self.changed.notify_waiters();
        Ok(())
    }
}
