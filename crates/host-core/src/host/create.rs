use super::*;
use crate::persistence::disk;
use crate::runtime_resources::external_agent_config::{ConfigValidation, normalize};
use crate::storage::{AgentConfiguration, AgentData, AgentRecord};
use futures_util::FutureExt;
use minicore_host_runtime::diagnostics::Context;
use std::panic::AssertUnwindSafe;
use tokio::sync::oneshot;
use tracing::{Instrument, instrument::WithSubscriber};

macro_rules! ferr {
    ($k:ident, $m:expr) => {
        Fault::new(FaultKind::$k, $m)
    };
}

struct PreparedAgentCreation {
    req: AgentCreate,
    src: Option<AgentConfigurationSource>,
    validation: ConfigValidation,
}

impl Host {
    pub async fn create_agent_async(
        self: &Arc<Self>,
        c: &CallerContext,
        req: AgentCreate,
    ) -> Result<AgentCreateReceipt, Fault> {
        if c.is_automation() {
            return Err(crate::control::forbidden(
                "automation connection is not allowed to call this operation",
            ));
        }
        self.accept_agent_creation(Some(c), req, None).await
    }

    pub(super) async fn create_configured_agent_owned(
        self: &Arc<Self>,
        def: crate::config::AgentDefinition,
        op: OperationId,
    ) -> Result<AgentCreateReceipt, Fault> {
        let req = AgentCreate {
            operation_id: op,
            name: def.name,
            mode: StorageMode::Persistent,
            config: def.config,
            initial_message: None,
        };
        self.accept_agent_creation(None, req, Some(AgentConfigurationSource { key: def.key }))
            .await
    }

    async fn accept_agent_creation(
        self: &Arc<Self>,
        caller: Option<&CallerContext>,
        req: AgentCreate,
        src: Option<AgentConfigurationSource>,
    ) -> Result<AgentCreateReceipt, Fault> {
        let m = req.initial_message.as_ref();
        let ctx = Context {
            operation_id: Some(req.operation_id.clone()),
            message_id: m.map(|i| i.message_id.clone()),
            in_reply_to: m.and_then(|i| i.in_reply_to.clone()),
            ..self.diagnostic_context()
        };
        let mode = req.mode;
        let res: Result<AgentCreateReceipt, Fault> = async {
            req.validate()
                .map_err(|e| ferr!(AgentConfigInvalid, e.to_string()))?;
            if mode == StorageMode::Persistent && self.store().is_none() {
                return Err(ferr!(
                    HostStorageUnavailable,
                    "persistent Agents require persistent Host"
                ));
            }
            let rt = tokio::runtime::Handle::try_current().map_err(|_| {
                ferr!(
                    HostLifecycleUnavailable,
                    "creation requires live Tokio runtime"
                )
            })?;
            let mut req = req;
            let owner = self.resources_owned()?;
            let validation = if src.is_some() {
                ConfigValidation::prepared_directory(owner)?
            } else {
                let validation = ConfigValidation::acquire(owner.into())?;
                normalize(
                    validation.extensions.as_deref(),
                    &req.config.source,
                    &mut req.config.external_agent,
                )
                .await?;
                let resolver = validation.resolver.clone();
                req.config = rt
                    .spawn_blocking(move || resolver.prepare_agent_config(req.config))
                    .await
                    .map_err(|_| ferr!(HostInternalUnexpected, "validation task ended"))??;
                validation
            };
            let id = AgentId::new().map_err(|e| ferr!(HostInternalUnexpected, e.to_string()))?;
            let msg_id = req.initial_message.as_ref().map(|v| v.message_id.clone());
            let steps = AgentCreateSteps {
                agent: CreateStep::Running {},
                session: CreateStep::Pending {},
                message: msg_id.as_ref().map(|_| CreateStep::Pending {}),
            };
            let initial = AgentCreateReceipt {
                host_id: self.id.clone(),
                host_incarnation: self.incarnation.clone(),
                operation_id: req.operation_id.clone(),
                agent_id: None,
                session_id: None,
                message_id: msg_id,
                result: AgentCreateResult::without_delivery(steps),
            };
            let ((tx, rx), mut span, sub, cctx) = (
                oneshot::channel(),
                Some(ctx.span()),
                tracing::dispatcher::get_default(Clone::clone),
                ctx.clone(),
            );
            let admission = || {
                validation.check_current(FaultKind::HostConfigConflict)?;
                let mut st = self.lock_state();
                let dir = caller.is_none() && src.is_some();
                if st.lifecycle != HostLifecycle::Running
                    && !(dir
                        && matches!(
                            st.lifecycle,
                            HostLifecycle::Starting
                                | HostLifecycle::Draining
                                | HostLifecycle::Stopping
                        ))
                {
                    return Err(ferr!(
                        HostLifecycleUnavailable,
                        "Host is not accepting new Agents"
                    ));
                }
                st.creations.insert(id.clone(), initial);
                st.creating += 1;
                let (owner, tid) = (Arc::clone(self), id.clone());
                let origin = caller.map_or(SessionOrigin::User {}, CallerContext::session_origin);
                let task = rt.spawn(
                    async move {
                        let prepared = PreparedAgentCreation {
                            req,
                            src,
                            validation,
                        };
                        owner
                            .run_agent_creation_task(tid, prepared, cctx, origin, tx)
                            .await
                    }
                    .instrument(span.take().expect("span"))
                    .with_subscriber(sub),
                );
                st.create_tasks.insert(id, task);
                Ok(())
            };
            match caller {
                Some(c) => self.access.accept_business(c, admission)?,
                None => self.access.accept_internal_owned(admission)?,
            }
            rx.await.map_err(|_| {
                ferr!(
                    HostInternalUnexpected,
                    "creation owner ended without receipt"
                )
            })
        }
        .await;
        if let Err(f) = &res
            && caller.is_some()
        {
            self.creation_failure_record(ctx, mode, "admission", f, false)
                .emit();
        }
        res
    }

    async fn run_agent_creation_task(
        self: Arc<Self>,
        id: AgentId,
        prepared: PreparedAgentCreation,
        ctx: Context,
        origin: SessionOrigin,
        tx: oneshot::Sender<AgentCreateReceipt>,
    ) {
        let (key, mode) = (
            prepared.src.as_ref().map(|s| s.key.clone()),
            prepared.req.mode,
        );
        let outcome =
            AssertUnwindSafe(self.create_agent_work(id.clone(), prepared, ctx.clone(), origin))
                .catch_unwind()
                .await
                .unwrap_or_else(|_| {
                    Err((
                        "agent_creation",
                        ferr!(HostInternalUnexpected, "accepted Agent creation panicked"),
                    ))
                });
        let (receipt, diag) = match outcome {
            Ok(r) => (r, None),
            Err((phase, error)) => {
                let mut r = self
                    .lock_state()
                    .creations
                    .get(&id)
                    .expect("registered creation")
                    .clone();
                let c = Context {
                    agent_id: r.agent_id.clone(),
                    session_id: r.session_id.clone(),
                    ..ctx
                };
                let d = self.creation_failure_record(
                    c,
                    mode,
                    phase,
                    &error,
                    phase == "initial_session",
                );
                let mut s = r.result.steps.clone();
                if !s.agent.succeeded() {
                    (s.agent, s.session) =
                        (CreateStep::Failed { error }, CreateStep::NotAttempted {});
                } else if !s.session.succeeded() {
                    s.session = CreateStep::Failed { error };
                } else if s.message.is_some() {
                    s.message = Some(CreateStep::Failed { error });
                }
                if !s.session.succeeded() && s.message.is_some() {
                    s.message = Some(CreateStep::NotAttempted {});
                }
                r.result = AgentCreateResult::without_delivery(s);
                (r, Some(d))
            }
        };
        {
            let mut st = self.lock_state();
            if let Some(k) = key
                && receipt.agent_id.is_none()
                && let CreateStep::Failed { error } = &receipt.result.steps.agent
            {
                st.configuration_creation_failures.insert(k, error.clone());
            }
            let s = &receipt.result.steps;
            let keep = crate::agent::shutdown::creation_save_fault(&s.agent).is_some()
                || crate::agent::shutdown::creation_save_fault(&s.session).is_some();
            if keep {
                st.creations.insert(id.clone(), receipt.clone());
            } else {
                st.creations.remove(&id);
            }
            st.create_tasks.remove(&id);
            st.creating -= 1;
        }
        self.changed.notify_waiters();
        self.remove_retired_agents_owned();
        drop(self);
        crate::diagnostics::emit(diag);
        let _ = tx.send(receipt);
    }

    async fn create_agent_work(
        self: &Arc<Self>,
        id: AgentId,
        prepared: PreparedAgentCreation,
        ctx: Context,
        origin: SessionOrigin,
    ) -> Result<AgentCreateReceipt, (&'static str, Fault)> {
        let PreparedAgentCreation {
            req,
            src,
            validation,
        } = prepared;
        validation
            .check_current(FaultKind::HostConfigConflict)
            .map_err(|f| ("agent_creation", f))?;
        let (op, mode, cfg_creation) = (req.operation_id.clone(), req.mode, src.is_some());
        if !cfg_creation {
            self.access
                .ensure_execution_owned()
                .map_err(|f| ("agent_creation", f))?;
        }
        let res = self.resources_owned().map_err(|f| ("agent_creation", f))?;
        let agent = if mode == StorageMode::Persistent {
            let store = self
                .store()
                .as_ref()
                .expect("persistent Host")
                .agent(id.clone(), mode);
            let cfg = AgentConfiguration::from_values(req.name.clone(), req.config.clone(), src)
                .map_err(|e| ("agent_creation", ferr!(AgentConfigInvalid, e.to_string())))?;
            let rec = AgentRecord::new(
                id.clone(),
                self.id.clone(),
                AgentData {
                    configuration: cfg,
                    mode,
                    config_revision: 0,
                },
            );
            let (s, r) = (store.clone(), rec.clone());
            disk(FaultKind::HostStorageUnavailable, move || s.save(&r))
                .await
                .map_err(|f| ("agent_metadata_save", f))?;
            AgentOwner::from_record(
                rec,
                (req.name.clone(), req.config.clone()),
                store,
                self.incarnation.clone(),
                Arc::clone(&self.access),
                res,
            )
        } else {
            AgentOwner::new(
                id.clone(),
                self.id.clone(),
                self.incarnation.clone(),
                req.name.clone(),
                req.config.clone(),
                Arc::clone(&self.access),
                res,
            )
        };
        let agent = agent
            .with_change_signal(Arc::clone(&self.changed))
            .hold_root(
                self.store()
                    .as_ref()
                    .map(|s| Arc::new(s.clone()) as Arc<dyn Send + Sync>),
            );
        agent.begin_initial_creation();
        {
            let mut st = self.lock_state();
            st.agents.insert(id.clone(), Arc::clone(&agent));
            let r = st.creations.get_mut(&id).expect("registered creation");
            (r.agent_id, r.result.steps.agent, r.result.steps.session) = (
                Some(id.clone()),
                CreateStep::Succeeded {},
                CreateStep::Running {},
            );
        }
        self.agent_created_record(
            Context {
                agent_id: Some(id.clone()),
                ..ctx
            },
            mode,
        )
        .emit();
        if !self.access.execution_allowed_owned() {
            agent.begin_host_shutdown_owned(true, None);
        }
        let s = agent
            .create_initial_session_owned(
                op.clone(),
                validation,
                req.initial_message,
                cfg_creation,
                origin,
            )
            .await;
        agent.finish_initial_creation();
        agent.try_retire_empty_owned(Some(&op));
        let s = s.map_err(|f| ("initial_session", f))?;
        let mut r = self
            .lock_state()
            .creations
            .get(&id)
            .expect("registered creation")
            .clone();
        r.session_id = s.session_id;
        let steps = AgentCreateSteps {
            agent: CreateStep::Succeeded {},
            session: s.result.steps.session,
            message: s.result.steps.message,
        };
        r.result = match s.result.accepted {
            Some(facts) => {
                AgentCreateResult::accepted(steps, facts).expect("accepted child receipt")
            }
            None => AgentCreateResult::without_delivery(steps),
        };
        Ok(r)
    }

    pub async fn create_session_async(
        self: &Arc<Self>,
        c: &CallerContext,
        req: SessionCreate,
    ) -> Result<SessionCreateReceipt, Fault> {
        self.check_agent_host(c, &req.target.host_id)?;
        self.agent_allowed(c, AutomationMethod::SessionCreate, &req.target.agent_id)?
            .create_session_async(c, req)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{UnusedResources, control::AutomationPolicy, extensions::ExtensionInstanceId};

    #[tokio::test]
    async fn automation_agent_create_is_denied_before_driver_resolution() {
        let host = Host::memory(Arc::new(UnusedResources("no execution"))).unwrap();
        let automation = host
            .access
            .connect_automation(
                Arc::new(AutomationPolicy {
                    id: "fixture".parse().unwrap(),
                    agents: [AgentId::new().unwrap()].into(),
                    allow_steer: false,
                    allow_delegate: false,
                    allow_root_delegate: false,
                    allow_message_events: false,
                    allow_output_events: false,
                }),
                0,
                ExtensionInstanceId(1),
            )
            .unwrap();
        let request = AgentCreate {
            operation_id: OperationId::new().unwrap(),
            name: "missing driver".into(),
            mode: StorageMode::Memory,
            config: AgentConfig {
                source: AgentSource::External("missing".parse().unwrap()),
                ..AgentConfig::default()
            },
            initial_message: None,
        };
        let denied = host
            .create_agent_async(&automation.caller(), request.clone())
            .await
            .unwrap_err();
        assert_eq!(denied.kind(), Some(FaultKind::HostAccessForbidden));
        assert_eq!(denied.code(), 1004);
        let human = host.connect().unwrap();
        let missing = host
            .create_agent_async(&human.caller(), request)
            .await
            .unwrap_err();
        assert_eq!(missing.kind(), Some(FaultKind::AgentConfigInvalid));
        assert!(
            missing
                .message()
                .contains("driver missing is not registered")
        );
    }
}
