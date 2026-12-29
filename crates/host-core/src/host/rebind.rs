//! Session ownership moves use a short admission gate and an owned reservation.
//! No synchronous lock survives disk I/O or extension configuration validation.
use super::registry::PendingReconcile;
use super::*;
use crate::configuration::{OwnerResources, PublishedConfiguration};
use crate::observation::{ObservationEvent, StateEvent};
use crate::persistence::DiskWriteError;
use crate::session::{RebindSessionSnapshot, history_projection::estimate_tokens};
use crate::usage::SessionUsageSink;
use std::panic::{AssertUnwindSafe, catch_unwind};

fn same_native_provider(config: &HostConfig, old: &ModelRef, new: &ModelRef) -> bool {
    let provider = |id: &ModelRef| {
        let model = config.models.iter().find(|m| &m.model == id)?;
        config
            .provider_for(model)?
            .api
            .compatible_with_source(&AgentSource::Native)
            .then_some(model.provider.as_str())
    };
    matches!((provider(old), provider(new)), (Some(a), Some(b)) if a == b)
}

#[cfg(test)]
mod tests;

fn invalid(msg: impl Into<String>) -> Fault {
    Fault::new(FaultKind::SessionConfigInvalid, msg)
}
fn stale() -> Fault {
    Fault::new(
        FaultKind::SessionRebindPreviewStale,
        "Session rebind preview is stale",
    )
}
fn worker_failed(_: tokio::task::JoinError) -> Fault {
    Fault::new(
        FaultKind::HostInternalUnexpected,
        "Session ownership worker terminated",
    )
}
fn require_reconcile() -> Fault {
    Fault::new(
        FaultKind::SessionReconcileRequired,
        "Reconcile the uncertain Session binding before continuing",
    )
}

fn apply<T: Clone>(value: &mut Option<T>, patch: &NullablePatch<T>) {
    match patch {
        NullablePatch::Unchanged => {}
        NullablePatch::Set(v) => *value = Some(v.clone()),
        NullablePatch::Clear => *value = None,
    }
}

struct Candidate {
    config: SessionConfig,
    compatible: bool,
    context_window: Option<u64>,
}
impl Candidate {
    async fn build(
        snapshot: Arc<PublishedConfiguration>,
        mut config: SessionConfig,
        target: AgentConfig,
        overrides: &RebindOverrides,
    ) -> Result<Self, Fault> {
        config.source = target.source;
        config.external_agent = target.external_agent;
        config.role = target.role;
        config.instructions = target.instructions;
        config.execution = target.session_defaults.execution;
        config.tools = target.session_defaults.tools;
        if let Some(model) = &overrides.model {
            config.model = model.clone();
        }
        if let Some(reasoning) = overrides.reasoning {
            config.reasoning = reasoning;
        }
        apply(&mut config.workspace, &overrides.workspace);
        apply(&mut config.web_search, &overrides.web_search);
        let model = snapshot
            .config
            .models
            .iter()
            .find(|m| m.model == config.model);
        let compatible = model
            .and_then(|m| snapshot.config.provider_for(m))
            .is_none_or(|p| p.api.compatible_with_source(&config.source));
        let context_window = model.map(|m| m.context_window);
        config.validate().map_err(|e| invalid(e.to_string()))?;
        if compatible {
            let resources = ConfigurationOwner::resources(&snapshot)?;
            crate::runtime_resources::external_agent_config::normalize_session(
                snapshot.extensions.as_deref(),
                &mut config,
            )
            .await?;
            config = tokio::task::spawn_blocking(move || resources.prepare_session_config(config))
                .await
                .map_err(worker_failed)??;
        }
        Ok(Self {
            config,
            compatible,
            context_window,
        })
    }
}

struct Reservation {
    host: Arc<Host>,
    session: Arc<SessionController>,
    pending: PendingReconcile,
    barrier: Option<u64>,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if let Some(id) = self.barrier {
            self.session.release_rebind_barrier(id);
        }
        let mut gate = self.host.coordinate();
        gate.rebind_reservations.remove(&self.pending.session_id);
        gate.pinned_agents.remove(&self.pending.from_agent_id);
        gate.pinned_agents.remove(&self.pending.to_agent_id);
        drop(gate);
        self.host.changed.notify_waiters();
    }
}
impl Reservation {
    fn uncertain(&self, barrier: u64, fault: Fault) -> Fault {
        self.session
            .mark_reconcile_required(barrier, self.pending.operation_id.clone(), fault);
        self.host
            .coordinate()
            .pending_reconciles
            .insert(self.session.id.clone(), self.pending.clone());
        require_reconcile()
    }
    fn publish_membership(&self, revision: BindingRevision) {
        let p = &self.pending;
        for (agent_id, change) in [
            (
                &p.from_agent_id,
                SessionMembershipChangeKind::Left {
                    to_agent_id: p.to_agent_id.clone(),
                },
            ),
            (
                &p.to_agent_id,
                SessionMembershipChangeKind::Entered {
                    from_agent_id: p.from_agent_id.clone(),
                },
            ),
        ] {
            self.host
                .access
                .observation
                .publish(ObservationEvent::State(StateEvent::Membership(
                    SessionMembershipChanged {
                        host_id: self.host.id.clone(),
                        host_incarnation: self.host.incarnation.clone(),
                        session_id: p.session_id.clone(),
                        agent_id: agent_id.clone(),
                        binding_revision: revision,
                        change,
                    },
                )));
        }
    }
    fn finish(self) {
        let host = self.host.clone();
        let old = host
            .lock_state()
            .agents
            .get(&self.pending.from_agent_id)
            .cloned();
        let op = self.pending.operation_id.clone();
        drop(self);
        if let Some(agent) = old {
            agent.try_retire_empty_owned(Some(&op));
        }
        host.remove_retired_agents_owned();
        host.ensure_retirement_watch();
    }
}
impl Host {
    pub(super) fn binding_agent(&self, id: &AgentId) -> Result<Arc<AgentOwner>, Fault> {
        self.lock_state()
            .agents
            .get(id)
            .cloned()
            .ok_or_else(|| Fault::new(FaultKind::HostAgentNotFound, "Agent not registered"))
    }
    fn target_info(
        &self,
        from: &AgentId,
        to: &AgentId,
        mode: StorageMode,
    ) -> Result<AgentInfo, Fault> {
        if from == to {
            return Err(invalid("Session is already bound to this Agent"));
        }
        let source = self.binding_agent(from)?.binding_info()?;
        let target = self.binding_agent(to)?.binding_info()?;
        if !matches!(
            source.lifecycle,
            AgentLifecycle::Active | AgentLifecycle::Stopped
        ) || target.lifecycle != AgentLifecycle::Active
        {
            return Err(Fault::new(
                FaultKind::AgentLifecycleUnavailable,
                "Rebind requires a settled source and active target Agent",
            ));
        }
        target
            .mode
            .session_mode(Some(mode))
            .map_err(|e| invalid(e.to_string()))?;
        Ok(target)
    }
    fn ensure_delegations_idle(&self, id: &SessionId) -> Result<(), Fault> {
        if self.collaboration.has_active_for_rebind(id) {
            return Err(Fault::new(
                FaultKind::SessionDelegationActive,
                "Active delegation or handoff prevents Session rebind",
            ));
        }
        Ok(())
    }
    pub async fn session_rebind_preview(
        &self,
        caller: &CallerContext,
        request: SessionRebindPreviewRequest,
    ) -> Result<SessionRebindPreview, Fault> {
        let s = self.session(caller, &request.target)?;
        let source = s.preview_rebind_state(caller)?;
        let target = self.target_info(&source.agent_id, &request.target_agent_id, source.mode)?;
        let (snapshot, _lease) = self.configuration.acquire_generation()?;
        let mut blocking_kinds = source.blockers;
        if self.collaboration.has_active_for_rebind(&s.id)
            && !blocking_kinds.contains(&RebindBlockerKind::DelegationActive)
        {
            blocking_kinds.push(RebindBlockerKind::DelegationActive);
        }
        let blocking_reasons = blocking_kinds
            .iter()
            .map(|kind| {
                match kind {
                    RebindBlockerKind::ActiveTurn => "Session has an active Turn",
                    RebindBlockerKind::Preparing => "Session preparation is pending",
                    RebindBlockerKind::Compacting => "Session is compacting",
                    RebindBlockerKind::PendingInputs => "Session has queued input",
                    RebindBlockerKind::PendingInteractions => "Session has a pending interaction",
                    RebindBlockerKind::DelegationActive => {
                        "Active delegation or handoff prevents Session rebind"
                    }
                    RebindBlockerKind::ReconcileRequired => "Session requires reconciliation",
                    RebindBlockerKind::Closing => "Session is closing or closed",
                    RebindBlockerKind::Blocked => "Session has an unresolved fault",
                    RebindBlockerKind::MetadataSaving => "Session metadata is not settled",
                    RebindBlockerKind::Other => "Session is busy",
                }
                .to_owned()
            })
            .collect();
        let suggested = target.config.session_defaults.model.clone();
        let candidate = Candidate::build(
            snapshot.clone(),
            source.config.clone(),
            target.config,
            &request.overrides,
        )
        .await?;
        let config = &candidate.config;
        let old = &source.config;
        let from = snapshot.selected_tool_names(&old.model, &old.tools)?;
        let to = snapshot.selected_tool_names(&config.model, &config.tools)?;
        let source_changed = old.source != config.source;
        let bytes = source.approx_bytes;
        let capacity_status = bytes.map_or(CapacityStatus::Unknown, |b| {
            estimate_tokens(b, candidate.context_window)
        });
        Ok(SessionRebindPreview {
            host_incarnation: self.incarnation.clone(),
            host_config_revision: snapshot.revision,
            session_id: s.id.clone(),
            binding_revision: source.binding_revision,
            session_config_revision: source.config_revision,
            source_agent_id: source.agent_id,
            target_agent_id: target.id,
            target_agent_config_revision: target.config_revision,
            route_generation: source.route_generation,
            history_position: source.history_position,
            source_changed,
            model_compatible: candidate.compatible,
            effective_model: candidate.compatible.then(|| config.model.clone()),
            suggested_model: (!candidate.compatible).then_some(suggested),
            effective_workspace: config.workspace.clone(),
            effective_external_cwd_fallback: config.source.is_external()
                && config.workspace.is_none(),
            history_coverage: if source.cold_loaded {
                source.coverage
            } else {
                ExternalHistoryCoverage::Unknown {}
            },
            estimated_payload_bytes: bytes,
            estimated_tokens: bytes.map(|b| b.div_ceil(4)),
            target_context_window: candidate.context_window,
            capacity_status,
            tools_diff: RebindToolsDiff {
                added: to
                    .difference(&from)
                    .map(|name| (*name).to_owned())
                    .collect(),
                removed: from
                    .difference(&to)
                    .map(|name| (*name).to_owned())
                    .collect(),
            },
            approval_diff: (old.execution.approval != config.execution.approval).then_some(
                RebindApprovalDiff {
                    from: old.execution.approval,
                    to: config.execution.approval,
                },
            ),
            cross_backend_disclosure: source_changed
                || old.external_agent != config.external_agent
                || (old.source == AgentSource::Native
                    && !same_native_provider(&snapshot.config, &old.model, &config.model)),
            blocking_reasons,
            blocking_kinds,
            overrides: request.overrides,
        })
    }
    fn reserve(
        &self,
        gate: &mut HostCoordinationLock,
        session: Arc<SessionController>,
        pending: PendingReconcile,
    ) -> Result<Reservation, Fault> {
        gate.ensure_unpinned(&pending.from_agent_id)?;
        gate.ensure_unpinned(&pending.to_agent_id)?;
        if gate.rebind_reservations.contains(&session.id) || self.config_state().saving {
            return Err(Fault::new(
                FaultKind::SessionBusy,
                "Ownership or configuration change in progress",
            ));
        }
        let host = self.access.host_owned()?;
        gate.rebind_reservations.insert(session.id.clone());
        gate.pinned_agents.insert(pending.from_agent_id.clone());
        gate.pinned_agents.insert(pending.to_agent_id.clone());
        Ok(Reservation {
            host,
            session,
            pending,
            barrier: None,
        })
    }
    pub async fn session_rebind(
        &self,
        caller: &CallerContext,
        request: SessionRebindRequest,
    ) -> Result<SessionRebindReceipt, Fault> {
        // Authenticate before disclosing any delegation facts. This probe avoids
        // fencing an already-busy Session; the second probe is authoritative.
        self.access.accept_business(caller, || Ok(()))?;
        self.ensure_delegations_idle(&request.target.session_id)?;
        let (reservation, source, target, snapshot, lease) = self
            .access
            .accept_business(caller, || {
                let mut gate = self.coordinate();
                let s = self.lookup_session(&request.target.session_id)?;
                let (snapshot, lease) = self.configuration.acquire_generation()?;
                if self.incarnation != request.expected_host_incarnation
                    || snapshot.revision != request.expected_host_config_revision
                {
                    return Err(stale());
                }
                s.check_binding_owned(request.binding)?;
                let from_agent_id = s.agent_id();
                let target =
                    self.target_info(&from_agent_id, &request.target_agent_id, s.storage_mode())?;
                if target.config_revision != request.expected_target_agent_config_revision {
                    return Err(stale());
                }
                let pending = PendingReconcile {
                    session_id: s.id.clone(),
                    from_agent_id,
                    to_agent_id: target.id.clone(),
                    operation_id: request.operation_id.clone(),
                };
                let barrier = gate.next_barrier.checked_add(1).ok_or_else(stale)?;
                gate.next_barrier = barrier;
                let mut reservation = self.reserve(&mut gate, s.clone(), pending)?;
                drop(gate);
                let source = s.try_acquire_rebind_barrier(barrier, request.binding)?;
                reservation.barrier = Some(barrier);
                if source.agent_id != reservation.pending.from_agent_id
                    || source.config_revision != request.expected_session_config_revision
                    || source.route_generation != request.expected_route_generation
                    || source.history_position != request.expected_history_position
                {
                    return Err(stale());
                }
                Ok((reservation, source, target, snapshot, lease))
            })
            .map_err(|fault| {
                if fault.kind() == Some(FaultKind::SessionBusy)
                    && let Err(active) = self.ensure_delegations_idle(&request.target.session_id)
                {
                    return active;
                }
                fault
            })?;
        // The barrier rejects new admissions before we inspect registry facts.
        // Dropping the reservation also releases the Session barrier on conflict.
        self.ensure_delegations_idle(&reservation.session.id)?;
        reservation
            .session
            .promote_rebind_barrier(reservation.barrier.expect("installed rebind barrier"))?;
        tokio::spawn(async move {
            let _lease = lease;
            reservation.run(source, target, snapshot, request).await
        })
        .await
        .map_err(worker_failed)?
    }
    pub async fn session_reconcile(
        &self,
        caller: &CallerContext,
        request: SessionReconcileRequest,
    ) -> Result<SessionReconcileReceipt, Fault> {
        let reservation = self.access.accept_business(caller, || {
            let mut gate = self.coordinate();
            let id = &request.target.session_id;
            let pending = gate
                .pending_reconciles
                .get(id)
                .filter(|p| {
                    p.operation_id == request.reconcile_operation_id
                        && self.incarnation == request.host_incarnation
                })
                .cloned()
                .ok_or_else(stale)?;
            self.reserve(&mut gate, self.lookup_session(id)?, pending)
        })?;
        tokio::spawn(async move {
            let host = &reservation.host;
            let p = &reservation.pending;
            let result = reservation
                .session
                .reconcile_from_disk(&p.operation_id, |id| {
                    if id != &p.from_agent_id && id != &p.to_agent_id {
                        return Err(require_reconcile());
                    }
                    let agent = host.binding_agent(id)?;
                    let info = agent.binding_info()?;
                    Ok((
                        info.config_revision,
                        agent.agent_prompts.clone(),
                        agent.enabled.clone(),
                        agent.lifecycle_epoch(),
                    ))
                })
                .await?;
            if result.resolved_agent_id == p.to_agent_id {
                if let Ok(resources) = host.configuration.current() {
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        resources.clear_team_tail(&p.session_id)
                    }));
                }
                reservation.publish_membership(result.binding_revision);
            }
            host.coordinate().pending_reconciles.remove(&p.session_id);
            let receipt = SessionReconcileReceipt {
                host_id: host.id.clone(),
                host_incarnation: host.incarnation.clone(),
                session_id: p.session_id.clone(),
                operation_id: request.operation_id,
                result,
            };
            reservation.finish();
            Ok(receipt)
        })
        .await
        .map_err(worker_failed)?
    }
}

impl Reservation {
    async fn run(
        self,
        source: RebindSessionSnapshot,
        target: AgentInfo,
        snapshot: Arc<PublishedConfiguration>,
        request: SessionRebindRequest,
    ) -> Result<SessionRebindReceipt, Fault> {
        let host = &self.host;
        let s = &self.session;
        let barrier = self.barrier.expect("reserved binding");
        let resources = ConfigurationOwner::resources(&snapshot)?;
        let candidate =
            Candidate::build(snapshot, source.config, target.config, &request.overrides).await?;
        if !candidate.compatible {
            return Err(invalid(
                "Select a model compatible with the target Agent source",
            ));
        }
        let (route, eof, coverage, bytes) = s.load_cold_history_for_rebind(barrier).await?;
        if source
            .route_generation
            .is_some_and(|expected| expected != route)
            || source
                .history_position
                .is_some_and(|expected| expected != eof)
            || (!source.cold_history_loaded
                && (matches!(
                    coverage,
                    ExternalHistoryCoverage::Unknown {}
                        | ExternalHistoryCoverage::CompactHandoff { .. }
                        | ExternalHistoryCoverage::ExplicitTrimmed { .. }
                ) || bytes.is_some_and(|b| {
                    matches!(
                        estimate_tokens(b, candidate.context_window),
                        CapacityStatus::EstimatedExceeds { .. }
                    )
                })))
        {
            return Err(stale());
        }
        debug_assert_eq!(s.storage_mode(), source.mode);
        let agent = host.binding_agent(&target.id)?;
        let config = candidate.config;
        let plan = s.prepare_rebind_record(
            barrier,
            &target.id,
            target.config_revision,
            config.clone(),
            eof,
        )?;
        let epoch = agent.lifecycle_epoch();
        let persist = s.persist_rebind_record(plan.record.clone());
        #[cfg(test)]
        let persist = tests::inject_sync_failure(&s.id, persist);
        match persist.await {
            Err(DiskWriteError::NotPublished(f)) => return Err(f),
            Err(DiskWriteError::UncertainSync(f)) => return Err(self.uncertain(barrier, f)),
            Ok(()) => {}
        }
        // The Host registry indexes this controller by stable ID and reads
        // its published binding. This commit switches both views together.
        let output = s.commit_rebind_in_memory(
            barrier,
            target.id.clone(),
            target.config_revision,
            agent.agent_prompts.clone(),
            agent.enabled.clone(),
            epoch,
            config.clone(),
            plan.record,
        );
        debug_assert_eq!(output.binding_revision, source.binding_revision + 1);
        debug_assert_eq!(output.binding_revision, plan.binding_revision);
        debug_assert_eq!(output.config_revision, plan.config_revision);
        // The controller publishes Session state while changing its binding.
        self.publish_membership(output.binding_revision);
        let _ = catch_unwind(AssertUnwindSafe(|| resources.clear_team_tail(&s.id)));
        let _ = catch_unwind(AssertUnwindSafe(|| {
            OwnerResources::from(host.configuration.clone())
                .close_external_session_generation(&s.id, output.old_remote_generation);
        }));
        let _ = catch_unwind(AssertUnwindSafe(|| s.finish_rebind_post_commit(barrier)));
        if let Some(labels) = output.labels {
            host.sync_labels(&labels);
        }
        let receipt = SessionRebindReceipt {
            host_id: host.id.clone(),
            host_incarnation: host.incarnation.clone(),
            operation_id: request.operation_id,
            session_id: s.id.clone(),
            result: SessionRebindResult {
                binding_revision: output.binding_revision,
                config_revision: output.config_revision,
                agent_id: target.id,
                effective_config: config,
                external_continuity: output.state_data.external_continuity,
            },
        };
        self.finish();
        Ok(receipt)
    }
}
