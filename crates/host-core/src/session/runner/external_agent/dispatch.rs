//! Probe resume before the business prompt. Only replaceable sessions may rebind.
use super::*;
use crate::session::history_projection::{
    BootstrapError, ProjectionScope, pack_external_text_bootstrap, project_external_structured,
    select_history,
};

pub(super) fn interrupted() -> Fault {
    err(
        FaultKind::TurnModelRequestFailed,
        "external Turn interrupted before dispatch",
    )
}

fn resume(
    state: &mut SessionState,
    req: &mut ExternalAgentTurnRequest,
    reference: ExternalSessionRef,
    coverage: ExternalHistoryCoverage,
    restore_if_unsent: Option<ExternalCheckpoint>,
) {
    let turn = &mut state
        .runner
        .active
        .as_mut()
        .expect("owned Turn")
        .external_turn;
    req.history_mode = ExternalTurnHistoryMode::Resume {
        reference: reference.clone(),
    };
    turn.coverage = Some(coverage);
    turn.resume = restore_if_unsent;
    turn.register_remote(reference);
}

// Setup has no business input, including the current-input footer of a text bootstrap.
async fn prepare(
    resources: &BoundExternalAgentResources,
    req: &mut ExternalAgentTurnRequest,
) -> ExternalPrepareOutcome {
    let prompt = std::mem::take(&mut req.prompt_text);
    let history = if matches!(
        req.history_mode,
        ExternalTurnHistoryMode::TextBootstrap { .. }
    ) {
        Some(std::mem::replace(
            &mut req.history_mode,
            ExternalTurnHistoryMode::Fresh,
        ))
    } else {
        None
    };
    let outcome = resources.runner.prepare_session(req).await;
    req.prompt_text = prompt;
    if let Some(history) = history {
        req.history_mode = history;
    }
    outcome
}

fn bootstrap(
    session: &SessionController,
    req: &ExternalAgentTurnRequest,
    resources: &BoundExternalAgentResources,
) -> Result<(ExternalTurnHistoryMode, ExternalHistoryCoverage), Fault> {
    let invalid = || {
        err(
            FaultKind::SessionHistoryLoadFailed,
            "invalid external bootstrap history",
        )
    };
    // The frame serializer may consult live team/prompt owners; invoke it outside the Session lock.
    let strict = resources.runner.recovery_scope().is_some();
    let (entries, tree, start_record, history_scope, bootstrap_fit, origin) = {
        let state = session.lock();
        let active = state.runner.active.as_ref().expect("owned Turn");
        (
            state.transcript.records.clone().ok_or_else(invalid)?,
            state.transcript.tree.clone(),
            active.start_record,
            active.history_scope,
            active.bootstrap_fit,
            strict.then(|| {
                (
                    active.info.config.source.clone(),
                    state.transcript.inherited_len,
                    state.legacy_origin.clone(),
                    state.info.binding_revision == 0 && state.info.forked_from.is_none(),
                )
            }),
        )
    };
    let scope = if let Some((source, inherited, legacy, original_owner)) = origin {
        // Only a strict Fresh candidate needs this check. Search the physical journal,
        // not just the current route: switching branches cannot undo a dispatch.
        let own = entries
            .get(inherited as usize..start_record)
            .ok_or_else(invalid)?;
        if own.iter().rev().any(|record| {
            matches!(
                record.entry,
                HistoryEntry::TurnFinished {
                    remote_delivery: Some(
                        RemoteDeliveryState::Delivered
                            | RemoteDeliveryState::UncertainOrInterrupted
                    ),
                    ..
                } | HistoryEntry::Runtime { .. }
                    | HistoryEntry::Partial { .. }
                    | HistoryEntry::ExternalCompaction { .. }
            ) && transcript::resolve_record_execution(record, legacy.as_ref())
                // As in fork export, only the original owner can attribute pre-origin rows.
                .map_or(original_owner, |execution| execution.source == source)
        }) {
            return Err(err(
                FaultKind::SessionConfigConflict,
                "prior external dispatch has no recoverable session ID; use /new or /fork",
            ));
        }
        ProjectionScope::StrictBootstrap {
            end_record_exclusive: start_record,
        }
    } else {
        ProjectionScope::PriorToTurn {
            end_record_exclusive: start_record,
        }
    };
    let selection = select_history(&entries, &tree, scope, history_scope).map_err(|_| invalid())?;
    if selection.items.is_empty() {
        return Ok((ExternalTurnHistoryMode::Fresh, selection.coverage));
    }
    if resources.capabilities.structured_history_replay {
        let entries = project_external_structured(&selection).map_err(|_| invalid())?;
        return Ok((
            ExternalTurnHistoryMode::StructuredBootstrap { entries },
            selection.coverage,
        ));
    }
    let limit = resources.runner.text_bootstrap_limit_bytes();
    let packed = pack_external_text_bootstrap(
        &selection,
        &req.prompt_text,
        bootstrap_fit,
        limit,
        |text, _, writer| {
            resources.runner.write_text_bootstrap_frame(
                &req.turn_id,
                text,
                &req.prompt_fragments,
                writer,
            )
        },
    )
    .map_err(|error| {
        let kind = match error {
            BootstrapError::CapacityExceeded(_) => FaultKind::SessionHistoryCapacityExceeded,
            BootstrapError::InvalidHistory => FaultKind::SessionHistoryLoadFailed,
            _ => FaultKind::TurnInternalUnexpected,
        };
        err(kind, error.to_string())
    })?;
    debug_assert!(packed.payload_bytes <= limit);
    Ok((
        ExternalTurnHistoryMode::TextBootstrap {
            packed_prompt: packed.text,
        },
        packed.coverage,
    ))
}

impl SessionController {
    pub(super) fn external_sink(
        self: &Arc<Self>,
        turn_id: &TurnId,
        resources: &BoundExternalAgentResources,
        cancellation: &CancellationToken,
        steer_tx: mpsc::Sender<()>,
    ) -> Arc<SessionExternalAgentSink> {
        Arc::new(SessionExternalAgentSink {
            session: self.clone(),
            turn_id: turn_id.clone(),
            resources: resources.clone(),
            cancellation: cancellation.clone(),
            coordinator: ExternalTurnCoordinator::default(),
            steer_tx,
            callbacks: tokio::sync::RwLock::new(true),
        })
    }

    async fn begin_external(
        &self,
        resources: &BoundExternalAgentResources,
        req: &mut ExternalAgentTurnRequest,
    ) -> Result<bool, Fault> {
        let instance = resources.runner.extension_instance_id();
        let scope = resources.runner.recovery_scope();
        if scope.is_some_and(|s| {
            s.trim().is_empty()
                || resources.capabilities.resume_capability != ExternalResumeCapability::Durable
        }) {
            return Err(source_mismatch());
        }
        let _io = self.metadata_lock.lock().await;
        if self.lock().external.unscoped_recovery() {
            self.protect_remote(None).await?;
        }
        // A prior binding write was published without a confirmed directory sync.
        // Confirm it before letting another strict Turn enter the driver.
        if scope.is_some() && self.lock().metadata.recovery_needs_sync {
            let record = self.lock().metadata.record_base.clone();
            self.save_record(record).await?;
            self.lock().metadata.recovery_needs_sync = false;
        }
        let (checkpoint, valid, promotion) = {
            let mut state = self.lock();
            let active = state
                .runner
                .active
                .as_ref()
                .filter(|a| a.info.id == req.turn_id && a.external_current(&state))
                .ok_or_else(interrupted)?;
            let source = &active.info.config.source;
            if state.external.creation.is_some()
                && (scope.is_some() || state.external.protects_source(source))
            {
                return Err(creation_unknown());
            }
            let checkpoint = ExternalCheckpoint::current(&state);
            let ExternalContinuity::Confirmed { reference, .. } = &checkpoint.continuity else {
                if let Some(saved) = &state.external.recovery
                    && (scope.is_some() || &saved.reference.external_agent == source)
                {
                    if !continuity::valid_reference(resources, source, &saved.reference) {
                        return Err(source_mismatch());
                    }
                    ExternalRecovery::bind(&state, &saved.reference, scope)?;
                    state.external.check_replay(source, active.history_scope)?;
                    let reference = saved.reference.clone();
                    resume(
                        &mut state,
                        req,
                        reference,
                        ExternalHistoryCoverage::Unknown {},
                        None,
                    );
                }
                return Ok(false);
            };
            state.external.check_replay(source, active.history_scope)?;
            let compatible = resources.capabilities.accepts_checkpoint(
                source,
                &resources.resume_domain,
                instance,
                reference,
                checkpoint.instance,
            );
            if scope.is_some() && !compatible {
                return Err(source_mismatch());
            }
            let promotion = ExternalRecovery::bind(&state, reference, scope)?;
            let valid = compatible && checkpoint.valid_prefix(&state, active.start_record);
            (checkpoint, valid, promotion)
        };
        self.save_external_checkpoint(ExternalCheckpoint::unconfirmed(promotion))
            .await?;
        if !valid && scope.is_none() {
            return Ok(true);
        }
        let mut state = self.lock();
        if let ExternalContinuity::Confirmed {
            reference,
            coverage,
            ..
        } = &checkpoint.continuity
        {
            resume(
                &mut state,
                req,
                reference.clone(),
                if valid {
                    *coverage
                } else {
                    ExternalHistoryCoverage::Unknown {}
                },
                valid.then_some(checkpoint),
            );
        }
        Ok(false)
    }

    async fn rebind_external(
        &self,
        binding: crate::PreparedTurnBinding,
        req: &mut ExternalAgentTurnRequest,
    ) -> Result<BoundExternalAgentResources, Fault> {
        let (old, config) = {
            let _io = self.metadata_lock.lock().await;
            let mut state = self.lock();
            let active = state
                .runner
                .active
                .as_ref()
                .filter(|a| a.info.id == req.turn_id && a.external_current(&state))
                .ok_or_else(interrupted)?;
            if active.external_turn.observed != HostObservedDelivery::NotStarted {
                return Err(err(
                    FaultKind::TurnModelRequestFailed,
                    "remote session missing after possible dispatch; input was not resent",
                ));
            }
            let old = state.external.retire_generation();
            let state = &mut *state;
            let active = state.runner.active.as_mut().expect("owned Turn");
            active.external_turn = ExternalTurnState::default();
            active.remote_generation = state.external.next_remote_generation;
            active.info.context_used_tokens = None;
            active.info.context_window_tokens = None;
            req.remote_generation = active.remote_generation;
            req.history_mode = ExternalTurnHistoryMode::Fresh;
            (old, active.info.config.clone())
        };
        self.close_external_generation_owned(old);
        if req.cancellation.is_cancelled() {
            return Err(interrupted());
        }
        let binding = binding.for_external_rebind(req.remote_generation);
        let rebound = self.prepare_resources(&config, binding.clone()).await;
        let handles = binding.take_rebound_cleanup();
        self.lock()
            .runner
            .active
            .as_mut()
            .expect("owned Turn")
            .tool_cleanup
            .extend(handles);
        let PreparedTurnResources::ExternalAgent(resources) = rebound? else {
            return Err(source_mismatch());
        };
        Ok(resources)
    }

    fn check_dispatch(&self, req: &ExternalAgentTurnRequest) -> Result<(), Fault> {
        let state = self.lock();
        if req.cancellation.is_cancelled()
            || !state.runner.active.as_ref().is_some_and(|a| {
                a.info.id == req.turn_id
                    && a.external_current(&state)
                    && a.remote_generation == req.remote_generation
                    && a.info.state == TurnState::Running
            })
        {
            return Err(interrupted());
        }
        Ok(())
    }

    pub(super) async fn dispatch_external(
        self: &Arc<Self>,
        resources: &mut BoundExternalAgentResources,
        binding: crate::PreparedTurnBinding,
        mut req: ExternalAgentTurnRequest,
        sink: &mut Arc<SessionExternalAgentSink>,
    ) -> Result<(), Fault> {
        let mut rebind = self.begin_external(resources, &mut req).await?;
        if matches!(req.history_mode, ExternalTurnHistoryMode::Resume { .. })
            && resources.capabilities.separate_session_prepare
        {
            self.check_dispatch(&req)?;
            match prepare(resources, &mut req).await {
                ExternalPrepareOutcome::Ready => (),
                ExternalPrepareOutcome::Failed(fault) => {
                    if fault.kind() == Some(FaultKind::SessionConfigConflict) {
                        self.lock()
                            .runner
                            .active
                            .as_mut()
                            .expect("owned Turn")
                            .external_turn
                            .identity_conflict = true;
                    }
                    return Err(fault);
                }
                ExternalPrepareOutcome::RemoteSessionNotFound { reason }
                    if resources.runner.recovery_scope().is_some() =>
                {
                    return Err(err(FaultKind::TurnExternalSessionNotFound, reason));
                }
                ExternalPrepareOutcome::RemoteSessionNotFound { .. } => rebind = true,
            }
        }
        if rebind {
            *sink.callbacks.write().await = false;
            *resources = self.rebind_external(binding, &mut req).await?;
            *sink = self.external_sink(
                &req.turn_id,
                resources,
                &req.cancellation,
                sink.steer_tx.clone(),
            );
            req.sink = sink.clone();
        }
        if matches!(req.history_mode, ExternalTurnHistoryMode::Fresh) {
            let (mode, coverage) = bootstrap(self, &req, resources)?;
            req.history_mode = mode;
            self.lock()
                .runner
                .active
                .as_mut()
                .expect("owned Turn")
                .external_turn
                .coverage = Some(coverage);
            if resources.capabilities.separate_session_prepare {
                self.check_dispatch(&req)?;
                match prepare(resources, &mut req).await {
                    ExternalPrepareOutcome::Ready => (),
                    ExternalPrepareOutcome::Failed(fault) => return Err(fault),
                    ExternalPrepareOutcome::RemoteSessionNotFound { reason } => {
                        let kind = if resources.runner.recovery_scope().is_some() {
                            FaultKind::TurnExternalSessionNotFound
                        } else {
                            FaultKind::TurnModelRequestFailed
                        };
                        return Err(err(kind, reason));
                    }
                }
            }
        }
        self.check_dispatch(&req)?;
        {
            let mut state = self.lock();
            let turn = &mut state
                .runner
                .active
                .as_mut()
                .expect("owned Turn")
                .external_turn;
            if turn.identity_conflict {
                return Err(source_mismatch());
            }
            turn.entering_runner();
        }
        let settlement = resources.runner.run_turn(req).await;
        *sink.callbacks.write().await = false;
        let instance = resources.runner.extension_instance_id();
        let mut state = self.lock();
        let active = state.runner.active.as_mut().expect("owned Turn");
        active.external_turn.record_settlement(
            settlement,
            resources,
            &active.info.config.source,
            instance,
        )
    }
    pub(super) fn has_pending_external_agent_steering(&self, turn_id: &TurnId) -> bool {
        self.external_agent_steering_ready(&self.lock(), turn_id)
    }

    fn external_agent_steering_ready(&self, state: &SessionState, turn_id: &TurnId) -> bool {
        let has_running_tools = state.live_output.turns.get(turn_id).is_some_and(|out| {
            out.tools
                .values()
                .any(|t| t.data.state.state != ToolCallState::Finished && t.data.result.is_none())
        });
        self.schedulable(state)
            && !has_running_tools
            && state
                .runner
                .active
                .as_ref()
                .is_some_and(|a| &a.info.id == turn_id && a.info.state == TurnState::Running)
            && state.inbox.has_any_next_step()
    }

    pub(super) fn consume_external_agent_steering(&self, turn_id: &TurnId) -> Option<String> {
        let (text, records) = {
            let mut state = self.lock();
            if !self.external_agent_steering_ready(&state, turn_id) {
                return None;
            }
            let batch = take_batch(&mut state, false, turn_id);
            let text = format_external_agent_input_batch(&batch);
            let records = self.accept_bound_inputs(&mut state, batch);
            self.publish(&mut state);
            (text, records)
        };
        diagnostic::emit(records);
        (!text.trim().is_empty()).then_some(text)
    }
}
