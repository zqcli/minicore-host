//! Explicit load, resume, pause, and residency transitions under the Session owner.
use super::*;
use tracing::instrument::WithSubscriber;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SessionControlAction {
    Load,
    Unload,
    Pause,
    Resume,
}

impl SessionController {
    fn start_load_owned(
        self: &Arc<Self>,
        state: &mut SessionState,
        resume: bool,
        operation: OperationId,
    ) -> Result<(), Fault> {
        let load_id =
            LoadId::new().map_err(|e| err(FaultKind::SessionInternalUnexpected, e.to_string()))?;
        Self::open(state)?;
        if state.runner.active.is_some()
            || state.runner.preparing
            || state.compactor.active.is_some()
        {
            return Err(err(
                FaultKind::SessionBusy,
                "Session still owns execution or compaction work",
            ));
        }
        Self::ensure_history_saved(state)?;
        state.transcript.cold_cache = None;
        state.runner.preparing = true;
        state.lifecycle.residency = Residency::Loading;
        state.lifecycle.resume_after_load = resume.then_some(state.lifecycle.pause_generation);
        let owner = Arc::clone(self);
        let runtime = state.runner.executor.clone().expect("checked runtime");
        let previous = state.runner.load_task.take();
        state.runner.load_task = Some(runtime.spawn(async move {
            if let Some(prev) = previous {
                let _ = prev.await;
            }
            let result = AssertUnwindSafe(owner.backend.load())
                .catch_unwind()
                .await
                .unwrap_or_else(|_| {
                    Err(err(
                        FaultKind::SessionHistoryLoadFailed,
                        "history loader failed unexpectedly",
                    ))
                });
            let (records, labels) =
                {
                    let mut state = owner.state.lock().expect("Session mutex poisoned");
                    let previous = state.lifecycle.lifecycle;
                    let schedule = diagnostics::Schedule::capture(&state);
                    state.runner.preparing = false;
                    let result = result.and_then(|history| state.replace_history_locked(history));
                    let failed = result.as_ref().err().map(|fault| {
                        diagnostics::history_failed(
                            minicore_host_runtime::diagnostics::Context {
                                operation_id: Some(operation.clone()),
                                ..diagnostic::session_context(&owner.identity())
                            },
                            fault,
                            "load",
                            state.controller_revision,
                        )
                    });
                    match result {
                        Ok(()) => {
                            state.transcript.loaded = true;
                            owner.checkpoint_activity_locked(&mut state);
                            if state.lifecycle.block_reason.as_ref().is_some_and(|f| {
                                f.kind() == Some(FaultKind::SessionHistoryLoadFailed)
                            }) {
                                state.lifecycle.block_reason = None;
                            }
                            if state.lifecycle.lifecycle == SessionLifecycle::Open
                                && !state.lifecycle.host_stopping
                                && owner.access.execution_allowed_owned()
                            {
                                state.lifecycle.load_id.get_or_insert(load_id);
                                state.lifecycle.residency = Residency::Loaded;
                                owner.finish_load_resume(&mut state);
                            } else {
                                state.lifecycle.resume_after_load = None;
                                state.lifecycle.residency = Residency::Unloaded;
                                state.lifecycle.load_id = None;
                                Self::finish_memory_close(&mut state);
                            }
                        }
                        Err(fault) => {
                            state.lifecycle.resume_after_load = None;
                            state.lifecycle.residency = Residency::Unloaded;
                            state.lifecycle.load_id = None;
                            state.transcript.loaded = false;
                            state.lifecycle.set_block_reason(fault);
                        }
                    }
                    owner.publish(&mut state);
                    let mut records: Vec<_> = failed
                        .map(|r| r.published(state.controller_revision, state.runner_revision))
                        .into_iter()
                        .collect();
                    records.extend(owner.closed_record(&state, previous));
                    records.extend(owner.scheduling_record(
                        &state,
                        schedule,
                        "load_finished",
                        Some(&operation),
                    ));
                    records.extend(owner.pause_transition_record(
                        &state,
                        schedule,
                        "load_finished",
                        Some(&operation),
                    ));
                    let labels = Self::labels_from_state(&state, None);
                    (records, labels)
                };
            owner.push_usage_labels(labels);
            owner.catch_up_loaded_usage();
            diagnostic::emit(records);
            owner.handoff_delegation_owned();
            owner.wake();
        }));
        self.publish(state);
        Ok(())
    }

    fn start_flush_resume_owned(
        self: &Arc<Self>,
        state: &mut SessionState,
        operation: OperationId,
    ) -> Result<(), Fault> {
        Self::open(state)?;
        if state.runner.active.is_some()
            || state.runner.preparing
            || state.compactor.active.is_some()
        {
            return Err(err(
                FaultKind::SessionBusy,
                "Session still owns execution or compaction work",
            ));
        }
        state.runner.preparing = true;
        state.lifecycle.resume_after_load = Some(state.lifecycle.pause_generation);
        let owner = Arc::clone(self);
        let runtime = state.runner.executor.clone().expect("checked runtime");
        let previous = state.runner.append_task.take();
        state.runner.append_task = Some(
            runtime.spawn(
                async move {
                    if let Some(prev) = previous {
                        let _ = prev.await;
                    }
                    let _guard = owner.append_lock.lock().await;
                    let (confirmed_prefix, batch) = {
                        let mut state = owner.lock();
                        if !state.transcript.loaded
                            || state.lifecycle.lifecycle != SessionLifecycle::Open
                            || state.lifecycle.host_stopping
                            || !owner.access.execution_allowed_owned()
                        {
                            state.runner.preparing = false;
                            state.lifecycle.resume_after_load = None;
                            Self::finish_memory_close(&mut state);
                            owner.publish(&mut state);
                            return;
                        }
                        let flushed_idx = state.transcript.flushed_position as usize;
                        let prefix = state
                            .transcript
                            .records
                            .as_deref()
                            .map(Vec::as_slice)
                            .unwrap_or_default()
                            .get(..flushed_idx)
                            .unwrap_or_default()
                            .to_vec();
                        let load_id = state.lifecycle.load_id.clone();
                        (prefix, owner.prepare_flush(&mut state, None, load_id))
                    };
                    let flushed = match owner
                        .backend
                        .verify_and_reopen_for_retry(confirmed_prefix)
                        .await
                    {
                        Ok(()) => owner.flush_backend_records(batch, "resume_flush").await,
                        Err(fault) => Err(fault),
                    };
                    let records = {
                        let mut state = owner.lock();
                        let previous = state.lifecycle.lifecycle;
                        let schedule = diagnostics::Schedule::capture(&state);
                        state.runner.preparing = false;
                        if flushed.is_ok() {
                            if state.lifecycle.block_reason.as_ref().is_some_and(|f| {
                                f.kind() == Some(FaultKind::SessionHistoryWriteFailed)
                            }) {
                                state.lifecycle.block_reason = None;
                            }
                            owner.checkpoint_activity_locked(&mut state);
                            owner.finish_load_resume(&mut state);
                        } else {
                            state.lifecycle.resume_after_load = None;
                        }
                        Self::finish_memory_close(&mut state);
                        owner.publish(&mut state);
                        let mut records = Vec::new();
                        records.extend(owner.closed_record(&state, previous));
                        records.extend(owner.scheduling_record(
                            &state,
                            schedule,
                            "resume_flush_finished",
                            Some(&operation),
                        ));
                        records.extend(owner.pause_transition_record(
                            &state,
                            schedule,
                            "resume_flush_finished",
                            Some(&operation),
                        ));
                        records
                    };
                    drop(_guard);
                    if flushed.is_ok() {
                        owner.checkpoint_tree().await;
                    }
                    diagnostic::emit(records);
                    owner.handoff_delegation_owned();
                    owner.wake();
                }
                .with_current_subscriber(),
            ),
        );
        self.publish(state);
        Ok(())
    }

    pub(super) fn finish_load_resume(&self, state: &mut SessionState) {
        if state.lifecycle.resume_after_load.take() == Some(state.lifecycle.pause_generation)
            && state.lifecycle.lifecycle == SessionLifecycle::Open
            && !state.lifecycle.host_stopping
            && self.access.execution_allowed_owned()
            && state.lifecycle.block_reason.is_none()
        {
            state.lifecycle.paused = false;
            state.lifecycle.parent_paused = false;
            state.lifecycle.unloaded_with_input = false;
        }
    }

    pub(crate) fn control(
        self: &Arc<Self>,
        caller: &CallerContext,
        request: SessionControlRequest,
        kind: SessionControlAction,
    ) -> Result<SessionControlReceipt, Fault> {
        let may_prepare = matches!(
            kind,
            SessionControlAction::Load | SessionControlAction::Resume
        );
        if may_prepare {
            self.ensure_executor()?;
        }
        let (receipt, record) = self.access.accept(caller, || {
            let mut state = self.lock();
            Self::check_binding(&state, request.binding)?;
            // Resume can clear a block or claim a load/flush worker. Fence it
            // before any mutation, with the lock held through the claim.
            if may_prepare {
                Self::check_team_admission(&state)?;
            }
            let previous = diagnostics::Schedule::capture(&state);
            match kind {
                SessionControlAction::Pause => {
                    Self::open(&state)?;
                    state.lifecycle.pause_generation = state
                        .lifecycle
                        .pause_generation
                        .checked_add(1)
                        .ok_or_else(|| {
                            err(
                                FaultKind::SessionInternalUnexpected,
                                "pause generation exhausted",
                            )
                        })?;
                    state.lifecycle.paused = true;
                    self.publish(&mut state);
                }
                SessionControlAction::Resume => {
                    self.access.ensure_execution_owned()?;
                    Self::open(&state)?;
                    if state.lifecycle.block_reason.as_ref().is_some_and(|f| {
                        matches!(
                            f.kind(),
                            Some(
                                FaultKind::SessionResourceMissing
                                    | FaultKind::SessionConfigInvalid
                                    | FaultKind::SessionConfigConflict
                            )
                        )
                    }) {
                        state.lifecycle.block_reason = None;
                    }
                    if let Some(f) = state.lifecycle.lifecycle_block() {
                        return Err(f.clone());
                    }
                    if state.lifecycle.residency == Residency::Loading {
                        state.lifecycle.resume_after_load = Some(state.lifecycle.pause_generation);
                        self.publish(&mut state);
                    } else if !state.transcript.loaded
                        || state
                            .lifecycle
                            .block_reason
                            .as_ref()
                            .is_some_and(|f| f.kind() == Some(FaultKind::SessionHistoryLoadFailed))
                    {
                        self.start_load_owned(&mut state, true, request.operation_id.clone())?;
                    } else if state
                        .lifecycle
                        .block_reason
                        .as_ref()
                        .is_some_and(|f| f.kind() == Some(FaultKind::SessionHistoryWriteFailed))
                    {
                        if !self.backend.can_retry_append() {
                            return Err(state
                                .lifecycle
                                .block_reason
                                .clone()
                                .expect("checked write fault"));
                        }
                        self.start_flush_resume_owned(&mut state, request.operation_id.clone())?;
                    } else {
                        if let Some(f) = &state.lifecycle.block_reason {
                            return Err(f.clone());
                        }
                        state.lifecycle.paused = false;
                        state.lifecycle.parent_paused = false;
                        state.lifecycle.unloaded_with_input = false;
                        self.publish(&mut state);
                    }
                }
                SessionControlAction::Load => {
                    self.access.ensure_execution_owned()?;
                    self.start_load_owned(&mut state, false, request.operation_id.clone())?;
                }
                SessionControlAction::Unload => {
                    Self::open(&state)?;
                    if state.runner.active.is_some()
                        || state.compactor.active.is_some()
                        || state.runner.preparing
                    {
                        return Err(err(
                            FaultKind::SessionBusy,
                            "Session still owns execution or save work",
                        ));
                    }
                    Self::ensure_history_saved(&state)?;
                    if state.inbox.has_any_input() {
                        state.lifecycle.unloaded_with_input = true;
                    }
                    state.lifecycle.residency = Residency::Unloaded;
                    state.lifecycle.load_id = None;
                    state.transcript.release_cold_ram();
                    state.live_output.turns.clear();
                    state.runner.completed.clear();
                    state.runner.completion_order.clear();
                    self.backend.unload();
                    self.publish(&mut state);
                }
            }
            let reason = match kind {
                SessionControlAction::Pause => "pause",
                SessionControlAction::Resume => "resume",
                SessionControlAction::Load => "load",
                SessionControlAction::Unload => "unload",
            };
            let mut records = Vec::new();
            records.extend(self.scheduling_record(
                &state,
                previous,
                reason,
                Some(&request.operation_id),
            ));
            records.extend(self.pause_transition_record(
                &state,
                previous,
                reason,
                Some(&request.operation_id),
            ));
            let receipt = SessionControlReceipt {
                host_id: self.host_id.clone(),
                host_incarnation: self.incarnation.clone(),
                operation_id: request.operation_id,
                agent_id: state.binding.agent_id.clone(),
                session_id: self.id.clone(),
                result: Self::control_facts(&state),
            };
            Ok((receipt, records))
        })?;
        diagnostic::emit(record);
        if kind == SessionControlAction::Resume {
            self.wake();
        }
        Ok(receipt)
    }

    #[cfg(test)]
    pub(crate) fn pause(self: &Arc<Self>, caller: &CallerContext) -> Result<(), Fault> {
        self.control(
            caller,
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: (&self.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Pause,
        )
        .map(|_| ())
    }
    #[cfg(test)]
    pub(crate) fn resume(self: &Arc<Self>, caller: &CallerContext) -> Result<(), Fault> {
        self.control(
            caller,
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: (&self.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Resume,
        )
        .map(|_| ())
    }
}
