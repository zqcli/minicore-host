use super::*;
use crate::persistence::disk;
use minicore_host_storage::SessionClosure;
use tokio::sync::oneshot;

#[derive(Clone)]
pub(super) struct SessionRecordWork {
    candidate: SessionRecord,
    baseline: SessionRecord,
    operation: Option<OperationId>,
    background: bool,
    pub(super) running: bool,
    pub(super) fault: Option<Fault>,
}
impl SessionRecordWork {
    pub(super) fn activity_only(&self) -> bool {
        if self.background {
            return true;
        }
        let mut baseline = self.baseline.clone();
        baseline.data.last_activity_at = self.candidate.data.last_activity_at;
        baseline.data.first_user_preview = self.candidate.data.first_user_preview.clone();
        baseline.data.last_outcome = self.candidate.data.last_outcome;
        baseline.data.parent = self.candidate.data.parent.clone();
        baseline.data.delegation_root = self.candidate.data.delegation_root.clone();
        baseline.data.external_session = self.candidate.data.external_session.clone();
        baseline.data.external_context = self.candidate.data.external_context.clone();
        if !baseline.data.effective_config.source.is_native()
            && baseline.data.title.is_none()
            && self.candidate.data.title.is_some()
        {
            baseline.data.title = self.candidate.data.title.clone();
        }
        baseline == self.candidate
    }
}

impl SessionController {
    /// A metadata checkpoint belongs to the Session owner, never the reader or
    /// caller waiting on it. Reuse the same candidate/baseline/reconciliation path.
    pub(super) fn checkpoint_activity(self: &Arc<Self>) {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        self.checkpoint_activity_locked(&mut state);
    }
    pub(super) fn checkpoint_activity_locked(self: &Arc<Self>, state: &mut SessionState) {
        if state.info.mode != StorageMode::Persistent
            || state.record_work.is_some()
            || state.releasing
            || state.released
            || state.reclaimed
            || state.deleting
            || state.lifecycle == SessionLifecycle::Closed
            || state.executor.is_none()
            || state.record_base.as_ref().is_none_or(|base| {
                base.data.last_activity_at >= state.info.last_activity_at
                    && base.data.first_user_preview == state.info.first_user_preview
                    && base.data.last_outcome == state.last_outcome
                    && base.data.parent == state.info.delegated_by
                    && base.data.delegation_root == state.info.delegation_root
                    && base.data.external_session == state.external_session
                    && base.data.external_context == state.external_context
                    && base.data.title == state.info.title
                    && base.data.config_revision == state.info.config_revision
                    && base.data.effective_config == state.info.config
            })
        {
            return;
        }
        let candidate = self.record(state);
        let (sender, receiver) = oneshot::channel();
        drop(receiver);
        self.spawn_record_save_inner(state, candidate, sender, None, true);
    }
    pub(crate) fn attach_agent_prompts(
        &self,
        prompts: SharedAgentPrompts,
        sync_role: bool,
        sync_instructions: bool,
    ) {
        *self
            .agent_prompts
            .lock()
            .expect("Session agent_prompts mutex poisoned") = Some(prompts);
        let mut state = self.state.lock().expect("Session mutex poisoned");
        state.sync_role_on_compaction = sync_role;
        state.sync_instructions_on_compaction = sync_instructions;
    }
    pub(crate) fn compaction_prompt_sync_flags(&self) -> (bool, bool) {
        let state = self.state.lock().expect("Session mutex poisoned");
        (
            state.sync_role_on_compaction,
            state.sync_instructions_on_compaction,
        )
    }
    /// Refreshes this Session's bound prompt configuration after compaction
    /// commits: syncs the owning Agent's latest `role` and `instructions` for
    /// non-overridden fields and invalidates the Session's pinned prompt prefix
    /// so the next model request reassembles from current Host/Agent state.
    pub(super) fn refresh_prompts_after_compaction_locked(
        self: &Arc<Self>,
        state: &mut SessionState,
    ) {
        if let Some(shared) = self
            .agent_prompts
            .lock()
            .expect("Session agent_prompts mutex poisoned")
            .clone()
            && !state
                .record_work
                .as_ref()
                .is_some_and(|work| !work.activity_only())
        {
            let (latest_role, latest_instructions) =
                shared.lock().expect("Agent prompts mutex poisoned").clone();
            let mut next = state.info.config.clone();
            if state.sync_role_on_compaction {
                next.role = latest_role;
            }
            if state.sync_instructions_on_compaction {
                next.instructions = latest_instructions;
            }
            if next != state.info.config {
                let should_bump = match state.info.mode {
                    StorageMode::Memory => true,
                    StorageMode::Persistent => state.record_base.as_ref().is_some_and(|base| {
                        base.data.config_revision == state.info.config_revision
                    }),
                };
                if should_bump && let Some(next_rev) = state.info.config_revision.checked_add(1) {
                    state.info.config_revision = next_rev;
                }
                state.info.config = next.clone();
                if let Some(active) = state.active.as_mut() {
                    active.info.config = next;
                    active.info.config_revision = state.info.config_revision;
                }
                self.checkpoint_activity_locked(state);
            }
        }
        if let Ok(resolver) = self.resources_owned() {
            resolver.invalidate_session_prefix(&self.id);
        }
    }
    pub(crate) fn set_source_revision(&self, revision: ConfigRevision) {
        self.state
            .lock()
            .expect("Session mutex poisoned")
            .info
            .agent_config_revision = revision;
    }

    /// Reconciles an open Session whose persisted model is no longer configured
    /// in `host_config.models` by falling back to Host `default_model`, then the
    /// first configured model, and adjusting incompatible reasoning/web search.
    ///
    /// Sessions whose model is still configured, closed Sessions, and Hosts with
    /// an empty model catalog are never modified.
    pub(crate) async fn reconcile_missing_model_owned(
        self: &Arc<Self>,
        host_config: &crate::HostConfig,
        agent_defaults: &SessionDefaults,
    ) -> Result<(), Fault> {
        let Some(fallback) = host_config.resolve_fallback_model() else {
            return Ok(());
        };
        self.ensure_executor()?;
        let saved =
            {
                let mut state = self.state.lock().expect("Session mutex poisoned");
                if state.lifecycle != SessionLifecycle::Open
                    || !state.info.config.source.is_native()
                    || state.deleting
                    || state.releasing
                    || state.released
                    || state.reclaimed
                    || state.record_work.is_some()
                {
                    return Ok(());
                }
                if host_config
                    .models
                    .iter()
                    .any(|m| m.model == state.info.config.model)
                {
                    return Ok(());
                }
                let next_reasoning = if let Some(default_reasoning) = fallback.default_reasoning {
                    default_reasoning
                } else if fallback
                    .supported_reasoning
                    .contains(&state.info.config.reasoning)
                {
                    state.info.config.reasoning
                } else if fallback
                    .supported_reasoning
                    .contains(&agent_defaults.reasoning)
                {
                    agent_defaults.reasoning
                } else {
                    fallback.effective_default_reasoning()
                };
                let next_web_search = if host_config.model_supports_web_search(fallback) {
                    state.info.config.web_search
                } else {
                    None
                };
                let next_revision = state.info.config_revision.checked_add(1).ok_or_else(|| {
                    Fault::new(
                        FaultKind::SessionInternalUnexpected,
                        "configuration revision exhausted",
                    )
                })?;
                let from_model = state.info.config.model.as_str().to_owned();
                let to_model = fallback.model.as_str().to_owned();
                let mut config = state.info.config.clone();
                config.model = fallback.model.clone();
                config.reasoning = next_reasoning;
                config.web_search = next_web_search;
                if state.info.mode == StorageMode::Persistent {
                    let mut candidate = self.record(&state);
                    candidate.data.external_context = None;
                    candidate.data.effective_config = config;
                    candidate.data.config_revision = next_revision;
                    let (sender, receiver) = oneshot::channel();
                    self.spawn_record_save(&mut state, candidate, sender, None);
                    (
                        receiver,
                        from_model,
                        to_model,
                        next_reasoning,
                        next_revision,
                    )
                } else {
                    state.external_context = None;
                    state.info.config = config;
                    state.info.config_revision = next_revision;
                    if state.block_reason.as_ref().is_some_and(|fault| {
                        fault.kind() == Some(FaultKind::SessionResourceMissing)
                    }) {
                        state.block_reason = None;
                    }
                    self.publish(&mut state);
                    let migrated = diagnostics::session_model_migrated(
                        &self.identity(),
                        &from_model,
                        &to_model,
                        next_reasoning,
                        next_revision,
                    );
                    drop(state);
                    migrated.emit();
                    return Ok(());
                }
            };
        let (saved, from_model, to_model, next_reasoning, next_revision) = saved;
        saved.await.map_err(|_| {
            Fault::new(
                FaultKind::SessionInternalUnexpected,
                "metadata owner ended without a result",
            )
        })??;
        diagnostics::session_model_migrated(
            &self.identity(),
            &from_model,
            &to_model,
            next_reasoning,
            next_revision,
        )
        .emit();
        Ok(())
    }
    fn record(&self, state: &SessionState) -> SessionRecord {
        let mut record = state
            .record_base
            .clone()
            .expect("persistent Session has a confirmed record");
        record.data.created_at = state.info.created_at;
        record.data.last_activity_at = state.info.last_activity_at;
        record.data.title = state.info.title.clone();
        record.data.first_user_preview = state.info.first_user_preview.clone();
        record.data.last_outcome = state.last_outcome;
        record.data.parent = state.info.delegated_by.clone();
        record.data.delegation_root = state.info.delegation_root.clone();
        record.data.external_session = state.external_session.clone();
        record.data.external_context = state.external_context.clone();
        record.data.config_revision = state.info.config_revision;
        record.data.effective_config = state.info.config.clone();
        record
    }
    pub(super) fn record_continuation_candidate(
        state: &SessionState,
    ) -> Result<Option<SessionRecord>, Fault> {
        let Some(work) = &state.record_work else {
            return Ok(None);
        };
        if work.running && work.activity_only() {
            return Ok(None);
        }
        if work.running {
            return Err(Fault::new(
                FaultKind::SessionBusy,
                "original metadata save is still running",
            ));
        }
        Ok(Some(work.candidate.clone()))
    }
    pub(super) fn start_record_continuation(
        self: &Arc<Self>,
        state: &mut SessionState,
        candidate: SessionRecord,
    ) {
        let (sender, receiver) = oneshot::channel();
        drop(receiver); // Waiting is not ownership. The accepted owner task persists.
        self.spawn_record_save(state, candidate, sender, None);
    }
    fn spawn_record_save(
        self: &Arc<Self>,
        state: &mut SessionState,
        candidate: SessionRecord,
        sender: oneshot::Sender<Result<SessionInfo, Fault>>,
        operation: Option<OperationId>,
    ) {
        self.spawn_record_save_inner(state, candidate, sender, operation, false);
    }
    fn spawn_record_save_inner(
        self: &Arc<Self>,
        state: &mut SessionState,
        candidate: SessionRecord,
        sender: oneshot::Sender<Result<SessionInfo, Fault>>,
        operation: Option<OperationId>,
        background: bool,
    ) {
        let baseline = state
            .record_work
            .as_ref()
            .map(|work| work.baseline.clone())
            .or_else(|| state.record_base.clone())
            .expect("persistent metadata baseline");
        // Continuation belongs to the original accepted save, not the later
        // caller that explicitly resumes it. Unknown original identity stays unknown.
        let operation = state
            .record_work
            .as_ref()
            .map_or(operation, |work| work.operation.clone());
        let background = state
            .record_work
            .as_ref()
            .map_or(background, |work| work.background);
        state.record_work = Some(SessionRecordWork {
            operation,
            background,
            candidate: candidate.clone(),
            baseline,
            running: true,
            fault: None,
        });
        let owner = Arc::clone(self);
        let previous = state.record_task.take();
        state.record_task = Some(state.executor.as_ref().expect("checked runtime").spawn(
            async move {
                if let Some(previous) = previous {
                    let _ = previous.await;
                }
                let result = owner.save_record(candidate).await;
                drop(owner);
                let _ = sender.send(result);
            },
        ));
        self.publish(state);
    }
    async fn save_record(self: &Arc<Self>, candidate: SessionRecord) -> Result<SessionInfo, Fault> {
        let store = self.store_owned().expect("persistent Session");
        let saved = candidate.clone();
        let baseline = self
            .state
            .lock()
            .expect("Session mutex poisoned")
            .record_work
            .as_ref()
            .expect("owned save")
            .baseline
            .clone();
        let expected_baseline = baseline.clone();
        let result = disk(FaultKind::SessionHistoryWriteFailed, move || {
            let current = store.load()?;
            if current != baseline && current != saved {
                return Err(minicore_host_storage::StorageError::UncertainWrite);
            }
            store.save(&saved)
        })
        .await;
        let (updated, record, scheduling) = {
            let mut state = self.state.lock().expect("Session mutex poisoned");
            let previous = state.lifecycle;
            let schedule = diagnostics::Schedule::capture(&state);
            let operation = state
                .record_work
                .as_ref()
                .and_then(|work| work.operation.clone());
            if state.record_work.as_ref().is_none_or(|work| {
                work.candidate != candidate || work.baseline != expected_baseline
            }) {
                return Err(Fault::new(
                    FaultKind::SessionInternalUnexpected,
                    "metadata completion does not match its original candidate and baseline",
                ));
            }
            let (updated, records) = match result {
                Ok(_) => {
                    let config_changed =
                        candidate.data.config_revision != expected_baseline.data.config_revision;
                    let title_changed = candidate.data.title != expected_baseline.data.title;
                    let closing = candidate.data.closed.is_some();
                    state.record_base = Some(candidate.clone());
                    state.info.last_activity_at = state
                        .info
                        .last_activity_at
                        .max(candidate.data.last_activity_at);
                    if title_changed {
                        state.info.title = candidate.data.title;
                    }
                    if config_changed
                        || candidate.data.config_revision >= state.info.config_revision
                    {
                        if state.info.config.model != candidate.data.effective_config.model {
                            state.external_context = None;
                        }
                        state.info.config = candidate.data.effective_config;
                        state.info.config_revision = candidate.data.config_revision;
                    }
                    if closing {
                        state.lifecycle = SessionLifecycle::Closed;
                        state.residency = Residency::Unloaded;
                        state.load_id = None;
                    }
                    if config_changed
                        && state.block_reason.as_ref().is_some_and(|fault| {
                            matches!(
                                fault.kind(),
                                Some(
                                    FaultKind::SessionResourceMissing
                                        | FaultKind::SessionConfigInvalid
                                        | FaultKind::SessionConfigConflict
                                )
                            )
                        })
                    {
                        state.block_reason = None;
                    }
                    state.record_work = None;
                    state.close_fault = None;
                    // Register any newer accepted activity before publishing a
                    // quiescent state: release/shutdown cannot slip between saves.
                    self.checkpoint_activity_locked(&mut state);
                    self.finish_save_resume(&mut state);
                    self.publish(&mut state);
                    let mut records = Vec::new();
                    if config_changed && !closing {
                        records.push(diagnostics::session_updated(
                            &self.identity(),
                            operation.as_ref(),
                            state.info.mode,
                            &state.info,
                            title_changed,
                        ));
                    }
                    records.extend(self.closed_record(&state, previous));
                    (Ok(state.info.clone()), records)
                }
                Err(fault) => {
                    let work = state.record_work.as_mut().expect("original save retained");
                    work.running = false;
                    work.fault = Some(fault.clone());
                    self.publish(&mut state);
                    let record = diagnostics::metadata_failed(
                        &self.identity(),
                        state
                            .record_work
                            .as_ref()
                            .and_then(|work| work.operation.as_ref()),
                        &fault,
                        state.controller_revision,
                    );
                    (Err(fault), vec![record])
                }
            };
            let scheduling = self.scheduling_record(
                &state,
                schedule,
                "metadata_save_finished",
                operation.as_ref(),
            );
            (updated, records, scheduling)
        };
        diagnostic::emit(record);
        diagnostic::emit(scheduling);
        if updated.is_ok() {
            self.handoff_delegation_owned();
            self.wake();
        }
        updated
    }
    /// Explicit continuation of the same metadata record, never an automatic
    /// retry or a rewrite with a newly observed configuration/version.
    pub(crate) async fn reconcile_record(
        self: &Arc<Self>,
        caller: &CallerContext,
    ) -> Result<SessionInfo, Fault> {
        self.ensure_executor()?;
        let (sender, receiver) = oneshot::channel();
        self.access.accept(caller, || {
            let mut state = self.state.lock().expect("Session mutex poisoned");
            let work = state.record_work.as_ref().ok_or_else(|| {
                Fault::new(FaultKind::SessionBusy, "there is no pending metadata save")
            })?;
            if work.running {
                return Err(Fault::new(
                    FaultKind::SessionBusy,
                    "metadata save is still running",
                ));
            }
            let candidate = work.candidate.clone();
            self.spawn_record_save(&mut state, candidate, sender, None);
            Ok(())
        })?;
        receiver.await.map_err(|_| {
            Fault::new(
                FaultKind::SessionInternalUnexpected,
                "metadata owner ended without a result",
            )
        })?
    }
    /// Called only by the direct Agent after its saved default no longer points
    /// here. The Agent owns the wait; this Session owns its record and conclusion.
    pub(crate) async fn finish_close_owned(
        self: &Arc<Self>,
        operation: Option<&OperationId>,
    ) -> Result<(), Fault> {
        self.wait_quiescent_owned().await;
        if self.store_owned().is_none() {
            return Ok(());
        }
        let candidate = {
            let mut state = self.state.lock().expect("Session mutex poisoned");
            if state.lifecycle == SessionLifecycle::Closed {
                return Ok(());
            }
            if let Some(work) = &state.record_work {
                return Err(work.fault.clone().unwrap_or_else(|| {
                    Fault::new(FaultKind::SessionBusy, "metadata save is pending")
                }));
            }
            let mut candidate = self.record(&state);
            candidate.data.closed = Some(SessionClosure {
                reason: state.end_reason.clone().expect("accepted close reason"),
            });
            state.record_work = Some(SessionRecordWork {
                operation: operation.cloned(),
                background: false,
                baseline: state.record_base.clone().expect("metadata baseline"),
                candidate: candidate.clone(),
                running: true,
                fault: None,
            });
            self.publish(&mut state);
            candidate
        };
        self.save_record(candidate).await?;
        self.scope_root_closed_owned();
        Ok(())
    }
}

impl SessionController {
    fn accept_prepared_update_candidate<T>(
        self: &Arc<Self>,
        caller: &CallerContext,
        expected: u64,
        config: SessionConfig,
        title: Option<String>,
        operation: Option<OperationId>,
        accepted: impl FnOnce(&mut SessionState) -> T,
    ) -> Result<(T, oneshot::Receiver<Result<SessionInfo, Fault>>), Fault> {
        if title
            .as_ref()
            .is_some_and(|title| title.trim().is_empty() || title.contains('\0'))
        {
            return Err(Fault::new(
                FaultKind::SessionConfigInvalid,
                "Session title must not be blank",
            ));
        }
        config
            .validate()
            .map_err(|error| Fault::new(FaultKind::SessionConfigInvalid, error.to_string()))?;
        if self.storage_mode() == StorageMode::Persistent {
            self.ensure_executor()?;
        }
        let (sender, receiver) = oneshot::channel();
        let (result, updated_record) = self.access.accept_execution(caller, || {
            let mut state = self.state.lock().expect("Session mutex poisoned");
            Self::open(&state)?;
            if state.info.config_revision != expected {
                return Err(Fault::new(
                    FaultKind::SessionConfigConflict,
                    "Session configuration revision changed",
                ));
            }
            if state.record_work.is_some() {
                return Err(Fault::new(
                    FaultKind::SessionBusy,
                    "Session has a pending metadata save",
                ));
            }
            let revision = expected.checked_add(1).ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionInternalUnexpected,
                    "configuration revision exhausted",
                )
            })?;
            let mut updated_record = None;
            if state.info.config.role != config.role {
                state.sync_role_on_compaction = false;
            }
            if state.info.config.instructions != config.instructions {
                state.sync_instructions_on_compaction = false;
            }
            if state.info.mode == StorageMode::Memory {
                let title_changed = state.info.title != title;
                if state.info.config.model != config.model {
                    state.external_context = None;
                }
                state.info.config = config;
                state.info.title = title;
                state.info.config_revision = revision;
                if state.block_reason.as_ref().is_some_and(|fault| {
                    matches!(
                        fault.kind(),
                        Some(
                            FaultKind::SessionResourceMissing
                                | FaultKind::SessionConfigInvalid
                                | FaultKind::SessionConfigConflict
                        )
                    )
                }) {
                    state.block_reason = None;
                }
                self.publish(&mut state);
                updated_record = Some(diagnostics::session_updated(
                    &self.identity(),
                    operation.as_ref(),
                    state.info.mode,
                    &state.info,
                    title_changed,
                ));
                let _ = sender.send(Ok(state.info.clone()));
            } else {
                let mut record = self.record(&state);
                if state.info.config.model != config.model {
                    record.data.external_context = None;
                }
                record.data.effective_config = config;
                record.data.title = title;
                record.data.config_revision = revision;
                self.spawn_record_save(&mut state, record, sender, operation);
            }
            Ok((accepted(&mut state), updated_record))
        })?;
        diagnostic::emit(updated_record);
        self.wake();
        Ok((result, receiver))
    }
    fn activity_save_running(&self) -> bool {
        self.state
            .lock()
            .expect("Session mutex poisoned")
            .record_work
            .as_ref()
            .is_some_and(|work| work.running && work.activity_only())
    }
    async fn wait_activity_save(&self) {
        let mut changes = self.snapshots.subscribe();
        while self.activity_save_running() {
            if changes.changed().await.is_err() {
                return;
            }
        }
    }
    /// Wait only for activity checkpoints before admission. Callers still choose
    /// whether to return an acceptance receipt or await the actual save.
    async fn accept_prepared_update_candidate_async<T>(
        self: &Arc<Self>,
        caller: &CallerContext,
        expected: u64,
        config: SessionConfig,
        title: Option<String>,
        operation: Option<OperationId>,
        accepted: impl Fn(&mut SessionState) -> T,
    ) -> Result<(T, oneshot::Receiver<Result<SessionInfo, Fault>>), Fault> {
        loop {
            self.wait_activity_save().await;
            match self.accept_prepared_update_candidate(
                caller,
                expected,
                config.clone(),
                title.clone(),
                operation.clone(),
                &accepted,
            ) {
                Err(fault)
                    if fault.kind() == Some(FaultKind::SessionBusy)
                        && self.activity_save_running() => {}
                result => return result,
            }
        }
    }
    pub(crate) async fn update_candidate_async(
        self: &Arc<Self>,
        caller: &CallerContext,
        expected: u64,
        config: SessionConfig,
        title: Option<String>,
    ) -> Result<SessionInfo, Fault> {
        self.resources_owned()?.validate(&config)?;
        let (_, receiver) = self
            .accept_prepared_update_candidate_async(caller, expected, config, title, None, |_| ())
            .await?;
        receiver.await.map_err(|_| {
            Fault::new(
                FaultKind::SessionInternalUnexpected,
                "metadata owner ended without a result",
            )
        })?
    }
    pub(crate) async fn update_control(
        self: &Arc<Self>,
        caller: &CallerContext,
        request: SessionUpdateRequest,
    ) -> Result<SessionUpdateReceipt, Fault> {
        request
            .changes
            .validate()
            .map_err(|error| Fault::new(FaultKind::SessionConfigInvalid, error.to_string()))?;
        let original = self.info(caller)?;
        if original.config_revision != request.expected_config_revision {
            return Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "Session configuration revision changed",
            ));
        }
        let config = original
            .config
            .apply_patch(&request.changes.config)
            .map_err(|error| Fault::new(FaultKind::SessionConfigInvalid, error.to_string()))?;
        let title = match request.changes.title {
            NullablePatch::Unchanged => original.title,
            NullablePatch::Set(title) => Some(title),
            NullablePatch::Clear => None,
        };
        self.ensure_executor()?;
        let resources = self.resources_owned()?;
        let candidate = config.clone();
        self.executor()
            .expect("checked runtime")
            .spawn_blocking(move || resources.validate(&candidate))
            .await
            .map_err(|_| {
                Fault::new(
                    FaultKind::SessionInternalUnexpected,
                    "configuration validation task ended unexpectedly",
                )
            })??;
        let role_overridden = request.changes.config.role.is_some();
        let instructions_overridden = request.changes.config.instructions.is_some();
        let (receipt, _) = self
            .accept_prepared_update_candidate_async(
                caller,
                request.expected_config_revision,
                config,
                title,
                Some(request.operation_id.clone()),
                |state| {
                    if role_overridden {
                        state.sync_role_on_compaction = false;
                    }
                    if instructions_overridden {
                        state.sync_instructions_on_compaction = false;
                    }
                    let result = if state.record_work.is_some() {
                        MetadataUpdateResult::Saving {
                            config_revision: state.info.config_revision,
                        }
                    } else {
                        MetadataUpdateResult::Committed {
                            config_revision: state.info.config_revision,
                        }
                    };
                    let receipt = SessionUpdateReceipt {
                        kind: SessionUpdateKind::SessionUpdate,
                        host_id: self.host_id.clone(),
                        host_incarnation: self.incarnation.clone(),
                        agent_id: self.agent_id.clone(),
                        session_id: self.id.clone(),
                        operation_id: request.operation_id.clone(),
                        result,
                    };
                    Self::retain_control(state, Receipt::SessionUpdate(receipt.clone()));
                    receipt
                },
            )
            .await?;
        Ok(receipt)
    }
}

#[cfg(test)]
mod activity_tests {
    use super::*;
    use crate::{BoundResources, ResourceFuture};
    use minicore_host_storage::{AgentData, AgentRecord, DataRoot, HostRecord, SessionData};
    use std::time::Duration;

    /// This fixture deliberately never executes a model; it exercises paused
    /// input and the production Session metadata writer only.
    struct IdleResources;
    impl ResourceResolver for IdleResources {
        fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
            Ok(())
        }
        fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
            Box::pin(async {
                Err::<BoundResources, _>(Fault::new(
                    FaultKind::SessionResourceMissing,
                    "idle metadata fixture has no model",
                ))
            })
        }
    }
    fn fixture(
        reopened: bool,
    ) -> (
        tempfile::TempDir,
        Arc<SessionController>,
        SessionStore,
        crate::ConnectionHandle,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let root = DataRoot::acquire(dir.path()).unwrap();
        let host_id = HostId::new().unwrap();
        let host = root.host(host_id.clone());
        host.save_host(&HostRecord::new(host_id.clone(), (), 0))
            .unwrap();
        let agent_id = AgentId::new().unwrap();
        let agent = host.agent(agent_id.clone(), StorageMode::Persistent);
        agent
            .save(&AgentRecord::new(
                agent_id.clone(),
                host_id.clone(),
                AgentData {
                    configuration: minicore_host_storage::AgentConfiguration::Inline {
                        name: "activity metadata fixture".into(),
                        config: AgentConfig::default(),
                    },
                    mode: StorageMode::Persistent,
                    config_revision: 0,
                    default_session_id: None,
                },
            ))
            .unwrap();
        let id = SessionId::new().unwrap();
        let store = agent.session(id.clone(), StorageMode::Persistent).unwrap();
        let created_at = Timestamp::from_unix_milliseconds(0).unwrap();
        let record = SessionRecord::new(
            id,
            agent_id,
            SessionData {
                tree_parent: None,
                forked_from: None,
                inherited_history_len: 0,
                created_at,
                last_activity_at: created_at,
                title: None,
                first_user_preview: None,
                last_outcome: None,
                mode: StorageMode::Persistent,
                agent_config_revision: 0,
                config_revision: 0,
                effective_config: SessionConfig::default(),
                parent: None,
                delegation_root: None,
                closed: None,
                external_session: None,
                external_context: None,
            },
        );
        store.create(&record).unwrap();
        let incarnation = HostIncarnation::new().unwrap();
        let access = ConnectionRegistry::new(host_id.clone(), incarnation.clone());
        let connection = access.connect().unwrap();
        let owner = SessionController::from_record(
            record,
            store.clone(),
            host_id,
            incarnation,
            access,
            Arc::new(IdleResources),
            Arc::new(AtomicBool::new(true)),
            reopened,
        );
        owner.state.lock().unwrap().paused = true;
        (dir, owner, store, connection)
    }
    async fn settled(owner: &SessionController) {
        let mut changes = owner.snapshots.subscribe();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if owner.state.lock().unwrap().record_work.is_none() {
                    return;
                }
                changes.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
    }
    fn message() -> MessageInput {
        MessageInput {
            message_id: MessageId::new().unwrap(),
            mode: MessageMode::FollowUp,
            text: "accepted while paused".into(),
            in_reply_to: None,
        }
    }

    #[tokio::test]
    async fn missing_models_choose_host_default_without_changing_valid_sessions() {
        for (host_default, keep_original, expected) in [
            (Some("fixture/host"), false, "fixture/host"),
            (None, false, "fixture/first"),
            (Some("fixture/host"), true, "default"),
        ] {
            let (_dir, owner, store, _) = fixture(false);
            let original = store.load().unwrap();
            let model = |name: &str| minicore_host_config::ModelSettings {
                model: name.parse().unwrap(),
                provider: "fixture".into(),
                provider_model: name.into(),
                context_window: 128_000,
                supported_reasoning: vec![ReasoningPreference::Auto],
                default_reasoning: None,
                supports_tools: true,
                web_search: None,
            };
            let mut config = crate::HostConfig {
                models: vec![
                    model("fixture/first"),
                    model("fixture/agent"),
                    model("fixture/host"),
                ],
                default_model: host_default.map(|name| name.parse().unwrap()),
                ..Default::default()
            };
            if keep_original {
                config
                    .models
                    .push(model(original.data.effective_config.model.as_str()));
            }
            owner
                .reconcile_missing_model_owned(
                    &config,
                    &SessionDefaults {
                        model: "fixture/agent".parse().unwrap(),
                        ..SessionDefaults::default()
                    },
                )
                .await
                .unwrap();
            let committed = store.load().unwrap();
            assert_eq!(committed.data.effective_config.model.as_str(), expected);
            assert_eq!(
                committed.data.config_revision,
                original.data.config_revision + u64::from(!keep_original)
            );
            if keep_original {
                assert_eq!(committed, original);
            }
        }
    }

    #[tokio::test]
    async fn missing_model_migration_retains_failed_save_and_commits_only_on_reconciliation() {
        let (_dir, owner, store, connection) = fixture(false);
        let original = store.load().unwrap();
        let path = store.canonical_path().join("session.json");
        let backup = path.with_extension("backup");
        std::fs::rename(&path, &backup).unwrap();
        std::fs::create_dir(&path).unwrap();
        let model: ModelRef = "fixture/replacement".parse().unwrap();
        let config = crate::HostConfig {
            models: vec![minicore_host_config::ModelSettings {
                model: model.clone(),
                provider: "fixture".into(),
                provider_model: "replacement".into(),
                context_window: 128_000,
                supported_reasoning: vec![ReasoningPreference::Auto],
                default_reasoning: None,
                supports_tools: true,
                web_search: None,
            }],
            ..Default::default()
        };
        let fault = owner
            .reconcile_missing_model_owned(&config, &SessionDefaults::default())
            .await
            .unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryWriteFailed));
        {
            let state = owner.state.lock().unwrap();
            assert_eq!(state.info.config, original.data.effective_config);
            assert_eq!(
                state.record_work.as_ref().unwrap().fault.as_ref(),
                Some(&fault)
            );
        }

        std::fs::remove_dir(&path).unwrap();
        std::fs::rename(&backup, &path).unwrap();
        let result = owner.reconcile_record(&connection.caller()).await.unwrap();
        assert_eq!(result.config.model, model);
        let committed = store.load().unwrap();
        assert_eq!(
            committed.data.config_revision,
            original.data.config_revision + 1
        );
        assert_eq!(committed.data.effective_config, result.config);
    }

    #[tokio::test]
    async fn newer_activity_coalesces_before_quiescence_and_survives_shutdown() {
        let (_dir, owner, store, connection) = fixture(false);
        // Deterministic gate between original metadata acceptance and worker I/O.
        // This is a named scheduling fixture, not a simulated disk confirmation.
        let candidate = {
            let mut state = owner.state.lock().unwrap();
            let mut candidate = owner.record(&state);
            candidate.data.title = Some("original accepted title".into());
            candidate.data.config_revision = 1;
            state.record_work = Some(SessionRecordWork {
                candidate: candidate.clone(),
                baseline: state.record_base.clone().unwrap(),
                operation: None,
                background: false,
                running: true,
                fault: None,
            });
            candidate
        };
        owner.send(&connection.caller(), message()).unwrap();
        let received_at = owner.state.lock().unwrap().messages[0].received_at;
        assert!(received_at > candidate.data.last_activity_at);
        assert_eq!(
            owner
                .state
                .lock()
                .unwrap()
                .record_work
                .as_ref()
                .unwrap()
                .candidate,
            candidate
        );
        owner.begin_host_shutdown_owned(true);
        assert!(!owner.shutdown_status_owned().quiescent);
        owner.save_record(candidate).await.unwrap();
        settled(&owner).await;
        let saved = store.load().unwrap();
        assert_eq!(saved.data.last_activity_at, received_at);
        assert_eq!(saved.data.title.as_deref(), Some("original accepted title"));
        assert_eq!(
            saved.data.first_user_preview.as_deref(),
            Some("accepted while paused")
        );
        assert_eq!(saved.data.config_revision, 1);
        assert_eq!(
            saved.data.created_at,
            Timestamp::from_unix_milliseconds(0).unwrap()
        );
        assert!(
            owner
                .state
                .lock()
                .unwrap()
                .user_inputs
                .next_turn()
                .is_empty()
        );
        assert!(!owner.state.lock().unwrap().history_loaded);
        assert!(store.read_history().unwrap().records.is_empty());
        let before = store.load().unwrap();
        owner.info(&connection.caller()).unwrap();
        owner.summary(&connection.caller()).unwrap();
        owner
            .history_read(
                &connection.caller(),
                &HistoryReadRequest {
                    cursor: None,
                    limit: 3,
                    direction: HistoryDirection::Backward,
                },
            )
            .await
            .unwrap();
        assert_eq!(store.load().unwrap(), before);
        assert_eq!(
            owner.info(&connection.caller()).unwrap().last_activity_at,
            received_at
        );
        owner.release_host_resources_owned().await.unwrap();
        owner.checkpoint_activity();
        assert!(owner.state.lock().unwrap().record_work.is_none());
        assert!(owner.state.lock().unwrap().record_task.is_none());

        let incarnation = HostIncarnation::new().unwrap();
        let access = ConnectionRegistry::new(owner.host_id.clone(), incarnation.clone());
        let reopened_connection = access.connect().unwrap();
        let reopened = SessionController::from_record(
            saved,
            store,
            owner.host_id.clone(),
            incarnation,
            access,
            Arc::new(IdleResources),
            Arc::new(AtomicBool::new(true)),
            true,
        );
        let summary = reopened
            .summary(&reopened_connection.caller())
            .unwrap()
            .unwrap();
        assert_eq!(summary.last_activity_at, received_at);
        assert_eq!(summary.title.as_deref(), Some("original accepted title"));
        assert_eq!(
            summary.first_user_preview.as_deref(),
            Some("accepted while paused")
        );
        assert!(!reopened.state.lock().unwrap().history_loaded);
    }

    #[tokio::test]
    async fn paused_input_registers_activity_save_before_force_clear() {
        let (_dir, owner, store, connection) = fixture(false);
        owner.send(&connection.caller(), message()).unwrap();
        let received_at = owner.state.lock().unwrap().messages[0].received_at;
        owner.begin_host_shutdown_owned(true);
        settled(&owner).await;
        assert_eq!(store.load().unwrap().data.last_activity_at, received_at);
        assert!(store.read_history().unwrap().records.is_empty());
        owner.release_host_resources_owned().await.unwrap();
    }

    #[tokio::test]
    async fn recovered_activity_is_checkpointed_before_load_or_preparation_quiesces() {
        for explicit_load in [true, false] {
            let (_dir, owner, store, connection) = fixture(false);
            // Durable history can be newer than session.json after a previous
            // process ended between the original history and metadata saves.
            // The future value also proves we compare actual timestamps rather
            // than overwriting recovered activity with the current clock.
            let recorded_at = Timestamp::from_unix_milliseconds(4_102_444_800_000).unwrap();
            let mut journal = store.open_journal().unwrap();
            journal
                .accept_batch(vec![minicore_host_storage::HistoryRecord::at(
                    owner.id.clone(),
                    0,
                    recorded_at,
                    HistoryEntry::Summary {
                        summary: minicore_host_runtime::SummaryHistory {
                            content: minicore_host_runtime::Text::new("durable original content"),
                        },
                    },
                )])
                .unwrap();
            journal.persist_pending().unwrap();
            drop(journal);
            if explicit_load {
                owner
                    .control(
                        &connection.caller(),
                        SessionControlRequest {
                            operation_id: OperationId::new().unwrap(),
                        },
                        SessionControlKind::Load,
                    )
                    .unwrap();
                owner.begin_host_shutdown_owned(true);
            } else {
                owner.send(&connection.caller(), message()).unwrap();
                owner.resume(&connection.caller()).unwrap();
                let mut changes = owner.snapshots.subscribe();
                tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let finished = {
                            let state = owner.state.lock().unwrap();
                            state.history_loaded
                                && !state.driver_running
                                && state.block_reason.is_some()
                        };
                        if finished {
                            break;
                        }
                        changes.changed().await.unwrap();
                    }
                })
                .await
                .unwrap();
                owner.begin_host_shutdown_owned(true);
            }
            owner.wait_quiescent_owned().await;
            owner.release_host_resources_owned().await.unwrap();
            assert_eq!(store.load().unwrap().data.last_activity_at, recorded_at);
            assert_eq!(
                store.read_history().unwrap().records[0].recorded_at,
                recorded_at
            );
            assert!(owner.state.lock().unwrap().record_work.is_none());
            owner.checkpoint_activity();
            assert!(owner.state.lock().unwrap().record_task.is_none());
        }
    }

    #[tokio::test]
    async fn first_user_preview_is_source_aware_and_independent_of_title() {
        let (_dir, owner, store, connection) = fixture(false);
        let caller = connection.caller();
        assert!(
            owner
                .summary(&caller)
                .unwrap()
                .unwrap()
                .first_user_preview
                .is_none()
        );
        let peer = SessionRef {
            agent_id: AgentId::new().unwrap(),
            session_id: SessionId::new().unwrap(),
        };
        let mut task = message();
        task.text = "agent task".into();
        owner
            .accept_message(
                task,
                UserInput::text("agent task").unwrap(),
                MessageSource::agent(peer),
            )
            .unwrap()
            .1
            .emit();
        settled(&owner).await;
        assert!(store.load().unwrap().data.first_user_preview.is_none());
        let mut first = message();
        first.text = "  调查  网络\n\t延迟与性能  ".into();
        owner.send(&caller, first).unwrap();
        owner.send(&caller, message()).unwrap();
        settled(&owner).await;
        let info = owner.info(&caller).unwrap();
        assert_eq!(
            info.first_user_preview.as_deref(),
            Some("调查 网络 延迟与性能")
        );
        assert!(info.title.is_none());
        owner
            .update_candidate_async(
                &caller,
                info.config_revision,
                info.config,
                Some("Network investigation".into()),
            )
            .await
            .unwrap();
        let saved = store.load().unwrap();
        assert_eq!(saved.data.title.as_deref(), Some("Network investigation"));
        assert_eq!(
            saved.data.first_user_preview.as_deref(),
            Some("调查 网络 延迟与性能")
        );
        owner.begin_host_shutdown_owned(true);
        owner.wait_quiescent_owned().await;
        owner.release_host_resources_owned().await.unwrap();
        let reopened = SessionController::from_record(
            saved,
            store,
            owner.host_id.clone(),
            owner.incarnation.clone(),
            owner.access.clone(),
            Arc::new(IdleResources),
            Arc::new(AtomicBool::new(true)),
            true,
        );
        let summary = reopened.summary(&caller).unwrap().unwrap();
        assert_eq!(
            summary.first_user_preview.as_deref(),
            Some("调查 网络 延迟与性能")
        );
        assert_eq!(summary.title.as_deref(), Some("Network investigation"));
        assert!(!reopened.state.lock().unwrap().history_loaded);
    }

    #[tokio::test]
    async fn old_metadata_recovers_preview_from_original_history_before_new_input() {
        use minicore_host_runtime::{LoopId, UserHistory, UserMessageKind};
        let (_dir, owner, store, connection) = fixture(true);
        let caller = connection.caller();
        let source = SessionRef {
            agent_id: AgentId::new().unwrap(),
            session_id: SessionId::new().unwrap(),
        };
        let entries = [
            (MessageSource::agent(source), "agent-origin delegation"),
            (MessageSource::User, "First original\nuser prompt"),
            (MessageSource::User, "Second original user prompt"),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, (source, text))| {
            let at = Timestamp::from_unix_milliseconds(i as i64 + 1).unwrap();
            minicore_host_storage::HistoryRecord::at(
                owner.id.clone(),
                i as u64,
                at,
                HistoryEntry::Input {
                    received_at: at,
                    turn_id: TurnId::new().unwrap(),
                    message_id: MessageId::new().unwrap(),
                    source,
                    mode: MessageMode::FollowUp,
                    in_reply_to: None,
                    user: UserHistory {
                        loop_id: LoopId::new().unwrap(),
                        kind: UserMessageKind::Prompt,
                        input: UserInput::text(text).unwrap(),
                    },
                },
            )
        })
        .collect();
        let mut journal = store.open_journal().unwrap();
        journal.accept_batch(entries).unwrap();
        journal.persist_pending().unwrap();
        drop(journal);
        owner.send(&caller, message()).unwrap();
        settled(&owner).await;
        assert!(
            owner
                .summary(&caller)
                .unwrap()
                .unwrap()
                .first_user_preview
                .is_none()
        );
        assert!(!owner.state.lock().unwrap().history_loaded);
        owner
            .control(
                &caller,
                SessionControlRequest {
                    operation_id: OperationId::new().unwrap(),
                },
                SessionControlKind::Load,
            )
            .unwrap();
        owner.wait_quiescent_owned().await;
        let summary = owner.summary(&caller).unwrap().unwrap();
        assert_eq!(
            summary.first_user_preview.as_deref(),
            Some("First original user prompt")
        );
        assert!(summary.title.is_none());
        let saved = store.load().unwrap();
        assert_eq!(saved.data.first_user_preview, summary.first_user_preview);
        assert!(saved.data.title.is_none());
        owner.begin_host_shutdown_owned(true);
        owner.wait_quiescent_owned().await;
        owner.release_host_resources_owned().await.unwrap();
    }
}
