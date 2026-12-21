//! The creation reservation and the bound identity outlive every execution generation.
use super::*;
use crate::persistence::DiskWriteError;
use crate::storage::ExternalCreation;

impl SessionController {
    // Hold metadata_lock. Resolve a legacy durable confirmation using the old config,
    // before any operation that could discard it or change its profile.
    pub(in crate::session) async fn protect_remote(
        &self,
        reset: Option<FaultKind>,
    ) -> Result<(), Fault> {
        let reject = |kind| {
            err(
                kind,
                "cannot reset or change the route of a bound remote session; use /new or /fork",
            )
        };
        let (config, unscoped) = {
            let state = self.lock();
            let unscoped = state.external.unscoped_recovery()
                && state.external.protects_source(&state.info.config.source);
            if state.external.protected() && !unscoped {
                let Some(kind) = reset else { return Ok(()) };
                if kind == FaultKind::SessionTreeUnsupported
                    || state.external.protects_source(&state.info.config.source)
                {
                    return Err(reject(kind));
                }
            }
            if !state.info.config.source.is_external()
                || (!unscoped
                    && reset.is_none()
                    && matches!(state.external.continuity, ExternalContinuity::None {}))
            {
                return Ok(());
            }
            (state.info.config.clone(), unscoped)
        };
        let owner = self.resources_owned()?;
        let resolver = owner.current()?;
        let exclusions = owner.tool_environment_exclusions();
        let scope = tokio::task::spawn_blocking(move || {
            resolver.external_recovery_scope(&config, &exclusions)
        })
        .await
        .map_err(|_| {
            err(
                FaultKind::SessionInternalUnexpected,
                "external profile resolution failed",
            )
        })??;
        let Some(scope) = scope else {
            if unscoped {
                return Err(source_mismatch());
            }
            return Ok(());
        };
        if let Some(kind) = reset {
            return Err(reject(kind));
        }
        let checkpoint = {
            let state = self.lock();
            let reference = match (&state.external.recovery, &state.external.continuity) {
                (Some(saved), _) => &saved.reference,
                (_, ExternalContinuity::Confirmed { reference, .. }) => reference,
                _ => return Err(source_mismatch()),
            };
            if reference.external_agent != state.info.config.source {
                return Err(source_mismatch());
            }
            let mut checkpoint = ExternalCheckpoint::current(&state);
            checkpoint.promotion = ExternalRecovery::bind(&state, reference, Some(&scope))?;
            checkpoint
        };
        self.save_external_checkpoint(checkpoint).await
    }
}

pub(super) enum Creation {
    Begin,
    Abort,
    Bind(ExternalSessionRef),
}

impl SessionExternalAgentSink {
    pub(super) async fn update_creation(&self, action: Creation) -> Result<(), Fault> {
        let _callback = self.callback()?;
        let scope = self
            .resources
            .runner
            .recovery_scope()
            .filter(|scope| !scope.trim().is_empty())
            .ok_or_else(source_mismatch)?;
        if self.resources.capabilities.resume_capability != ExternalResumeCapability::Durable {
            return Err(source_mismatch());
        }
        let _io = self.session.metadata_lock.lock().await;
        let (creation, recovery) = {
            let mut state = self.session.lock();
            let active = state
                .runner
                .active
                .as_ref()
                .filter(|active| active.info.id == self.turn_id)
                .ok_or_else(dispatch::interrupted)?;
            let source = &active.info.config.source;
            let turn = &active.external_turn;
            // A late reply still resolves the original reservation, even after cancellation
            // or a config change. It must never authorize dispatch on the retired generation.
            let owns_creation = state.external.creation.as_ref().is_some_and(|pending| {
                pending.turn_id == self.turn_id
                    && &pending.source == source
                    && pending.scope == scope
            });
            match action {
                Creation::Begin => {
                    if !active.external_current(&state)
                        || active.info.state != TurnState::Running
                        || self.cancellation.is_cancelled()
                    {
                        return Err(dispatch::interrupted());
                    }
                    if state.external.has_remote()
                        || turn.provisional.is_some()
                        || turn.observed != HostObservedDelivery::NotStarted
                    {
                        return Err(creation_unknown());
                    }
                    (
                        Some(ExternalCreation {
                            source: source.clone(),
                            scope: scope.to_owned(),
                            turn_id: self.turn_id.clone(),
                        }),
                        None,
                    )
                }
                Creation::Abort => {
                    if !owns_creation
                        || turn.provisional.is_some()
                        || turn.observed != HostObservedDelivery::NotStarted
                    {
                        return Err(creation_unknown());
                    }
                    (None, None)
                }
                Creation::Bind(reference) => {
                    if !continuity::valid_reference(&self.resources, source, &reference) {
                        return Err(source_mismatch());
                    }
                    if state.external.recovery.is_some() {
                        ExternalRecovery::bind(&state, &reference, Some(scope))?;
                        if state.metadata.recovery_needs_sync {
                            return Err(creation_unknown());
                        }
                        return Ok(());
                    }
                    if !owns_creation {
                        return Err(source_mismatch());
                    }
                    let turn = &mut state
                        .runner
                        .active
                        .as_mut()
                        .expect("owned Turn")
                        .external_turn;
                    turn.register_remote(reference.clone());
                    if turn.identity_conflict {
                        return Err(source_mismatch());
                    }
                    (
                        None,
                        Some(ExternalRecovery {
                            scope: scope.to_owned(),
                            reference,
                        }),
                    )
                }
            }
        };
        let beginning = creation.is_some();
        let aborting = !beginning && recovery.is_none();
        self.save_creation(creation, recovery).await?;
        if !aborting && !self.creation_current() {
            // The caller has not yet received permission to send session/new.
            if beginning {
                self.save_creation(None, None).await?;
            }
            return Err(dispatch::interrupted());
        }
        Ok(())
    }

    fn creation_current(&self) -> bool {
        let state = self.session.lock();
        !self.cancellation.is_cancelled()
            && state.runner.active.as_ref().is_some_and(|active| {
                active.info.id == self.turn_id
                    && active.info.state == TurnState::Running
                    && active.external_current(&state)
            })
    }

    // Caller serializes the transition and publication under metadata_lock.
    async fn save_creation(
        &self,
        creation: Option<ExternalCreation>,
        recovery: Option<ExternalRecovery>,
    ) -> Result<(), Fault> {
        let record = {
            let state = self.session.lock();
            (state.info.mode == StorageMode::Persistent).then(|| {
                let mut record = self.session.record(&state);
                record.external_creation = creation.clone();
                if let Some(bound) = &recovery {
                    record.external_recovery = Some(bound.clone());
                }
                record
            })
        };
        let result = match self.session.save_record_classified(record.clone()).await {
            Ok(()) => Ok(()),
            // The rename may already be visible. Never let an activity checkpoint
            // overwrite a returned ID with the old Creating reservation.
            Err(DiskWriteError::UncertainSync(fault)) if recovery.is_some() => Err(fault),
            Err(DiskWriteError::NotPublished(fault) | DiskWriteError::UncertainSync(fault)) => {
                return Err(fault);
            }
        };
        let mut state = self.session.lock();
        state.metadata.record_base = record;
        state.metadata.recovery_needs_sync = result.is_err();
        state.external.creation = creation;
        if let Some(bound) = recovery {
            state.external.recovery = Some(bound);
        }
        self.session.publish(&mut state);
        result
    }
}
