//! The creation reservation and the bound identity outlive every execution generation.
use super::*;
use crate::storage::ExternalCreation;

impl ExternalAgentState {
    pub(in crate::session) fn recovery_for(
        &self,
        source: &AgentSource,
        scope: Option<&str>,
    ) -> Result<Option<&ExternalSessionRef>, Fault> {
        if self
            .creation
            .as_ref()
            .is_some_and(|pending| scope.is_some() || &pending.source == source)
        {
            return Err(creation_unknown());
        }
        let confirmed = match self.current() {
            ExternalContinuity::Confirmed { reference, .. } => Some(reference),
            ExternalContinuity::None {} => None,
        };
        let Some(scope) = scope else {
            if self.protects_source(source) {
                return Err(source_mismatch());
            }
            return Ok(confirmed);
        };
        if scope.trim().is_empty() {
            return Err(err(
                FaultKind::SessionConfigInvalid,
                "external recovery scope must not be empty",
            ));
        }
        // Strict continuity describes coverage only; creation owns the identity.
        let saved = self.recovery.as_ref();
        if let Some(bound) = saved
            && (bound.scope != scope
                || &bound.reference.external_agent != source
                || bound.reference.session_id.trim().is_empty()
                || bound.reference.session_id.contains('\0'))
        {
            return Err(err(
                FaultKind::SessionConfigConflict,
                "external recovery identity changed; restore the original profile or use /new or /fork",
            ));
        }
        let reference = saved.map(|bound| &bound.reference);
        if confirmed.is_some() && reference != confirmed {
            return Err(err(
                FaultKind::SessionConfigConflict,
                "external confirmation has no matching recovery binding; use /new or /fork",
            ));
        }
        Ok(reference)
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
                    if let Some(saved) = &state.external.recovery {
                        if saved.scope != scope || saved.reference != reference {
                            return Err(source_mismatch());
                        }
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
        let result = self.session.save_record(record.clone()).await;
        // An ID returned by the peer is final, even when the local write fails.
        // Keep it for the next save, but do not authorize dispatch until synced.
        if recovery.is_none() && result.is_err() {
            return result;
        }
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
