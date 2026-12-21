//! A checkpoint is reusable only at its exact binding and transcript boundary.
use super::*;
use crate::resources::{ExternalTurnSettlement, RemoteContinuityEvidence};

impl ExternalRecovery {
    // A legacy Confirmed checkpoint acquires its profile on the first bound use.
    pub(in crate::session) fn bind(
        state: &SessionState,
        reference: &ExternalSessionRef,
        scope: Option<&str>,
    ) -> Result<Option<Self>, Fault> {
        let Some(scope) = scope else {
            return if state.external.protects_source(&state.info.config.source) {
                Err(source_mismatch())
            } else {
                Ok(None)
            };
        };
        if scope.trim().is_empty()
            || reference.session_id.trim().is_empty()
            || reference.session_id.contains('\0')
        {
            return Err(source_mismatch());
        }
        if let Some(saved) = &state.external.recovery {
            if saved.scope == scope && &saved.reference == reference {
                return Ok(None);
            }
            // A migrated 0.25 identity has no scope until its original profile is resolved.
            if !saved.scope.is_empty() || &saved.reference != reference {
                return Err(err(
                    FaultKind::SessionConfigConflict,
                    "external recovery identity changed; restore the original profile or use /new or /fork",
                ));
            }
        }
        if state.external.creation.is_some() {
            return Err(creation_unknown());
        }
        Ok(Some(Self {
            scope: scope.to_owned(),
            reference: reference.clone(),
        }))
    }
}

pub(super) fn valid_reference(
    resources: &BoundExternalAgentResources,
    source: &AgentSource,
    reference: &ExternalSessionRef,
) -> bool {
    reference.external_agent == *source
        && !reference.session_id.trim().is_empty()
        && !reference.session_id.contains('\0')
        && resources
            .resume_domain
            .accepts(reference.resume_domain.as_deref())
}

#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum HostObservedDelivery {
    #[default]
    NotStarted,
    MayHaveBeenDispatched,
    Acknowledged,
}

#[derive(Default)]
pub(in crate::session) struct ExternalTurnState {
    pub(super) observed: HostObservedDelivery,
    pub(super) provisional: Option<ExternalSessionRef>,
    pub(super) identity_conflict: bool,
    pub(super) pending_external_context: Option<(u64, Option<u64>)>,
    pub(super) coverage: Option<ExternalHistoryCoverage>,
    pub(super) resume: Option<ExternalCheckpoint>,
    delivery: Option<RemoteDeliveryState>,
    confirmed: Option<(ExternalSessionRef, Option<u64>)>,
}

impl ExternalTurnState {
    pub(super) fn register_remote(&mut self, reference: ExternalSessionRef) {
        match &self.provisional {
            None => self.provisional = Some(reference),
            Some(first) => self.identity_conflict |= first != &reference,
        }
    }

    // If the runner unwinds there is no settlement proving non-delivery. This
    // fallback never advances the independently observed write boundary.
    pub(super) fn entering_runner(&mut self) {
        self.delivery = Some(RemoteDeliveryState::UncertainOrInterrupted);
    }

    pub(in crate::session) fn remote_delivery(&self) -> RemoteDeliveryState {
        use RemoteDeliveryState::*;
        match (self.observed, self.delivery.unwrap_or(NotDispatched)) {
            (HostObservedDelivery::NotStarted, reported) => reported,
            (_, NotDispatched) => UncertainOrInterrupted,
            (_, other) => other,
        }
    }

    pub(super) fn record_settlement(
        &mut self,
        settlement: ExternalTurnSettlement,
        resources: &BoundExternalAgentResources,
        source: &AgentSource,
        instance: Option<u64>,
    ) -> Result<(), Fault> {
        self.delivery = Some(settlement.delivery);
        settlement.result?;
        if let RemoteContinuityEvidence::Confirmed {
            reference,
            capability,
        } = settlement.continuity
        {
            if self.identity_conflict || self.provisional.as_ref().is_some_and(|r| r != &reference)
            {
                self.identity_conflict = true;
                return Err(source_mismatch());
            }
            if capability != resources.capabilities.resume_capability
                || !valid_reference(resources, source, &reference)
                || capability == ExternalResumeCapability::ProcessLocal && instance.is_none()
            {
                return Err(source_mismatch());
            }
            match capability {
                ExternalResumeCapability::Durable => self.confirmed = Some((reference, None)),
                ExternalResumeCapability::ProcessLocal => {
                    self.confirmed = instance.map(|id| (reference, Some(id)))
                }
                ExternalResumeCapability::None => return Err(source_mismatch()),
            }
        }
        Ok(())
    }

    fn checkpoint(&self, active: &ActiveTurn, state: &SessionState) -> Option<ExternalCheckpoint> {
        if !active.tool_cleanup.complete
            || !active.terminal_accepted
            || state.lifecycle.block_reason.is_some()
            || state.transcript.flushed_position != state.transcript.position
            || !active.external_current(state)
        {
            return None;
        }
        if self.remote_delivery() == RemoteDeliveryState::NotDispatched {
            // A rejected identity cannot replace the scoped checkpoint we resumed from.
            return self
                .resume
                .as_ref()
                .filter(|_| {
                    !self.identity_conflict
                        || state.external.protects_source(&active.info.config.source)
                })
                .cloned();
        }
        if self.identity_conflict
            || active.info.outcome != Some(TurnOutcome::Completed)
            || self.remote_delivery() != RemoteDeliveryState::Delivered
        {
            return None;
        }
        let (reference, instance) = self.confirmed.clone()?;
        let context = self
            .pending_external_context
            .map(|(used_tokens, window_tokens)| ExternalContextSnapshot {
                model: active.context_binding.model.model.clone(),
                external_session_id: reference.session_id.clone(),
                used_tokens,
                window_tokens,
            });
        Some(ExternalCheckpoint {
            promotion: None,
            continuity: ExternalContinuity::Confirmed {
                reference,
                binding_revision: active.binding_revision,
                route_generation: state.transcript.tree.generation(),
                confirmed_position_exclusive: state.transcript.position,
                coverage: self.coverage?,
            },
            instance,
            context,
        })
    }
}

impl ActiveTurn {
    pub(super) fn external_current(&self, state: &SessionState) -> bool {
        self.binding_epoch == state.binding_epoch
            && self.binding_revision == state.binding.binding_revision
            && self.remote_generation == state.external.next_remote_generation
    }
}

#[derive(Clone)]
pub(in crate::session) struct ExternalCheckpoint {
    // A legacy confirmation may supply the first binding. Ordinary checkpoints never own it.
    pub(super) promotion: Option<ExternalRecovery>,
    pub(in crate::session) continuity: ExternalContinuity,
    pub(in crate::session) instance: Option<u64>,
    pub(in crate::session) context: Option<ExternalContextSnapshot>,
}

impl ExternalCheckpoint {
    pub(in crate::session) fn current(state: &SessionState) -> Self {
        Self {
            promotion: None,
            continuity: state.external.current().clone(),
            instance: state
                .external
                .process_local
                .as_ref()
                .map(|p| p.extension_instance_id),
            context: state.external.context.clone(),
        }
    }
    pub(in crate::session) fn unconfirmed(promotion: Option<ExternalRecovery>) -> Self {
        Self {
            promotion,
            continuity: ExternalContinuity::None {},
            instance: None,
            context: None,
        }
    }
    pub(in crate::session) fn valid_prefix(&self, state: &SessionState, end: usize) -> bool {
        let ExternalContinuity::Confirmed {
            binding_revision,
            route_generation,
            confirmed_position_exclusive,
            ..
        } = &self.continuity
        else {
            return false;
        };
        let Some(records) = state.transcript.records.as_deref() else {
            return false;
        };
        let Ok(begin) = usize::try_from(*confirmed_position_exclusive) else {
            return false;
        };
        *binding_revision == state.binding.binding_revision
            && *route_generation == state.transcript.tree.generation()
            && *confirmed_position_exclusive <= state.transcript.flushed_position
            && records.get(begin..end).is_some_and(unchanged_suffix)
    }
}

fn unchanged_suffix(records: &[HistoryRecord]) -> bool {
    let mut pending = None;
    for record in records {
        match &record.entry {
            HistoryEntry::UtilityUsage => (),
            HistoryEntry::Input { turn_id, .. }
                if pending.is_none() || pending == Some(turn_id) =>
            {
                pending = Some(turn_id)
            }
            HistoryEntry::TurnFinished {
                turn_id,
                remote_delivery: Some(RemoteDeliveryState::NotDispatched),
                outcome: TurnOutcome::Failed | TurnOutcome::Cancelled,
                ..
            } if pending == Some(turn_id) => pending = None,
            _ => return false,
        }
    }
    pending.is_none()
}

impl SessionController {
    // The caller holds metadata_lock across validation, save and publication.
    pub(in crate::session) async fn save_external_checkpoint(
        &self,
        checkpoint: ExternalCheckpoint,
    ) -> Result<(), Fault> {
        let durable = checkpoint.instance.is_none();
        let record = {
            let state = self.lock();
            (state.info.mode == StorageMode::Persistent && durable).then(|| {
                let mut record = self.record(&state);
                if let Some(recovery) = &checkpoint.promotion {
                    record.external_recovery = Some(recovery.clone());
                }
                record.data.external_continuity = checkpoint.continuity.clone();
                record.data.external_context = checkpoint.context.clone();
                record
            })
        };
        self.save_record(record.clone()).await?;
        let mut state = self.lock();
        if let Some(record) = record {
            state.metadata.record_base = Some(record);
        }
        if let Some(extension_instance_id) = checkpoint.instance {
            state.external.process_local = Some(ProcessLocalContinuity {
                extension_instance_id,
                continuity: checkpoint.continuity,
            });
            state.external.continuity = ExternalContinuity::None {};
        } else {
            state.external.continuity = checkpoint.continuity;
            state.external.process_local = None;
        }
        if let Some(recovery) = checkpoint.promotion {
            state.external.recovery = Some(recovery);
        }
        state.external.context = checkpoint.context;
        self.publish(&mut state);
        Ok(())
    }

    pub(in crate::session) async fn settle_external_turn(&self, turn_id: &TurnId) {
        if self
            .lock()
            .runner
            .active
            .as_ref()
            .is_none_or(|a| a.external_turn.coverage.is_none())
        {
            return;
        }
        let io = self.metadata_lock.lock().await;
        let (generation, checkpoint) = {
            let state = self.lock();
            let Some(active) = state
                .runner
                .active
                .as_ref()
                .filter(|a| &a.info.id == turn_id && a.external_turn.coverage.is_some())
            else {
                return;
            };
            (
                active.remote_generation,
                active.external_turn.checkpoint(active, &state),
            )
        };
        if let Some(checkpoint) = checkpoint {
            match self.save_external_checkpoint(checkpoint).await {
                Ok(()) => return,
                Err(fault) => {
                    let mut state = self.lock();
                    state
                        .lifecycle
                        .set_block_reason(fault.ensure_diagnostic_id());
                    self.publish(&mut state);
                }
            }
        }
        {
            let mut state = self.lock();
            if state.external.next_remote_generation == generation {
                state.external.retire_generation();
                self.publish(&mut state);
            }
        }
        drop(io);
        self.close_external_generation_owned(generation);
    }
}
