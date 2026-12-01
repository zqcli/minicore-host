use super::*;
use crate::collaboration::*;
use std::collections::BTreeSet;

pub(crate) struct SessionSenderFacts {
    pub(crate) role: String,
    pub(crate) member: Option<String>,
    pub(crate) delegated_by: Option<SessionRef>,
    pub(crate) delegation_root: Option<SessionRef>,
    pub(crate) is_root_scope: bool,
}

pub(super) struct DelegationSlot {
    pub(super) relation: Arc<DelegationState>,
    sink: Arc<dyn DelegationSink>,
    accepted: BTreeSet<MessageId>,
    first_bound_turn: Option<TurnId>,
    handed_off: bool,
    results: Vec<TurnResult>,
    inputs: Vec<DelegationInputRange>,
    discarded: Vec<MessageId>,
    completion: Option<DelegationTerminalData>,
}
impl SessionController {
    pub(crate) fn register_scope_owned(
        self: &Arc<Self>,
        hooks: Arc<dyn ScopeHooks>,
    ) -> Result<ScopePermit, Fault> {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        Self::open(&state)?;
        if state.delegation.is_some() || state.root_scope.is_some() {
            return Err(Fault::new(
                FaultKind::SessionOwnershipMismatch,
                "Session already belongs to a collaboration scope",
            ));
        }
        let scope = Arc::new(ScopeState {
            root: Arc::downgrade(self),
            root_ref: SessionRef {
                agent_id: self.agent_id.clone(),
                session_id: self.id.clone(),
            },
            access: Arc::downgrade(&self.access),
            hooks,
            sealed: AtomicBool::new(false),
            cleanup: tokio::sync::OnceCell::new(),
            pending: std::sync::atomic::AtomicUsize::new(0),
            notified_closed: AtomicBool::new(false),
        });
        state.root_scope = Some(Arc::clone(&scope));
        Ok(ScopePermit { state: scope })
    }
    pub(crate) fn scope_owned(&self, root: &SessionRef) -> Result<Arc<ScopeState>, Fault> {
        let state = self.state.lock().expect("Session mutex poisoned");
        Self::open(&state)?;
        let scope = state
            .root_scope
            .as_ref()
            .cloned()
            .or_else(|| {
                state
                    .delegation
                    .as_ref()
                    .map(|slot| Arc::clone(&slot.relation.scope))
            })
            .filter(|scope| &scope.root_ref == root)
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionOwnershipMismatch,
                    "bound source does not belong to this collaboration scope",
                )
            })?;
        scope.check_open()?;
        Ok(scope)
    }
    pub(crate) fn seal_scope_owned(&self, scope: &Arc<ScopeState>) -> Result<(), Fault> {
        self.access.accept_internal_owned(|| {
            let mut state = self.state.lock().expect("Session mutex poisoned");
            Self::available(&state)?;
            if !state
                .root_scope
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, scope))
            {
                return Err(Fault::new(
                    FaultKind::SessionOwnershipMismatch,
                    "scope is not held by the original root",
                ));
            }
            scope.sealed.store(true, Ordering::SeqCst);
            self.publish(&mut state);
            Ok(())
        })?;
        scope.hooks.seal();
        Ok(())
    }
    pub(crate) fn register_delegation_owned(
        self: &Arc<Self>,
        registration: DelegationRegistration,
        parent: Weak<SessionController>,
        scope: Arc<ScopeState>,
        sink: Arc<dyn DelegationSink>,
    ) -> Result<DelegationPermit, Fault> {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        Self::open(&state)?;
        self.access.ensure_business_owned()?;
        if state.root_scope.is_some() || state.delegation.is_some() {
            return Err(Fault::new(
                FaultKind::SessionOwnershipMismatch,
                "target already has a registered collaboration relationship",
            ));
        }
        state
            .info
            .delegated_by
            .get_or_insert_with(|| registration.parent.clone());
        state
            .info
            .delegation_root
            .get_or_insert_with(|| registration.root.clone());
        let relation = Arc::new(DelegationState {
            registration,
            child: Arc::downgrade(self),
            parent,
            scope,
            access: Arc::downgrade(&self.access),
            notified: AtomicBool::new(false),
            handed_off: AtomicBool::new(false),
            terminal: std::sync::OnceLock::new(),
            released: AtomicBool::new(false),
            close: tokio::sync::OnceCell::new(),
        });
        relation.scope.pending.fetch_add(1, Ordering::SeqCst);
        state.delegation = Some(DelegationSlot {
            relation: Arc::clone(&relation),
            sink,
            accepted: BTreeSet::new(),
            first_bound_turn: None,
            handed_off: false,
            results: Vec::new(),
            inputs: Vec::new(),
            discarded: Vec::new(),
            completion: None,
        });
        Ok(DelegationPermit { state: relation })
    }
    pub(crate) fn sender_facts_owned(&self) -> SessionSenderFacts {
        let state = self.state.lock().expect("Session mutex poisoned");
        let member = state
            .delegation
            .as_ref()
            .and_then(|slot| slot.relation.registration.name.clone());
        let delegated_by = state
            .delegation
            .as_ref()
            .map(|slot| slot.relation.registration.parent.clone())
            .or_else(|| state.info.delegated_by.clone());
        let delegation_root = state
            .delegation
            .as_ref()
            .map(|slot| slot.relation.registration.root.clone())
            .or_else(|| state.info.delegation_root.clone());
        SessionSenderFacts {
            role: state.info.config.role.name.clone(),
            member,
            delegated_by,
            delegation_root,
            is_root_scope: state.root_scope.is_some(),
        }
    }
    pub(crate) fn receive_delegated_owned(
        self: &Arc<Self>,
        registration: &DelegationRegistration,
        scope: &Arc<ScopeState>,
        source: MessageSource,
        message: MessageInput,
    ) -> Result<
        (
            MessageAccepted,
            Record,
            DelegationAssociation,
            Weak<SessionController>,
        ),
        Fault,
    > {
        let runtime = UserInput::text(&message.text)
            .map_err(|_| Fault::new(FaultKind::SessionInputInvalid, "input must not be empty"))?;
        let mut state = self.state.lock().expect("Session mutex poisoned");
        let slot = state
            .delegation
            .as_ref()
            .filter(|slot| {
                slot.relation.registration == *registration
                    && Arc::ptr_eq(&slot.relation.scope, scope)
            })
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionOwnershipMismatch,
                    "target has no matching active delegation registration",
                )
            })?;
        if slot.handed_off || slot.relation.released.load(Ordering::SeqCst) {
            return Err(Fault::new(
                FaultKind::SessionBusy,
                "delegation result has already been handed off",
            ));
        }
        let is_initial_task = slot.accepted.is_empty();
        if is_initial_task {
            self.access.ensure_business_owned()?;
            if message.message_id != registration.task_message_id {
                return Err(Fault::new(
                    FaultKind::SessionInputInvalid,
                    "first delegated input must match its registered task MessageId",
                ));
            }
        }
        let source = match source {
            MessageSource::Agent {
                source,
                member,
                agent_name,
                role,
                relation,
                message_kind: _,
            } => MessageSource::Agent {
                source,
                member,
                agent_name,
                role,
                relation: relation.or(Some(AgentMessageRelation::Parent)),
                message_kind: Some(if is_initial_task {
                    AgentMessageKind::Task
                } else {
                    AgentMessageKind::Message
                }),
            },
            other => other,
        };
        let id = message.message_id.clone();
        let receipt = self.accept_message_locked(&mut state, message, runtime, source)?;
        state
            .delegation
            .as_mut()
            .expect("registered slot")
            .accepted
            .insert(id);
        // Publish accepted association facts before the child can execute.
        self.publish(&mut state);
        let slot = state.delegation.as_ref().expect("registered slot");
        Ok((
            receipt.0,
            receipt.1,
            slot.association(&state),
            slot.relation.parent.clone(),
        ))
    }
    pub(crate) fn receive_notification_owned(
        self: &Arc<Self>,
        relation: &DelegationState,
        source: MessageSource,
        mut message: MessageInput,
    ) -> Result<(MessageAccepted, Record), Fault> {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        relation.scope.check_open()?;
        message.mode = if state.active.is_some() {
            MessageMode::Steer
        } else {
            MessageMode::FollowUp
        };
        message.in_reply_to = Some(relation.registration.task_message_id.clone());
        let runtime = UserInput::text(&message.text).map_err(|_| {
            Fault::new(
                FaultKind::SessionInputInvalid,
                "notification must not be empty",
            )
        })?;
        let delegations = vec![
            relation
                .terminal
                .get()
                .expect("actual result handed off")
                .clone(),
        ];
        self.accept_message_with_delegations_locked(
            &mut state,
            message,
            runtime,
            source,
            delegations,
        )
    }
    pub(crate) fn release_delegation_owned(
        &self,
        relation: &Arc<DelegationState>,
        disposition: DelegationDisposition,
    ) -> Result<(), Fault> {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        let Some(slot) = state
            .delegation
            .as_ref()
            .filter(|slot| Arc::ptr_eq(&slot.relation, relation))
        else {
            return Ok(());
        };
        let valid = match disposition {
            DelegationDisposition::NotAccepted => slot.accepted.is_empty(),
            DelegationDisposition::Notified(_) | DelegationDisposition::NotificationFailed(_) => {
                slot.handed_off
            }
            DelegationDisposition::ScopeClosed => {
                relation.scope.sealed.load(Ordering::SeqCst)
                    && state.active.is_none()
                    && state.history_work.is_none()
            }
        };
        if !valid || state.handoff_pending {
            return Err(Fault::new(
                FaultKind::SessionBusy,
                "delegation still owns accepted input or necessary result handoff",
            ));
        }
        state.delegation = None;
        self.publish(&mut state);
        Ok(())
    }
    pub(super) fn record_delegated_input(
        state: &mut SessionState,
        turn: &TurnId,
        message: &MessageId,
    ) {
        if let Some(slot) = state.delegation.as_mut() {
            slot.record_bound(message, turn);
        }
    }
    pub(super) fn record_delegated_result(
        state: &mut SessionState,
        result: &TurnResult,
        consumed_inputs: Vec<MessageId>,
    ) {
        if let Some(slot) = state.delegation.as_mut()
            && slot.first_bound_turn.is_some()
            && !slot.handed_off
        {
            slot.inputs.push(DelegationInputRange {
                turn: TurnRef {
                    session_id: state.info.id.clone(),
                    turn_id: result.info.id.clone(),
                },
                delegated_message_ids: consumed_inputs
                    .iter()
                    .filter(|id| slot.accepted.contains(*id))
                    .cloned()
                    .collect(),
                message_ids: consumed_inputs,
            });
            slot.results.push(result.clone());
        }
    }
    pub(crate) fn handoff_delegation_owned(&self) {
        let prepared = {
            let mut state = self.state.lock().expect("Session mutex poisoned");
            if state.active.is_some()
                || state.history_work.is_some()
                || state.record_work.is_some()
                || state.preparing
                || state.handoff_pending
                || state.has_any_input()
            {
                return;
            }
            let Some(slot) = state
                .delegation
                .as_mut()
                .filter(|slot| slot.needs_handoff())
            else {
                return;
            };
            let data = diagnostics::handoff_data(
                &self.identity(),
                &slot.relation.registration,
                slot.results
                    .iter()
                    .map(|result| {
                        minicore_host_diagnostics::LogScalar::String(
                            result.info.id.as_str().to_owned(),
                        )
                    })
                    .collect(),
                slot.inputs.len(),
                slot.discarded.len(),
            );
            let prepared = (
                Arc::clone(&slot.sink),
                DelegationCompletion {
                    results: std::mem::take(&mut slot.results),
                    inputs: slot.inputs.clone(),
                    discarded_inputs: slot.discarded.clone(),
                },
                data,
            );
            slot.completion = Some(DelegationTerminalData {
                turns: prepared
                    .1
                    .results
                    .iter()
                    .map(|result| DelegationTurnOutcome {
                        turn: TurnRef {
                            session_id: self.id.clone(),
                            turn_id: result.info.id.clone(),
                        },
                        outcome: result.info.outcome.expect("settled delegated Turn"),
                        fault: result.info.fault.clone(),
                    })
                    .collect(),
                discarded_inputs: slot.discarded.clone(),
            });
            slot.handed_off = true;
            let relation = Arc::clone(&slot.relation);
            let association = state
                .delegation
                .as_ref()
                .expect("registered slot")
                .association(&state);
            relation
                .terminal
                .set(association.clone())
                .expect("one delegation handoff");
            state.handoff_pending = true;
            self.publish(&mut state);
            (prepared, relation, association)
        };
        // The child owner has fixed its facts. Transfer only the small
        // projection after releasing its lock; the parent owns its ToolCall.
        if let Some(parent) = prepared.1.parent.upgrade() {
            parent.record_delegation_owned(&prepared.1.registration.origin, &prepared.2);
        }
        let prepared = prepared.0;
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| prepared.0.handoff(prepared.1)))
            .unwrap_or_else(|_| {
                Err(Fault::new(
                    FaultKind::SessionInternalUnexpected,
                    "delegation result sink panicked",
                ))
            });
        let record = diagnostics::handoff_finished(prepared.2, result.as_ref().err());
        let mut state = self.state.lock().expect("Session mutex poisoned");
        let previous = state.lifecycle;
        state.handoff_pending = false;
        match result {
            Ok(()) => {
                if let Some(slot) = &state.delegation {
                    slot.relation.handed_off.store(true, Ordering::SeqCst);
                }
            }
            Err(fault) => state.close_fault = Some(fault),
        }
        Self::finish_memory_close(&mut state);
        self.publish(&mut state);
        let closed = self.closed_record(&state, previous);
        let record = record.published(state.controller_revision, state.runner_revision);
        drop(state);
        record.emit();
        diagnostic::emit(closed);
    }
    pub(crate) fn record_delegation_owned(
        &self,
        origin: &ToolCallRef,
        association: &DelegationAssociation,
    ) {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        if state.reclaimed {
            return;
        }
        let Some(record) = state
            .output
            .get(&origin.turn_id)
            .and_then(|turn| turn.tools.get(&origin.tool_call_id))
        else {
            return;
        };
        if record.data.state.delegations.iter().any(|item| {
            item.child == association.child
                && item.task_message_id == association.task_message_id
                && (item == association || item.completion.is_some())
        }) {
            return;
        }
        self.publish(&mut state);
        let revision = state.runner_revision;
        let load_id = state
            .active
            .as_ref()
            .filter(|active| active.info.id == origin.turn_id)
            .map(|active| active.info.load_id.clone())
            .or_else(|| {
                state
                    .completed
                    .get(&origin.turn_id)
                    .map(|result| result.info.load_id.clone())
            });
        let Some(record) = state
            .output
            .get_mut(&origin.turn_id)
            .and_then(|turn| turn.tools.get_mut(&origin.tool_call_id))
        else {
            return;
        };
        if let Some(current) = record.data.state.delegations.iter_mut().find(|item| {
            item.child == association.child && item.task_message_id == association.task_message_id
        }) {
            *current = association.clone();
        } else {
            record.data.state.delegations.push(association.clone());
        }
        record.data.state.runner_revision = revision;
        self.access
            .observation
            .publish(crate::ObservationEvent::State(
                crate::StateEvent::Toolcall {
                    source: ToolCallIdentity {
                        turn: TurnIdentity {
                            session: self.identity(),
                            turn_id: origin.turn_id.clone(),
                            load_id,
                        },
                        tool_call_id: origin.tool_call_id.clone(),
                    },
                    data: record.data.state.clone(),
                },
            ));
    }

    pub(crate) fn delegation_root_owned(&self) -> Option<SessionRef> {
        let state = self.state.lock().expect("Session mutex poisoned");
        state
            .delegation
            .as_ref()
            .map(|slot| slot.relation.registration.root.clone())
            .or_else(|| state.info.delegation_root.clone())
    }
    pub(crate) fn is_delegated_owned(&self) -> bool {
        let state = self.state.lock().expect("Session mutex poisoned");
        state.delegation.is_some() || state.info.delegated_by.is_some()
    }
    pub(crate) fn delegation_association_owned(
        &self,
        relation: &Arc<DelegationState>,
    ) -> Option<DelegationAssociation> {
        let state = self.state.lock().expect("Session mutex poisoned");
        state
            .delegation
            .as_ref()
            .filter(|slot| slot.has_accepted() && Arc::ptr_eq(&slot.relation, relation))
            .map(|slot| slot.association(&state))
    }
}
impl DelegationSlot {
    pub(super) fn has_accepted(&self) -> bool {
        !self.accepted.is_empty()
    }
    pub(super) fn association(&self, state: &SessionState) -> DelegationAssociation {
        let registration = &self.relation.registration;
        let mut inputs = self.inputs.clone();
        if self.first_bound_turn.is_some()
            && !self.handed_off
            && let Some(active) = &state.active
            && !inputs
                .iter()
                .any(|range| range.turn.turn_id == active.info.id)
        {
            inputs.push(DelegationInputRange {
                turn: TurnRef {
                    session_id: state.info.id.clone(),
                    turn_id: active.info.id.clone(),
                },
                message_ids: active.bound_inputs.clone(),
                delegated_message_ids: active
                    .bound_inputs
                    .iter()
                    .filter(|id| self.accepted.contains(*id))
                    .cloned()
                    .collect(),
            });
        }
        DelegationAssociation {
            root: Some(registration.root.clone()),
            parent: registration.parent.clone(),
            origin: registration.origin.clone(),
            child: registration.child.clone(),
            name: registration
                .name
                .clone()
                .or_else(|| state.info.title.clone()),
            task_message_id: registration.task_message_id.clone(),
            accepted_message_ids: self.accepted.iter().cloned().collect(),
            inputs,
            completion: self.completion.clone(),
        }
    }
    pub(super) fn record_bound(&mut self, id: &MessageId, turn: &TurnId) {
        // Either queue can supply the first real input for this relationship.
        // Retain the shared activity, not an exclusive result for its first message.
        if self.accepted.contains(id) {
            self.first_bound_turn.get_or_insert_with(|| turn.clone());
        }
    }
    pub(super) fn record_discarded(&mut self, id: &MessageId) {
        if self.accepted.contains(id) {
            self.discarded.push(id.clone());
        }
    }
    pub(super) fn scope_closed(&self) -> bool {
        self.relation.scope.sealed.load(Ordering::SeqCst)
    }
    pub(super) fn needs_handoff(&self) -> bool {
        (self.first_bound_turn.is_some()
            || self
                .discarded
                .contains(&self.relation.registration.task_message_id))
            && !self.handed_off
    }
    pub(super) fn pending(&self) -> bool {
        !self.accepted.is_empty()
            && !self.handed_off
            && !self.relation.scope.sealed.load(Ordering::SeqCst)
    }
}
impl SessionController {
    pub(super) fn start_scope_cleanup_owned(&self) {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        self.start_scope_cleanup_locked(&mut state, true);
    }
    pub(super) fn start_scope_cleanup_locked(&self, state: &mut SessionState, explicit: bool) {
        let Some(scope) = state.root_scope.clone() else {
            return;
        };
        scope.sealed.store(true, Ordering::SeqCst);
        if state.scope_cleanup_pending
            || scope.cleanup.get().is_some()
            || (state.scope_task.is_some() && !explicit)
        {
            return;
        }
        let Some(owner) = scope.root.upgrade() else {
            return;
        };
        let Some(runtime) = state
            .executor
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            return;
        };
        state.scope_cleanup_pending = true;
        let previous = state.scope_task.take();
        state.scope_task = Some(runtime.spawn(async move {
            if let Some(previous) = previous {
                let _ = previous.await;
            }
            let result = AssertUnwindSafe(scope.cleanup())
                .catch_unwind()
                .await
                .unwrap_or_else(|_| {
                    Err(Fault::new(
                        FaultKind::SessionInternalUnexpected,
                        "scope cleanup owner panicked",
                    ))
                });
            let closed = {
                let mut state = owner.state.lock().expect("Session mutex poisoned");
                let previous = state.lifecycle;
                state.scope_cleanup_pending = false;
                state.close_fault = result.err();
                Self::finish_memory_close(&mut state);
                owner.publish(&mut state);
                owner.closed_record(&state, previous)
            };
            diagnostic::emit(closed);
            owner.scope_root_closed_owned();
        }));
        self.publish(state);
    }
    pub(super) fn scope_root_closed_owned(&self) {
        let scope = {
            let state = self.state.lock().expect("Session mutex poisoned");
            (state.lifecycle == SessionLifecycle::Closed || state.released)
                .then(|| state.root_scope.clone())
                .flatten()
        };
        if let Some(scope) = scope {
            scope.root_closed();
        }
    }
}

impl SessionController {
    pub(crate) async fn wait_handoff_owned(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self
                .state
                .lock()
                .expect("Session mutex poisoned")
                .handoff_pending
            {
                return;
            }
            changed.await;
        }
    }
    pub(crate) fn signal_collaboration_owned(&self) {
        let mut state = self.state.lock().expect("Session mutex poisoned");
        let previous = state.lifecycle;
        Self::finish_memory_close(&mut state);
        self.publish(&mut state);
        let closed = self.closed_record(&state, previous);
        drop(state);
        diagnostic::emit(closed);
    }
}

impl SessionController {
    pub(crate) fn retired_owned(&self) -> bool {
        let state = self.state.lock().expect("Session mutex poisoned");
        state.released || state.reclaimed
    }
    pub(crate) fn is_active_owned(&self) -> bool {
        let state = self.state.lock().expect("Session mutex poisoned");
        !state.released
            && !state.reclaimed
            && (state.active.is_some()
                || state.preparing
                || state.has_any_input()
                || state.compaction.is_some()
                || state.delegation.is_some())
    }
    pub(super) fn resume_scope_cleanup(&self, state: &mut SessionState) -> bool {
        if state.close_fault.is_some()
            && !state.scope_cleanup_pending
            && state.scope_task.is_some()
            && state.root_scope.as_ref().is_some_and(|scope| {
                scope.sealed.load(Ordering::SeqCst) && scope.cleanup.get().is_none()
            })
        {
            self.start_scope_cleanup_locked(state, true);
            true
        } else {
            false
        }
    }
}
