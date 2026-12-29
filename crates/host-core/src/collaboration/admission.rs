use super::{
    CollaborationRegistry, DelegationContext, DelegationReservation, ReserveParams, diagnostics,
    registry::{State, Task},
    tool::validate_alias,
    types::invalid,
};
use minicore_host_protocol::*;
use std::{collections::HashSet, sync::Arc};

/// Creating an idle Session occupies an alias, but no delegation capacity.
/// A close/reopen can retire a reservation before its owner returns; compare
/// identity so an old completion cannot overwrite the replacement binding.
pub struct CreateAliasReservation {
    registry: Arc<CollaborationRegistry>,
    key: Arc<(SessionId, String)>,
}

impl CreateAliasReservation {
    pub fn confirm(self, target: SessionId) {
        let mut state = self.registry.lock();
        if state
            .pending_creates
            .iter()
            .any(|key| Arc::ptr_eq(key, &self.key))
        {
            state
                .aliases
                .entry(self.key.0.clone())
                .or_default()
                .insert(self.key.1.clone(), target);
        }
    }
}

impl Drop for CreateAliasReservation {
    fn drop(&mut self) {
        self.registry
            .lock()
            .pending_creates
            .retain(|key| !Arc::ptr_eq(key, &self.key));
        self.registry.finish_work();
    }
}

impl State {
    fn reaches(&self, from: &SessionId, to: &SessionId) -> bool {
        let mut seen = HashSet::new();
        let mut stack = vec![from];
        while let Some(node) = stack.pop() {
            if node == to {
                return true;
            }
            if seen.insert(node) {
                stack.extend(self.active_outgoing(node).filter_map(|t| t.target.as_ref()));
            }
        }
        false
    }

    fn check_alias(
        &self,
        caller: &SessionId,
        alias: &str,
        target: Option<&SessionId>,
    ) -> Result<(), Fault> {
        validate_alias(alias)?;
        let bound = self.aliases.get(caller).and_then(|map| map.get(alias));
        if self
            .pending_creates
            .iter()
            .any(|key| &key.0 == caller && key.1 == alias)
            || bound.is_some_and(|id| Some(id) != target)
            || self.tasks.iter().any(|t| {
                t.caller() == Some(caller)
                    && t.pending_alias.as_deref() == Some(alias)
                    && (target.is_none() || t.target.as_ref() != target)
            })
        {
            return Err(invalid(
                "alias is already bound or reserved for another Session",
            ));
        }
        Ok(())
    }

    fn check_eviction(
        &self,
        caller: Option<&SessionId>,
        target: Option<&SessionId>,
    ) -> Result<(), Fault> {
        if caller
            .into_iter()
            .chain(target)
            .any(|id| self.evicting.contains(id))
        {
            return Err(Fault::new(
                FaultKind::SessionBusy,
                "collaboration Session is being reclaimed",
            ));
        }
        Ok(())
    }
}

impl CollaborationRegistry {
    /// Idle Session creation requires the same grant as dispatch, but does not
    /// claim a delegation slot or mutate any registry state.
    pub(crate) fn check_create_authority(
        &self,
        turn_context: Option<&DelegationContext>,
        max_depth: usize,
    ) -> Result<(), Fault> {
        if let Some(ctx) = turn_context {
            if !ctx.allow_delegation {
                return Err(invalid(
                    "current delegation does not permit a further delegation",
                ));
            }
            if ctx.depth >= max_depth {
                return Err(invalid("delegation would exceed the maximum depth"));
            }
        }
        Ok(())
    }

    pub fn reserve_create_alias(
        self: &Arc<Self>,
        caller: &SessionId,
        alias: String,
    ) -> Result<CreateAliasReservation, Fault> {
        let mut state = self.lock();
        state.check_eviction(Some(caller), None)?;
        state.check_alias(caller, &alias, None)?;
        let key = Arc::new((caller.clone(), alias));
        self.start_work();
        state.pending_creates.push(key.clone());
        Ok(CreateAliasReservation {
            registry: self.clone(),
            key,
        })
    }

    pub fn register_alias(
        &self,
        caller: &SessionId,
        alias: String,
        target: SessionId,
    ) -> Result<(), Fault> {
        let mut state = self.lock();
        state.check_eviction(Some(caller), Some(&target))?;
        state.check_alias(caller, &alias, Some(&target))?;
        state
            .aliases
            .entry(caller.clone())
            .or_default()
            .insert(alias, target);
        Ok(())
    }

    pub fn reserve(
        self: &Arc<Self>,
        params: ReserveParams,
    ) -> Result<DelegationReservation, Fault> {
        let mut state = self.lock();
        let active_count = state.tasks.iter().filter(|t| t.active()).count();
        if active_count >= params.max_active {
            drop(state);
            let fault = Fault::new(FaultKind::SessionBusy, "active delegation limit reached")
                .ensure_diagnostic_id();
            diagnostics::delegation_capacity_rejected(
                &self.host_id,
                &self.host_incarnation,
                params.caller.as_ref(),
                params.origin.as_ref(),
                params.label.as_deref().or(params.alias.as_deref()),
                active_count,
                params.max_active,
                &fault,
            );
            return Err(fault);
        }
        if state
            .tasks
            .iter()
            .any(|t| t.context.task_message_id == params.task_message_id)
        {
            return Err(invalid("task_message_id already in use"));
        }
        let caller = params.caller.as_ref().map(|s| &s.session_id);
        let target = params.target_session_id.as_ref();
        self.check_create_authority(params.caller_context.as_ref(), params.max_depth)?;
        let (depth, ancestor_tasks) = if let Some(ctx) = params.caller_context {
            let mut path = ctx.ancestor_tasks;
            path.push((
                ctx.task_message_id,
                caller
                    .ok_or_else(|| invalid("missing delegation caller"))?
                    .clone(),
            ));
            (ctx.depth + 1, path)
        } else {
            (1, Vec::new())
        };
        let allow_delegation = params.allow_delegation.unwrap_or(false);
        if depth > params.max_depth || (allow_delegation && depth >= params.max_depth) {
            return Err(invalid("delegation would exceed the maximum depth"));
        }
        state.check_eviction(caller, target)?;
        if let (Some(caller), Some(target)) = (caller, target)
            && state.reaches(target, caller)
        {
            return Err(invalid("delegation would form an active cycle"));
        }
        if let Some(alias) = &params.alias {
            state.check_alias(
                caller.ok_or_else(|| invalid("alias requires a caller Session"))?,
                alias,
                target,
            )?;
        }
        let context = Arc::new(DelegationContext {
            task_message_id: params.task_message_id,
            operation_id: params.operation_id,
            caller: params.caller,
            origin: params.origin,
            label: params.label,
            ancestor_tasks,
            depth,
            allow_delegation,
        });
        self.start_work();
        state.tasks.push(Task {
            context: context.clone(),
            target: params.target_session_id,
            confirming: true,
            pending_alias: params.alias,
            snapshot: None,
        });
        Ok(DelegationReservation {
            registry: Some(Arc::downgrade(self)),
            context,
        })
    }

    pub fn reject_reservation(&self, reservation: DelegationReservation) {
        drop(reservation);
    }

    pub(super) fn release_reservation(&self, context: &Arc<DelegationContext>) {
        let mut state = self.lock();
        let Some(index) = state
            .tasks
            .iter()
            .position(|t| t.confirming && Arc::ptr_eq(&t.context, context))
        else {
            return;
        };
        // A raced start/settlement proves acceptance. Never retract those facts.
        if state.tasks[index].snapshot.is_none() {
            state.tasks.remove(index);
        } else {
            let task = &mut state.tasks[index];
            task.confirming = false;
            task.pending_alias = None;
            state.prune_settled();
        }
        drop(state);
        self.finish_work();
    }

    pub fn confirm_queued(
        &self,
        mut reservation: DelegationReservation,
        target: SessionRef,
        accepted_at: Timestamp,
    ) -> DelegationSnapshot {
        let (snapshot, ctx, active_count) = {
            let mut state = self.lock();
            let task = state
                .tasks
                .iter_mut()
                .find(|t| t.confirming && Arc::ptr_eq(&t.context, &reservation.context))
                .expect("live reservation belongs to this registry");
            reservation.disarm();
            task.confirming = false;
            let alias = task.pending_alias.take();
            let snap = task.accepted(self, &target, accepted_at);
            snap.accepted_at = accepted_at;
            snap.target = target.clone();
            snap.revision += 1;
            let snapshot = snap.clone();
            let ctx = Arc::clone(&task.context);
            state.pending_publishes.push_back(snapshot.clone());
            if let (Some(alias), Some(caller)) = (alias, &snapshot.caller) {
                state
                    .aliases
                    .entry(caller.session_id.clone())
                    .or_default()
                    .insert(alias, target.session_id);
            }
            if snapshot.execution.is_terminal() {
                state.prune_settled();
            }
            let active_count = state.tasks.iter().filter(|t| t.active()).count();
            drop(state);
            self.finish_work();
            (snapshot, ctx, active_count)
        };
        diagnostics::delegation_started(&snapshot, &ctx, active_count);
        self.drain_publishes();
        snapshot
    }

    pub fn mark_running(
        &self,
        task_message_id: &MessageId,
        target: &SessionRef,
        turn_id: &TurnId,
        accepted_at: Timestamp,
    ) {
        {
            let mut state = self.lock();
            let Some(task) = state
                .tasks
                .iter_mut()
                .find(|t| &t.context.task_message_id == task_message_id)
            else {
                return;
            };
            if task
                .target
                .as_ref()
                .is_some_and(|id| *id != target.session_id)
            {
                return;
            }
            let snap = task.accepted(self, target, accepted_at);
            if !matches!(snap.execution, DelegationExecutionStatus::Queued {}) {
                return;
            }
            snap.execution = DelegationExecutionStatus::Running {
                turn_id: turn_id.clone(),
            };
            snap.started_at = Some(Timestamp::now());
            snap.revision += 1;
            let snapshot = snap.clone();
            state.pending_publishes.push_back(snapshot);
        }
        self.drain_publishes();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collaboration::registry::tests::{dropped, params, registry, session};

    #[test]
    fn idle_creation_checks_grant_and_current_depth_without_claiming_work() {
        let reg = registry();
        let (root, caller, target) = (session(), session(), session());
        let active = reg.reserve(params(&root, &caller)).unwrap();
        let mut context = active.context().clone();
        let epoch = reg.handoff_epoch();
        let mut next = params(&caller, &target);
        for (granted, max_depth) in [(false, 2), (true, 1)] {
            context.allow_delegation = granted;
            next.caller_context = Some(context.clone());
            next.max_depth = max_depth;
            let denied = reg
                .check_create_authority(Some(&context), max_depth)
                .unwrap_err();
            assert_eq!(denied, reg.reserve(next.clone()).unwrap_err());
        }
        reg.check_create_authority(Some(&context), 2).unwrap();
        reg.check_create_authority(None, 1).unwrap();
        assert_eq!(reg.inflight_work(), 1);
        assert_eq!(reg.handoff_epoch(), epoch);
        assert!(!reg.has_outgoing_active_for_tree(&caller.session_id));
    }

    #[test]
    fn capacity_reservation_and_alias_rollback_are_atomic() {
        let reg = registry();
        let (a, b, c) = (session(), session(), session());
        let mut p = params(&a, &b);
        p.alias = Some("worker".into());
        let epoch = reg.handoff_epoch();
        let r = reg.reserve(p.clone()).unwrap();
        assert!(reg.handoff_epoch() > epoch);
        assert_eq!(reg.inflight_work(), 1);
        assert!(reg.has_active_for_rebind(&a.session_id));
        assert!(reg.has_active_for_rebind(&b.session_id));
        assert!(reg.has_outgoing_active_for_tree(&a.session_id));
        assert!(reg.baseline_snapshots().is_empty());
        assert!(reg.resolve_alias(&a.session_id, "worker").is_none());
        assert!(
            reg.register_alias(&a.session_id, "worker".into(), c.session_id.clone())
                .is_err()
        );
        let mut other = params(&c, &b);
        other.max_active = 1;
        assert_eq!(
            reg.reserve(other.clone()).unwrap_err().kind(),
            Some(FaultKind::SessionBusy)
        );
        drop(r);
        assert_eq!(reg.inflight_work(), 0);
        assert!(!reg.has_active_for_rebind(&b.session_id));
        reg.reject_reservation(reg.reserve(other).unwrap());
        let q = reg.confirm_queued(reg.reserve(p).unwrap(), b.clone(), Timestamp::now());
        reg.register_alias(&a.session_id, "worker".into(), b.session_id.clone())
            .unwrap();
        assert_eq!(
            reg.register_alias(&a.session_id, "worker".into(), c.session_id.clone())
                .unwrap_err()
                .kind(),
            Some(FaultKind::SessionInputInvalid)
        );
        reg.register_alias(&c.session_id, "worker".into(), a.session_id.clone())
            .unwrap();
        reg.settle_dropped(vec![dropped(q.task_message_id, &b)]);
        assert_eq!(
            reg.resolve_alias(&a.session_id, "worker"),
            Some(b.session_id.clone())
        );
        reg.remove_session_state(&b.session_id);
        assert!(reg.resolve_alias(&a.session_id, "worker").is_none());
        assert_eq!(
            reg.resolve_alias(&c.session_id, "worker"),
            Some(a.session_id)
        );
    }

    #[test]
    fn idle_creation_preclaims_alias_and_late_completion_cannot_steal_it() {
        let reg = registry();
        let (a, b, c) = (session(), session(), session());
        let reserve = || reg.reserve_create_alias(&a.session_id, "new".into());
        let pending = reserve().unwrap();
        assert!(reserve().is_err());
        let mut p = params(&a, &b);
        p.alias = Some("new".into());
        assert!(reg.reserve(p).is_err());
        drop(pending);
        let old = reserve().unwrap();
        reg.remove_session_state(&a.session_id);
        reserve().unwrap().confirm(b.session_id.clone());
        old.confirm(c.session_id);
        assert_eq!(reg.resolve_alias(&a.session_id, "new"), Some(b.session_id));
        assert_eq!(reg.inflight_work(), 0);
    }

    #[test]
    fn cycle_detection_traverses_every_reserved_queued_and_running_edge() {
        let reg = registry();
        let (a, b, c, d) = (session(), session(), session(), session());
        assert!(reg.reserve(params(&a, &a)).is_err());
        let first = reg.reserve(params(&a, &b)).unwrap();
        let mid = reg.confirm_queued(
            reg.reserve(params(&b, &c)).unwrap(),
            c.clone(),
            Timestamp::now(),
        );
        let last = reg.confirm_queued(
            reg.reserve(params(&c, &d)).unwrap(),
            d.clone(),
            Timestamp::now(),
        );
        reg.mark_running(
            &last.task_message_id,
            &d,
            &TurnId::new().unwrap(),
            last.accepted_at,
        );
        assert!(reg.reserve(params(&d, &a)).is_err());
        assert!(reg.reserve(params(&d, &b)).is_err());
        drop(first);
        assert!(reg.reserve(params(&d, &a)).is_ok());
        assert!(reg.reserve(params(&d, &b)).is_err());
        reg.settle_dropped(vec![dropped(mid.task_message_id, &c)]);
        assert!(reg.reserve(params(&d, &b)).is_ok());
    }

    #[test]
    fn grant_is_opt_in_and_cannot_exceed_depth() {
        let reg = registry();
        let (a, b, c, d) = (session(), session(), session(), session());
        let mut first = params(&a, &b);
        first.allow_delegation = Some(true);
        let r = reg.reserve(first).unwrap();
        let mut second = params(&b, &c);
        second.caller_context = Some(r.context().clone());
        let default_child = reg.reserve(second.clone()).unwrap();
        assert!(!default_child.context().allow_delegation);
        assert_eq!(default_child.context().depth, 2);
        assert_eq!(
            default_child.context().ancestor_tasks,
            vec![(r.task_message_id().clone(), b.session_id.clone())]
        );
        assert!(reg.is_active_ancestor(&default_child.context().ancestor_tasks, &a.session_id));
        let mut third = params(&c, &d);
        third.caller_context = Some(default_child.context().clone());
        assert!(reg.reserve(third.clone()).is_err());
        drop(default_child);
        second.allow_delegation = Some(true);
        let granted = reg.reserve(second).unwrap();
        third.caller_context = Some(granted.context().clone());
        assert_eq!(reg.reserve(third.clone()).unwrap().context().depth, 3);
        third.allow_delegation = Some(true);
        assert!(reg.reserve(third.clone()).is_err());
        third.allow_delegation = None;
        third.max_depth = 2;
        assert!(reg.reserve(third).is_err());
        drop(r);
        assert!(!reg.is_active_ancestor(&granted.context().ancestor_tasks, &a.session_id));
    }

    #[test]
    fn eviction_blocks_both_endpoints() {
        let reg = registry();
        let (a, b) = (session(), session());
        reg.lock().evicting.insert(b.session_id.clone());
        for p in [params(&a, &b), params(&b, &a)] {
            assert_eq!(
                reg.reserve(p).unwrap_err().kind(),
                Some(FaultKind::SessionBusy)
            );
        }
        assert_eq!(reg.inflight_work(), 0);
    }
}
