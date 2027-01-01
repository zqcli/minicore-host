use super::{CollaborationHostHandle, DelegationContext};
use minicore_host_protocol::*;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex, MutexGuard, OnceLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};
use tokio::sync::Notify;

pub struct CollaborationRegistry {
    pub(super) host_id: HostId,
    pub(super) host_incarnation: HostIncarnation,
    pub(super) handle: OnceLock<CollaborationHostHandle>,
    state: Mutex<State>,
    publish_lock: Mutex<()>,
    inflight: AtomicUsize,
    epoch: AtomicU64,
    pub(crate) changed: Notify,
}

#[derive(Default)]
pub(super) struct State {
    // Active tasks keep admission order. Settlement moves a task to the back,
    // so terminal records keep settlement order even when clocks move backwards.
    pub tasks: Vec<Task>,
    pub pending_publishes: VecDeque<DelegationSnapshot>,
    pub aliases: HashMap<SessionId, HashMap<String, SessionId>>,
    pub pending_creates: Vec<Arc<(SessionId, String)>>,
    pub memory: VecDeque<SessionId>,
    pub evicting: HashSet<SessionId>,
}

pub(super) struct Task {
    pub context: Arc<DelegationContext>,
    pub target: Option<SessionId>,
    // A Session can start or even settle before the admission call returns.
    // Protect its record until the reservation owner acknowledges acceptance.
    pub confirming: bool,
    pub pending_alias: Option<String>,
    pub snapshot: Option<Box<DelegationSnapshot>>,
}

impl Task {
    pub fn caller(&self) -> Option<&SessionId> {
        self.context
            .caller
            .as_ref()
            .map(|caller| &caller.session_id)
    }
    pub fn active(&self) -> bool {
        self.snapshot
            .as_ref()
            .is_none_or(|s| !s.execution.is_terminal())
    }
    pub fn busy(&self) -> bool {
        self.confirming
            || self.active()
            || self
                .snapshot
                .as_ref()
                .is_some_and(|s| !s.delivery.is_settled())
    }
    pub fn involves(&self, id: &SessionId) -> bool {
        self.caller() == Some(id) || self.target.as_ref() == Some(id)
    }
    pub fn accepted(
        &mut self,
        registry: &CollaborationRegistry,
        target: &SessionRef,
        accepted_at: Timestamp,
    ) -> &mut DelegationSnapshot {
        self.target = Some(target.session_id.clone());
        let ctx = &self.context;
        self.snapshot.get_or_insert_with(|| {
            Box::new(DelegationSnapshot {
                host_id: registry.host_id.clone(),
                host_incarnation: registry.host_incarnation.clone(),
                task_message_id: ctx.task_message_id.clone(),
                parent_task_message_id: ctx.parent_task_message_id(),
                operation_id: ctx.operation_id.clone(),
                revision: 0,
                caller: ctx.caller.clone(),
                automation_id: ctx.automation_id.clone(),
                target: target.clone(),
                origin: ctx.origin.clone(),
                label: ctx.label.clone(),
                execution: DelegationExecutionStatus::Queued {},
                delivery: DelegationDeliveryStatus::NotApplicable {},
                accepted_at,
                started_at: None,
                settled_at: None,
                result_preview: None,
                fault: None,
                cleanup_faults: Vec::new(),
            })
        })
    }
}

impl State {
    pub fn snapshots(&self) -> impl DoubleEndedIterator<Item = &DelegationSnapshot> {
        self.tasks.iter().filter_map(|t| t.snapshot.as_deref())
    }
    pub fn busy(&self, id: &SessionId) -> bool {
        self.pending_creates.iter().any(|key| key.0 == *id)
            || self.tasks.iter().any(|t| t.busy() && t.involves(id))
    }
    pub fn active_outgoing(&self, caller: &SessionId) -> impl Iterator<Item = &Task> {
        self.tasks
            .iter()
            .filter(move |t| t.active() && t.caller() == Some(caller))
    }
}

impl CollaborationRegistry {
    pub fn new(host_id: HostId, host_incarnation: HostIncarnation) -> Arc<Self> {
        Arc::new(Self {
            host_id,
            host_incarnation,
            handle: OnceLock::new(),
            state: Mutex::default(),
            publish_lock: Mutex::new(()),
            inflight: AtomicUsize::new(0),
            epoch: AtomicU64::new(0),
            changed: Notify::new(),
        })
    }
    pub fn bind_handle(&self, handle: CollaborationHostHandle) {
        assert_eq!(handle.host_id, self.host_id);
        assert_eq!(handle.host_incarnation, self.host_incarnation);
        assert!(
            self.handle.set(handle).is_ok(),
            "collaboration Host already bound"
        );
    }
    pub(super) fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("collaboration registry poisoned")
    }
    pub fn inflight_work(&self) -> usize {
        self.inflight.load(Ordering::Acquire)
    }
    pub fn handoff_epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }
    pub fn bump_handoff_epoch(&self) {
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }
    pub(super) fn start_work(&self) {
        self.inflight.fetch_add(1, Ordering::AcqRel);
        self.bump_handoff_epoch();
    }
    pub(super) fn finish_work(&self) {
        self.bump_handoff_epoch();
        let prior = self.inflight.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(prior > 0);
        self.changed.notify_waiters();
    }
    /// Mutations enqueue under `state`. Only a drainer acquires both locks,
    /// always publisher first, and releases `state` before entering the Host.
    pub(super) fn drain_publishes(&self) {
        {
            let _publisher = self
                .publish_lock
                .lock()
                .expect("delegation publisher poisoned");
            loop {
                let next = self.lock().pending_publishes.pop_front();
                let Some(snapshot) = next else { break };
                if let Some(handle) = self.handle.get() {
                    handle.publish_delegation_event(snapshot);
                }
            }
        }
        self.changed.notify_waiters();
    }
    pub fn has_active_for_rebind(&self, session_id: &SessionId) -> bool {
        let state = self.lock();
        state.evicting.contains(session_id) || state.busy(session_id)
    }
    pub fn has_outgoing_active_for_tree(&self, session_id: &SessionId) -> bool {
        self.lock()
            .tasks
            .iter()
            .any(|t| t.busy() && t.caller() == Some(session_id))
    }
    pub fn is_active_ancestor(
        &self,
        ancestor_tasks: &[(MessageId, SessionId)],
        target: &SessionId,
    ) -> bool {
        let state = self.lock();
        ancestor_tasks.iter().any(|(id, session)| {
            state.tasks.iter().any(|t| {
                t.context.task_message_id == *id
                    && t.target.as_ref() == Some(session)
                    && t.involves(target)
                    && t.active()
            })
        })
    }
    pub fn active_outgoing_targets(&self, caller: &SessionId) -> Vec<(MessageId, SessionRef)> {
        let state = self.lock();
        let mut seen = HashSet::new();
        state
            .active_outgoing(caller)
            .filter_map(|t| t.snapshot.as_ref())
            .filter(|s| seen.insert(&s.target.session_id))
            .map(|s| (s.task_message_id.clone(), s.target.clone()))
            .collect()
    }
    pub(crate) fn has_active_edge_between(&self, a: &SessionId, b: &SessionId) -> bool {
        self.lock().tasks.iter().any(|t| {
            t.snapshot.is_some()
                && t.active()
                && ((t.caller() == Some(a) && t.target.as_ref() == Some(b))
                    || (t.caller() == Some(b) && t.target.as_ref() == Some(a)))
        })
    }
    pub fn active_outgoing_for_target(
        &self,
        caller: &SessionId,
        target: &SessionId,
    ) -> Vec<MessageId> {
        self.lock()
            .active_outgoing(caller)
            .filter(|t| t.target.as_ref() == Some(target) && t.snapshot.is_some())
            .map(|t| t.context.task_message_id.clone())
            .collect()
    }
    pub fn resolve_alias(&self, caller: &SessionId, alias: &str) -> Option<SessionId> {
        self.lock().aliases.get(caller)?.get(alias).cloned()
    }
    pub fn remove_session_state(&self, session_id: &SessionId) {
        let mut state = self.lock();
        state.memory.retain(|id| id != session_id);
        state.pending_creates.retain(|key| &key.0 != session_id);
        state.aliases.retain(|caller, aliases| {
            aliases.retain(|_, id| id != session_id);
            caller != session_id && !aliases.is_empty()
        });
        for task in &mut state.tasks {
            if task.involves(session_id) {
                task.pending_alias = None;
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::collaboration::{
        DroppedDelegation, ExecutedSettlement, MAX_SETTLED_GLOBAL, MAX_SETTLED_PER_SESSION,
        ReserveParams, format_delegation_result,
    };

    pub fn registry() -> Arc<CollaborationRegistry> {
        CollaborationRegistry::new(HostId::new().unwrap(), HostIncarnation::new().unwrap())
    }
    pub fn session() -> SessionRef {
        SessionRef {
            agent_id: AgentId::new().unwrap(),
            session_id: SessionId::new().unwrap(),
        }
    }
    pub fn params(caller: &SessionRef, target: &SessionRef) -> ReserveParams {
        ReserveParams {
            caller: Some(caller.clone()),
            target_session_id: Some(target.session_id.clone()),
            task_message_id: MessageId::new().unwrap(),
            operation_id: Some(OperationId::new().unwrap()),
            automation_id: None,
            caller_context: None,
            origin: None,
            label: None,
            alias: None,
            allow_delegation: None,
            max_active: 10,
            max_depth: 3,
        }
    }
    pub fn dropped(id: MessageId, target: &SessionRef) -> DroppedDelegation {
        DroppedDelegation {
            task_message_id: id,
            target: target.clone(),
            accepted_at: Timestamp::now(),
            fault: Fault::new(FaultKind::SessionLifecycleClosed, "cancelled before start"),
            closed: false,
        }
    }

    #[tokio::test]
    async fn live_subscription_preserves_commit_order_when_publishers_overlap() {
        use crate::{Host, ObservationEvent, ObservationNotification, StateEvent, UnusedResources};
        use futures_util::FutureExt;
        use std::{
            thread,
            time::{Duration, Instant},
        };

        let host = Host::memory(Arc::new(UnusedResources("registry events only"))).unwrap();
        let connection = host.connect().unwrap();
        let reg = &host.collaboration;
        let mut sub = host
            .events_subscribe(
                &connection.caller(),
                SubscribeRequest {
                    push_kinds: None,
                    scope: SubscriptionScope::Host {
                        host_id: reg.host_id.clone(),
                    },
                    categories: [EventCategory::State].into(),
                },
            )
            .unwrap();
        let target = session();
        let mut request = params(&session(), &target);
        request.origin = Some(ToolCallRef {
            turn_id: TurnId::new().unwrap(),
            tool_call_id: "delegate".parse().unwrap(),
        });
        let reservation = reg.reserve(request).unwrap();
        let id = reservation.task_message_id().clone();
        let turn = TurnId::new().unwrap();
        let accepted = Timestamp::now();
        let committed = |revision| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while reg
                .task_snapshot(&id)
                .is_none_or(|s| s.revision != revision)
            {
                assert!(
                    Instant::now() < deadline,
                    "revision {revision} never committed"
                );
                thread::yield_now();
            }
        };
        // Suspend publication without blocking commits. All three producers
        // must reach their state transitions before any can publish a snapshot.
        thread::scope(|scope| {
            let gate = reg.publish_lock.lock().unwrap();
            scope.spawn(|| reg.confirm_queued(reservation, target.clone(), accepted));
            committed(1);
            scope.spawn(|| reg.mark_running(&id, &target, &turn, accepted));
            committed(2);
            scope.spawn(|| {
                reg.settle_executed(ExecutedSettlement {
                    task_message_id: id.clone(),
                    target: target.clone(),
                    turn_id: turn.clone(),
                    outcome: TurnOutcome::Completed,
                    response_text: None,
                    partial_text: None,
                    fault: None,
                    cleanup_faults: Vec::new(),
                    closed: false,
                })
            });
            committed(3);
            assert!(sub.recv().now_or_never().is_none());
            drop(gate);
        });

        // No live caller exists in this fixture, so delivery fails after the
        // pending transition. Both revisions must reach the same subscriber.
        for revision in 1..=4 {
            let Some(ObservationNotification::Event(push)) =
                tokio::time::timeout(Duration::from_secs(5), sub.recv())
                    .await
                    .unwrap()
                    .unwrap()
            else {
                panic!("missing delegation event")
            };
            let ObservationEvent::State(StateEvent::Delegation(snapshot)) = push.event else {
                panic!("unexpected event")
            };
            assert_eq!(snapshot.task_message_id, id);
            assert_eq!(snapshot.revision, revision);
            match revision {
                1 => assert_eq!(snapshot.execution, DelegationExecutionStatus::Queued {}),
                2 => assert_eq!(
                    snapshot.execution,
                    DelegationExecutionStatus::Running {
                        turn_id: turn.clone()
                    }
                ),
                3 => assert_eq!(snapshot.delivery, DelegationDeliveryStatus::Pending {}),
                4 => assert!(matches!(
                    snapshot.delivery,
                    DelegationDeliveryStatus::Failed { .. }
                )),
                _ => unreachable!(),
            }
        }
        assert!(sub.recv().now_or_never().is_none());
    }

    #[test]
    fn active_edge_requires_accepted_unsettled_work_and_matches_either_direction() {
        let reg = registry();
        let (a, b, c) = (session(), session(), session());
        let edge = |from: &SessionRef, to: &SessionRef| {
            reg.has_active_edge_between(&from.session_id, &to.session_id)
        };
        let reserved = reg.reserve(params(&a, &b)).unwrap();
        assert!(!edge(&a, &b) && !edge(&b, &a));
        let task = reg.confirm_queued(reserved, b.clone(), Timestamp::now());
        assert!(edge(&a, &b) && edge(&b, &a));
        assert!(!edge(&a, &c) && !edge(&c, &b));
        reg.settle_dropped(vec![dropped(task.task_message_id, &b)]);
        assert!(!edge(&a, &b) && !edge(&b, &a));
    }

    #[test]
    fn nested_snapshots_keep_the_immediate_parent_task_through_settlement() {
        let reg = registry();
        let (a, b, c, d) = (session(), session(), session(), session());
        let mut parent = None;
        for (caller, target, grant) in [(&a, &b, true), (&b, &c, true), (&c, &d, false)] {
            let mut request = params(caller, target);
            request.caller_context = parent;
            request.allow_delegation = Some(grant);
            request.origin = Some(ToolCallRef {
                turn_id: TurnId::new().unwrap(),
                tool_call_id: "delegate".parse().unwrap(),
            });
            let expected = request
                .caller_context
                .as_ref()
                .map(|ctx| ctx.task_message_id.clone());
            let reservation = reg.reserve(request).unwrap();
            parent = Some(reservation.context().clone());
            let queued = reg.confirm_queued(reservation, target.clone(), Timestamp::now());
            assert_eq!(queued.parent_task_message_id, expected);
            let active = queued.to_association().unwrap();
            assert_eq!(active.parent_task_message_id, expected);
            assert!(active.terminal.is_none());
            if !grant {
                let task = queued.task_message_id;
                reg.settle_dropped(vec![dropped(task.clone(), target)]);
                let settled = reg.task_snapshot(&task).unwrap().to_association().unwrap();
                assert_eq!(settled.parent_task_message_id, expected);
                assert!(settled.fault().is_some());
                assert!(settled.outcome().is_none() && settled.terminal_turn_id().is_none());
            }
        }
    }

    #[test]
    fn racing_claim_settlement_and_confirmation_never_regress_or_duplicate_handoff() {
        let reg = registry();
        let (a, b) = (session(), session());
        let mut p = params(&a, &b);
        p.alias = Some("review".into());
        let r = reg.reserve(p).unwrap();
        let id = r.task_message_id().clone();
        let turn = TurnId::new().unwrap();
        let accepted = Timestamp::now();
        reg.mark_running(&id, &b, &turn, accepted);
        let running = reg.task_snapshot(&id).unwrap();
        assert_eq!(running.execution.turn_id(), Some(&turn));
        assert!(running.started_at.is_some());
        assert_eq!(reg.baseline_snapshots(), vec![running.clone()]);
        reg.mark_running(&id, &b, &TurnId::new().unwrap(), accepted);
        reg.settle_dropped(vec![dropped(id.clone(), &b)]);
        assert_eq!(reg.task_snapshot(&id).unwrap(), running);
        let cleanup = Fault::new(FaultKind::HostInternalUnexpected, "cleanup");
        let result = ExecutedSettlement {
            task_message_id: id.clone(),
            target: b.clone(),
            turn_id: turn.clone(),
            outcome: TurnOutcome::Completed,
            response_text: Some("文".repeat(401)),
            partial_text: None,
            fault: None,
            cleanup_faults: vec![cleanup.clone()],
            closed: false,
        };
        reg.settle_executed(result.clone());
        assert_eq!(reg.inflight_work(), 1);
        let snap = reg.confirm_queued(r, b.clone(), accepted);
        assert_eq!(snap.accepted_at, accepted);
        assert_eq!(snap.started_at, running.started_at);
        assert_eq!(snap.execution.outcome(), Some(TurnOutcome::Completed));
        assert!(matches!(
            snap.delivery,
            DelegationDeliveryStatus::Failed { .. }
        ));
        assert!(snap.settled_at.is_some());
        assert_eq!(snap.cleanup_faults, vec![cleanup]);
        assert_eq!(snap.result_preview, Some("文".repeat(400)));
        assert_eq!(snap.revision, running.revision + 3);
        assert_eq!(reg.inflight_work(), 0);
        assert_eq!(
            reg.resolve_alias(&a.session_id, "review"),
            Some(b.session_id.clone())
        );
        reg.settle_executed(result);
        reg.mark_running(&id, &b, &turn, accepted);
        reg.settle_dropped(vec![dropped(id.clone(), &b)]);
        assert_eq!(reg.task_snapshot(&id), Some(snap));
        assert!(reg.baseline_snapshots().is_empty());
        assert!(!reg.has_active_for_rebind(&b.session_id));
    }

    #[test]
    fn settlement_diagnostics_correlate_execution_and_delivery_faults_separately() {
        use minicore_host_runtime::diagnostics::{
            Options, Output, ShutdownOutcome, capture_emitted_record, prepare,
        };
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut options = Options::new("settlement-test");
        options.output = Output::File(file.path().into());
        let (dispatch, guard) = prepare(options).unwrap();
        let reg = registry();
        let target = session();
        for caller in [None, Some(session())] {
            let mut request = params(&session(), &target);
            request.caller = caller;
            let queued = reg.confirm_queued(
                reg.reserve(request).unwrap(),
                target.clone(),
                Timestamp::now(),
            );
            let mut item = dropped(queued.task_message_id.clone(), &target);
            item.fault = item.fault.ensure_diagnostic_id();
            let original = item.fault.clone();
            let (_, captured) = tracing::dispatcher::with_default(&dispatch, || {
                tracing::callsite::rebuild_interest_cache();
                capture_emitted_record(|| reg.settle_dropped(vec![item]))
            });
            let row: serde_json::Value = serde_json::from_slice(&captured.unwrap()).unwrap();
            let snapshot = reg.task_snapshot(&queued.task_message_id).unwrap();
            assert_eq!(snapshot.fault.as_ref(), Some(&original));
            assert_eq!(row["attributes"]["outcome"], "not_executed");
            if let DelegationDeliveryStatus::Failed { fault } = snapshot.delivery {
                assert_eq!(row["event"], "delegation.settle_failed");
                assert_eq!(row["diagnostic_id"], fault.diagnostic_id().unwrap());
                assert_eq!(
                    row["attributes"]["execution_diagnostic_id"],
                    original.diagnostic_id().unwrap()
                );
            } else {
                assert!(queued.caller.is_none());
                assert_eq!(row["event"], "delegation.settled");
                assert_eq!(row["diagnostic_id"], original.diagnostic_id().unwrap());
            }
        }
        assert_eq!(
            guard.shutdown(std::time::Duration::from_secs(2)),
            ShutdownOutcome::Flushed
        );
    }

    #[test]
    fn dropped_before_confirmation_has_no_turn_and_survives_retention_until_ack() {
        let reg = registry();
        let (a, b) = (session(), session());
        let mut p = params(&a, &b);
        p.caller = None;
        let r = reg.reserve(p).unwrap();
        let first = dropped(r.task_message_id().clone(), &b);
        reg.settle_dropped(vec![first.clone()]);
        let snap = reg.task_snapshot(&first.task_message_id).unwrap();
        assert_eq!(snap.accepted_at, first.accepted_at);
        let diagnostic_id = snap.fault.as_ref().unwrap().diagnostic_id().unwrap();
        assert!(!diagnostic_id.is_empty());
        assert_eq!(
            snap.fault,
            Some(first.fault.with_diagnostic_id(diagnostic_id))
        );
        assert!(matches!(
            snap.execution,
            DelegationExecutionStatus::NotExecuted {}
        ));
        assert!(matches!(
            snap.delivery,
            DelegationDeliveryStatus::NotApplicable {}
        ));
        assert!(snap.started_at.is_none());
        for _ in 0..=MAX_SETTLED_PER_SESSION {
            let mut p = params(&a, &b);
            p.caller = None;
            let queued = reg.confirm_queued(reg.reserve(p).unwrap(), b.clone(), Timestamp::now());
            reg.settle_dropped(vec![dropped(queued.task_message_id, &b)]);
        }
        assert_eq!(reg.task_snapshot(&first.task_message_id), Some(snap));
        let ack = reg.confirm_queued(r, b.clone(), first.accepted_at);
        assert!(ack.execution.is_terminal());
        assert!(reg.task_snapshot(&first.task_message_id).is_none());
        assert_eq!(reg.lock().snapshots().count(), MAX_SETTLED_PER_SESSION);
        assert_eq!(reg.inflight_work(), 0);
    }

    #[test]
    fn lookup_filters_session_and_distinguishes_not_retained() {
        let reg = registry();
        let (a, b, c) = (session(), session(), session());
        let snapshot = reg.confirm_queued(
            reg.reserve(params(&a, &b)).unwrap(),
            b.clone(),
            Timestamp::now(),
        );
        let mut req = SessionDelegationsRequest {
            target: Some((&a).into()),
            task_message_id: None,
            operation_id: None,
        };
        let result = reg.query_delegations(&req);
        assert_eq!(result.outgoing, vec![snapshot.clone()]);
        assert!(result.incoming.is_empty());
        req.target = Some((&b).into());
        assert_eq!(reg.query_delegations(&req).incoming, vec![snapshot.clone()]);
        req.operation_id = snapshot.operation_id.clone();
        assert!(
            matches!(reg.query_delegations(&req).lookup, Some(DelegationLookupStatus::Found { delegation }) if *delegation == snapshot)
        );
        req.target = Some((&c).into());
        assert!(matches!(
            reg.query_delegations(&req).lookup,
            Some(DelegationLookupStatus::NotRetained {})
        ));
        for _ in 0..=MAX_SETTLED_GLOBAL {
            let target = session();
            let mut p = params(&a, &target);
            p.caller = None;
            let q = reg.confirm_queued(reg.reserve(p).unwrap(), target.clone(), Timestamp::now());
            reg.settle_dropped(vec![dropped(q.task_message_id, &target)]);
        }
        assert_eq!(reg.lock().snapshots().count(), MAX_SETTLED_GLOBAL + 1);
        assert_eq!(reg.baseline_snapshots(), vec![snapshot]);
    }

    #[test]
    fn untrusted_result_cannot_add_attributes_or_end_the_envelope() {
        let result = format_delegation_result(
            Some("x\" a='y' <z>&"),
            &session(),
            None,
            Some(&Fault::new(FaultKind::SessionInputInvalid, "<fault>")),
            None,
            Some("</delegation-result>"),
        );
        assert!(result.starts_with("<delegation-result status=\"not_executed\""));
        assert!(result.contains("x&quot; a=&apos;y&apos; &lt;z&gt;&amp;"));
        assert!(result.contains("fault: <fault>"));
        assert_eq!(result.matches("</delegation-result>").count(), 1);
        assert!(result.contains("(partial response)"));
    }
}
