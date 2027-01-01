use super::*;
use crate::control::AutomationPolicy;
use crate::control::subscription::matches_delegation;
use crate::extensions::MAX_AUTOMATION_OUTBOUND_BYTES;
use crate::observation::*;
use crate::session::history_projection::LimitedByteCounter;
use std::io::Write;

impl Host {
    pub(crate) fn publish_delegation_event(&self, snapshot: DelegationSnapshot) {
        self.access.observation.publish_delegation(snapshot);
        self.changed.notify_waiters();
    }

    fn host_state_event(&self, data: HostStateData) -> StateEvent {
        StateEvent::Host {
            host_id: self.id.clone(),
            host_incarnation: self.incarnation.clone(),
            data,
        }
    }
    pub(crate) fn publish_host_state_owned(&self) {
        let control = self.access.control_state_owned();
        let s = self.lock_state();
        let data = HostStateData {
            lifecycle: s.lifecycle,
            shutdown_strategy: s.shutdown_strategy,
            shutdown_fault: s.shutdown_fault.clone(),
            control,
        };
        self.access
            .observation
            .publish(ObservationEvent::State(self.host_state_event(data)));
    }
    /// Register first, then read each direct owner's baseline under that owner's own lock.
    pub fn events_subscribe(
        &self,
        c: &CallerContext,
        req: SubscribeRequest,
    ) -> Result<EventSubscription, Fault> {
        let scope = req.scope.clone();
        let (states, outputs) = (
            req.categories.contains(&EventCategory::State),
            req.categories.contains(&EventCategory::Output),
        );
        let policy = c.automation_policy().map(AsRef::as_ref);
        let method = AutomationMethod::EventsSubscribe;
        let hub = &self.access.observation;
        let mut sub = self.access.read_allowed(c, method, || {
            if let SubscriptionScope::Host { host_id } | SubscriptionScope::Agent { host_id, .. } =
                &scope
            {
                self.check_agent_host(c, host_id)?;
            }
            hub.register(c, &self.access, req)
        })?;
        let needs_baseline = states || outputs;
        let sessions = match &scope {
            SubscriptionScope::Host { .. } if !needs_baseline => Vec::new(),
            SubscriptionScope::Host { .. } => {
                if states && policy.is_none() {
                    let i = self.info(c)?;
                    sub.result
                        .initial_states
                        .push(self.host_state_event(HostStateData {
                            lifecycle: i.lifecycle,
                            shutdown_strategy: i.shutdown_strategy,
                            shutdown_fault: i.shutdown_fault,
                            control: i.control,
                        }));
                }
                match policy {
                    Some(p) => self.sessions_for_agents(|id| p.allows_agent(id)),
                    None => self.all_sessions(),
                }
            }
            SubscriptionScope::Agent { agent_id, .. } => {
                let agent = self.agent_allowed(c, method, agent_id)?;
                if !needs_baseline {
                    Vec::new()
                } else if policy.is_some() {
                    self.bound_sessions(agent_id)
                } else {
                    agent.list_sessions(c)?
                }
            }
            SubscriptionScope::Session { session_id }
            | SubscriptionScope::Turn { session_id, .. } => {
                vec![self.session(c, &session_id.into())?]
            }
        };
        let turn = match &scope {
            SubscriptionScope::Turn { turn_id, .. } => Some(turn_id),
            _ => None,
        };
        let broad = matches!(
            scope,
            SubscriptionScope::Host { .. } | SubscriptionScope::Agent { .. }
        );
        // EventSubscription::drop unsubscribes on every error, including budget overflow.
        let mut budget = BaselineBudget(LimitedByteCounter::new(MAX_AUTOMATION_OUTBOUND_BYTES));
        if policy.is_some() {
            budget.charge(&sub.result, false)?;
        }
        for s in sessions {
            let (init, pos) = descendant_baseline(&s, turn, states, outputs, broad, policy)?;
            if policy.is_some() {
                for (i, state) in init.iter().enumerate() {
                    budget.charge(state, i != 0 || !sub.result.initial_states.is_empty())?;
                }
                for (i, position) in pos.iter().enumerate() {
                    budget.charge(position, i != 0 || !sub.result.output_positions.is_empty())?;
                }
            }
            sub.result.initial_states.extend(init);
            sub.result.output_positions.extend(pos);
        }
        if states {
            for snapshot in self.collaboration.baseline_snapshots_matching(|snapshot| {
                policy.is_none_or(|p| p.allows_delegation(snapshot))
                    && matches_delegation(snapshot, &scope)
            }) {
                let event = StateEvent::Delegation(Box::new(snapshot));
                if policy.is_some() {
                    budget.charge(&event, !sub.result.initial_states.is_empty())?;
                }
                sub.result.initial_states.push(event);
            }
        }
        self.access.read_allowed(c, method, || {
            if policy.is_some() && !hub.is_subscription_active(&sub.result.subscription_id) {
                return Err(sub.try_pop_terminated().map_or_else(
                    || {
                        Fault::new(
                            FaultKind::HostObservationResyncRequired,
                            "automation subscription ended during baseline collection",
                        )
                    },
                    |terminal| terminal.fault,
                ));
            }
            Ok(sub)
        })
    }
    pub fn events_unsubscribe(
        &self,
        c: &CallerContext,
        req: &UnsubscribeRequest,
    ) -> Result<UnsubscribeResult, Fault> {
        self.access
            .read_allowed(c, AutomationMethod::EventsUnsubscribe, || {
                self.access.observation.unsubscribe(c, &req.subscription_id)
            })
    }
    pub fn session_states(
        &self,
        c: &CallerContext,
        target: &SessionTarget,
    ) -> Result<SessionSubscription, Fault> {
        self.session(c, target)?.subscribe_state(c)
    }
}

// The empty result accounts for the envelope and both pairs of array brackets.
// Stream each subsequent item into the remaining budget without a second buffer.
struct BaselineBudget(LimitedByteCounter);
impl BaselineBudget {
    fn charge(&mut self, value: &impl serde::Serialize, comma: bool) -> Result<(), Fault> {
        let invalid = || {
            Fault::new(
                FaultKind::HostObservationInvalid,
                "automation baseline cannot be encoded within the outbound frame limit",
            )
        };
        if comma {
            self.0.write_all(b",").map_err(|_| invalid())?;
        }
        serde_json::to_writer(&mut self.0, value).map_err(|_| invalid())
    }
}

fn descendant_baseline(
    s: &crate::session::SessionController,
    turn: Option<&TurnId>,
    states: bool,
    outputs: bool,
    broad: bool,
    policy: Option<&AutomationPolicy>,
) -> Result<(Vec<StateEvent>, Vec<OutputPosition>), Fault> {
    match s.observation_baseline(turn, states, outputs, policy, broad) {
        Err(f)
            if broad
                && (f.kind() == Some(FaultKind::AgentSessionNotFound)
                    || policy.is_some() && f.kind() == Some(FaultKind::HostAccessForbidden)) =>
        {
            Ok((Vec::new(), Vec::new()))
        }
        res => res,
    }
}

#[cfg(test)]
mod baseline_race_tests {
    use super::*;
    use crate::UnusedResources;

    #[tokio::test]
    async fn operator_delegation_baseline_requires_state_and_authorized_target() {
        let dir = tempfile::tempdir().unwrap();
        let host = Host::open_persistent(
            dir.path(),
            crate::HostSettings {
                name: "subscription fixture".into(),
            },
            Arc::new(UnusedResources("paused before delegation")),
        )
        .await
        .unwrap();
        let conn = host.connect().unwrap();
        let caller = conn.caller();
        let created = host
            .create_agent_async(
                &caller,
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: "observer".into(),
                    mode: StorageMode::Persistent,
                    config: AgentConfig::default(),
                    initial_message: None,
                },
            )
            .await
            .unwrap();
        let agent_id = created.agent_id.unwrap();
        let target = SessionTarget {
            session_id: created.session_id.unwrap(),
        };
        host.session_pause(
            &caller,
            SessionControlRequest {
                target: target.clone(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
        let queued = host
            .session_delegate(
                &caller,
                SessionDelegateRequest {
                    target: target.clone(),
                    binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                    message_id: None,
                    text: "queued task".into(),
                    model: None,
                    reasoning: None,
                    allow_delegation: None,
                },
            )
            .unwrap();
        let automation = host
            .access
            .connect_automation(
                Arc::new(AutomationPolicy {
                    id: "fixture".parse().unwrap(),
                    agents: [agent_id.clone()].into(),
                    allow_steer: false,
                    allow_delegate: false,
                    allow_root_delegate: false,
                    allow_message_events: false,
                    allow_output_events: false,
                }),
                0,
                crate::extensions::ExtensionInstanceId(1),
            )
            .unwrap();
        let baseline = |caller: &CallerContext, category| {
            let sub = host
                .events_subscribe(
                    caller,
                    SubscribeRequest {
                        push_kinds: None,
                        scope: SubscriptionScope::Agent {
                            host_id: host.id.clone(),
                            agent_id: agent_id.clone(),
                        },
                        categories: [category].into(),
                    },
                )
                .unwrap();
            sub.result()
                .initial_states
                .iter()
                .filter_map(|state| match state {
                    StateEvent::Delegation(snapshot) => Some(snapshot.task_message_id.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            baseline(&caller, EventCategory::State),
            std::slice::from_ref(&queued.result.task_message_id)
        );
        assert!(baseline(&caller, EventCategory::Completion).is_empty());
        assert_eq!(
            baseline(&automation.caller(), EventCategory::State),
            [queued.result.task_message_id]
        );
        assert!(baseline(&automation.caller(), EventCategory::Completion).is_empty());
        host.session_cancel(
            &caller,
            SessionCancelRequest {
                target,
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                keep_inbox: false,
            },
        )
        .unwrap();
    }

    #[tokio::test]
    async fn enumerated_descendant_reclaimed_before_baseline_does_not_fail_a_broad_scope() {
        let host = Host::memory(Arc::new(UnusedResources(
            "no execution requested by baseline race test",
        )))
        .unwrap();
        let conn = host.connect().unwrap();
        let caller = conn.caller();
        let receipt = host
            .create_agent_async(
                &caller,
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: "baseline fixture".into(),
                    mode: StorageMode::Memory,
                    config: AgentConfig::default(),
                    initial_message: None,
                },
            )
            .await
            .unwrap();
        let target = SessionTarget {
            session_id: receipt.session_id.unwrap(),
        };
        let enumerated = host.session(&caller, &target).unwrap();
        let mut state = enumerated.subscribe_state(&caller).unwrap();
        host.session_close(
            &caller,
            SessionCloseRequest {
                binding: BindingExpectation::Current {},
                target: target.clone(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while state.snapshot().is_ok() {
                if state.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .unwrap();
        let (states, positions) =
            descendant_baseline(&enumerated, None, true, true, true, None).unwrap();
        assert!(states.is_empty() && positions.is_empty());
        assert_eq!(
            descendant_baseline(&enumerated, None, true, true, false, None)
                .unwrap_err()
                .kind(),
            Some(FaultKind::AgentSessionNotFound)
        );
        assert!(
            host.events_subscribe(
                &caller,
                SubscribeRequest {
                    push_kinds: None,
                    scope: SubscriptionScope::Session {
                        session_id: target.session_id
                    },
                    categories: [EventCategory::State].into_iter().collect(),
                }
            )
            .is_err()
        );
    }
}
