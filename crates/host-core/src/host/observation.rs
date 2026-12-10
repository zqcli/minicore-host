use super::*;
use crate::observation::*;

impl Host {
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
        let mut sub = self
            .access
            .read(c, || self.access.observation.register(c, &self.access, req))?;
        let agents_vec = || {
            self.lock_state()
                .agents
                .values()
                .cloned()
                .collect::<Vec<_>>()
        };
        let sessions = match &scope {
            SubscriptionScope::Host { host_id } => {
                self.check_host(host_id)?;
                if states {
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
                let mut sessions = Vec::new();
                for a in agents_vec() {
                    sessions.extend(a.list_sessions(c)?);
                }
                sessions
            }
            SubscriptionScope::Agent { host_id, agent_id } => {
                self.check_host(host_id)?;
                self.agent(c, agent_id)?.list_sessions(c)?
            }
            SubscriptionScope::Session {
                agent_id,
                session_id,
            } => vec![self.session(
                c,
                &SessionRef {
                    agent_id: agent_id.clone(),
                    session_id: session_id.clone(),
                },
            )?],
            SubscriptionScope::Turn { session_id, .. } => {
                let mut found = None;
                for a in agents_vec() {
                    match a.session(session_id) {
                        Ok(s) => {
                            found = Some(s);
                            break;
                        }
                        Err(f) if f.kind() == Some(FaultKind::AgentSessionNotFound) => {}
                        Err(f) => return Err(f),
                    }
                }
                vec![found.ok_or_else(|| {
                    Fault::new(
                        FaultKind::AgentSessionNotFound,
                        "Turn's Session is not retained",
                    )
                })?]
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
        for s in sessions {
            let (init, pos) = descendant_baseline(&s, turn, states, outputs, broad)?;
            sub.result.initial_states.extend(init);
            sub.result.output_positions.extend(pos);
        }
        self.access.read(c, || Ok(sub))
    }
    pub fn events_unsubscribe(
        &self,
        c: &CallerContext,
        req: &UnsubscribeRequest,
    ) -> Result<UnsubscribeResult, Fault> {
        self.access.read(c, || {
            self.access
                .observation
                .unsubscribe(c.connection_number(), &req.subscription_id)
        })
    }
    pub fn session_states(
        &self,
        c: &CallerContext,
        target: &SessionRef,
    ) -> Result<SessionSubscription, Fault> {
        self.session(c, target)?.subscribe_state(c)
    }
}

fn descendant_baseline(
    s: &crate::session::SessionController,
    turn: Option<&TurnId>,
    states: bool,
    outputs: bool,
    broad: bool,
) -> Result<(Vec<StateEvent>, Vec<OutputPosition>), Fault> {
    match s.observation_baseline(turn, states, outputs) {
        Err(f) if broad && f.kind() == Some(FaultKind::AgentSessionNotFound) => {
            Ok((Vec::new(), Vec::new()))
        }
        res => res,
    }
}

#[cfg(test)]
mod baseline_race_tests {
    use super::*;
    struct UnusedResources;
    impl crate::ResourceResolver for UnusedResources {
        fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
            Ok(())
        }
        fn resolve<'a>(&'a self, _: &'a SessionConfig) -> crate::ResourceFuture<'a> {
            Box::pin(async {
                Err(Fault::new(
                    FaultKind::SessionResourceMissing,
                    "no execution requested by baseline race test",
                ))
            })
        }
    }
    #[tokio::test]
    async fn enumerated_descendant_reclaimed_before_baseline_does_not_fail_a_broad_scope() {
        let host = Host::memory(Arc::new(UnusedResources)).unwrap();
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
                    default_session: None,
                    initial_message: None,
                },
            )
            .await
            .unwrap();
        let target = SessionRef {
            agent_id: receipt.agent_id.unwrap(),
            session_id: receipt.session_id.unwrap(),
        };
        let enumerated = host.session(&caller, &target).unwrap();
        let mut state = enumerated.subscribe_state(&caller).unwrap();
        host.session_close(
            &caller,
            SessionCloseRequest {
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
        let (states, positions) = descendant_baseline(&enumerated, None, true, true, true).unwrap();
        assert!(states.is_empty() && positions.is_empty());
        assert_eq!(
            descendant_baseline(&enumerated, None, true, true, false)
                .unwrap_err()
                .kind(),
            Some(FaultKind::AgentSessionNotFound)
        );
        assert!(
            host.events_subscribe(
                &caller,
                SubscribeRequest {
                    scope: SubscriptionScope::Session {
                        agent_id: target.agent_id,
                        session_id: target.session_id
                    },
                    categories: [EventCategory::State].into_iter().collect(),
                }
            )
            .is_err()
        );
    }
}
