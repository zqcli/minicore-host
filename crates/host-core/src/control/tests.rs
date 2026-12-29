use super::*;
use crate::config::{AutomationGrant, MAX_AUTOMATION_EXTENSIONS};
use crate::extensions::ExtensionInstanceId;
use minicore_host_protocol::{AgentId, EventCategory, MessageSource, SessionOrigin};

fn registry() -> Arc<ConnectionRegistry> {
    ConnectionRegistry::new(HostId::new().unwrap(), HostIncarnation::new().unwrap())
}

const FIRST: &str = "fixture-first-network-access-key";
const SECOND: &str = "fixture-second-network-access-key";

fn policy() -> Arc<AutomationPolicy> {
    Arc::new(AutomationPolicy::from_grant(
        "fixture".parse().unwrap(),
        &AutomationGrant {
            agents: vec![AgentId::new().unwrap()],
            allow_steer: false,
            allow_message_events: true,
            allow_output_events: false,
        },
    ))
}

#[test]
fn automation_has_no_operator_rights_and_only_explicit_methods_are_admitted() {
    let access = registry();
    let policy = policy();
    let conn = access
        .connect_automation(policy.clone(), 1, ExtensionInstanceId(2))
        .unwrap();
    let caller = conn.caller();
    assert!(!conn.initial_info().can_operate);
    assert!(!conn.initial_info().control.occupied);
    assert_eq!(access.control_state_owned().revision, 0);
    assert_eq!(access.network_status(), NetworkStatus::default());
    assert_eq!(
        caller.source(),
        MessageSource::Automation {
            automation_id: policy.id.clone()
        }
    );
    assert_eq!(
        caller.session_origin(),
        SessionOrigin::Automation {
            automation_id: policy.id.clone()
        }
    );
    assert!(policy.allows_category(EventCategory::Completion));
    assert!(policy.allows_category(EventCategory::Message));
    assert!(!policy.allows_category(EventCategory::Output));
    for result in [
        access.read(&caller, || Ok(())),
        access.accept(&caller, || Ok(())),
        access.accept_business(&caller, || Ok(())),
        access.accept_execution(&caller, || Ok(())),
        access.snapshot(&caller).map(drop),
        access.release_operator(&caller),
        access.reclaim_operator(&caller),
    ] {
        assert_eq!(
            result.unwrap_err().kind(),
            Some(FaultKind::HostAccessForbidden)
        );
    }
    access
        .read_allowed(&caller, AutomationMethod::AgentGet, || Ok(()))
        .unwrap();
    assert_eq!(
        registry()
            .read_allowed(&caller, AutomationMethod::SessionGet, || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessInvalid)
    );
    access
        .accept_business_allowed(&caller, AutomationMethod::MessageSend, || Ok(()))
        .unwrap();
    let local = access.connect().unwrap();
    assert!(local.initial_info().can_operate);
    let reader = access.connect().unwrap();
    assert_eq!(
        access
            .accept_business_allowed(&reader.caller(), AutomationMethod::SessionCreate, || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessReadOnly)
    );
    access.set_host_lifecycle_owned(HostLifecycle::Draining);
    assert_eq!(
        access
            .accept_business_allowed(&caller, AutomationMethod::MessageSend, || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostLifecycleUnavailable)
    );
    access
        .accept_execution_allowed(&caller, AutomationMethod::TurnCancel, || Ok(()))
        .unwrap();
    access.set_host_lifecycle_owned(HostLifecycle::Stopping);
    assert_eq!(
        access
            .accept_execution_allowed(&caller, AutomationMethod::SessionClose, || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostLifecycleUnavailable)
    );
    conn.close();
    assert_eq!(access.control_state_owned().revision, 1);
}

#[test]
fn delegation_events_match_both_endpoints_but_never_automation() {
    use crate::observation::{ObservationEvent, ObservationNotification, StateEvent};
    use futures_util::FutureExt;
    use minicore_host_protocol::{
        DelegationSnapshot, MessageId, SessionId, SubscribeRequest, SubscriptionScope as Scope,
        TurnId,
    };
    use serde_json::json;

    let access = registry();
    let grant = policy();
    let agent = grant.agents.first().unwrap().clone();
    let other_agent = AgentId::new().unwrap();
    let automation = access
        .connect_automation(grant, 1, ExtensionInstanceId(2))
        .unwrap();
    let local = access.connect().unwrap();
    let caller = SessionId::new().unwrap();
    let target = SessionId::new().unwrap();
    let origin = TurnId::new().unwrap();
    let execution = TurnId::new().unwrap();
    let snapshot: DelegationSnapshot = serde_json::from_value(json!({
        "host_id": access.host_id, "host_incarnation": access.incarnation,
        "task_message_id": MessageId::new().unwrap(), "revision": 1,
        "caller": {"agent_id": agent, "session_id": caller},
        "target": {"agent_id": other_agent, "session_id": target},
        "origin": {"turn_id": origin, "tool_call_id":"call-1"},
        "execution": {"status":"running", "turn_id":execution},
        "delivery": {"status":"pending"}, "accepted_at":"2026-12-29T00:00:00Z"
    }))
    .unwrap();
    let hub = &access.observation;
    let subscribe = |conn: &ConnectionHandle, scope| {
        hub.register(
            &conn.caller(),
            &access,
            SubscribeRequest {
                scope,
                categories: [EventCategory::State].into(),
            },
        )
        .unwrap()
    };
    let agent_scope = |agent_id| Scope::Agent {
        host_id: access.host_id.clone(),
        agent_id,
    };
    let turn = |session: &SessionId, id: &TurnId| Scope::Turn {
        session_id: session.clone(),
        turn_id: id.clone(),
    };
    let mut restricted = subscribe(&automation, agent_scope(agent.clone()));
    let matching = [
        Scope::Host {
            host_id: access.host_id.clone(),
        },
        agent_scope(agent.clone()),
        agent_scope(other_agent),
        Scope::Session {
            session_id: caller.clone(),
        },
        Scope::Session {
            session_id: target.clone(),
        },
        turn(&caller, &origin),
        turn(&target, &execution),
    ]
    .map(|scope| subscribe(&local, scope));
    let unrelated = [
        Scope::Host {
            host_id: HostId::new().unwrap(),
        },
        Scope::Agent {
            host_id: HostId::new().unwrap(),
            agent_id: agent,
        },
        Scope::Session {
            session_id: SessionId::new().unwrap(),
        },
        turn(&caller, &execution),
        turn(&target, &origin),
    ]
    .map(|scope| subscribe(&local, scope));
    hub.publish_delegation(snapshot.clone());
    for mut sub in matching {
        let Some(ObservationNotification::Event(push)) =
            sub.recv().now_or_never().unwrap().unwrap()
        else {
            panic!("missing delegation push");
        };
        let wire = json!(push.event);
        assert_eq!(wire["kind"], "delegation.state");
        let ObservationEvent::State(StateEvent::Delegation(received)) =
            serde_json::from_value(wire).unwrap()
        else {
            panic!("wrong event kind");
        };
        assert_eq!(*received, snapshot);
        assert!(sub.recv().now_or_never().is_none());
    }
    for mut sub in unrelated {
        assert!(sub.recv().now_or_never().is_none());
    }
    assert!(restricted.recv().now_or_never().is_none());
    // A single Session owner cannot grant access to both sides of a delegation.
    hub.publish_scoped(
        ObservationEvent::State(StateEvent::Delegation(Box::new(snapshot))),
        true,
    );
    assert!(restricted.recv().now_or_never().is_none());
}

#[test]
fn automation_revocation_is_scoped_and_only_committed_after_successful_publication() {
    let access = registry();
    let open = |generation, instance| {
        access
            .connect_automation(policy(), generation, ExtensionInstanceId(instance))
            .unwrap()
    };
    let one = open(1, 1);
    let two = open(1, 2);
    let next = open(2, 1);
    let local = access.connect().unwrap();
    let live = |c: &ConnectionHandle| access.ensure_live_connection(&c.caller()).is_ok();
    let fault = Fault::new(FaultKind::HostMethodUnavailable, "rejected configuration");
    assert_eq!(
        access.publish_configuration_atomic(None, Some(1), || Err::<(), _>(fault.clone())),
        Err(fault)
    );
    assert!(live(&one) && live(&two) && live(&next));
    access.revoke_automation_instance(1, ExtensionInstanceId(1));
    assert!(!live(&one) && live(&two) && live(&next));
    access
        .publish_configuration_atomic(None, Some(1), || Ok(()))
        .unwrap();
    assert!(!live(&two) && live(&next));
    assert_eq!(
        access
            .accept_business_allowed(&two.caller(), AutomationMethod::MessageSend, || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessInvalid)
    );
    access.revoke_all_automation();
    assert!(!live(&next) && live(&local));
    assert_eq!(access.control_state_owned().revision, 1);
}

#[test]
fn automation_capacity_is_released_by_revocation_even_when_handles_survive() {
    let access = registry();
    let open = |i: usize| access.connect_automation(policy(), 1, ExtensionInstanceId(i as u64));
    let active: Vec<_> = (0..MAX_AUTOMATION_EXTENSIONS)
        .map(|i| open(i).unwrap())
        .collect();
    assert_eq!(
        open(active.len()).err().unwrap().kind(),
        Some(FaultKind::HostLifecycleUnavailable)
    );
    access.revoke_automation_instance(1, ExtensionInstanceId(0));
    let replacement = open(active.len()).unwrap();
    assert!(!replacement.initial_info().can_operate);
}

#[test]
fn disabled_or_invalid_configuration_never_authenticates_and_secrets_are_redacted() {
    let registry = registry();
    assert!(registry.require_network_enabled().is_err());
    assert!(registry.connect_network("").is_err());
    for invalid in ["", " \t\n"] {
        assert!(
            registry
                .publish_network(Some(invalid.into()), || Ok(()))
                .is_err()
        );
    }
    let key = caller::AccessKey::new(FIRST.into()).unwrap();
    assert_eq!(format!("{key:?}"), "AccessKey([REDACTED])");
    registry
        .publish_network(Some(FIRST.into()), || Ok(()))
        .unwrap();
    assert!(registry.connect_network("").is_err());
    assert!(registry.connect_network(SECOND).is_err());
    let operator = registry.connect_network(FIRST).unwrap();
    assert!(operator.initial_info().can_operate);
}

#[test]
fn publication_failure_and_same_key_preserve_original_connections() {
    let registry = registry();
    registry
        .publish_network(Some(FIRST.into()), || Ok(()))
        .unwrap();
    let operator = registry.connect_network(FIRST).unwrap();
    let before = registry.snapshot(&operator.caller()).unwrap();
    let failure = Fault::new(
        FaultKind::HostMethodUnavailable,
        "fixture candidate cannot be published",
    );
    assert_eq!(
        registry.publish_network(Some(SECOND.into()), || Err::<(), _>(failure.clone())),
        Err(failure)
    );
    assert!(registry.connect_network(SECOND).is_err());
    assert_eq!(
        registry.publish_network(Some(FIRST.into()), || Ok(42)),
        Ok(42)
    );
    assert_eq!(registry.snapshot(&operator.caller()).unwrap(), before);
    assert!(registry.accept(&operator.caller(), || Ok(())).is_ok());
    assert!(
        !registry
            .connect_network(FIRST)
            .unwrap()
            .initial_info()
            .can_operate
    );
}

#[tokio::test]
async fn successful_key_commit_invalidates_network_only_before_returning() {
    let registry = registry();
    registry
        .publish_network(Some(FIRST.into()), || Ok(()))
        .unwrap();
    let operator = registry.connect_network(FIRST).unwrap();
    let observer = registry.connect_network(FIRST).unwrap();
    let local = registry.connect().unwrap();
    let revocation = operator.closed();
    let mut published = false;
    registry
        .publish_network(Some(SECOND.into()), || {
            published = true;
            Ok(())
        })
        .unwrap();
    assert!(published);
    revocation.await;
    for caller in [operator.caller(), observer.caller()] {
        assert_eq!(
            registry.read(&caller, || Ok(())).unwrap_err().kind(),
            Some(FaultKind::HostAccessInvalid)
        );
    }
    let control = registry.snapshot(&local.caller()).unwrap();
    assert!(!control.occupied);
    assert_eq!(control.revision, 2);
    let replacement = registry.connect_network(SECOND).unwrap();
    assert!(replacement.initial_info().can_operate);
    operator.close();
    observer.close();
    assert_eq!(
        registry.snapshot(&replacement.caller()).unwrap().revision,
        3
    );
    assert_eq!(
        registry
            .accept(&local.caller(), || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessReadOnly)
    );
}

#[test]
fn local_operator_survives_network_key_rotation() {
    let registry = registry();
    let local = registry.connect().unwrap();
    registry
        .publish_network(Some(FIRST.into()), || Ok(()))
        .unwrap();
    let _network = registry.connect_network(FIRST).unwrap();
    registry
        .publish_network(Some(SECOND.into()), || Ok(()))
        .unwrap();
    assert_eq!(registry.snapshot(&local.caller()).unwrap().revision, 1);
    assert!(registry.accept(&local.caller(), || Ok(())).is_ok());
    assert!(
        !registry
            .connect_network(SECOND)
            .unwrap()
            .initial_info()
            .can_operate
    );
}

#[test]
fn acceptance_and_key_commit_have_one_linearization_boundary() {
    let registry = registry();
    registry
        .publish_network(Some(FIRST.into()), || Ok(()))
        .unwrap();
    let network = registry.connect_network(FIRST).unwrap();
    let (accepted_tx, accepted_rx) = std::sync::mpsc::channel();
    let (finish_tx, finish_rx) = std::sync::mpsc::channel();
    let caller = network.caller();
    let accepting_registry = registry.clone();
    let accepted = std::thread::spawn(move || {
        accepting_registry.accept(&caller, || {
            accepted_tx.send(()).unwrap();
            finish_rx.recv().unwrap();
            Ok("owner accepted before publication")
        })
    });
    accepted_rx.recv().unwrap();
    let publishing_registry = registry.clone();
    let (commit_tx, commit_rx) = std::sync::mpsc::channel();
    let publishing = std::thread::spawn(move || {
        publishing_registry
            .publish_network(Some(SECOND.into()), || {
                commit_tx.send(()).unwrap();
                Ok(())
            })
            .unwrap();
    });
    assert!(commit_rx.try_recv().is_err());
    finish_tx.send(()).unwrap();
    assert_eq!(
        accepted.join().unwrap().unwrap(),
        "owner accepted before publication"
    );
    publishing.join().unwrap();
    commit_rx.recv().unwrap();
    assert_eq!(
        registry
            .accept(&network.caller(), || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessInvalid)
    );
}

#[test]
fn local_operator_handoff_reclaim_and_override_survive_config_reload() {
    let registry = registry();
    let local = registry.connect().unwrap();
    assert!(local.initial_info().can_operate);
    assert_eq!(
        registry.network_status(),
        NetworkStatus {
            connections: 0,
            operator_is_network: false,
        }
    );

    // Set embedded runtime override key and release local operator.
    registry.set_network_override(Some(FIRST.into())).unwrap();
    registry.release_operator(&local.caller()).unwrap();
    assert_eq!(
        registry
            .accept(&local.caller(), || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessReadOnly)
    );

    // Remote client connects and receives operator control.
    let remote = registry.connect_network(FIRST).unwrap();
    assert!(remote.initial_info().can_operate);
    assert_eq!(
        registry.network_status(),
        NetworkStatus {
            connections: 1,
            operator_is_network: true,
        }
    );

    // A config reload publishing `None` keeps the runtime override active.
    registry.publish_network(None, || Ok(())).unwrap();
    assert!(registry.accept(&remote.caller(), || Ok(())).is_ok());

    // Local cannot reclaim while remote still holds operator.
    assert_eq!(
        registry
            .reclaim_operator(&local.caller())
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessReadOnly)
    );
    // Network connection cannot call release_operator.
    assert_eq!(
        registry
            .release_operator(&remote.caller())
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessInvalid)
    );

    // Reloading the same key keeps the client; clearing the override still
    // kicks the remote operator before the terminal reclaims control.
    registry
        .publish_network(Some(FIRST.into()), || Ok(()))
        .unwrap();
    assert!(registry.accept(&remote.caller(), || Ok(())).is_ok());
    registry.set_network_override(None).unwrap();
    assert_eq!(
        registry.network_status(),
        NetworkStatus {
            connections: 0,
            operator_is_network: false,
        }
    );
    assert_eq!(
        registry
            .read(&remote.caller(), || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessInvalid)
    );
    registry.reclaim_operator(&local.caller()).unwrap();
    assert!(registry.accept(&local.caller(), || Ok(())).is_ok());
}
