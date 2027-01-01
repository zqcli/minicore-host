use super::*;
use crate::control::{AutomationMethod, AutomationPolicy, ConnectionHandle};
use crate::extensions::ExtensionInstanceId;
use minicore_host_runtime::model::{
    AssistantPart, ModelFinishReason, ModelTiming, ReasoningPreference, Usage,
};
use std::collections::BTreeSet;
use tokio::sync::mpsc;

#[test]
fn model_response_data_projects_model_and_timing_and_deserializes_legacy_json() {
    let history = AssistantHistory {
        loop_id: minicore_host_runtime::LoopId::new().unwrap(),
        request_index: 0,
        model: "fixture/sonnet".parse().unwrap(),
        reasoning: ReasoningPreference::Auto,
        content: vec![AssistantPart::Text("hi".into())],
        provider_replay: None,
        finish_reason: ModelFinishReason::Stop,
        usage: Usage::new(100, 50, 0),
        timing: Some(ModelTiming {
            first_token_ms: Some(420),
            duration_ms: Some(1_250),
        }),
    };
    let data = ModelResponseData::from(&history);
    assert_eq!(
        data.model.as_ref().map(|m| m.as_str()),
        Some("fixture/sonnet")
    );
    assert_eq!(data.timing, history.timing);
    assert_eq!(data.usage_scope, UsageScope::SingleRequest);
    assert_eq!(data.prompt_tokens, None);
    assert_eq!(data.generated_tokens, Some(50));

    let legacy: ModelResponseData = serde_json::from_value(serde_json::json!({
        "content": [],
        "finish_reason": "stop",
        "usage": {"input_tokens": 10, "output_tokens": 5}
    }))
    .unwrap();
    assert_eq!(legacy.model, None);
    assert_eq!(legacy.timing, None);
    assert_eq!(legacy.usage_scope, UsageScope::SingleRequest);
    assert_eq!(legacy.prompt_tokens, None);
    assert_eq!(legacy.generated_tokens, None);
}

#[test]
fn rebind_keeps_session_stream_and_routes_agent_membership() {
    let host_id = HostId::new().unwrap();
    let incarnation = HostIncarnation::new().unwrap();
    let session_id = SessionId::new().unwrap();
    let old = AgentId::new().unwrap();
    let new = AgentId::new().unwrap();
    let registry = ConnectionRegistry::new(host_id.clone(), incarnation.clone());
    let hub = &registry.observation;
    let local = registry.connect().unwrap();
    let subscribe = |scope| {
        hub.register(
            &local.caller(),
            &registry,
            SubscribeRequest {
                push_kinds: None,
                scope,
                categories: BTreeSet::from([EventCategory::State, EventCategory::Message]),
            },
        )
        .unwrap()
    };
    let agent = |id: &AgentId| {
        subscribe(SubscriptionScope::Agent {
            host_id: host_id.clone(),
            agent_id: id.clone(),
        })
    };
    let host = subscribe(SubscriptionScope::Host {
        host_id: host_id.clone(),
    });
    let session = subscribe(SubscriptionScope::Session {
        session_id: session_id.clone(),
    });
    let unrelated = subscribe(SubscriptionScope::Session {
        session_id: SessionId::new().unwrap(),
    });
    let before = agent(&old);
    let after = agent(&new);
    let message = |id: &AgentId| {
        ObservationEvent::Activity(ActivityEvent::MessageAccepted {
            source: SessionIdentity {
                host_id: host_id.clone(),
                host_incarnation: incarnation.clone(),
                agent_id: id.clone(),
                session_id: session_id.clone(),
            },
            message_id: MessageId::new().unwrap(),
            data: Box::new(MessageEventData {
                delegations: vec![],
                received_at: Timestamp::now(),
                history_position: None,
                recorded_at: None,
                text: "test".into(),
                mode: MessageMode::FollowUp,
                source: MessageSource::User {},
                queue: InputQueue::NextTurn,
                order: 1,
                in_reply_to: None,
                controller_revision: 1,
            }),
        })
    };
    let membership = |id: &AgentId, change| {
        ObservationEvent::State(StateEvent::Membership(SessionMembershipChanged {
            host_id: host_id.clone(),
            host_incarnation: incarnation.clone(),
            agent_id: id.clone(),
            session_id: session_id.clone(),
            binding_revision: 2,
            change,
        }))
    };
    let events = [
        message(&old),
        membership(
            &old,
            SessionMembershipChangeKind::Left {
                to_agent_id: new.clone(),
            },
        ),
        membership(
            &new,
            SessionMembershipChangeKind::Entered {
                from_agent_id: old.clone(),
            },
        ),
        message(&new),
    ];
    for event in &events {
        hub.publish(event.clone());
    }
    let verify = |mut sub: EventSubscription, expected: &[ObservationEvent]| {
        let Receiver::Unbounded(rx) = &mut sub.receiver else {
            panic!("expected local subscription");
        };
        for event in expected {
            let ObservationNotification::Event(push) = rx.try_recv().unwrap() else {
                panic!("unexpected resync")
            };
            let actual = serde_json::to_value(push.event).unwrap();
            assert_eq!(actual, serde_json::to_value(event).unwrap());
            serde_json::from_value::<ObservationEvent>(actual).unwrap();
        }
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    };
    verify(session, &events);
    verify(host, &events);
    verify(before, &events[..2]);
    verify(after, &events[2..]);
    verify(unrelated, &[]);
}

fn automation(registry: &Arc<ConnectionRegistry>, agent: &AgentId) -> ConnectionHandle {
    let policy = AutomationPolicy {
        id: "observer".parse().unwrap(),
        agents: BTreeSet::from([agent.clone()]),
        allow_steer: false,
        allow_delegate: false,
        allow_root_delegate: false,
        allow_message_events: false,
        allow_output_events: true,
    };
    registry
        .connect_automation(Arc::new(policy), 1, ExtensionInstanceId(2))
        .unwrap()
}
fn subscribe_output(
    registry: &Arc<ConnectionRegistry>,
    caller: &CallerContext,
    agent: &AgentId,
) -> EventSubscription {
    registry
        .read_allowed(caller, AutomationMethod::EventsSubscribe, || {
            registry.observation.register(
                caller,
                registry,
                SubscribeRequest {
                    push_kinds: None,
                    scope: SubscriptionScope::Agent {
                        host_id: registry.observation.host_id.clone(),
                        agent_id: agent.clone(),
                    },
                    categories: BTreeSet::from([EventCategory::State, EventCategory::Output]),
                },
            )
        })
        .unwrap()
}
fn output(hub: &ObservationHub, agent: &AgentId, text: String) -> ObservationEvent {
    ObservationEvent::Activity(ActivityEvent::ModelOutput {
        source: ModelOutputIdentity {
            turn: TurnIdentity {
                session: SessionIdentity {
                    host_id: hub.host_id.clone(),
                    host_incarnation: hub.incarnation.clone(),
                    agent_id: agent.clone(),
                    session_id: SessionId::new().unwrap(),
                },
                turn_id: TurnId::new().unwrap(),
                load_id: None,
            },
            response_index: 0,
        },
        data: OutputDelta {
            channel: "text".into(),
            start: 0,
            end: text.len() as u64,
            text,
        },
    })
}

#[tokio::test]
async fn automation_filters_scope_membership_and_hidden_sessions_and_masks_foreign_ids() {
    let registry = ConnectionRegistry::new(HostId::new().unwrap(), HostIncarnation::new().unwrap());
    let hub = &registry.observation;
    let agent = AgentId::new().unwrap();
    let other = AgentId::new().unwrap();
    let conn = automation(&registry, &agent);
    let caller = conn.caller();
    let scope = |agent_id: &AgentId| SubscriptionScope::Agent {
        host_id: hub.host_id.clone(),
        agent_id: agent_id.clone(),
    };
    for (scope, cat) in [
        (
            SubscriptionScope::Session {
                session_id: SessionId::new().unwrap(),
            },
            EventCategory::State,
        ),
        (scope(&other), EventCategory::State),
        (scope(&agent), EventCategory::Message),
        (scope(&agent), EventCategory::Interaction),
    ] {
        let request = SubscribeRequest {
            push_kinds: None,
            scope,
            categories: BTreeSet::from([cat]),
        };
        assert_eq!(
            hub.register(&caller, &registry, request)
                .err()
                .unwrap()
                .kind(),
            Some(FaultKind::HostAccessForbidden)
        );
    }
    let mut sub = subscribe_output(&registry, &caller, &agent);
    let mut aggregate = hub
        .register(
            &caller,
            &registry,
            SubscribeRequest {
                push_kinds: None,
                scope: SubscriptionScope::Host {
                    host_id: hub.host_id.clone(),
                },
                categories: [EventCategory::State, EventCategory::Output].into(),
            },
        )
        .unwrap();
    let local = registry.connect().unwrap();
    let mut normal = subscribe_output(&registry, &local.caller(), &agent);
    let foreign = &normal.result().subscription_id;
    let missing = SubscriptionId::new().unwrap();
    for id in [foreign, &missing] {
        assert!(!hub.unsubscribe(&caller, id).unwrap().ended);
    }
    assert!(hub.is_subscription_active(foreign));
    assert_eq!(
        hub.unsubscribe(&local.caller(), &sub.result().subscription_id)
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessInvalid)
    );
    hub.publish_scoped(
        ObservationEvent::State(StateEvent::Membership(SessionMembershipChanged {
            host_id: hub.host_id.clone(),
            host_incarnation: hub.incarnation.clone(),
            agent_id: agent.clone(),
            session_id: SessionId::new().unwrap(),
            binding_revision: 2,
            change: SessionMembershipChangeKind::Entered {
                from_agent_id: other.clone(),
            },
        })),
        true,
    );
    hub.publish_scoped(output(hub, &agent, "hidden".into()), false);
    hub.publish(output(hub, &agent, "unscoped".into()));
    hub.publish_scoped(output(hub, &other, "unrelated".into()), true);
    hub.publish_scoped(output(hub, &agent, "visible".into()), true);
    for stream in [&mut sub, &mut aggregate] {
        let Some(ObservationNotification::Event(push)) = stream.recv().await.unwrap() else {
            panic!("missing output");
        };
        assert!(
            matches!(push.event, ObservationEvent::Activity(ActivityEvent::ModelOutput { data, .. }) if data.text == "visible")
        );
    }
    hub.publish_scoped(output(hub, &agent, "queued".into()), true);
    let fault = Fault::new(
        FaultKind::HostObservationResyncRequired,
        "visibility changed",
    );
    assert!(
        hub.resync_automation_agent(&other, fault.clone())
            .is_empty()
    );
    assert!(hub.is_subscription_active(&sub.result().subscription_id));
    crate::diagnostics::emit(hub.resync_automation_agent(&agent, fault.clone()));
    assert_eq!(aggregate.try_pop_terminated().unwrap().fault, fault);
    assert!(!hub.is_subscription_active(&sub.result().subscription_id));
    assert_eq!(sub.try_pop_terminated().unwrap().fault, fault);
    assert!(sub.recv().await.unwrap().is_none());
    assert!(hub.is_subscription_active(foreign));
    assert!(matches!(
        normal.recv().await.unwrap(),
        Some(ObservationNotification::Event(_))
    ));
}

#[tokio::test]
async fn live_kind_filter_precedes_budget_and_keeps_early_authorized_events() {
    let registry = ConnectionRegistry::new(HostId::new().unwrap(), HostIncarnation::new().unwrap());
    let hub = &registry.observation;
    let agent = AgentId::new().unwrap();
    let other = AgentId::new().unwrap();
    let conn = automation(&registry, &agent);
    let caller = conn.caller();
    let mut unfiltered = subscribe_output(&registry, &caller, &agent);
    assert_eq!(
        hub.register(
            &caller,
            &registry,
            SubscribeRequest {
                scope: SubscriptionScope::Host {
                    host_id: hub.host_id.clone()
                },
                categories: [EventCategory::Message].into(),
                push_kinds: Some([ObservationEventKind::MessageBound].into()),
            },
        )
        .err()
        .unwrap()
        .kind(),
        Some(FaultKind::HostAccessForbidden),
    );
    let mut filtered = hub
        .register(
            &caller,
            &registry,
            SubscribeRequest {
                scope: SubscriptionScope::Host {
                    host_id: hub.host_id.clone(),
                },
                categories: [EventCategory::Output].into(),
                push_kinds: Some([ObservationEventKind::ModelOutputDelta].into()),
            },
        )
        .unwrap();
    let id = filtered.result().subscription_id.clone();
    let ObservationEvent::Activity(ActivityEvent::ModelOutput { source, data }) =
        output(hub, &agent, "x".repeat(MAX_AUTOMATION_FRAME_BYTES))
    else {
        unreachable!()
    };
    let unwanted = ObservationEvent::Activity(ActivityEvent::ToolOutput {
        source: ToolCallIdentity {
            turn: source.turn,
            tool_call_id: ToolCallId::new("filtered-tool").unwrap(),
        },
        data,
    });
    // This would terminate an unfiltered subscription; excluded kinds must
    // be rejected before byte counting, even in the early push window.
    hub.publish_scoped(unwanted, true);
    let Some(ObservationNotification::ResyncRequired(note)) = unfiltered.recv().await.unwrap()
    else {
        panic!("unfiltered subscription should detect oversized event");
    };
    assert!(note.fault.message().contains("frame limit"));
    assert!(hub.is_subscription_active(&id));
    hub.publish_scoped(output(hub, &other, "foreign".into()), true);
    hub.publish_scoped(output(hub, &agent, "hidden".into()), false);
    for text in ["first", "second"] {
        hub.publish_scoped(output(hub, &agent, text.into()), true);
    }
    for text in ["first", "second"] {
        let Some(ObservationNotification::Event(push)) = filtered.recv().await.unwrap() else {
            panic!("selected current event disappeared");
        };
        assert!(matches!(push.event,
            ObservationEvent::Activity(ActivityEvent::ModelOutput { data, .. }) if data.text == text));
    }
    assert!(hub.is_subscription_active(&id));
}

#[tokio::test]
async fn bounded_overflow_discards_backlog_and_delivers_exactly_one_resync() {
    let registry = ConnectionRegistry::new(HostId::new().unwrap(), HostIncarnation::new().unwrap());
    let hub = &registry.observation;
    let agent = AgentId::new().unwrap();
    let conn = automation(&registry, &agent);
    for (text, accepted, reason) in [
        (
            "small".into(),
            MAX_AUTOMATION_SUB_EVENTS,
            "event count limit",
        ),
        ("x".repeat(800_000), 2, "byte limit"),
        (
            "\"".repeat(MAX_AUTOMATION_FRAME_BYTES / 2),
            0,
            "frame limit",
        ),
    ] {
        let mut sub = subscribe_output(&registry, &conn.caller(), &agent);
        let id = sub.result().subscription_id.clone();
        let event = output(hub, &agent, text);
        if accepted > 0 {
            hub.publish_scoped(event.clone(), true);
            assert!(matches!(
                sub.recv().await.unwrap(),
                Some(ObservationNotification::Event(_))
            ));
        }
        for _ in 0..accepted {
            hub.publish_scoped(event.clone(), true);
        }
        assert!(hub.is_subscription_active(&id));
        hub.publish_scoped(event, true);
        assert!(!hub.is_subscription_active(&id));
        let Some(ObservationNotification::ResyncRequired(note)) = sub.recv().await.unwrap() else {
            panic!("missing resync");
        };
        assert_eq!(note.subscription_id, id);
        assert_eq!(
            note.fault.kind(),
            Some(FaultKind::HostObservationResyncRequired)
        );
        assert!(
            note.fault.message().contains(reason),
            "{}",
            note.fault.message()
        );
        assert!(sub.recv().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn resync_diagnostics_wait_for_owner_release_and_terminal_delivery() {
    use futures_util::FutureExt;
    let registry = ConnectionRegistry::new(HostId::new().unwrap(), HostIncarnation::new().unwrap());
    let hub = &registry.observation;
    let agent = AgentId::new().unwrap();
    let conn = automation(&registry, &agent);
    let caller = conn.caller();
    let mut overflow = subscribe_output(&registry, &caller, &agent);
    let mut baseline = subscribe_output(&registry, &caller, &agent);
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut options = Options::new("observation-test");
    options.output = Output::File(file.path().into());
    let (dispatch, guard) = prepare(options).unwrap();
    let verify = |captured: Option<Vec<u8>>, sub: &EventSubscription, reason: &str| {
        let row: serde_json::Value = serde_json::from_slice(&captured.unwrap()).unwrap();
        assert_eq!(row["event"], "observation.resync_required");
        assert_eq!(
            row["attributes"]["subscription_id"],
            sub.result().subscription_id.as_str()
        );
        assert!(
            row["attributes"]["reason"]
                .as_str()
                .unwrap()
                .contains(reason)
        );
    };
    tracing::dispatcher::with_default(&dispatch, || {
        let event = output(hub, &agent, "small".into());
        let (_, captured) = capture_emitted_record(|| {
            registry
                .accept_internal_owned(|| {
                    for _ in 0..=MAX_AUTOMATION_SUB_EVENTS {
                        hub.publish_scoped(event.clone(), true);
                    }
                    assert!(baseline.try_pop_terminated().is_some());
                    Ok(())
                })
                .unwrap();
        });
        assert!(captured.is_none());
        let (note, captured) =
            capture_emitted_record(|| overflow.recv().now_or_never().unwrap().unwrap());
        assert!(matches!(
            note,
            Some(ObservationNotification::ResyncRequired(_))
        ));
        verify(captured, &overflow, "event count limit");

        let mut visibility = subscribe_output(&registry, &caller, &agent);
        let fault = Fault::new(
            FaultKind::HostObservationResyncRequired,
            "visibility changed",
        );
        let (records, captured) = capture_emitted_record(|| {
            registry
                .accept_internal_owned(|| Ok(hub.resync_automation_agent(&agent, fault)))
                .unwrap()
        });
        assert!(captured.is_none());
        assert_eq!(records.len(), 1);
        let (_, captured) = capture_emitted_record(|| crate::diagnostics::emit(records));
        verify(captured, &visibility, "visibility changed");
        let (note, captured) =
            capture_emitted_record(|| visibility.recv().now_or_never().unwrap().unwrap());
        assert!(matches!(
            note,
            Some(ObservationNotification::ResyncRequired(_))
        ));
        assert!(captured.is_none(), "visibility failure logged twice");
    });
    assert_eq!(
        guard.shutdown(std::time::Duration::from_secs(2)),
        ShutdownOutcome::Flushed
    );
}

#[tokio::test]
async fn bounded_unsubscribe_and_revocation_drop_pending_output() {
    let registry = ConnectionRegistry::new(HostId::new().unwrap(), HostIncarnation::new().unwrap());
    let hub = &registry.observation;
    let agent = AgentId::new().unwrap();
    let conn = automation(&registry, &agent);
    let mut unsub = subscribe_output(&registry, &conn.caller(), &agent);
    let mut revoked = subscribe_output(&registry, &conn.caller(), &agent);
    hub.publish_scoped(output(hub, &agent, "unread".into()), true);
    assert!(
        hub.unsubscribe(&conn.caller(), &unsub.result().subscription_id)
            .unwrap()
            .ended
    );
    assert!(unsub.recv().await.unwrap().is_none());
    let mut waiting = subscribe_output(&registry, &conn.caller(), &agent);
    let mut pending = Box::pin(waiting.recv());
    assert!(futures_util::poll!(&mut pending).is_pending());
    registry.revoke_automation_instance(1, ExtensionInstanceId(2));
    assert_eq!(
        pending.await.unwrap_err().kind(),
        Some(FaultKind::HostAccessInvalid)
    );
    assert!(!hub.is_subscription_active(&revoked.result().subscription_id));
    assert_eq!(
        revoked.recv().await.unwrap_err().kind(),
        Some(FaultKind::HostAccessInvalid)
    );
}

#[tokio::test]
async fn pending_running_snapshots_keep_fact_order_operator_stream_and_versions() {
    let registry = ConnectionRegistry::new(HostId::new().unwrap(), HostIncarnation::new().unwrap());
    let agent = AgentId::new().unwrap();
    let auto = automation(&registry, &agent);
    let operator = registry.connect().unwrap();
    let mut a = subscribe_output(&registry, &auto.caller(), &agent);
    let mut o = subscribe_output(&registry, &operator.caller(), &agent);
    let hub = &registry.observation;
    let event = pending::test_running(SessionIdentity {
        host_id: hub.host_id.clone(),
        host_incarnation: hub.incarnation.clone(),
        agent_id: agent.clone(),
        session_id: SessionId::new().unwrap(),
    });
    let second_turn = TurnId::new().unwrap();
    let snap = |revision, runner_revision, waiting, other_turn| {
        let mut e = event.clone();
        let ObservationEvent::State(StateEvent::Session { data, .. }) = &mut e else {
            unreachable!()
        };
        data.controller_revision = revision;
        data.runner_revision = runner_revision;
        if waiting {
            data.status = SessionStatus::WaitingInput;
        }
        if other_turn {
            data.active_turn_id = Some(second_turn.clone());
        }
        data.agent_next_step.push(InputSummary {
            message_id: MessageId::new().unwrap(),
            mode: MessageMode::Steer,
            queue: InputQueue::NextStep,
            order: revision,
        });
        e
    };
    let fact = output(hub, &agent, "actual output".into());
    let events = [
        snap(1, 1, false, false),
        snap(2, 2, false, false),
        fact,
        snap(3, 3, false, false),
        snap(4, 4, true, false),
        snap(5, 5, false, false),
        snap(6, 6, false, true),
        snap(7, 7, false, false),
        snap(8, 6, false, false),
    ];
    for e in &events {
        hub.publish_scoped(e.clone(), true);
    }
    async fn expect(sub: &mut EventSubscription, e: &ObservationEvent) {
        let Some(ObservationNotification::Event(push)) = sub.recv().await.unwrap() else {
            panic!("missing event")
        };
        assert_eq!(
            serde_json::to_value(push.event).unwrap(),
            serde_json::to_value(e).unwrap()
        );
    }
    for e in &events[1..] {
        expect(&mut a, e).await;
    }
    for e in &events {
        expect(&mut o, e).await;
    }
}

#[tokio::test]
async fn pending_running_replacement_charges_actual_bytes_and_rejects_true_overflow() {
    let registry = ConnectionRegistry::new(HostId::new().unwrap(), HostIncarnation::new().unwrap());
    let agent = AgentId::new().unwrap();
    let conn = automation(&registry, &agent);
    let mut sub = subscribe_output(&registry, &conn.caller(), &agent);
    let hub = &registry.observation;
    let id = SessionIdentity {
        host_id: hub.host_id.clone(),
        host_incarnation: hub.incarnation.clone(),
        agent_id: agent.clone(),
        session_id: SessionId::new().unwrap(),
    };
    let small = pending::test_running(id.clone());
    let mut other = pending::test_running(SessionIdentity {
        session_id: SessionId::new().unwrap(),
        ..id.clone()
    });
    let large = |event: &mut ObservationEvent, n, revision| {
        let ObservationEvent::State(StateEvent::Session { data, .. }) = event else {
            unreachable!()
        };
        data.owned_work.tools = vec![crate::OwnedToolWork {
            tool_call_id: ToolCallId::new("real-tool").unwrap(),
            name: "x".repeat(n),
            state: ToolCallState::Running,
        }];
        data.controller_revision = revision;
        data.runner_revision = revision;
    };
    let mut first = small.clone();
    large(&mut first, 600_000, 1);
    large(&mut other, 600_000, 1);
    hub.publish_scoped(first.clone(), true);
    hub.publish_scoped(other, true);
    large(&mut first, 950_000, 2);
    hub.publish_scoped(first, true);
    assert!(hub.is_subscription_active(&sub.result().subscription_id));
    let mut third = pending::test_running(SessionIdentity {
        session_id: SessionId::new().unwrap(),
        ..id
    });
    large(&mut third, 650_000, 3);
    hub.publish_scoped(third, true);
    let Some(ObservationNotification::ResyncRequired(note)) = sub.recv().await.unwrap() else {
        panic!("real byte overflow must resync");
    };
    assert!(note.fault.message().contains("byte limit"));
}
