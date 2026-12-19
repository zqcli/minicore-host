use super::*;
use minicore_host_runtime::model::{
    AssistantPart, ModelFinishReason, ModelTiming, ReasoningPreference, Usage,
};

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
    let hub = ObservationHub::new(host_id.clone(), incarnation.clone());
    let subscribe = |scope| {
        let (tx, rx) = mpsc::unbounded_channel();
        hub.subscriptions.lock().unwrap().insert(
            SubscriptionId::new().unwrap(),
            Registration(
                1,
                scope,
                BTreeSet::from([EventCategory::State, EventCategory::Message]),
                tx,
            ),
        );
        rx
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
    let verify = |mut rx: mpsc::UnboundedReceiver<ObservationNotification>,
                  expected: &[ObservationEvent]| {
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
