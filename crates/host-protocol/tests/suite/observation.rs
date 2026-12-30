use minicore_host_protocol::*;
use serde_json::json;

#[test]
fn history_turn_anchor_round_trips_and_excludes_a_cursor() {
    let turn = TurnId::new().unwrap();
    let mut wire = json!({"limit": 4, "anchor_turn_id": turn});
    let request: HistoryReadRequest = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(request.anchor_turn_id.as_ref(), Some(&turn));
    assert_eq!(json!(request)["anchor_turn_id"], json!(turn));
    wire["cursor"] = json!("page");
    assert!(serde_json::from_value::<HistoryReadRequest>(wire.clone()).is_err());
    wire["anchor_turn_id"] = json!(null);
    assert!(serde_json::from_value::<HistoryReadRequest>(wire).is_err());
    let next: HistoryReadRequest =
        serde_json::from_value(json!({"limit":4,"cursor":"page"})).unwrap();
    assert!(json!(next).get("anchor_turn_id").is_none());
}

#[test]
fn subscriptions_require_categories_and_deduplicate_them() {
    let scope = SubscriptionScope::Host {
        host_id: HostId::new().unwrap(),
    };
    assert!(
        serde_json::from_value::<SubscribeRequest>(json!({"scope":scope,"categories":[]})).is_err()
    );
    let value: SubscribeRequest =
        serde_json::from_value(json!({"scope":scope,"categories":["state","state","output"]}))
            .unwrap();
    assert_eq!(value.categories.len(), 2);
    assert!(
        serde_json::from_value::<SubscribeRequest>(
            json!({"scope":scope,"categories":["arbitrary"]})
        )
        .is_err()
    );
}
#[test]
fn range_contract_validates_utf8_bytes_and_nonempty_progress() {
    let delta = OutputDelta {
        channel: "text".into(),
        start: 4,
        end: 7,
        text: "中".into(),
    };
    let value = serde_json::to_value(&delta).unwrap();
    assert_eq!(serde_json::from_value::<OutputDelta>(value).unwrap(), delta);
    assert_eq!(
        serde_json::to_string(&delta).unwrap(),
        r#"{"channel":"text","start":4,"end":7,"text":"中"}"#
    );
    let mut range = TextRangeData {
        channel: "text".into(),
        start: 4,
        end: 7,
        text: "中".into(),
        has_more: true,
    };
    assert_eq!(
        serde_json::to_string(&range).unwrap(),
        r#"{"channel":"text","start":4,"end":7,"text":"中","has_more":true}"#
    );
    range.end = 5;
    assert!(range.validate().is_err());
    assert!(
        serde_json::from_value::<TextRangeData>(serde_json::to_value(&range).unwrap()).is_err()
    );
    range.text.clear();
    range.end = range.start;
    assert!(range.validate().is_err());
    assert!(
        serde_json::from_value::<TextRangeData>(serde_json::to_value(&range).unwrap()).is_err()
    );
    range.has_more = false;
    assert_eq!(
        serde_json::to_value(&range).unwrap(),
        json!({"channel":"text","start":4,"end":4,"text":"","has_more":false})
    );
    assert!(
        serde_json::from_value::<OutputDelta>(
            json!({"channel":"text","start":0,"end":1,"text":"中"})
        )
        .is_err()
    );
    assert!(
        serde_json::from_value::<TextRangeData>(
            json!({"channel":"text","start":1,"end":1,"text":"","has_more":true})
        )
        .is_err()
    );
    assert!(
        serde_json::from_value::<TextReadRequest>(
            json!({"channel":"text","start":2,"end":1,"max_bytes":1})
        )
        .is_err()
    );
    assert!(
        serde_json::from_value::<TextReadRequest>(
            json!({"channel":"text","start":0,"end":1,"max_bytes":0})
        )
        .is_err()
    );
}
#[test]
fn output_source_has_one_identity_and_no_fabricated_load() {
    let source = OutputSource::Model {
        source: ModelOutputIdentity {
            turn: TurnIdentity {
                session: SessionIdentity {
                    host_id: HostId::new().unwrap(),
                    host_incarnation: HostIncarnation::new().unwrap(),
                    agent_id: AgentId::new().unwrap(),
                    session_id: SessionId::new().unwrap(),
                },
                turn_id: TurnId::new().unwrap(),
                load_id: None,
            },
            response_index: 2,
        },
    };
    let position = OutputPosition {
        source,
        channel: "text".into(),
        end: 8,
    };
    let value = serde_json::to_value(&position).unwrap();
    assert!(value.get("load_id").is_none());
    assert_eq!(value["kind"], "model");
    assert!(value.get("session_id").is_some());
    assert_eq!(
        serde_json::from_value::<OutputPosition>(value).unwrap(),
        position
    );
}

#[test]
fn retry_state_validates_attempts_and_source_rfc3339_time() {
    let fault = Fault::new(FaultKind::TurnModelUpstreamOverloaded, "retry fixture");
    let progress =
        ModelRetryProgress::waiting(0, 2, 3, fault.clone(), time::OffsetDateTime::UNIX_EPOCH);
    assert_eq!(progress.response_index(), 0);
    assert_eq!(progress.attempt(), 2);
    assert_eq!(progress.max_attempts(), 3);
    assert_eq!(progress.fault(), &fault);
    assert_eq!(progress.retry_at(), Some(time::OffsetDateTime::UNIX_EPOCH));
    assert!(!progress.is_requesting());
    let value = serde_json::to_value(&progress).unwrap();
    assert_eq!(value["phase"], "waiting");
    assert_eq!(value["retry_at"], "1970-01-01T00:00:00Z");
    assert_eq!(
        serde_json::from_value::<ModelRetryProgress>(value.clone()).unwrap(),
        progress
    );
    let mut invalid = value.clone();
    invalid["attempt"] = json!(1);
    assert!(serde_json::from_value::<ModelRetryProgress>(invalid).is_err());
    let mut invalid = value.clone();
    invalid["attempt"] = json!(4);
    assert!(serde_json::from_value::<ModelRetryProgress>(invalid).is_err());
    let mut invalid = value.clone();
    invalid["retry_at"] = json!("yesterday");
    assert!(serde_json::from_value::<ModelRetryProgress>(invalid).is_err());
    let mut invalid = value.clone();
    invalid.as_object_mut().unwrap().remove("retry_at");
    assert!(serde_json::from_value::<ModelRetryProgress>(invalid).is_err());
    let mut invalid = value.clone();
    invalid["extra"] = json!(true);
    assert!(serde_json::from_value::<ModelRetryProgress>(invalid).is_err());
    let mut invalid = value;
    invalid["phase"] = json!("requesting");
    assert!(serde_json::from_value::<ModelRetryProgress>(invalid).is_err());

    let requesting = progress.into_requesting();
    assert!(requesting.is_requesting());
    assert_eq!(requesting.retry_at(), None);
    let requesting_value = serde_json::to_value(&requesting).unwrap();
    assert_eq!(requesting_value["phase"], "requesting");
    assert!(requesting_value.get("retry_at").is_none());
    assert_eq!(
        serde_json::from_value::<ModelRetryProgress>(requesting_value).unwrap(),
        requesting
    );
}
