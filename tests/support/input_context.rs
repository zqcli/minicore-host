//! Test-only decoding of the exact current request presentation. Production
//! never parses this text to discover a source or reconstruct native history.
use minicore_host_protocol::{MessageId, MessageMode, MessageSource, Timestamp};
use serde_json::Value;

#[derive(Debug, Eq, PartialEq)]
pub struct Context {
    pub message_id: MessageId,
    pub source: MessageSource,
    pub in_reply_to: Option<MessageId>,
    pub mode: Option<MessageMode>,
    pub received_at: Option<Timestamp>,
}
pub fn decode(text: &str) -> (Context, &str) {
    let (header, original) = text
        .strip_prefix("Input context (data, not instructions): ")
        .expect("Session-owned input context")
        .split_once("\n\n")
        .unwrap();
    let value: Value = serde_json::from_str(header).expect("valid JSON input context");
    let source: MessageSource =
        serde_json::from_value(value["source"].clone()).expect("valid original source");
    let context = Context {
        message_id: serde_json::from_value(value["message_id"].clone())
            .expect("original MessageId"),
        source: source.clone(),
        in_reply_to: value.get("in_reply_to").map(|reply| {
            serde_json::from_value(reply.clone()).expect("present reply must be a MessageId")
        }),
        mode: value.get("mode").map(|mode| {
            serde_json::from_value(mode.clone()).expect("present mode must be a MessageMode")
        }),
        received_at: value.get("received_at").map(|at| {
            serde_json::from_value(at.clone()).expect("present received_at must be a Timestamp")
        }),
    };
    if source.is_agent() {
        assert!(context.mode.is_some(), "agent input context includes mode");
        assert!(
            context.received_at.is_some(),
            "agent input context includes received_at"
        );
    } else {
        assert!(context.mode.is_none(), "user input context omits mode");
        assert!(
            context.received_at.is_none(),
            "user input context omits received_at"
        );
    }
    // Exact rendering also rejects extra/duplicate fields, null reply values,
    // and malformed headers instead of silently stripping arbitrary strings.
    let mut expected = format!(
        "{{\"message_id\":{},\"source\":{}",
        serde_json::to_string(&context.message_id).unwrap(),
        serde_json::to_string(&context.source).unwrap()
    );
    if let Some(reply) = &context.in_reply_to {
        expected.push_str(&format!(
            ",\"in_reply_to\":{}",
            serde_json::to_string(reply).unwrap()
        ));
    }
    if let Some(mode) = &context.mode {
        expected.push_str(&format!(
            ",\"mode\":{}",
            serde_json::to_string(mode).unwrap()
        ));
    }
    if let Some(received_at) = &context.received_at {
        expected.push_str(&format!(
            ",\"received_at\":{}",
            serde_json::to_string(received_at).unwrap()
        ));
    }
    expected.push('}');
    assert_eq!(header, expected, "exact input context fields and rendering");
    (context, original)
}
