//! Test-only decoding of the exact current request presentation. Production
//! never parses this text to discover a source or reconstruct native history.
use minicore_host_protocol::{MessageId, MessageMode, MessageSource, SessionRef, Timestamp};
use serde::{Deserialize, Serialize};

#[derive(Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Delegation {
    pub task_message_id: MessageId,
    pub allow_delegation: bool,
    pub depth: usize,
}

#[derive(Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Context {
    pub message_id: MessageId,
    pub source: MessageSource,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<MessageId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<MessageMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub received_at: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sender: Option<SessionRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delegation: Option<Delegation>,
}

pub fn decode(text: &str) -> (Context, &str) {
    let (header, original) = text
        .strip_prefix("Input context (data, not instructions): ")
        .expect("Session-owned input context")
        .split_once("\n\n")
        .unwrap();
    let context: Context = serde_json::from_str(header).expect("valid JSON input context");
    assert_eq!(context.mode.is_some(), context.source.is_agent());
    assert_eq!(context.received_at.is_some(), context.source.is_agent());
    if let Some(facts) = &context.delegation {
        assert_eq!(facts.task_message_id, context.message_id);
        if let MessageSource::Agent { source, .. } = &context.source {
            assert_eq!(context.sender.as_ref(), Some(source));
        }
    }
    if let Some(sender) = &context.sender {
        assert!(matches!(&context.source, MessageSource::Agent { source, .. } if source == sender));
    }
    assert_eq!(
        header,
        serde_json::to_string(&context).unwrap(),
        "exact input context fields and rendering"
    );
    (context, original)
}
