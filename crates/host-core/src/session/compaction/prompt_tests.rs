use super::{incomplete_tail, is_authoritative_directive};
use minicore_host_protocol::{
    AgentId, AgentMessageKind, AgentMessageRelation, AgentSenderContext, MessageSource, SessionId,
    SessionRef,
};
use minicore_host_runtime::{
    AssistantHistory, HistoryItem, LoopId, SummaryHistory, Text, ToolResultHistory,
    model::{AssistantPart, ModelFinishReason, ReasoningPreference, ToolCall, Usage},
    tools::{ToolOutput, ToolResultOutcome},
};

fn exchange() -> Vec<HistoryItem> {
    let loop_id = LoopId::new().unwrap();
    let calls = (0..64)
        .map(|index| {
            ToolCall::new(
                format!("call-{index}").parse().unwrap(),
                "read".parse().unwrap(),
                serde_json::json!({"index": index}),
                index,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let mut items = vec![HistoryItem::Assistant(AssistantHistory {
        loop_id,
        request_index: 3,
        model: "fixture/model".parse().unwrap(),
        reasoning: ReasoningPreference::Auto,
        content: calls.iter().cloned().map(AssistantPart::ToolCall).collect(),
        provider_replay: None,
        finish_reason: ModelFinishReason::ToolCalls,
        usage: Usage::default(),
        timing: None,
    })];
    // Results need not arrive in call order. Every terminal outcome counts as
    // a recorded result, including failure and cancellation.
    items.extend(calls.iter().rev().map(|call| {
        HistoryItem::ToolResult(ToolResultHistory {
            loop_id,
            request_index: 3,
            call_id: call.tool_call_id().clone(),
            tool_name: call.name().clone(),
            outcome: if call.call_index().is_multiple_of(2) {
                ToolResultOutcome::Failed
            } else {
                ToolResultOutcome::Cancelled
            },
            output: ToolOutput::new("recorded outcome").unwrap(),
        })
    }));
    items
}

#[test]
fn incomplete_tail_matches_full_result_identity_for_every_call() {
    let items = exchange();
    assert_eq!(incomplete_tail(&items), None);
    assert_eq!(incomplete_tail(&items[..items.len() - 1]), Some(0));
    for mismatch in 0..4 {
        let mut items = items.clone();
        let HistoryItem::ToolResult(result) = &mut items[1] else {
            unreachable!()
        };
        match mismatch {
            0 => result.loop_id = LoopId::new().unwrap(),
            1 => result.request_index += 1,
            2 => result.call_id = "another-call".parse().unwrap(),
            3 => result.tool_name = "another_tool".parse().unwrap(),
            _ => unreachable!(),
        }
        assert_eq!(incomplete_tail(&items), Some(0));
    }
}

#[test]
fn incomplete_tail_does_not_use_earlier_results_for_reused_calls() {
    let mut items = exchange();
    let new_assistant = items[0].clone();
    let start = items.len();
    items.push(new_assistant);
    assert_eq!(incomplete_tail(&items), Some(start));
    items.push(HistoryItem::Summary(SummaryHistory {
        content: Text::new("later boundary"),
    }));
    assert_eq!(incomplete_tail(&items), None);
    assert_eq!(incomplete_tail(&[]), None);
}

#[test]
fn authoritative_directive_filters_agent_results_and_peers_by_session_role() {
    let parent = SessionRef {
        agent_id: AgentId::new().unwrap(),
        session_id: SessionId::new().unwrap(),
    };
    let peer = SessionRef {
        agent_id: AgentId::new().unwrap(),
        session_id: SessionId::new().unwrap(),
    };
    let child_result = MessageSource::agent_with(
        peer.clone(),
        AgentSenderContext {
            relation: Some(AgentMessageRelation::Child),
            message_kind: Some(AgentMessageKind::Result),
            ..AgentSenderContext::default()
        },
    );
    let parent_task = MessageSource::agent_with(
        parent.clone(),
        AgentSenderContext {
            relation: Some(AgentMessageRelation::Parent),
            message_kind: Some(AgentMessageKind::Task),
            ..AgentSenderContext::default()
        },
    );
    let parent_steer = MessageSource::agent_with(
        parent.clone(),
        AgentSenderContext {
            relation: Some(AgentMessageRelation::Parent),
            message_kind: Some(AgentMessageKind::Message),
            ..AgentSenderContext::default()
        },
    );
    let peer_message = MessageSource::agent_with(
        peer.clone(),
        AgentSenderContext {
            relation: Some(AgentMessageRelation::Peer),
            message_kind: Some(AgentMessageKind::Message),
            ..AgentSenderContext::default()
        },
    );
    let parent_untyped = MessageSource::agent(parent.clone());

    // Top-level session: only User inputs are authoritative directives.
    assert!(is_authoritative_directive(
        Some(&MessageSource::User {}),
        None
    ));
    assert!(!is_authoritative_directive(Some(&child_result), None));
    assert!(!is_authoritative_directive(
        Some(&MessageSource::automation("fixture".parse().unwrap())),
        None,
    ));
    assert!(!is_authoritative_directive(Some(&parent_steer), None));
    assert!(!is_authoritative_directive(Some(&peer_message), None));

    // Delegated subagent: User and direct Parent Task/Message are authoritative;
    // child results and peer messages are not.
    assert!(is_authoritative_directive(
        Some(&MessageSource::User {}),
        Some(&parent)
    ));
    assert!(is_authoritative_directive(
        Some(&parent_task),
        Some(&parent)
    ));
    assert!(is_authoritative_directive(
        Some(&parent_steer),
        Some(&parent)
    ));
    assert!(is_authoritative_directive(
        Some(&parent_untyped),
        Some(&parent)
    ));
    assert!(!is_authoritative_directive(
        Some(&child_result),
        Some(&parent)
    ));
    assert!(!is_authoritative_directive(
        Some(&peer_message),
        Some(&parent)
    ));
}
