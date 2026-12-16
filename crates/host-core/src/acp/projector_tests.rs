use super::*;
use crate::acp::{
    permissions::normalize_for_display, protocol::AcpUsage, usage::acp_usage_to_runtime,
};

#[test]
fn unwraps_call_mcp_tool_for_minicore_server() {
    let update = json!({
        "sessionUpdate": "tool_call",
        "toolCallId": "call_1",
        "name": "call_mcp_tool",
        "title": "MCP Tool bash",
        "rawInput": {
            "ServerName": "minicore",
            "ToolName": "bash",
            "Arguments": { "command": "git status" }
        }
    });
    let norm = normalize_for_display(&update);
    assert!(norm.is_minicore_mcp);
    assert_eq!(norm.tool_name, "bash");
    assert_eq!(norm.arguments, json!({ "command": "git status" }));
}

#[test]
fn usage_splits_thought_from_gross_output_without_double_count() {
    let u = AcpUsage {
        input_tokens: Some(5442),
        output_tokens: Some(678),
        thought_tokens: Some(516),
        cached_read_tokens: Some(911),
        cached_write_tokens: Some(0),
        total_tokens: Some(7031),
    };
    let rt = acp_usage_to_runtime(&u);
    assert_eq!(rt.input_tokens(), Some(5442));
    assert_eq!(rt.output_tokens(), Some(162));
    assert_eq!(rt.reasoning_tokens(), Some(516));
    assert_eq!(rt.cache_read_tokens(), Some(911));
    assert_eq!(rt.provider_output_tokens(), Some(678));
    assert_eq!(rt.provider_total_tokens(), Some(7031));
}

#[derive(Default)]
struct RecordingSink {
    committed: std::sync::Mutex<Vec<HistoryItem>>,
    context_updates: std::sync::Mutex<Vec<(u64, Option<u64>)>>,
    titles: std::sync::Mutex<Vec<String>>,
    cancel_on_approval: Option<tokio_util::sync::CancellationToken>,
    commit_fault: Option<CommitFault>,
    submissions: std::sync::atomic::AtomicUsize,
}

#[derive(Clone, Copy)]
enum CommitFault {
    BeforeAcceptance,
    AfterAcceptance,
}

impl ExternalAgentTurnSink for RecordingSink {
    fn begin_model_step(&self, index: u64) -> u32 {
        index as u32
    }
    fn execute_host_tool<'a>(
        &'a self,
        _: &'a str,
        _: Value,
        _: tokio_util::sync::CancellationToken,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<ToolResultHistory, Fault>> + Send + 'a>,
    > {
        unreachable!()
    }
    fn try_complete_turn(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Option<String>, Fault>> + Send + '_>,
    > {
        unreachable!()
    }
    fn emit_model_delta(&self, _response_index: u64, _channel: &str, _delta: &str) {}
    fn start_tool_call(
        &self,
        _response_index: u64,
        _call_id: &str,
        _name: &str,
        _arguments: Value,
    ) {
    }
    fn emit_tool_output(&self, _call_id: &str, _channel: &str, _text: &str) {}
    fn commit_history_items<'a>(
        &'a self,
        items: Vec<HistoryItem>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Fault>> + Send + 'a>> {
        self.submissions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if !matches!(self.commit_fault, Some(CommitFault::BeforeAcceptance)) {
            self.committed.lock().unwrap().extend(items);
        }
        let fault = self.commit_fault;
        Box::pin(async move {
            if fault.is_some() {
                Err(Fault::new(
                    minicore_host_protocol::FaultKind::SessionHistoryWriteFailed,
                    "scripted sink failure",
                ))
            } else {
                Ok(())
            }
        })
    }
    fn request_approval<'a>(
        &'a self,
        _call_id: &'a str,
        _tool_name: &'a str,
        _prompt: String,
        _risk: crate::ApprovalRisk,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Fault>> + Send + 'a>> {
        if let Some(cancellation) = &self.cancel_on_approval {
            cancellation.cancel();
        }
        Box::pin(async { Ok(true) })
    }
    fn record_external_session<'a>(
        &'a self,
        _reference: minicore_host_protocol::ExternalSessionRef,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Fault>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
    fn report_context_usage(&self, used_tokens: u64, window_tokens: Option<u64>) {
        self.context_updates
            .lock()
            .unwrap()
            .push((used_tokens, window_tokens));
    }
    fn report_external_title(&self, title: String) {
        self.titles.lock().unwrap().push(title);
    }
}

#[tokio::test]
async fn projector_submission_failures_preserve_accepted_payload_and_do_not_replay_it() {
    // These sink faults exercise the projector handoff contract. Real owner
    // acceptance/flush retention is covered by Session's save-failure tests.
    for fault in [CommitFault::BeforeAcceptance, CommitFault::AfterAcceptance] {
        let sink = Arc::new(RecordingSink {
            commit_fault: Some(fault),
            ..Default::default()
        });
        let mut projector = AcpTurnProjector::new(
            LoopId::new().unwrap(),
            "agy/gemini-4-hydrogen".parse().unwrap(),
            ReasoningPreference::High,
            Default::default(),
            sink.clone(),
        );
        for update in [
            json!({"sessionUpdate": "agent_thought_chunk", "text": "Working through the request."}),
            json!({"sessionUpdate": "agent_message_chunk", "text": "Accepted body."}),
            json!({"sessionUpdate": "tool_call", "toolCallId": "pending", "name": "mcp_minicore_read", "rawInput": {"path": "Cargo.toml"}}),
        ] {
            projector.handle_update(&update).await.unwrap();
        }
        let err = projector
            .handle_update(&json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "pending", "status": "completed"
            }))
            .await
            .unwrap_err();
        assert_eq!(
            err.kind(),
            Some(minicore_host_protocol::FaultKind::SessionHistoryWriteFailed)
        );
        assert!(projector.finish(None, true).await.is_err());
        assert!(!projector.has_unsettled_tools());
        projector.finish(None, true).await.unwrap();
        assert_eq!(
            sink.submissions.load(std::sync::atomic::Ordering::SeqCst),
            2
        );

        let items = sink.committed.lock().unwrap();
        if matches!(fault, CommitFault::BeforeAcceptance) {
            assert!(items.is_empty());
            continue;
        }
        assert_eq!(items.len(), 2);
        let HistoryItem::Assistant(assistant) = &items[0] else {
            panic!("assistant must precede tool result")
        };
        assert!(
            matches!(&assistant.content[0], AssistantPart::Reasoning(r) if r.text() == Some("Working through the request."))
        );
        assert!(
            matches!(&assistant.content[1], AssistantPart::Text(t) if t.as_ref() == "Accepted body.")
        );
        assert!(
            matches!(&assistant.content[2], AssistantPart::ToolCall(c) if c.arguments() == &json!({"path": "Cargo.toml"}))
        );
        assert!(
            matches!(&items[1], HistoryItem::ToolResult(r) if r.outcome == ToolResultOutcome::Cancelled)
        );
    }
}

#[tokio::test]
async fn projector_reports_zero_context_usage() {
    let sink = Arc::new(RecordingSink::default());
    let mut projector = AcpTurnProjector::new(
        LoopId::new().unwrap(),
        "agy/gemini-4-hydrogen".parse().unwrap(),
        ReasoningPreference::High,
        Default::default(),
        Arc::clone(&sink) as Arc<dyn ExternalAgentTurnSink>,
    );
    projector
        .handle_update(&json!({
            "sessionUpdate": "usage_update",
            "used": 0,
            "size": 512_000
        }))
        .await
        .unwrap();

    assert_eq!(
        sink.context_updates.lock().unwrap().as_slice(),
        [(0, Some(512_000))]
    );
}

#[tokio::test]
async fn projector_flushes_pre_steer_wave_reports_live_telemetry_and_omits_multi_wave_timing() {
    let sink = Arc::new(RecordingSink::default());
    let mut projector = AcpTurnProjector::new(
        LoopId::new().unwrap(),
        "agy/gemini-4-hydrogen".parse().unwrap(),
        ReasoningPreference::High,
        Default::default(),
        Arc::clone(&sink) as Arc<dyn ExternalAgentTurnSink>,
    );

    projector
        .handle_update(&json!({
            "sessionUpdate": "session_info_update",
            "title": "Repository Overview"
        }))
        .await
        .unwrap();
    projector
        .handle_update(&json!({
            "sessionUpdate": "usage_update",
            "used": 12_345,
            "size": 1_048_576
        }))
        .await
        .unwrap();
    projector
        .handle_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": { "text": "Pre-steer full report." }
        }))
        .await
        .unwrap();
    // Flush before binding a mid-turn steer so pre-steer text is not merged with post-steer tools.
    projector.flush_open_wave_for_steer().await.unwrap();

    projector
        .handle_update(&json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_after_steer",
            "name": "mcp_minicore_read",
            "status": "in_progress",
            "rawInput": { "path": "Cargo.toml" }
        }))
        .await
        .unwrap();
    projector
        .handle_update(&json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call_after_steer",
            "status": "completed",
            "rawOutput": "ok"
        }))
        .await
        .unwrap();
    projector
        .handle_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": { "text": "Post-steer summary." }
        }))
        .await
        .unwrap();
    projector
        .finish(
            Some(&AcpPromptResult {
                stop_reason: Some("end_turn".into()),
                usage: Some(AcpUsage {
                    input_tokens: Some(1_000),
                    output_tokens: Some(400),
                    thought_tokens: Some(100),
                    cached_read_tokens: Some(9_000),
                    cached_write_tokens: Some(0),
                    total_tokens: Some(10_400),
                }),
            }),
            false,
        )
        .await
        .unwrap();

    assert_eq!(
        sink.titles.lock().unwrap().as_slice(),
        ["Repository Overview"]
    );
    assert_eq!(
        sink.context_updates.lock().unwrap().as_slice(),
        [(12_345, Some(1_048_576))]
    );
    let items = sink.committed.lock().unwrap();
    // Wave 0 = pre-steer text only, Wave 1 = post-steer tool_call + ToolResult, Wave 2 = final text with usage & timing=None.
    assert_eq!(items.len(), 4);
    match &items[0] {
        HistoryItem::Assistant(a) => {
            assert_eq!(a.request_index, 0);
            assert_eq!(a.finish_reason, ModelFinishReason::Stop);
            assert_eq!(a.content.len(), 1);
            assert!(
                matches!(&a.content[0], AssistantPart::Text(t) if t.as_ref() == "Pre-steer full report.")
            );
        }
        other => panic!("expected pre-steer assistant, got {other:?}"),
    }
    match &items[1] {
        HistoryItem::Assistant(a) => {
            assert_eq!(a.request_index, 1);
            assert_eq!(a.finish_reason, ModelFinishReason::ToolCalls);
            assert!(
                a.content
                    .iter()
                    .all(|p| matches!(p, AssistantPart::ToolCall(_)))
            );
        }
        other => panic!("expected post-steer tool wave, got {other:?}"),
    }
    match &items[3] {
        HistoryItem::Assistant(a) => {
            assert_eq!(a.request_index, 2);
            assert!(a.timing.is_none(), "multi-wave ACP turns must omit timing");
            assert_eq!(a.usage.cache_read_tokens(), Some(9_000));
        }
        other => panic!("expected final assistant, got {other:?}"),
    }
}

#[tokio::test]
async fn projector_preserves_timing_on_single_wave_turn() {
    let sink = Arc::new(RecordingSink::default());
    let mut projector = AcpTurnProjector::new(
        LoopId::new().unwrap(),
        "agy/gemini-4-hydrogen".parse().unwrap(),
        ReasoningPreference::Low,
        Default::default(),
        Arc::clone(&sink) as Arc<dyn ExternalAgentTurnSink>,
    );
    projector
        .handle_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": { "text": "Direct answer." }
        }))
        .await
        .unwrap();
    projector
        .finish(
            Some(&AcpPromptResult {
                stop_reason: Some("end_turn".into()),
                usage: Some(AcpUsage {
                    input_tokens: Some(100),
                    output_tokens: Some(50),
                    thought_tokens: Some(0),
                    cached_read_tokens: Some(0),
                    cached_write_tokens: Some(0),
                    total_tokens: Some(150),
                }),
            }),
            false,
        )
        .await
        .unwrap();
    let items = sink.committed.lock().unwrap();
    assert_eq!(items.len(), 1);
    match &items[0] {
        HistoryItem::Assistant(a) => assert!(a.timing.is_some()),
        other => panic!("expected assistant, got {other:?}"),
    }
}

#[tokio::test]
async fn projector_omits_timing_when_steered_before_first_chunk() {
    let sink = Arc::new(RecordingSink::default());
    let mut projector = AcpTurnProjector::new(
        LoopId::new().unwrap(),
        "agy/gemini-4-hydrogen".parse().unwrap(),
        ReasoningPreference::Low,
        Default::default(),
        Arc::clone(&sink) as Arc<dyn ExternalAgentTurnSink>,
    );
    // Steer arrives while wave 0 is still empty.
    projector.mark_steered();
    projector.flush_open_wave_for_steer().await.unwrap();
    projector
        .handle_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": { "text": "Steered answer." }
        }))
        .await
        .unwrap();
    projector
        .finish(
            Some(&AcpPromptResult {
                stop_reason: Some("end_turn".into()),
                usage: Some(AcpUsage {
                    input_tokens: Some(100),
                    output_tokens: Some(50),
                    thought_tokens: Some(0),
                    cached_read_tokens: Some(0),
                    cached_write_tokens: Some(0),
                    total_tokens: Some(150),
                }),
            }),
            false,
        )
        .await
        .unwrap();
    let items = sink.committed.lock().unwrap();
    assert_eq!(items.len(), 1);
    match &items[0] {
        HistoryItem::Assistant(a) => {
            assert!(
                a.timing.is_none(),
                "steered ACP turns must omit timing even when steered before wave 0 chunks"
            );
        }
        other => panic!("expected assistant, got {other:?}"),
    }
}

#[tokio::test]
async fn projector_finish_seals_unsettled_observation_from_an_earlier_wave() {
    let sink = Arc::new(RecordingSink::default());
    let mut projector = AcpTurnProjector::new(
        LoopId::new().unwrap(),
        "agy/gemini-4-hydrogen".parse().unwrap(),
        ReasoningPreference::Low,
        Default::default(),
        Arc::clone(&sink) as Arc<dyn ExternalAgentTurnSink>,
    );
    projector
        .handle_update(&json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_dangling",
            "name": "call_mcp_tool",
            "status": "in_progress",
            "rawInput": {
                "ServerName": "minicore",
                "ToolName": "bash",
                "Arguments": { "command": "sleep 60" }
            }
        }))
        .await
        .unwrap();
    // Another parallel tool seals the first assistant wave while this call is
    // still running, then visible output opens a newer wave.
    projector
        .handle_update(&json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_done",
            "name": "read_file",
            "status": "completed",
            "rawInput": {"path": "README.md"},
            "rawOutput": "read completed"
        }))
        .await
        .unwrap();
    projector
        .handle_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": {"type": "text", "text": "Partial result"}
        }))
        .await
        .unwrap();
    projector
        .finish(
            Some(&AcpPromptResult {
                stop_reason: Some("end_turn".into()),
                usage: None,
            }),
            false,
        )
        .await
        .unwrap();
    let items = sink.committed.lock().unwrap();
    let result = items
        .iter()
        .find_map(|item| match item {
            HistoryItem::ToolResult(r) if r.call_id.as_str() == "po_0" => Some(r),
            _ => None,
        })
        .expect("synthesized tool result");
    assert_eq!(result.outcome, ToolResultOutcome::Failed);
    assert!(
        !result.output.content().as_str().trim().is_empty(),
        "synthesized tool failure must explain why it failed"
    );
}

#[tokio::test]
async fn permission_cancellation_wins_before_or_during_approval() {
    use crate::acp::BuiltinToolsPolicy;
    use crate::acp::permissions::build_permission_handler;
    use minicore_host_protocol::ApprovalMode;
    use tokio_util::sync::CancellationToken;

    for mode in [ApprovalMode::Auto, ApprovalMode::Ask] {
        let cancellation = CancellationToken::new();
        if mode == ApprovalMode::Auto {
            cancellation.cancel();
        }
        let sink = Arc::new(RecordingSink {
            cancel_on_approval: Some(cancellation.clone()),
            ..RecordingSink::default()
        });
        let handler = build_permission_handler(
            mode,
            BuiltinToolsPolicy::Allow,
            sink,
            cancellation,
            Default::default(),
        );
        let result = handler(json!({
            "toolCall": {"toolCallId": "call_approval", "name": "read_file"},
            "options": [
                {"optionId": "allow", "kind": "allow_once"},
                {"optionId": "reject", "kind": "reject_once"}
            ]
        }))
        .await;
        assert_eq!(result, json!({"outcome": {"outcome": "cancelled"}}));
    }
}

#[test]
fn unwrap_eager_mcp_tool_call_strips_synthetic_tool_summary() {
    let update = json!({
        "name": "mcp_minicore_agent",
        "title": "Run mcp_minicore_agent",
        "rawInput": {
            "action": "inspect",
            "target": { "kind": "team" },
            "toolSummary": "Inspect team status"
        }
    });
    let norm = normalize_for_display(&update);
    assert!(norm.is_minicore_mcp);
    assert_eq!(norm.tool_name, "agent");
    assert_eq!(
        norm.arguments,
        json!({ "action": "inspect", "target": { "kind": "team" } })
    );

    let title_only = json!({
        "title": "Run mcp_minicore_edit",
        "rawInput": {
            "path": "src/lib.rs",
            "old_text": "a",
            "new_text": "b",
            "toolSummary": "Edit lib.rs"
        }
    });
    let norm2 = normalize_for_display(&title_only);
    assert!(norm2.is_minicore_mcp);
    assert_eq!(norm2.tool_name, "edit");
    assert_eq!(
        norm2.arguments,
        json!({ "path": "src/lib.rs", "old_text": "a", "new_text": "b" })
    );
}

#[tokio::test]
async fn only_unambiguous_registered_routes_can_bypass_builtin_deny() {
    use crate::acp::BuiltinToolsPolicy;
    use crate::acp::permissions::build_permission_handler;
    use minicore_host_protocol::ApprovalMode;
    for mode in [ApprovalMode::Ask, ApprovalMode::Auto] {
        let handler = build_permission_handler(
            mode,
            BuiltinToolsPolicy::Deny,
            Arc::new(RecordingSink::default()),
            Default::default(),
            Arc::new(HashSet::from(["read".into()])),
        );
        for (call, id) in [
            (
                json!({"name":"call_mcp_tool","rawInput":{"ServerName":"minicore","ToolName":"read","Arguments":{}}}),
                "yes",
            ),
            (json!({"name":"minicore:read"}), "yes"),
            (json!({"name":"mcp_minicore_read"}), "yes"),
            (json!({"title":"Run mcp_minicore_read"}), "no"),
            (
                json!({"name":"mcp_minicore_read","rawInput":{"ServerName":"other"}}),
                "no",
            ),
            (json!({"name":"minicore:read","rawInput":[]}), "no"),
            (json!({"name":"minicore:unknown"}), "no"),
            (
                json!({"name":"call_mcp_tool","rawInput":{"ServerName":"minicore","ToolName":"read","Arguments":null}}),
                "no",
            ),
            (
                json!({"name":"call_mcp_tool","rawInput":{"ServerName":"minicore","serverName":"other","ToolName":"read"}}),
                "no",
            ),
            (
                json!({"name":"other","rawInput":{"ServerName":"minicore","ToolName":"read"}}),
                "no",
            ),
        ] {
            let mut request = json!({"toolCall":call,"options":[{"optionId":"yes","kind":"allow_once"},{"optionId":"no","kind":"reject_once"}]});
            assert_eq!(handler(request.clone()).await["outcome"]["optionId"], "no");
            request["toolCall"]["toolCallId"] = json!("remote");
            assert_eq!(handler(request.clone()).await["outcome"]["optionId"], id);
            request["options"]
                .as_array_mut()
                .unwrap()
                .push(json!({"optionId":"extra","kind":"allow_once"}));
            assert_eq!(handler(request).await["outcome"]["optionId"], "no");
        }
    }
}
