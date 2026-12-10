//! Projects ACP `session/update` notifications onto MiniCore's standard
//! `HarnessTurnSink` observations and wave-segmented `HistoryItem` records.

use crate::{
    mcp::{MINICORE_MCP_SERVER_NAME, McpCallCorrelator, safe_tool_output},
    protocol::{AcpPromptResult, AcpUsage},
};
use minicore_host_core::HarnessTurnSink;
use minicore_host_protocol::Fault;
use minicore_host_runtime::{
    AssistantHistory, HistoryItem, LoopId, ToolCallId, ToolResultHistory,
    model::{
        AssistantPart, ModelFinishReason, ModelRef, ModelTiming, ReasoningContent,
        ReasoningPreference, ToolCall, Usage,
    },
    tools::{ToolName, ToolResultOutcome},
};
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc, time::Instant};

/// Normalized tool identity extracted from an ACP `tool_call` / `tool_call_update`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NormalizedToolCall {
    pub tool_name: String,
    pub arguments: Value,
    pub is_minicore_mcp: bool,
}

/// Unwraps AGY's MCP tool call wrappers (`call_mcp_tool` with
/// `ServerName == "minicore"` or direct `mcp_minicore_<tool>`) into MiniCore's
/// canonical tool name and argument object.
pub fn unwrap_acp_tool_call(update: &Value) -> NormalizedToolCall {
    let raw_name = update
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let title = update
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let raw_input = update
        .get("rawInput")
        .or_else(|| update.get("args"))
        .cloned()
        .unwrap_or(Value::Null);

    // Case 1: AGY `call_mcp_tool` proxy payload (`ServerName: "minicore"`, `ToolName`, `Arguments`),
    // regardless of whether ACP populated `name: "call_mcp_tool"` or a formatted `title`.
    if let Some(obj) = raw_input.as_object() {
        let server = obj
            .get("ServerName")
            .or_else(|| obj.get("serverName"))
            .or_else(|| obj.get("server_name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let tool = obj
            .get("ToolName")
            .or_else(|| obj.get("toolName"))
            .or_else(|| obj.get("tool_name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if server == MINICORE_MCP_SERVER_NAME && !tool.is_empty() {
            let args = obj
                .get("Arguments")
                .or_else(|| obj.get("arguments"))
                .cloned()
                .filter(Value::is_object)
                .unwrap_or_else(|| json!({}));
            return NormalizedToolCall {
                tool_name: sanitize_tool_name(tool),
                arguments: args,
                is_minicore_mcp: true,
            };
        }
    }

    // Case 2: Direct MCP tool declaration (`mcp_minicore_<tool>`, `minicore:<tool>`,
    // or `Run mcp_minicore_<tool>`).
    let mcp_prefix = format!("mcp_{MINICORE_MCP_SERVER_NAME}_");
    let colon_prefix = format!("{MINICORE_MCP_SERVER_NAME}:");
    if let Some(stripped) = raw_name
        .strip_prefix(&mcp_prefix)
        .or_else(|| raw_name.strip_prefix(&colon_prefix))
        && !stripped.is_empty()
    {
        return NormalizedToolCall {
            tool_name: sanitize_tool_name(stripped),
            arguments: normalize_arguments(raw_input),
            is_minicore_mcp: true,
        };
    }
    let title_prefix = format!("Run {mcp_prefix}");
    if let Some(rest) = title
        .strip_prefix(&title_prefix)
        .or_else(|| title.strip_prefix(&colon_prefix))
    {
        let stripped = rest.trim_end_matches('?').trim();
        if !stripped.is_empty() {
            return NormalizedToolCall {
                tool_name: sanitize_tool_name(stripped),
                arguments: normalize_arguments(raw_input),
                is_minicore_mcp: true,
            };
        }
    }

    // Case 3: Native AGY tool (fallback when `builtin_tools == allow` or proxy error).
    let fallback_name = if !raw_name.is_empty() {
        raw_name
    } else if !title.is_empty() {
        title
    } else {
        "acp_tool"
    };
    NormalizedToolCall {
        tool_name: sanitize_tool_name(fallback_name),
        arguments: normalize_arguments(raw_input),
        is_minicore_mcp: false,
    }
}

/// Checks whether an ACP `session/request_permission` payload targets MiniCore's MCP server.
pub fn is_minicore_mcp_permission(request: &Value) -> bool {
    let Some(tool_call) = request.get("toolCall") else {
        return false;
    };
    unwrap_acp_tool_call(tool_call).is_minicore_mcp
}

fn normalize_arguments(value: Value) -> Value {
    match value {
        Value::Object(mut map) => {
            // AGY injects a synthetic `toolSummary` field into eager MCP tool
            // calls and strips it before forwarding to `tools/call`. Remove it
            // here so argument correlation and tool cards match native payloads.
            map.remove("toolSummary");
            Value::Object(map)
        }
        Value::Null => json!({}),
        other => json!({ "input": other }),
    }
}

fn sanitize_tool_name(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(64));
    for ch in raw.chars() {
        if out.len() >= 64 {
            break;
        }
        if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-') {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        "acp_tool".to_owned()
    } else {
        out
    }
}

struct TrackedTool {
    request_index: u32,
    tool_name: String,
    arguments: Value,
    is_minicore_mcp: bool,
    emitted_output_len: usize,
    settled: bool,
}

struct Wave {
    request_index: u32,
    started: bool,
    text: String,
    reasoning: String,
    tool_ids: Vec<String>,
    assistant_committed: bool,
}

impl Wave {
    fn new(request_index: u32) -> Self {
        Self {
            request_index,
            started: false,
            text: String::new(),
            reasoning: String::new(),
            tool_ids: Vec::new(),
            assistant_committed: false,
        }
    }

    fn has_content(&self) -> bool {
        !self.text.is_empty() || !self.reasoning.is_empty() || !self.tool_ids.is_empty()
    }
}

/// Stateful wave-based projector for one ACP `session/prompt` Turn.
pub struct AcpTurnProjector {
    loop_id: LoopId,
    model: ModelRef,
    reasoning: ReasoningPreference,
    started_at: Instant,
    first_token_ms: Option<u64>,
    had_tools_or_prior_waves: bool,
    wave: Wave,
    tools: HashMap<String, TrackedTool>,
    correlator: Arc<McpCallCorrelator>,
    sink: Arc<dyn HarnessTurnSink>,
}

impl AcpTurnProjector {
    pub fn new(
        loop_id: LoopId,
        model: ModelRef,
        reasoning: ReasoningPreference,
        correlator: Arc<McpCallCorrelator>,
        sink: Arc<dyn HarnessTurnSink>,
    ) -> Self {
        Self {
            loop_id,
            model,
            reasoning,
            started_at: Instant::now(),
            first_token_ms: None,
            had_tools_or_prior_waves: false,
            wave: Wave::new(0),
            tools: HashMap::new(),
            correlator,
            sink,
        }
    }

    /// Whether any projected tool call in this Turn is still unsettled.
    pub fn has_unsettled_tools(&self) -> bool {
        self.tools.values().any(|t| !t.settled)
    }

    /// Marks this Turn as having received a mid-Turn steer prompt so `finish()`
    /// omits synthetic multi-prompt `ModelTiming` even when steering arrived
    /// before the first streamed chunk of wave 0.
    pub fn mark_steered(&mut self) {
        self.had_tools_or_prior_waves = true;
    }

    /// Commits any open, non-empty assistant wave ahead of binding a mid-Turn
    /// steer input so pre-steer text/reasoning stays strictly ahead of the steer
    /// record and is never merged with post-steer tool calls.
    pub async fn flush_open_wave_for_steer(&mut self) -> Result<(), Fault> {
        self.had_tools_or_prior_waves = true;
        if self.wave.assistant_committed || !self.wave.has_content() || self.has_unsettled_tools() {
            return Ok(());
        }
        self.commit_wave_assistant(ModelFinishReason::Stop, zero_intermediate_usage(), None)
            .await
    }

    fn ensure_open_wave(&mut self) {
        if self.wave.assistant_committed {
            self.wave = Wave::new(self.wave.request_index.saturating_add(1));
        }
        if !self.wave.started {
            self.wave.started = true;
            self.sink
                .begin_model_step(u64::from(self.wave.request_index));
        }
    }

    /// Processes a single ACP `session/update` payload.
    pub async fn handle_update(&mut self, update: &Value) -> Result<(), Fault> {
        let kind = update
            .get("sessionUpdate")
            .and_then(Value::as_str)
            .unwrap_or("");
        match kind {
            "agent_thought_chunk" => {
                if let Some(delta) = extract_chunk_text(update)
                    && !delta.is_empty()
                {
                    self.record_first_token();
                    self.ensure_open_wave();
                    self.wave.reasoning.push_str(delta);
                    self.sink.emit_model_delta(
                        u64::from(self.wave.request_index),
                        "reasoning",
                        delta,
                    );
                }
            }
            "agent_message_chunk" => {
                if let Some(delta) = extract_chunk_text(update)
                    && !delta.is_empty()
                {
                    self.record_first_token();
                    self.ensure_open_wave();
                    self.wave.text.push_str(delta);
                    self.sink
                        .emit_model_delta(u64::from(self.wave.request_index), "text", delta);
                }
            }
            "tool_call" | "tool_call_update" => {
                self.handle_tool_update(update).await?;
            }
            "usage_update" => {
                if let Some(used) = update.get("used").and_then(Value::as_u64) {
                    let size = update
                        .get("size")
                        .and_then(Value::as_u64)
                        .filter(|&s| s > 0);
                    self.sink.report_context_usage(used, size);
                }
            }
            "session_info_update" => {
                if let Some(title) = update
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    self.sink.report_external_title(title.to_owned());
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn handle_tool_update(&mut self, update: &Value) -> Result<(), Fault> {
        let Some(call_id) = update
            .get("toolCallId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            return Ok(());
        };
        let status = update
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("in_progress");

        if !self.tools.contains_key(call_id) {
            self.had_tools_or_prior_waves = true;
            self.ensure_open_wave();
            let normalized = unwrap_acp_tool_call(update);
            let request_index = self.wave.request_index;
            // Register `ToolRecord` in `SessionController` BEFORE waking any
            // waiting MCP `tools/call` so `ToolOutputBinding::tool_output_sink`
            // is guaranteed to find the active tool record immediately.
            self.sink.start_tool_call(
                u64::from(request_index),
                call_id,
                &normalized.tool_name,
                normalized.arguments.clone(),
            );
            if normalized.is_minicore_mcp {
                self.correlator.register_acp_call(
                    call_id.to_owned(),
                    normalized.tool_name.clone(),
                    normalized.arguments.clone(),
                );
            }
            self.wave.tool_ids.push(call_id.to_owned());
            self.tools.insert(
                call_id.to_owned(),
                TrackedTool {
                    request_index,
                    tool_name: normalized.tool_name,
                    arguments: normalized.arguments,
                    is_minicore_mcp: normalized.is_minicore_mcp,
                    emitted_output_len: 0,
                    settled: false,
                },
            );
        }

        // Stream incremental progress/output for non-MCP AGY tools (MCP tools stream
        // natively through `ToolOutputBinding` directly from MiniCore's execution).
        if let Some(tracked) = self.tools.get_mut(call_id)
            && !tracked.settled
            && !tracked.is_minicore_mcp
            && matches!(status, "in_progress" | "pending")
            && let Some(text) = extract_tool_output_text(update)
            && text.len() > tracked.emitted_output_len
            && text.is_char_boundary(tracked.emitted_output_len)
        {
            let delta = &text[tracked.emitted_output_len..];
            tracked.emitted_output_len = text.len();
            if !delta.is_empty() {
                self.sink.emit_tool_output(call_id, "stdout", delta);
            }
        }

        if matches!(status, "completed" | "failed" | "cancelled") {
            self.settle_tool(call_id, status, update).await?;
        }
        Ok(())
    }

    async fn settle_tool(
        &mut self,
        call_id: &str,
        status: &str,
        update: &Value,
    ) -> Result<(), Fault> {
        if self.tools.get(call_id).is_none_or(|t| t.settled) {
            return Ok(());
        }

        // Strict invariant: commit the wave's Assistant record (containing ToolCall)
        // BEFORE committing any ToolResult referencing that call_id.
        // ACP reports cumulative turn token usage once on `session/prompt`, so
        // intermediate tool-call waves carry explicit zeros rather than `None`
        // (preventing `ReportedSum` from marking the turn's usage incomplete).
        if !self.wave.assistant_committed && self.wave.tool_ids.iter().any(|id| id == call_id) {
            self.had_tools_or_prior_waves = true;
            self.commit_wave_assistant(
                ModelFinishReason::ToolCalls,
                zero_intermediate_usage(),
                None,
            )
            .await?;
        }

        let Some(tracked) = self.tools.get_mut(call_id) else {
            return Ok(());
        };
        tracked.settled = true;
        let request_index = tracked.request_index;
        let fallback_name = tracked.tool_name.clone();

        let (tool_name_str, outcome, output) =
            if let Some(native) = self.correlator.take_native_result(call_id) {
                (native.tool_name, native.outcome, native.output)
            } else {
                // Cancel any still-running correlated MCP execution immediately
                // (e.g. when AGY timed out the MCP call on its client side).
                self.correlator.cancel_call(call_id);
                let outcome = match status {
                    "completed" => ToolResultOutcome::Success,
                    "cancelled" => ToolResultOutcome::Cancelled,
                    _ => ToolResultOutcome::Failed,
                };
                let text = extract_tool_output_text(update).unwrap_or_default();
                (fallback_name, outcome, safe_tool_output(&text))
            };

        let runtime_call_id = call_id
            .parse::<ToolCallId>()
            .unwrap_or_else(|_| "acp_call".parse().expect("valid fallback tool call id"));
        let runtime_tool_name = tool_name_str
            .parse::<ToolName>()
            .unwrap_or_else(|_| "acp_tool".parse().expect("valid fallback tool name"));

        let item = HistoryItem::ToolResult(ToolResultHistory {
            loop_id: self.loop_id,
            request_index,
            call_id: runtime_call_id,
            tool_name: runtime_tool_name,
            outcome,
            output,
        });
        self.sink.commit_history_items(vec![item]).await
    }

    /// Seals any dangling tool calls and commits the final `Assistant` record
    /// carrying the Turn's ACP `usage` and wall-clock `ModelTiming`.
    pub async fn finish(
        &mut self,
        result: Option<&AcpPromptResult>,
        cancelled: bool,
    ) -> Result<(), Fault> {
        // Single-wave ACP turns report authentic single-response decode timing.
        // Multi-tool or steered ACP turns include tool execution / subagent wait
        // wall-clock across many internal waves while reporting aggregate usage,
        // so omitting `ModelTiming` avoids fabricating misleading tok/s rates.
        let timing = (!self.had_tools_or_prior_waves).then(|| ModelTiming {
            first_token_ms: self.first_token_ms,
            duration_ms: u64::try_from(self.started_at.elapsed().as_millis()).ok(),
        });
        let usage = result
            .and_then(|r| r.usage.as_ref())
            .map(acp_usage_to_runtime)
            .unwrap_or_default();
        let finish_reason = if cancelled {
            ModelFinishReason::Unknown
        } else {
            match result.and_then(|r| r.stop_reason.as_deref()) {
                Some("end_turn") => ModelFinishReason::Stop,
                Some("max_tokens") => ModelFinishReason::Length,
                Some("refusal") => ModelFinishReason::Refused,
                _ => ModelFinishReason::Stop,
            }
        };

        // Close any still-unsettled tool calls cleanly so history stays valid.
        let unsettled: Vec<String> = self
            .wave
            .tool_ids
            .iter()
            .filter(|id| self.tools.get(*id).is_some_and(|t| !t.settled))
            .cloned()
            .collect();
        if !unsettled.is_empty() {
            let (synth_status, synth_message) = if cancelled {
                ("cancelled", "Tool call was cancelled before completion")
            } else {
                (
                    "failed",
                    "Tool call did not settle before the Antigravity turn ended",
                )
            };
            let synth_update = json!({ "rawOutput": synth_message });
            for call_id in unsettled {
                self.settle_tool(&call_id, synth_status, &synth_update)
                    .await?;
            }
        }

        let has_usage = result.and_then(|r| r.usage.as_ref()).is_some();
        if !self.wave.assistant_committed {
            if self.wave.has_content() || has_usage {
                if !self.wave.started {
                    self.wave.started = true;
                    self.sink
                        .begin_model_step(u64::from(self.wave.request_index));
                }
                self.commit_wave_assistant(finish_reason, usage, timing)
                    .await?;
            }
        } else if has_usage {
            // Previous wave already committed as ToolCalls; emit a terminal
            // usage-bearing Assistant step so token metrics are recorded once.
            self.wave = Wave::new(self.wave.request_index.saturating_add(1));
            self.wave.started = true;
            self.sink
                .begin_model_step(u64::from(self.wave.request_index));
            self.commit_wave_assistant(finish_reason, usage, timing)
                .await?;
        }
        Ok(())
    }

    async fn commit_wave_assistant(
        &mut self,
        finish_reason: ModelFinishReason,
        usage: Usage,
        timing: Option<ModelTiming>,
    ) -> Result<(), Fault> {
        self.wave.assistant_committed = true;
        let mut content = Vec::new();
        if !self.wave.reasoning.is_empty()
            && let Ok(reasoning) =
                ReasoningContent::new(Some(self.wave.reasoning.clone()), None, None, None)
        {
            content.push(AssistantPart::Reasoning(reasoning));
        }
        if !self.wave.text.is_empty() {
            content.push(AssistantPart::Text(Arc::from(self.wave.text.as_str())));
        }
        let mut emitted_calls: u32 = 0;
        for id in &self.wave.tool_ids {
            if let Some(tracked) = self.tools.get(id)
                && let (Ok(call_id), Ok(tool_name)) = (
                    id.parse::<ToolCallId>(),
                    tracked.tool_name.parse::<ToolName>(),
                )
                && let Ok(call) =
                    ToolCall::new(call_id, tool_name, tracked.arguments.clone(), emitted_calls)
            {
                emitted_calls = emitted_calls.saturating_add(1);
                content.push(AssistantPart::ToolCall(call));
            }
        }
        // `ModelResponse` validation requires at least one content part when
        // `provider_replay` is `None`. When AGY completes a turn with usage but
        // no trailing visible tokens (e.g., immediately after a tool wave), an
        // empty text part preserves valid history and durable token metrics.
        if content.is_empty() {
            content.push(AssistantPart::Text(Arc::from("")));
        }

        let item = HistoryItem::Assistant(AssistantHistory {
            loop_id: self.loop_id,
            request_index: self.wave.request_index,
            model: self.model.clone(),
            reasoning: self.reasoning,
            content,
            provider_replay: None,
            finish_reason,
            usage,
            timing,
        });
        self.sink.commit_history_items(vec![item]).await
    }

    fn record_first_token(&mut self) {
        if self.first_token_ms.is_none() {
            self.first_token_ms = u64::try_from(self.started_at.elapsed().as_millis()).ok();
        }
    }
}

fn zero_intermediate_usage() -> Usage {
    Usage::from_optional(Some(0), Some(0), Some(0))
        .with_cache_read_tokens(Some(0))
        .with_cache_write_tokens(Some(0))
        .with_provider_total_tokens(Some(0))
        .with_provider_token_parts(Some(0), Some(0))
}

/// Converts AGY ACP usage counters into MiniCore's `Usage` without double-counting
/// reasoning tokens (`outputTokens` in AGY includes `thoughtTokens`) or cached reads.
pub fn acp_usage_to_runtime(usage: &AcpUsage) -> Usage {
    let raw_input = usage.input_tokens;
    let cache_read = usage.cached_read_tokens;
    let cache_write = usage.cached_write_tokens;
    let thought = usage.thought_tokens;
    let gross_output = usage.output_tokens;
    let visible_output = match (gross_output, thought) {
        (Some(out), Some(t)) => Some(out.saturating_sub(t)),
        (Some(out), None) => Some(out),
        _ => None,
    };

    // Determine whether `inputTokens` already includes `cachedReadTokens` by
    // comparing against `totalTokens` (when reported).
    let (uncached_input, gross_prompt) = match (raw_input, cache_read, cache_write) {
        (Some(inp), cr, cw) => {
            let cr_v = cr.unwrap_or(0);
            let cw_v = cw.unwrap_or(0);
            let out_v = gross_output.unwrap_or(0);
            let input_is_gross = match usage.total_tokens {
                Some(tot) if cr_v > 0 || cw_v > 0 => {
                    inp.saturating_add(out_v) == tot && inp >= cr_v.saturating_add(cw_v)
                }
                _ => false,
            };
            if input_is_gross {
                (
                    Some(inp.saturating_sub(cr_v).saturating_sub(cw_v)),
                    Some(inp),
                )
            } else {
                (
                    Some(inp),
                    Some(inp.saturating_add(cr_v).saturating_add(cw_v)),
                )
            }
        }
        (None, _, _) => (None, None),
    };

    Usage::from_optional(uncached_input, visible_output, thought)
        .with_cache_read_tokens(cache_read)
        .with_cache_write_tokens(cache_write)
        .with_provider_total_tokens(usage.total_tokens)
        .with_provider_token_parts(gross_prompt, gross_output)
}

fn extract_chunk_text(update: &Value) -> Option<&str> {
    update
        .pointer("/content/text")
        .and_then(Value::as_str)
        .or_else(|| update.get("text").and_then(Value::as_str))
}

fn extract_tool_output_text(update: &Value) -> Option<String> {
    if let Some(raw) = update.get("rawOutput") {
        if let Some(s) = raw.as_str() {
            if !s.is_empty() {
                return Some(s.to_owned());
            }
        } else if !raw.is_null() {
            return Some(raw.to_string());
        }
    }
    let content = update.get("content")?.as_array()?;
    let mut parts = Vec::new();
    for entry in content {
        if let Some(text) = entry
            .pointer("/content/text")
            .and_then(Value::as_str)
            .or_else(|| entry.get("text").and_then(Value::as_str))
        {
            parts.push(text.to_owned());
        } else if entry.get("type").and_then(Value::as_str) == Some("diff") {
            let path = entry
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("(file)");
            parts.push(format!("[diff: {path}]"));
        }
    }
    (!parts.is_empty()).then(|| parts.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let norm = unwrap_acp_tool_call(&update);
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
    }

    impl HarnessTurnSink for RecordingSink {
        fn begin_model_step(&self, _response_index: u64) {}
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
        fn emit_tool_progress(&self, _call_id: &str, _message: Option<String>) {}
        fn commit_history_items<'a>(
            &'a self,
            items: Vec<HistoryItem>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Fault>> + Send + 'a>>
        {
            self.committed.lock().unwrap().extend(items);
            Box::pin(async { Ok(()) })
        }
        fn request_approval<'a>(
            &'a self,
            _call_id: &'a str,
            _tool_name: &'a str,
            _prompt: String,
            _risk: minicore_host_core::ApprovalRiskData,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Fault>> + Send + 'a>>
        {
            Box::pin(async { Ok(true) })
        }
        fn record_external_session(&self, _reference: minicore_host_protocol::ExternalSessionRef) {}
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
    async fn projector_reports_zero_context_usage() {
        let sink = Arc::new(RecordingSink::default());
        let mut projector = AcpTurnProjector::new(
            LoopId::new().unwrap(),
            "agy/gemini-4-hydrogen".parse().unwrap(),
            ReasoningPreference::High,
            Arc::new(McpCallCorrelator::new()),
            Arc::clone(&sink) as Arc<dyn HarnessTurnSink>,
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
            Arc::new(McpCallCorrelator::new()),
            Arc::clone(&sink) as Arc<dyn HarnessTurnSink>,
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
            Arc::new(McpCallCorrelator::new()),
            Arc::clone(&sink) as Arc<dyn HarnessTurnSink>,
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
            Arc::new(McpCallCorrelator::new()),
            Arc::clone(&sink) as Arc<dyn HarnessTurnSink>,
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
    async fn projector_finish_synthesizes_non_empty_error_and_cancels_unsettled_mcp_call() {
        let sink = Arc::new(RecordingSink::default());
        let correlator = Arc::new(McpCallCorrelator::new());
        let call_token = tokio_util::sync::CancellationToken::new();
        let mut projector = AcpTurnProjector::new(
            LoopId::new().unwrap(),
            "agy/gemini-4-hydrogen".parse().unwrap(),
            ReasoningPreference::Low,
            Arc::clone(&correlator),
            Arc::clone(&sink) as Arc<dyn HarnessTurnSink>,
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
        correlator.register_active_call("call_dangling".into(), call_token.clone());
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
        assert!(
            call_token.is_cancelled(),
            "settling dangling MCP tool call must cancel its active execution token"
        );
        let items = sink.committed.lock().unwrap();
        let result = items
            .iter()
            .find_map(|item| match item {
                HistoryItem::ToolResult(r) => Some(r),
                _ => None,
            })
            .expect("synthesized tool result");
        assert_eq!(result.outcome, ToolResultOutcome::Failed);
        assert!(
            !result.output.content().as_str().trim().is_empty(),
            "synthesized tool failure must explain why it failed"
        );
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
        let norm = unwrap_acp_tool_call(&update);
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
        let norm2 = unwrap_acp_tool_call(&title_only);
        assert!(norm2.is_minicore_mcp);
        assert_eq!(norm2.tool_name, "edit");
        assert_eq!(
            norm2.arguments,
            json!({ "path": "src/lib.rs", "old_text": "a", "new_text": "b" })
        );
    }
}
