//! Projects ACP `session/update` notifications onto MiniCore's standard
//! `ExternalAgentTurnSink` observations and wave-segmented `HistoryItem` records.

use crate::ExternalAgentTurnSink;
use crate::acp::{
    mcp::{McpCallCorrelator, safe_tool_output},
    permissions::unwrap_acp_tool_call,
    protocol::AcpPromptResult,
    usage::acp_usage_to_runtime,
};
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
    sink: Arc<dyn ExternalAgentTurnSink>,
}

impl AcpTurnProjector {
    pub fn new(
        loop_id: LoopId,
        model: ModelRef,
        reasoning: ReasoningPreference,
        correlator: Arc<McpCallCorrelator>,
        sink: Arc<dyn ExternalAgentTurnSink>,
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
        self.commit_wave_assistant(ModelFinishReason::Stop, Usage::default(), None)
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
            "compaction_update"
                if update.get("status").and_then(Value::as_str) == Some("completed")
                    && update
                        .get("compactionId")
                        .and_then(Value::as_str)
                        .is_some_and(|id| !id.trim().is_empty()) =>
            {
                self.sink.report_external_compaction();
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
        // ACP reports cumulative turn token usage once at `session/prompt` completion,
        // so intermediate tool-call waves use empty (`None`) usage.
        if !self.wave.assistant_committed && self.wave.tool_ids.iter().any(|id| id == call_id) {
            self.had_tools_or_prior_waves = true;
            self.commit_wave_assistant(ModelFinishReason::ToolCalls, Usage::default(), None)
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
            .tools
            .iter()
            .filter(|(_, tool)| !tool.settled)
            .map(|(id, _)| id.clone())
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
            && let Ok(reasoning) = ReasoningContent::new(
                Some(std::mem::take(&mut self.wave.reasoning)),
                None,
                None,
                None,
            )
        {
            content.push(AssistantPart::Reasoning(reasoning));
        }
        if !self.wave.text.is_empty() {
            content.push(AssistantPart::Text(Arc::from(std::mem::take(
                &mut self.wave.text,
            ))));
        }
        let mut emitted_calls: u32 = 0;
        for id in &self.wave.tool_ids {
            if let Some(tracked) = self.tools.get_mut(id)
                && let (Ok(call_id), Ok(tool_name)) = (
                    id.parse::<ToolCallId>(),
                    tracked.tool_name.parse::<ToolName>(),
                )
                && let Ok(call) =
                    ToolCall::new(call_id, tool_name, tracked.arguments.take(), emitted_calls)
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
#[path = "projector_tests.rs"]
mod tests;
