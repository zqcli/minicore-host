use super::super::protocol::{Callback, Stream};
use super::{ContextUsage, ProcessExternalAgentRunner, rejected};
use crate::ExternalAgentTurnSink;
use minicore_host_protocol::{AgentSource, ApprovalRisk, ExternalSessionRef, Fault};
use minicore_host_runtime::{
    AssistantHistory, HistoryItem, LoopId, ToolCallId, ToolResultHistory,
    model::{AssistantPart, ModelFinishReason, ReasoningContent, ToolCall, Usage},
    tools::{ToolName, ToolOutput, ToolResultOutcome},
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct Wave {
    index: Option<u32>,
    text: String,
    reasoning: String,
    calls: Vec<ToolCall>,
}

struct Active {
    request_index: u32,
    id: ToolCallId,
    name: ToolName,
}

pub(super) struct Turn<'a> {
    runner: &'a ProcessExternalAgentRunner,
    sink: &'a dyn ExternalAgentTurnSink,
    loop_id: LoopId,
    wave: Wave,
    // Plugin IDs are correlation keys only. Never expose them as Host IDs.
    // Keep finished entries (None) to reject reuse throughout this Turn.
    calls: HashMap<String, Option<Active>>,
    pub(super) completed: bool,
}

pub(super) enum CallbackError {
    Invalid,
    Sink(Fault),
}
impl From<Fault> for CallbackError {
    fn from(fault: Fault) -> Self {
        Self::Sink(fault)
    }
}
use CallbackError::Invalid;

fn decode<T: DeserializeOwned>(raw: &str) -> Result<T, CallbackError> {
    serde_json::from_str(raw).map_err(|_| Invalid)
}

fn valid_id(id: &str) -> bool {
    !id.trim().is_empty() && !id.starts_with("hc_") && !id.contains('\0')
}

impl<'a> Turn<'a> {
    pub(super) fn new(
        runner: &'a ProcessExternalAgentRunner,
        sink: &'a dyn ExternalAgentTurnSink,
        loop_id: LoopId,
    ) -> Self {
        Self {
            runner,
            sink,
            loop_id,
            wave: Wave::default(),
            calls: HashMap::new(),
            completed: false,
        }
    }

    fn index(&mut self) -> u32 {
        *self
            .wave
            .index
            .get_or_insert_with(|| self.sink.begin_model_step(0))
    }

    fn steering(&self, steering: Option<String>) -> Value {
        match steering {
            None => json!({"steering":null}),
            Some(text) => json!({"steering":text,"team_snapshot":self.runner.team_snapshot()}),
        }
    }

    pub(super) async fn accept(
        &mut self,
        callback: &Callback,
        cancel: CancellationToken,
    ) -> Result<Value, CallbackError> {
        if cancel.is_cancelled() {
            return Err(Invalid);
        }
        let sink = self.sink;
        let raw = callback.params.get();
        let request = callback.id.is_some();
        match callback.method.as_str() {
            "turn.delta" => {
                #[derive(Deserialize)]
                struct Delta {
                    channel: String,
                    delta: String,
                }
                let Delta { channel, delta } = decode(raw)?;
                if delta.contains('\0') {
                    return Err(Invalid);
                }
                match channel.as_str() {
                    "text" => self.wave.text.push_str(&delta),
                    "reasoning" => self.wave.reasoning.push_str(&delta),
                    _ => return Err(Invalid),
                }
                sink.emit_model_delta(self.index().into(), &channel, &delta);
            }
            "turn.remote_session" if request => {
                #[derive(Deserialize)]
                struct Remote {
                    remote_session_id: String,
                }
                let remote: Remote = decode(raw)?;
                if remote.remote_session_id.trim().is_empty()
                    || remote.remote_session_id.contains('\0')
                {
                    return Err(Invalid);
                }
                sink.record_external_session(ExternalSessionRef {
                    external_agent: AgentSource::External(self.runner.ctx.key.driver_id.clone()),
                    session_id: remote.remote_session_id,
                    resume_domain: Some(self.runner.resume_domain.clone().ok_or(Invalid)?),
                })
                .await?;
            }
            "turn.observed_tool_start" => {
                #[derive(Deserialize)]
                struct Start {
                    call_id: String,
                    name: ToolName,
                    arguments: Value,
                }
                let start: Start = decode(raw)?;
                if !valid_id(&start.call_id) || self.calls.contains_key(&start.call_id) {
                    return Err(Invalid);
                }
                let id: ToolCallId = format!("po_{}", self.calls.len())
                    .parse()
                    .map_err(|_| Invalid)?;
                let call = ToolCall::new(
                    id.clone(),
                    start.name.clone(),
                    start.arguments,
                    self.wave.calls.len().try_into().map_err(|_| Invalid)?,
                )
                .map_err(|_| Invalid)?;
                let request_index = self.index();
                sink.start_tool_call(
                    request_index.into(),
                    id.as_str(),
                    start.name.as_str(),
                    call.arguments().clone(),
                );
                self.wave.calls.push(call);
                self.calls.insert(
                    start.call_id,
                    Some(Active {
                        request_index,
                        id,
                        name: start.name,
                    }),
                );
            }
            "turn.observed_tool_output" => {
                #[derive(Deserialize)]
                struct Output {
                    call_id: String,
                    stream: Stream,
                    chunk: String,
                }
                let output: Output = decode(raw)?;
                let Some(Some(active)) = self.calls.get(&output.call_id) else {
                    return Err(Invalid);
                };
                let stream = match output.stream {
                    Stream::Stdout => "stdout",
                    Stream::Stderr => "stderr",
                };
                sink.emit_tool_output(active.id.as_str(), stream, &output.chunk);
            }
            "turn.observed_tool_finish" => {
                #[derive(Deserialize)]
                struct Finish {
                    call_id: String,
                    outcome: ToolResultOutcome,
                    output: String,
                }
                let finish: Finish = decode(raw)?;
                let Some(Some(active)) = self.calls.get(&finish.call_id) else {
                    return Err(Invalid);
                };
                let output = ToolOutput::new(finish.output).map_err(|_| Invalid)?;
                // Only close the owning wave. Older calls may finish while a
                // newer wave is still streaming, in any order.
                if self.wave.index == Some(active.request_index) {
                    self.flush(Usage::default()).await?;
                }
                self.finish(&finish.call_id, finish.outcome, output).await?;
            }
            "turn.request_approval" if request && self.runner.approval => {
                #[derive(Deserialize)]
                struct Approval {
                    call_id: String,
                    tool_name: ToolName,
                    prompt: String,
                    risk: ApprovalRisk,
                }
                let a: Approval = decode(raw)?;
                if !valid_id(&a.call_id) || a.prompt.trim().is_empty() {
                    return Err(Invalid);
                }
                let approved = sink
                    .request_approval(&a.call_id, a.tool_name.as_str(), a.prompt, a.risk, cancel)
                    .await?;
                return Ok(json!({"approved":approved}));
            }
            "turn.execute_host_tool" if request => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Execute {
                    #[serde(rename = "callback_token")]
                    _token: String,
                    name: String,
                    arguments: Value,
                }
                let call: Execute = decode(raw)?;
                self.flush(Usage::default()).await?;
                if cancel.is_cancelled() {
                    return Err(Invalid);
                }
                let result = sink
                    .execute_host_tool(&call.name, call.arguments, cancel)
                    .await?;
                return Ok(json!({"outcome":result.outcome,"output":result.output.content()}));
            }
            "turn.context_usage" => {
                let usage: ContextUsage = decode(raw)?;
                sink.report_context_usage(usage.used_tokens, usage.window_tokens);
            }
            "turn.title" => {
                #[derive(Deserialize)]
                struct Title {
                    title: String,
                }
                sink.report_external_title(decode::<Title>(raw)?.title);
            }
            "turn.external_compaction" => sink.report_external_compaction(),
            "turn.wave_finish" => {
                #[derive(Deserialize)]
                struct Finish {
                    #[serde(default)]
                    usage: Usage,
                }
                let finish: Finish = decode(raw)?;
                self.index();
                self.flush(finish.usage).await?;
            }
            "turn.claim_steering" | "turn.try_complete" if request => {
                let claim = callback.method == "turn.claim_steering";
                let active = self.calls.values().any(Option::is_some);
                if !claim && active {
                    return Ok(json!({"completed":false}));
                }
                self.flush(Usage::default()).await?;
                if claim {
                    let steering = if active || cancel.is_cancelled() {
                        None
                    } else {
                        sink.claim_steering()
                    };
                    return Ok(self.steering(steering));
                }
                // A cancelled callback may drain a commit, never a terminal claim.
                let steering = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(Invalid),
                    result = sink.try_complete_turn() => result?,
                };
                self.completed = steering.is_none();
                let mut result = self.steering(steering);
                result["completed"] = json!(self.completed);
                return Ok(result);
            }
            _ => return Err(Invalid),
        }
        Ok(json!({}))
    }

    async fn flush(&mut self, usage: Usage) -> Result<(), Fault> {
        let Some(request_index) = self.wave.index else {
            return Ok(());
        };
        let wave = std::mem::take(&mut self.wave);
        let mut content = Vec::new();
        if !wave.reasoning.is_empty() {
            let reasoning = ReasoningContent::new(Some(wave.reasoning), None, None, None)
                .map_err(|_| rejected())?;
            content.push(AssistantPart::Reasoning(reasoning));
        }
        if !wave.text.is_empty() || (content.is_empty() && wave.calls.is_empty()) {
            content.push(AssistantPart::Text(Arc::from(wave.text)));
        }
        let finish_reason = if wave.calls.is_empty() {
            ModelFinishReason::Stop
        } else {
            content.extend(wave.calls.into_iter().map(AssistantPart::ToolCall));
            ModelFinishReason::ToolCalls
        };
        self.sink
            .commit_history_items(vec![HistoryItem::Assistant(AssistantHistory {
                loop_id: self.loop_id,
                request_index,
                model: self.runner.ctx.descriptor.model_ref.clone(),
                reasoning: crate::runtime_resources::reasoning(self.runner.ctx.reasoning),
                content,
                provider_replay: None,
                finish_reason,
                usage,
                timing: None,
            })])
            .await
    }

    async fn finish(
        &mut self,
        key: &str,
        outcome: ToolResultOutcome,
        output: ToolOutput,
    ) -> Result<(), Fault> {
        let slot = self.calls.get_mut(key).ok_or_else(rejected)?;
        let active = slot.as_ref().ok_or_else(rejected)?;
        self.sink
            .commit_history_items(vec![HistoryItem::ToolResult(ToolResultHistory {
                loop_id: self.loop_id,
                request_index: active.request_index,
                call_id: active.id.clone(),
                tool_name: active.name.clone(),
                outcome,
                output,
            })])
            .await?;
        *slot = None;
        Ok(())
    }

    pub(super) async fn close_tools(&mut self, cancelled: bool) -> Result<(), Fault> {
        if !self.wave.calls.is_empty() {
            self.flush(Usage::default()).await?;
        }
        let outcome = if cancelled {
            ToolResultOutcome::Cancelled
        } else {
            ToolResultOutcome::Failed
        };
        let pending: Vec<_> = self
            .calls
            .iter()
            .filter(|(_, call)| call.is_some())
            .map(|(key, _)| key.clone())
            .collect();
        for key in pending {
            let output = ToolOutput::new("external tool interrupted").map_err(|_| rejected())?;
            self.finish(&key, outcome, output).await?;
        }
        Ok(())
    }
}
