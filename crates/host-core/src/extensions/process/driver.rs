//! A process may report facts and request Host execution, never submit history or IDs.
use super::{
    protocol::{Callback, InitializeResult},
    transport::{Failure, ProcessTransport, fault},
};
use crate::{
    ExternalAgentCompactionRequest, ExternalAgentCompactionResult, ExternalAgentRunner,
    ExternalAgentTurnRequest,
    extensions::{
        ExternalAgentCapabilities, ExternalAgentDriver, ExternalConfigChangeEffect,
        ExternalDriverResolveRequest, ExternalSessionKey, invalid,
    },
};
use futures_util::future::BoxFuture;
use minicore_host_protocol::{
    AgentSource, CompactionOutcome, ExtensionHealthState, ExtensionId, ExternalAgentConfig,
    ExternalAgentId, ExternalCompaction, ExternalSessionRef, Fault, FaultKind,
};
use minicore_host_runtime::{
    AssistantHistory, HistoryItem, ToolResultHistory,
    model::{
        AssistantPart, ModelCredentialSource, ModelDescriptor, ModelFinishReason, ModelUsageSource,
        ReasoningContent, ToolCall, Usage,
    },
    tools::{ToolName, ToolOutput, ToolResultOutcome},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc};
use tokio_util::sync::CancellationToken;

pub(super) struct ProcessExternalAgentDriver {
    id: ExternalAgentId,
    capabilities: ExternalAgentCapabilities,
    transport: Arc<ProcessTransport>,
}

impl ProcessExternalAgentDriver {
    pub(super) fn new(
        id: &ExtensionId,
        transport: Arc<ProcessTransport>,
        decl: &InitializeResult,
    ) -> Result<Self, Fault> {
        Ok(Self {
            id: id
                .as_str()
                .parse()
                .map_err(|_| invalid("invalid process driver ID"))?,
            capabilities: ExternalAgentCapabilities {
                system_prompt_append: decl.system_prompt_append,
                compaction: decl.compaction,
            },
            transport,
        })
    }
}

fn source(provider: String) -> ModelUsageSource {
    ModelUsageSource {
        provider,
        credential: ModelCredentialSource::External,
    }
}

impl ExternalAgentDriver for ProcessExternalAgentDriver {
    fn id(&self) -> &ExternalAgentId {
        &self.id
    }
    fn capabilities(&self) -> ExternalAgentCapabilities {
        self.capabilities
    }
    fn normalize_config(
        &self,
        raw: Option<&ExternalAgentConfig>,
    ) -> Result<Option<ExternalAgentConfig>, Fault> {
        // ExternalAgentConfig already enforces OrderedJsonObject at construction.
        Ok(raw.cloned())
    }
    fn classify_config_change(
        &self,
        old: Option<&ExternalAgentConfig>,
        new: Option<&ExternalAgentConfig>,
    ) -> ExternalConfigChangeEffect {
        if old == new {
            ExternalConfigChangeEffect::PreserveRemote
        } else {
            ExternalConfigChangeEffect::InvalidateRemote
        }
    }
    fn resolve_turn(
        &self,
        req: ExternalDriverResolveRequest,
    ) -> BoxFuture<'_, Result<Arc<dyn ExternalAgentRunner>, Fault>> {
        Box::pin(async move {
            if req.key.driver_id != self.id
                || self.transport.health().state != ExtensionHealthState::Ready
            {
                return Err(fault("process driver unavailable"));
            }
            Ok(Arc::new(ProcessExternalAgentRunner {
                transport: self.transport.clone(),
                capabilities: self.capabilities,
                usage: source(req.provider.clone()),
                ctx: req,
            }) as Arc<dyn ExternalAgentRunner>)
        })
    }
    fn compact_session(
        &self,
        req: ExternalAgentCompactionRequest,
        cwd: PathBuf,
        provider: String,
        provider_model: String,
    ) -> BoxFuture<'_, Result<ExternalAgentCompactionResult, Fault>> {
        Box::pin(async move {
            if !self.capabilities.compaction {
                return Err(Fault::new(
                    FaultKind::SessionCompactionFailed,
                    "process driver does not support compaction",
                ));
            }
            let params = json!({"session_id":req.session_id,"remote_session_id":req.external_session.session_id,
                "workspace":cwd.to_str().ok_or_else(rejected)?,"model":provider_model,"external_agent":req.config.external_agent});
            let compaction: ExternalCompaction = tokio::select! {
                biased;
                _ = req.cancellation.cancelled() => return Err(fault("process compaction cancelled")),
                r = self.transport.request("driver.session.compact", &params, None, self.transport.call_timeout) => r.map_err(fault)?,
            };
            compaction
                .validate()
                .map_err(|_| fault("invalid process compaction confirmation"))?;
            Ok(ExternalAgentCompactionResult {
                outcome: CompactionOutcome::ExternalCompacted { compaction },
                context: None,
                usage: None,
                usage_source: Some(source(provider)),
            })
        })
    }
    fn close_session(&self, key: &ExternalSessionKey) {
        self.transport.close_session(&key.session_id);
    }
    fn shutdown(&self) -> BoxFuture<'_, Result<(), Fault>> {
        // ProcessExtensionInstance is the sole process lifecycle owner.
        Box::pin(async { Ok(()) })
    }
}

struct ProcessExternalAgentRunner {
    transport: Arc<ProcessTransport>,
    capabilities: ExternalAgentCapabilities,
    ctx: ExternalDriverResolveRequest,
    usage: ModelUsageSource,
}

impl ExternalAgentRunner for ProcessExternalAgentRunner {
    fn capabilities(&self) -> ExternalAgentCapabilities {
        self.capabilities
    }
    fn descriptor(&self) -> &ModelDescriptor {
        &self.ctx.descriptor
    }
    fn usage_source(&self) -> Option<&ModelUsageSource> {
        Some(&self.usage)
    }
    fn run_turn(
        self: Arc<Self>,
        request: ExternalAgentTurnRequest,
    ) -> BoxFuture<'static, Result<(), Fault>> {
        Box::pin(async move { self.run(request).await })
    }
}

fn rejected() -> Fault {
    Fault::new(
        FaultKind::TurnModelRequestFailed,
        "invalid or interrupted process Turn",
    )
}

impl ProcessExternalAgentRunner {
    async fn run(&self, req: ExternalAgentTurnRequest) -> Result<(), Fault> {
        if req.session_id != self.ctx.key.session_id {
            return Err(rejected());
        }
        let mut route = self.transport.turn_route()?;
        let append = self.capabilities.system_prompt_append;
        let params = json!({
            "callback_token":route.token, "session_id":req.session_id, "turn_id":req.turn_id,
            "model":self.ctx.provider_model, "reasoning":self.ctx.reasoning,
            "workspace":self.ctx.workspace_cwd.to_str().ok_or_else(rejected)?, "external_agent":self.ctx.external_agent,
            "input_messages":[{"role":"user","content":req.prompt_text}],
            "resume_remote_session_id":req.resume_session_id,
            "host_tool_specs":(self.ctx.mcp_specs_builder)(!append),
            "system_prompt_append":append.then(|| (self.ctx.system_prompt_append_builder)()),
        });
        let mut start = Box::pin(self.transport.request::<_, Value>(
            "driver.turn.start",
            &params,
            None,
            self.ctx.model_timeout,
        ));
        let mut turn = Turn {
            runner: self,
            req: &req,
            wave: Wave::default(),
            observations: 0,
            completed: false,
        };
        loop {
            let callback = tokio::select! {
                biased;
                _ = req.cancellation.cancelled() => return Err(rejected()),
                r = &mut start => { r.map_err(fault)?; return Err(rejected()); },
                c = route.rx.recv() => c.ok_or_else(rejected)?,
            };
            let cancel = req.cancellation.child_token();
            let result = {
                // Revoke the route before draining the single admitted callback.
                // Never resume a pending terminal claim after the peer exits.
                let drain = callback.method != "turn.try_complete";
                let work = turn.accept(&callback, cancel.clone());
                tokio::pin!(work);
                tokio::select! {
                    biased;
                    _ = req.cancellation.cancelled() => {
                        drop(route);
                        drop(start);
                        if drain { work.await?; }
                        return Err(rejected());
                    }
                    r = &mut start => {
                        drop(route);
                        cancel.cancel();
                        if drain { work.await?; }
                        r.map_err(fault)?;
                        return Err(rejected());
                    }
                    result = &mut work => result,
                }
            };
            let result = match result {
                Ok(value) => value,
                Err(error) => {
                    if let Some(id) = &callback.id
                        && let Err(reason) = self.transport.reply(id, None)
                    {
                        tracing::warn!(%reason, "failed to reject process driver callback");
                    }
                    return Err(error);
                }
            };
            if turn.completed {
                drop(route);
                // claim_terminal cancels the Turn token even on success. Keep the
                // RPC alive for its terminal response, without restoring callbacks.
                let id = callback.id.as_ref().ok_or_else(rejected)?;
                let handshake = async {
                    self.transport.reply(id, Some(result))?;
                    tokio::time::timeout(self.transport.call_timeout, start)
                        .await
                        .map_err(|_| Failure::Timeout)?
                };
                if let Err(reason) = handshake.await {
                    tracing::warn!(%reason, turn_id = %req.turn_id,
                        "driver.turn.start handshake failed after Host claimed Completed");
                }
                return Ok(());
            }
            if let Some(id) = &callback.id {
                self.transport.reply(id, Some(result)).map_err(fault)?;
            }
        }
    }
}

#[derive(Default)]
struct Wave {
    index: Option<u32>,
    text: String,
    reasoning: String,
}
struct Turn<'a> {
    runner: &'a ProcessExternalAgentRunner,
    req: &'a ExternalAgentTurnRequest,
    wave: Wave,
    observations: u64,
    completed: bool,
}

#[derive(Deserialize)]
struct Observation {
    name: ToolName,
    arguments: Value,
    outcome: ToolResultOutcome,
    output: String,
}

impl Turn<'_> {
    fn index(&mut self) -> u32 {
        *self
            .wave
            .index
            .get_or_insert_with(|| self.req.sink.begin_model_step(0))
    }
    async fn accept(
        &mut self,
        callback: &Callback,
        cancel: CancellationToken,
    ) -> Result<Value, Fault> {
        if cancel.is_cancelled() {
            return Err(rejected());
        }
        let sink = &self.req.sink;
        let raw = callback.params.get();
        match callback.method.as_str() {
            "turn.delta" => {
                #[derive(Deserialize)]
                struct Delta {
                    channel: String,
                    delta: String,
                }
                let Delta { channel, delta } = serde_json::from_str(raw).map_err(|_| rejected())?;
                if delta.contains('\0') {
                    return Err(rejected());
                }
                match channel.as_str() {
                    "text" => self.wave.text.push_str(&delta),
                    "reasoning" => self.wave.reasoning.push_str(&delta),
                    _ => return Err(rejected()),
                }
                sink.emit_model_delta(self.index().into(), &channel, &delta);
            }
            "turn.remote_session" if callback.id.is_some() => {
                #[derive(Deserialize)]
                struct Remote {
                    remote_session_id: String,
                }
                let remote: Remote = serde_json::from_str(raw).map_err(|_| rejected())?;
                if remote.remote_session_id.trim().is_empty()
                    || remote.remote_session_id.contains('\0')
                {
                    return Err(rejected());
                }
                sink.record_external_session(ExternalSessionRef {
                    external_agent: AgentSource::External(self.runner.ctx.key.driver_id.clone()),
                    session_id: remote.remote_session_id,
                })
                .await?;
            }
            "turn.observed_tool" => {
                let observation = serde_json::from_str(raw).map_err(|_| rejected())?;
                self.flush(Usage::default(), Some(observation)).await?;
            }
            "turn.execute_host_tool" if callback.id.is_some() => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Execute {
                    #[serde(rename = "callback_token")]
                    _token: String,
                    name: String,
                    arguments: Value,
                }
                let call: Execute = serde_json::from_str(raw).map_err(|_| rejected())?;
                if self.wave.index.is_some() {
                    self.flush(Usage::default(), None).await?;
                    if cancel.is_cancelled() {
                        return Err(rejected());
                    }
                }
                let result = sink
                    .execute_host_tool(&call.name, call.arguments, cancel)
                    .await?;
                return Ok(json!({"outcome":result.outcome,"output":result.output.content()}));
            }
            "turn.wave_finish" => {
                #[derive(Deserialize)]
                struct Finish {
                    #[serde(default)]
                    usage: Usage,
                }
                let finish: Finish = serde_json::from_str(raw).map_err(|_| rejected())?;
                self.flush(finish.usage, None).await?;
            }
            "turn.try_complete" if callback.id.is_some() && self.wave.index.is_none() => {
                let steering = sink.try_complete_turn().await?;
                self.completed = steering.is_none();
                return Ok(json!({"completed":self.completed,"steering":steering}));
            }
            _ => return Err(rejected()),
        }
        Ok(json!({}))
    }

    async fn flush(&mut self, usage: Usage, observed: Option<Observation>) -> Result<(), Fault> {
        let request_index = self.index();
        let wave = std::mem::take(&mut self.wave);
        let loop_id = self.req.loop_id;
        let mut content = Vec::new();
        if !wave.reasoning.is_empty() {
            let reasoning = ReasoningContent::new(Some(wave.reasoning), None, None, None)
                .map_err(|_| rejected())?;
            content.push(AssistantPart::Reasoning(reasoning));
        }
        if !wave.text.is_empty() || (content.is_empty() && observed.is_none()) {
            content.push(AssistantPart::Text(Arc::from(wave.text)));
        }
        let mut history = Vec::new();
        let mut finish_reason = ModelFinishReason::Stop;
        if let Some(obs) = observed {
            let id = format!("po_{}", self.observations);
            self.observations += 1;
            let call_id = id
                .parse::<minicore_host_runtime::ToolCallId>()
                .map_err(|_| rejected())?;
            let call = ToolCall::new(call_id.clone(), obs.name.clone(), obs.arguments, 0)
                .map_err(|_| rejected())?;
            let output = ToolOutput::new(obs.output).map_err(|_| rejected())?;
            self.req.sink.start_tool_call(
                request_index.into(),
                &id,
                obs.name.as_str(),
                call.arguments().clone(),
            );
            content.push(AssistantPart::ToolCall(call));
            finish_reason = ModelFinishReason::ToolCalls;
            history.push(HistoryItem::ToolResult(ToolResultHistory {
                loop_id,
                request_index,
                call_id,
                tool_name: obs.name,
                outcome: obs.outcome,
                output,
            }));
        }
        history.insert(
            0,
            HistoryItem::Assistant(AssistantHistory {
                loop_id,
                request_index,
                model: self.runner.ctx.descriptor.model_ref.clone(),
                reasoning: crate::runtime_resources::reasoning(self.runner.ctx.reasoning),
                content,
                provider_replay: None,
                finish_reason,
                usage,
                timing: None,
            }),
        );
        self.req.sink.commit_history_items(history).await
    }
}
