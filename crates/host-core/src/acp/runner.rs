//! Antigravity (`agy acp`) `HarnessRunner` turn execution and steer loop.

use crate::acp::{
    mcp::{ActiveTurnMcpSlot, McpCallCorrelator},
    permissions::build_permission_handler,
    profile::{resolve_agy_launch, sync_minicore_bridge_plugin},
    projector::AcpTurnProjector,
    protocol::{AcpClient, AcpConfigOption, AcpPromptResult},
    session_pool::{
        AgySessionManager, LiveAgySession, apply_model_and_reasoning_strict,
        build_launch_fingerprint,
    },
};
use crate::{HarnessRunner, HarnessTurnRequest, HarnessTurnSink};
use minicore_host_protocol::{
    AgentSource, ApprovalMode, ExternalSessionRef, Fault, FaultKind, HarnessConfig,
    ReasoningPreference,
};
use minicore_host_runtime::{
    model::{ModelDescriptor, ModelUsageSource, ReasoningPreference as RuntimeReasoning},
    tools::{ToolOutputEmitter, ToolSet, ToolSpec},
};
use serde_json::Value;
use std::{
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc;

/// Static per-Turn configuration handed from `host-resources` to `AgyHarnessRunner`.
pub struct AgyHarnessConfig {
    pub descriptor: ModelDescriptor,
    pub provider_model: String,
    pub reasoning: ReasoningPreference,
    pub approval: ApprovalMode,
    pub harness: Option<HarnessConfig>,
    pub workspace_cwd: PathBuf,
    /// Builds `systemPrompt.append` lazily once the Turn capability is active so
    /// live `available_agents` and delegation snapshots reflect current Host state.
    pub system_prompt_append_builder: Arc<dyn Fn() -> String + Send + Sync>,
    /// Renders the latest `<current-team>` block once subagents exist in scope.
    pub team_snapshot_provider: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>>,
    pub usage_source: ModelUsageSource,
    pub tools: ToolSet,
    /// Builds MCP tool declarations once the Turn capability is active. The `bool`
    /// argument requests appending the fallback agent-directory note onto the MCP
    /// `agent` description when the harness does not advertise `systemPrompt.append`.
    pub mcp_specs_builder: Arc<dyn Fn(bool) -> Vec<ToolSpec> + Send + Sync>,
    pub tool_timeout: Duration,
    pub model_timeout: Duration,
}

/// Executes a single MiniCore public Turn via Antigravity ACP (`agy acp`).
pub struct AgyHarnessRunner {
    manager: AgySessionManager,
    config: AgyHarnessConfig,
    tools: Mutex<ToolSet>,
}

impl AgyHarnessRunner {
    pub fn new(manager: AgySessionManager, config: AgyHarnessConfig) -> Self {
        let tools = Mutex::new(config.tools.clone());
        Self {
            manager,
            config,
            tools,
        }
    }

    async fn run_turn_inner(&self, mut request: HarnessTurnRequest) -> Result<(), Fault> {
        let launch = resolve_agy_launch(self.config.harness.as_ref())?;
        if launch.uses_bridge_plugin {
            let gemini_dir = launch.gemini_dir.clone();
            tokio::task::spawn_blocking(move || sync_minicore_bridge_plugin(&gemini_dir))
                .await
                .map_err(|err| {
                    Fault::new(
                        FaultKind::SessionInternalUnexpected,
                        format!("bridge plugin task panicked: {err}"),
                    )
                })??;
        }

        let slot = self.manager.session_slot(&request.session_id);
        let mut live_guard = slot.lock().await;

        let system_prompt_append = (self.config.system_prompt_append_builder)();
        let mcp_tool_specs = (self.config.mcp_specs_builder)(false);
        let launch_fingerprint = build_launch_fingerprint(
            &launch,
            &self.config.workspace_cwd,
            &system_prompt_append,
            &mcp_tool_specs,
        );

        let needs_spawn = live_guard.as_ref().is_none_or(|live| {
            !live.client.is_alive() || live.launch_fingerprint != launch_fingerprint
        });
        if needs_spawn {
            let previous_acp_session_id = if let Some(old) = live_guard.take() {
                let prev_id = old.acp_session_id.clone();
                old.client.session_close(&old.acp_session_id).await;
                old.client.shutdown().await;
                Some(prev_id)
            } else {
                None
            };
            let effective_resume_id = previous_acp_session_id
                .as_deref()
                .or(request.resume_session_id.as_deref());
            let opened = self
                .manager
                .open_session(
                    &launch,
                    &self.config.workspace_cwd,
                    launch_fingerprint,
                    effective_resume_id,
                    &system_prompt_append,
                    &mcp_tool_specs,
                    self.config.mcp_specs_builder.as_ref(),
                )
                .await?;
            request.sink.record_external_session(ExternalSessionRef {
                harness: AgentSource::Agy,
                session_id: opened.acp_session_id.clone(),
            });
            *live_guard = Some(opened);
        }

        let live = live_guard.as_mut().expect("live AGY session initialized");
        let active_specs = if live.supports_system_prompt_append {
            mcp_tool_specs
        } else {
            (self.config.mcp_specs_builder)(true)
        };
        live.tenant.update_specs(active_specs);

        // Enforce requested model and reasoning strictly (zero fallback!).
        apply_model_and_reasoning_strict(
            &live.client,
            &live.acp_session_id,
            &mut live.config_options,
            &self.config.provider_model,
            self.config.reasoning,
        )
        .await?;

        let correlator = Arc::new(McpCallCorrelator::new());
        let bound_tools = self.tools.lock().expect("tools mutex poisoned").clone();
        let team_tail_appender: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>> =
            self.config.team_snapshot_provider.as_ref().map(|provider| {
                let provider = Arc::clone(provider);
                let last_sent = Arc::clone(&live.last_team_snapshot);
                Arc::new(move || {
                    let current = provider()?;
                    let mut guard = last_sent.lock().expect("last_team_snapshot mutex poisoned");
                    if guard.as_deref() == Some(current.as_str()) {
                        return None;
                    }
                    *guard = Some(current.clone());
                    Some(current)
                }) as Arc<dyn Fn() -> Option<String> + Send + Sync>
            });
        let emitter_sink = Arc::clone(&request.sink);
        let output_emitter: ToolOutputEmitter = Arc::new(move |call_id, channel, text| {
            emitter_sink.emit_tool_output(call_id.as_str(), channel, text);
            true
        });
        live.tenant.install_turn(ActiveTurnMcpSlot {
            tools: bound_tools,
            tool_timeout: self.config.tool_timeout,
            cancellation: request.cancellation.clone(),
            correlator: Arc::clone(&correlator),
            output_emitter: Some(output_emitter),
            team_tail_appender: team_tail_appender.clone(),
        });

        let _turn_guard = live.tenant.clear_turn_guard();

        let (update_tx, mut update_rx) = mpsc::unbounded_channel();
        let perm_handler = build_permission_handler(
            self.config.approval,
            launch.builtin_tools,
            Arc::clone(&request.sink),
        );
        live.client
            .attach_session(live.acp_session_id.clone(), update_tx, perm_handler);

        let mut projector = AcpTurnProjector::new(
            request.loop_id,
            self.config.descriptor.model_ref.clone(),
            map_reasoning(self.config.reasoning),
            Arc::clone(&correlator),
            Arc::clone(&request.sink),
        );

        let (prompt_done_tx, mut prompt_done_rx) = mpsc::unbounded_channel();
        let mut in_flight_prompts: usize = 0;
        let mut prompt_seq = 0_u64;
        let mut cancel_sent = false;
        let mut updates_open = true;
        let mut steer_open = true;
        let mut pending_steer_signal = false;
        let mut best_result: Option<(u64, AcpPromptResult)> = None;
        let mut usage_seq = 0;
        let mut last_error: Option<Fault> = None;
        let timeout = self.config.model_timeout;

        let turn_outcome: Result<AcpPromptResult, Fault> = async {
            // Write `session/prompt` sequentially on stdin before spawning its
            // response waiter so server processing order matches `prompt_seq`.
            spawn_prompt_waiter(
                &live.client,
                &live.acp_session_id,
                &request.prompt_text,
                team_tail_appender.as_deref(),
                timeout,
                &mut in_flight_prompts,
                &mut prompt_seq,
                &prompt_done_tx,
            )
            .await?;

            let prompt_outcome = loop {
                tokio::select! {
                    biased;
                    maybe_update = update_rx.recv(), if updates_open => {
                        let Some(update) = maybe_update else {
                            updates_open = false;
                            continue;
                        };
                        apply_config_update(&update, &mut live.config_options);
                        projector.handle_update(&update).await?;
                        if pending_steer_signal && !cancel_sent && !projector.has_unsettled_tools() {
                            let _ = drain_updates_and_flush_steer(
                                live,
                                &mut update_rx,
                                &mut projector,
                                request.sink.as_ref(),
                                team_tail_appender.as_deref(),
                                timeout,
                                &mut in_flight_prompts,
                                &mut prompt_seq,
                                &prompt_done_tx,
                                cancel_sent,
                            )
                            .await?;
                            if !projector.has_unsettled_tools() {
                                pending_steer_signal = false;
                            }
                        }
                    }
                    maybe_steer = request.steer_rx.recv(), if steer_open && !cancel_sent => {
                        let Some(()) = maybe_steer else {
                            steer_open = false;
                            continue;
                        };
                        let dispatched = drain_updates_and_flush_steer(
                            live,
                            &mut update_rx,
                            &mut projector,
                            request.sink.as_ref(),
                            team_tail_appender.as_deref(),
                            timeout,
                            &mut in_flight_prompts,
                            &mut prompt_seq,
                            &prompt_done_tx,
                            cancel_sent,
                        )
                        .await?;
                        if !dispatched && projector.has_unsettled_tools() {
                            pending_steer_signal = true;
                        }
                    }
                    maybe_done = prompt_done_rx.recv() => {
                        let Some((seq, res)) = maybe_done else {
                            break Err(Fault::new(
                                FaultKind::TurnModelRequestFailed,
                                "Antigravity prompt task terminated unexpectedly",
                            ));
                        };
                        in_flight_prompts = in_flight_prompts.saturating_sub(1);
                        match res {
                            Ok(r) => select_prompt_result(&mut best_result, &mut usage_seq, seq, r),
                            Err(err) => {
                                if !live.client.is_alive() {
                                    break Err(err);
                                }
                                last_error = Some(err);
                            }
                        }
                        if in_flight_prompts > 0 {
                            continue;
                        }
                        if last_error.is_none()
                            && best_result.is_some()
                            && drain_updates_and_flush_steer(
                                live,
                                &mut update_rx,
                                &mut projector,
                                request.sink.as_ref(),
                                team_tail_appender.as_deref(),
                                timeout,
                                &mut in_flight_prompts,
                                &mut prompt_seq,
                                &prompt_done_tx,
                                cancel_sent,
                            )
                            .await?
                        {
                            continue;
                        }
                        break finish_prompt_result(best_result, last_error, cancel_sent);
                    }
                    _ = request.cancellation.cancelled(), if !cancel_sent => {
                        cancel_sent = true;
                        live.client.session_cancel(&live.acp_session_id).await;
                    }
                }
            };

            // Drain any trailing notifications queued before `session/prompt` settled.
            while let Ok(update) = update_rx.try_recv() {
                projector.handle_update(&update).await?;
            }
            prompt_outcome
        }
        .await;

        live.client.detach_session(&live.acp_session_id);
        let client_alive = live.client.is_alive();
        drop(_turn_guard);

        match turn_outcome {
            Ok(result) => {
                let cancelled = cancel_sent || result.stop_reason.as_deref() == Some("cancelled");
                projector.finish(Some(&result), cancelled).await?;
                if !client_alive {
                    live_guard.take();
                }
                if cancelled {
                    return Err(Fault::new(
                        FaultKind::TurnModelRequestFailed,
                        "Antigravity turn was cancelled",
                    ));
                }
                Ok(())
            }
            Err(err) => {
                let _ = projector.finish(None, cancel_sent).await;
                // Shut down and drop the ACP client whenever a turn fails or times
                // out so still-running server prompts cannot leak updates into the
                // next turn; the next turn respawns and resumes cleanly.
                if let Some(old) = live_guard.take() {
                    old.client.shutdown().await;
                }
                Err(err)
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn drain_updates_and_flush_steer(
    live: &mut LiveAgySession,
    update_rx: &mut mpsc::UnboundedReceiver<Value>,
    projector: &mut AcpTurnProjector,
    sink: &dyn HarnessTurnSink,
    team_tail_appender: Option<&(dyn Fn() -> Option<String> + Send + Sync)>,
    timeout: Duration,
    in_flight_prompts: &mut usize,
    prompt_seq: &mut u64,
    prompt_done_tx: &mpsc::UnboundedSender<(u64, Result<AcpPromptResult, Fault>)>,
    cancel_sent: bool,
) -> Result<bool, Fault> {
    while let Ok(trailing) = update_rx.try_recv() {
        apply_config_update(&trailing, &mut live.config_options);
        projector.handle_update(&trailing).await?;
    }
    if cancel_sent || projector.has_unsettled_tools() || !sink.has_pending_steering() {
        return Ok(false);
    }
    projector.mark_steered();
    projector.flush_open_wave_for_steer().await?;
    let mut dispatched = false;
    while let Some(steer_text) = sink.claim_steering() {
        spawn_prompt_waiter(
            &live.client,
            &live.acp_session_id,
            &steer_text,
            team_tail_appender,
            timeout,
            in_flight_prompts,
            prompt_seq,
            prompt_done_tx,
        )
        .await?;
        dispatched = true;
    }
    Ok(dispatched)
}

#[allow(clippy::too_many_arguments)]
async fn spawn_prompt_waiter(
    client: &AcpClient,
    session_id: &str,
    prompt_text: &str,
    team_tail_appender: Option<&(dyn Fn() -> Option<String> + Send + Sync)>,
    timeout: Duration,
    in_flight: &mut usize,
    prompt_seq: &mut u64,
    prompt_done_tx: &mpsc::UnboundedSender<(u64, Result<AcpPromptResult, Fault>)>,
) -> Result<(), Fault> {
    let effective_prompt = match team_tail_appender.and_then(|f| f()) {
        Some(block) if prompt_text.is_empty() => block,
        Some(block) => format!("{prompt_text}\n\n{block}"),
        None => prompt_text.to_owned(),
    };
    let pending = client
        .start_session_prompt(session_id, &effective_prompt)
        .await?;
    *prompt_seq += 1;
    *in_flight += 1;
    let seq = *prompt_seq;
    let tx = prompt_done_tx.clone();
    tokio::spawn(async move {
        let res = pending.wait(Some(timeout)).await;
        let _ = tx.send((seq, res));
    });
    Ok(())
}

fn select_prompt_result(
    best_result: &mut Option<(u64, AcpPromptResult)>,
    usage_seq: &mut u64,
    seq: u64,
    result: AcpPromptResult,
) {
    // The latest prompt sets the stop reason, even if its response omits usage.
    let (best_seq, best) = best_result.get_or_insert_default();
    if seq > *best_seq {
        *best_seq = seq;
        best.stop_reason = result.stop_reason;
    }
    if let Some(usage) = result.usage
        && seq > *usage_seq
    {
        *usage_seq = seq;
        best.usage = Some(usage);
    }
}

fn finish_prompt_result(
    best_result: Option<(u64, AcpPromptResult)>,
    last_error: Option<Fault>,
    cancel_sent: bool,
) -> Result<AcpPromptResult, Fault> {
    match (cancel_sent, best_result, last_error) {
        (false, _, Some(err)) | (_, None, Some(err)) => Err(err),
        (_, Some((_, result)), _) => Ok(result),
        (_, None, None) => Err(Fault::new(
            FaultKind::TurnModelRequestFailed,
            "Antigravity prompt ended without a result",
        )),
    }
}

fn apply_config_update(update: &Value, target: &mut Vec<AcpConfigOption>) {
    if let Some(opts) = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .filter(|s| *s == "config_option_update")
        .and_then(|_| update.get("configOptions"))
        .and_then(|v| serde_json::from_value::<Vec<AcpConfigOption>>(v.clone()).ok())
    {
        *target = opts;
    }
}

fn map_reasoning(pref: ReasoningPreference) -> RuntimeReasoning {
    match pref {
        ReasoningPreference::Auto => RuntimeReasoning::Auto,
        ReasoningPreference::Disabled => RuntimeReasoning::Disabled,
        ReasoningPreference::Low => RuntimeReasoning::Low,
        ReasoningPreference::Medium => RuntimeReasoning::Medium,
        ReasoningPreference::High => RuntimeReasoning::High,
        ReasoningPreference::XHigh => RuntimeReasoning::XHigh,
        ReasoningPreference::Max => RuntimeReasoning::Max,
        ReasoningPreference::Ultra => RuntimeReasoning::Ultra,
    }
}

impl HarnessRunner for AgyHarnessRunner {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.config.descriptor
    }

    fn usage_source(&self) -> Option<&ModelUsageSource> {
        Some(&self.config.usage_source)
    }

    fn run_turn(
        self: Arc<Self>,
        request: HarnessTurnRequest,
    ) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send>> {
        Box::pin(async move { self.run_turn_inner(request).await })
    }
}

#[cfg(test)]
#[path = "runner_tests.rs"]
mod tests;
