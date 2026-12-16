//! Antigravity (`agy acp`) `ExternalAgentRunner` turn execution and steer loop.

use crate::acp::{
    mcp::ActiveTurnMcpSlot,
    permissions::build_permission_handler,
    profile::prepare_agy_launch,
    projector::AcpTurnProjector,
    protocol::{AcpClient, AcpConfigOption, AcpPromptResult},
    session_pool::{
        AgySessionManager, LiveAgySession, apply_model_and_reasoning_strict,
        build_launch_fingerprint,
    },
};
use crate::{ExternalAgentRunner, ExternalAgentTurnRequest};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use minicore_host_protocol::{
    AgentSource, ApprovalMode, ExternalAgentConfig, ExternalSessionRef, Fault, FaultKind,
    ReasoningPreference,
};
use minicore_host_runtime::{
    model::{ModelDescriptor, ModelUsageSource, ReasoningPreference as RuntimeReasoning},
    tools::ToolSpec,
};
use serde_json::Value;
use std::{future::Future, path::PathBuf, pin::Pin, sync::Arc, time::Duration};
use tokio::sync::mpsc;

/// Static per-Turn configuration handed from `host-resources` to `AgyExternalAgentRunner`.
pub struct AgyExternalAgentConfig {
    pub descriptor: ModelDescriptor,
    pub provider_model: String,
    pub reasoning: ReasoningPreference,
    pub approval: ApprovalMode,
    pub external_agent: Option<ExternalAgentConfig>,
    pub workspace_cwd: PathBuf,
    /// Builds `systemPrompt.append` lazily once the Turn capability is active so
    /// live `available_agents` and delegation snapshots reflect current Host state.
    pub system_prompt_append_builder: Arc<dyn Fn() -> String + Send + Sync>,
    /// Renders the latest `<current-team>` block once subagents exist in scope.
    pub team_snapshot_provider: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>>,
    pub usage_source: ModelUsageSource,
    /// Builds MCP tool declarations once the Turn capability is active. The `bool`
    /// argument requests appending the fallback agent-directory note onto the MCP
    /// `agent` description when the external agent does not advertise `systemPrompt.append`.
    pub mcp_specs_builder: Arc<dyn Fn(bool) -> Vec<ToolSpec> + Send + Sync>,
    pub model_timeout: Duration,
}

/// Executes a single MiniCore public Turn via Antigravity ACP (`agy acp`).
pub struct AgyExternalAgentRunner {
    manager: AgySessionManager,
    config: AgyExternalAgentConfig,
}

impl AgyExternalAgentRunner {
    pub fn new(manager: AgySessionManager, config: AgyExternalAgentConfig) -> Self {
        Self { manager, config }
    }

    async fn run_turn_inner(&self, mut request: ExternalAgentTurnRequest) -> Result<(), Fault> {
        let launch = prepare_agy_launch(self.config.external_agent.as_ref()).await?;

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
            !live.client.is_alive()
                || request.resume_session_id.as_ref() != Some(&live.acp_session_id)
                || live.launch_fingerprint != launch_fingerprint
        });
        if needs_spawn {
            if let Some(old) = live_guard.take() {
                old.client.session_close(&old.acp_session_id).await;
                old.client.shutdown().await;
            }
            let opened = self
                .manager
                .open_session(
                    &launch,
                    &self.config.workspace_cwd,
                    launch_fingerprint,
                    request.resume_session_id.as_deref(),
                    &system_prompt_append,
                    &mcp_tool_specs,
                    self.config.mcp_specs_builder.as_ref(),
                )
                .await?;
            *live_guard = Some(opened);
        }

        let live = live_guard.as_mut().expect("live AGY session initialized");
        // A dropped driver (including unwind) cannot leave a reusable session.
        struct Dirty(Option<AcpClient>);
        impl Drop for Dirty {
            fn drop(&mut self) {
                if let Some(client) = &self.0 {
                    client.force_close();
                }
            }
        }
        let mut dirty = Dirty(Some(live.client.clone()));
        request
            .sink
            .record_external_session(ExternalSessionRef {
                external_agent: AgentSource::Agy,
                session_id: live.acp_session_id.clone(),
            })
            .await?;
        let active_specs = if live.supports_system_prompt_append {
            mcp_tool_specs
        } else {
            (self.config.mcp_specs_builder)(true)
        };
        let registered: Arc<std::collections::HashSet<String>> = Arc::new(
            active_specs
                .iter()
                .map(|s| s.name().as_str().to_owned())
                .collect(),
        );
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
        let turn_guard = live.tenant.install_turn(ActiveTurnMcpSlot {
            sink: Arc::clone(&request.sink),
            cancellation: request.cancellation.clone(),
            team_tail_appender: team_tail_appender.clone(),
        })?;

        let (update_tx, mut update_rx) = mpsc::unbounded_channel();
        let perm_handler = build_permission_handler(
            self.config.approval,
            launch.builtin_tools,
            Arc::clone(&request.sink),
            request.cancellation.clone(),
            registered.clone(),
        );
        live.client
            .attach_session(live.acp_session_id.clone(), update_tx, perm_handler);

        let mut projector = AcpTurnProjector::new(
            request.loop_id,
            self.config.descriptor.model_ref.clone(),
            map_reasoning(self.config.reasoning),
            registered,
            Arc::clone(&request.sink),
        );

        let mut prompts = Prompts::default();
        let mut best_result = None;
        let mut usage_seq = 0;
        let timeout = self.config.model_timeout;
        let team = team_tail_appender.as_deref();
        let result: Result<(), Fault> = async {
            prompts
                .send(live, &request.prompt_text, team, timeout)
                .await?;
            loop {
                tokio::select! {
                    biased;
                    _ = request.cancellation.cancelled() => {
                        live.client.session_cancel(&live.acp_session_id).await;
                        return Err(cancelled());
                    }
                    Some((seq, response)) = prompts.pending.next() => {
                        select_prompt_result(&mut best_result, &mut usage_seq, seq, response?);
                        if !prompts.pending.is_empty() {
                            continue;
                        }
                        // The reader queues notifications before delivering the response.
                        while let Ok(update) = update_rx.try_recv() {
                            apply_config_update(&update, &mut live.config_options);
                            projector.handle_update(&update).await?;
                        }
                        let result = finish_prompt_result(best_result.take(), None, false)?;
                        if result.stop_reason.as_deref() == Some("cancelled") {
                            return Err(cancelled());
                        }
                        projector.finish(Some(&result), false).await?;
                        let Some(text) = request.sink.try_complete_turn().await? else {
                            return Ok(());
                        };
                        projector.mark_steered();
                        prompts.send(live, &text, team, timeout).await?;
                    }
                    Some(update) = update_rx.recv() => {
                        apply_config_update(&update, &mut live.config_options);
                        projector.handle_update(&update).await?;
                    }
                    Some(()) = request.steer_rx.recv() => {
                        if projector.has_unsettled_tools() || !request.sink.has_pending_steering() {
                            continue;
                        }
                        projector.flush_open_wave_for_steer().await?;
                        if let Some(text) = request.sink.claim_steering() {
                            projector.mark_steered();
                            prompts.send(live, &text, team, timeout).await?;
                        }
                    }
                }
            }
        }
        .await;
        live.client.detach_session(&live.acp_session_id);
        drop(turn_guard);
        if result.is_err() {
            let flush = projector
                .finish(None, request.cancellation.is_cancelled())
                .await;
            if let Some(old) = live_guard.take() {
                old.client.shutdown().await;
            }
            flush?;
        }
        dirty.0 = None;
        result
    }
}

fn cancelled() -> Fault {
    Fault::new(
        FaultKind::TurnModelRequestFailed,
        "Antigravity turn was cancelled",
    )
}

#[derive(Default)]
struct Prompts {
    seq: u64,
    pending: FuturesUnordered<BoxFuture<'static, (u64, Result<AcpPromptResult, Fault>)>>,
}
impl Prompts {
    async fn send(
        &mut self,
        live: &LiveAgySession,
        text: &str,
        team: Option<&(dyn Fn() -> Option<String> + Send + Sync)>,
        timeout: Duration,
    ) -> Result<(), Fault> {
        let prompt = match team.and_then(|f| f()) {
            Some(block) if text.is_empty() => block,
            Some(block) => format!("{text}\n\n{block}"),
            None => text.to_owned(),
        };
        let pending = live
            .client
            .start_session_prompt(&live.acp_session_id, &prompt)
            .await?;
        self.seq += 1;
        let seq = self.seq;
        self.pending.push(Box::pin(
            async move { (seq, pending.wait(Some(timeout)).await) },
        ));
        Ok(())
    }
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

impl ExternalAgentRunner for AgyExternalAgentRunner {
    fn capabilities(&self) -> crate::ExternalAgentCapabilities {
        crate::ExternalAgentCapabilities {
            system_prompt_append: true,
            compaction: true,
            quota: true,
        }
    }

    fn descriptor(&self) -> &ModelDescriptor {
        &self.config.descriptor
    }

    fn usage_source(&self) -> Option<&ModelUsageSource> {
        Some(&self.config.usage_source)
    }

    fn run_turn(
        self: Arc<Self>,
        request: ExternalAgentTurnRequest,
    ) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send>> {
        Box::pin(async move { self.run_turn_inner(request).await })
    }
}

#[cfg(test)]
#[path = "runner_tests.rs"]
mod tests;
