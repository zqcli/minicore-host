//! ACP `ExternalAgentRunner` turn execution and steer loop.

use crate::{
    mcp::ActiveTurnMcpSlot,
    permissions::build_permission_handler,
    projector::AcpTurnProjector,
    protocol::{AcpConfigOption, AcpPromptResult},
    session_pool::{
        AcpSessionManager, LiveAcpSession, apply_model_and_reasoning_strict,
        build_launch_fingerprint,
    },
};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use minicore_host_core::{
    ExternalAgentRunner, ExternalAgentTurnRequest, extensions::ExternalDriverResolveRequest,
};
use minicore_host_protocol::{
    AgentSource, ExternalSessionRef, Fault, FaultKind, ReasoningPreference,
};
use minicore_host_runtime::model::{
    ModelDescriptor, ModelUsageSource, ReasoningPreference as RuntimeReasoning,
};
use serde_json::Value;
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use tokio::sync::mpsc;

pub struct AcpRunner {
    pub manager: Arc<AcpSessionManager>,
    pub config: ExternalDriverResolveRequest,
    pub usage_source: ModelUsageSource,
}
impl AcpRunner {
    async fn run_turn_inner(&self, mut request: ExternalAgentTurnRequest) -> Result<(), Fault> {
        if request.cancellation.is_cancelled() {
            return Err(cancelled());
        }
        let launch = self
            .manager
            .adapter
            .prepare_launch(self.config.external_agent.as_ref())
            .await?;
        if request.cancellation.is_cancelled() {
            return Err(cancelled());
        }

        let mut live_guard = self.manager.lock_session(&request.session_id).await?;
        if request.cancellation.is_cancelled() {
            return Err(cancelled());
        }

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
                old.client.shutdown().await?;
            }
            let opened = tokio::select! {
                biased;
                _ = request.cancellation.cancelled() => return Err(cancelled()),
                res = self.manager.open_session(
                    &launch,
                    &self.config.workspace_cwd,
                    launch_fingerprint,
                    request.resume_session_id.as_deref(),
                    &system_prompt_append,
                    &mcp_tool_specs,
                    self.config.mcp_specs_builder.as_ref(),
                ) => res?,
            };
            *live_guard = Some(opened);
        }

        let live = live_guard.as_mut().expect("live ACP session initialized");
        // A dropped driver (including unwind) cannot leave a reusable session.
        let mut dirty = crate::session_pool::DirtyClient(Some(live.client.clone()));
        request
            .sink
            .record_external_session(ExternalSessionRef {
                resume_domain: None,
                external_agent: AgentSource::External(self.manager.adapter.id().clone()),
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
        let configured = tokio::select! {
            biased;
            _ = request.cancellation.cancelled() => Err(cancelled()),
            res = apply_model_and_reasoning_strict(
                &live.client,
                &live.acp_session_id,
                &mut live.config_options,
                &self.config.provider_model,
                self.config.reasoning,
            ) => res,
        };
        if let Err(err) = configured {
            dirty.0 = None;
            if let Some(old) = live_guard.take() {
                let _ = self.manager.discard(old.client).await;
            }
            return Err(err);
        }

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
        let adapter = self.manager.adapter.clone();
        let tools = registered.clone();
        let perm_handler = build_permission_handler(
            self.config.approval,
            launch.allow_builtin_tools,
            move |request| adapter.classify_permission(request, &tools),
            Arc::clone(&request.sink),
            request.cancellation.clone(),
        );
        live.client
            .attach_session(live.acp_session_id.clone(), update_tx, perm_handler);

        let normalize = |update: &Value| self.manager.adapter.normalize_tool_call(update);
        let mut projector = AcpTurnProjector::new(
            &normalize,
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
            if request.cancellation.is_cancelled() {
                return Err(cancelled());
            }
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
                        if request.cancellation.is_cancelled() {
                            return Err(cancelled());
                        }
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
                            if request.cancellation.is_cancelled() {
                                return Err(cancelled());
                            }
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
                self.manager.discard(old.client).await?;
            }
            flush?;
        }
        dirty.0 = None;
        result
    }
}

fn cancelled() -> Fault {
    Fault::new(FaultKind::TurnModelRequestFailed, "ACP turn was cancelled")
}

#[derive(Default)]
struct Prompts {
    seq: u64,
    pending: FuturesUnordered<BoxFuture<'static, (u64, Result<AcpPromptResult, Fault>)>>,
}
impl Prompts {
    async fn send(
        &mut self,
        live: &LiveAcpSession,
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
            "ACP prompt ended without a result",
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

impl ExternalAgentRunner for AcpRunner {
    fn capabilities(&self) -> minicore_host_core::ExternalAgentCapabilities {
        self.manager.adapter.capabilities()
    }

    fn descriptor(&self) -> &ModelDescriptor {
        &self.config.descriptor
    }

    fn usage_source(&self) -> Option<&ModelUsageSource> {
        Some(&self.usage_source)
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
