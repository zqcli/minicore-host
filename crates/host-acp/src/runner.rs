//! Antigravity (`agy acp`) `HarnessRunner` and per-Session lifecycle manager.

use crate::{
    mcp::{ActiveTurnMcpSlot, McpCallCorrelator, McpServer, McpTenantHandle},
    profile::{AgyLaunchSpec, resolve_agy_launch, sync_minicore_bridge_plugin},
    projector::{AcpTurnProjector, is_minicore_mcp_permission},
    protocol::{AcpClient, AcpConfigOption, AcpPromptResult, PermissionHandler},
};
use minicore_host_core::{
    ApprovalRiskData, HarnessRunner, HarnessTurnRequest, HarnessTurnSink, ToolOutputBinding,
};
use minicore_host_protocol::{
    AgentSource, ApprovalMode, BuiltinToolsPolicy, ExternalSessionRef, Fault, FaultKind,
    HarnessConfig, ReasoningPreference, SessionId,
};
use minicore_host_runtime::{
    model::{ModelDescriptor, ModelUsageSource, ReasoningPreference as RuntimeReasoning},
    tools::{ToolSet, ToolSpec},
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, mpsc};

const INIT_TIMEOUT: Duration = Duration::from_secs(60);
const SESSION_OPEN_TIMEOUT: Duration = Duration::from_secs(60);
const CONFIG_TIMEOUT: Duration = Duration::from_secs(30);
const MCP_DISCOVERY_WAIT: Duration = Duration::from_secs(8);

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

struct LiveAgySession {
    client: AcpClient,
    acp_session_id: String,
    config_options: Vec<AcpConfigOption>,
    tenant: McpTenantHandle,
    launch_fingerprint: String,
    supports_system_prompt_append: bool,
    last_team_snapshot: Arc<Mutex<Option<String>>>,
}

type SessionSlot = Arc<AsyncMutex<Option<LiveAgySession>>>;

/// Shared registry of live per-Session `agy acp` processes and the loopback
/// Streamable HTTP MCP server.
#[derive(Clone, Default)]
pub struct AgySessionManager {
    mcp: Arc<AsyncMutex<Option<McpServer>>>,
    sessions: Arc<Mutex<HashMap<SessionId, SessionSlot>>>,
}

impl AgySessionManager {
    pub fn new() -> Self {
        Self::default()
    }

    async fn ensure_mcp_server(&self) -> Result<McpServer, Fault> {
        let mut guard = self.mcp.lock().await;
        if let Some(server) = guard.as_ref() {
            return Ok(server.clone());
        }
        let server = McpServer::bind().await?;
        *guard = Some(server.clone());
        Ok(server)
    }

    fn session_slot(&self, session_id: &SessionId) -> SessionSlot {
        let mut guard = self.sessions.lock().expect("sessions mutex poisoned");
        Arc::clone(
            guard
                .entry(session_id.clone())
                .or_insert_with(|| Arc::new(AsyncMutex::new(None))),
        )
    }

    /// Gracefully closes and terminates any live `agy acp` process bound to `session_id`.
    pub fn close_session(&self, session_id: &SessionId) {
        let slot = self
            .sessions
            .lock()
            .expect("sessions mutex poisoned")
            .remove(session_id);
        let Some(slot) = slot else {
            return;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let mut guard = slot.lock().await;
                if let Some(live) = guard.take() {
                    live.client.session_close(&live.acp_session_id).await;
                    live.client.shutdown().await;
                }
            });
        }
    }

    /// Shuts down all live ACP sessions and the shared loopback MCP server.
    pub fn shutdown_all(&self) {
        let slots: Vec<_> = self
            .sessions
            .lock()
            .expect("sessions mutex poisoned")
            .drain()
            .map(|(_, slot)| slot)
            .collect();
        let mcp = Arc::clone(&self.mcp);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                for slot in slots {
                    let mut guard = slot.lock().await;
                    if let Some(live) = guard.take() {
                        live.client.session_close(&live.acp_session_id).await;
                        live.client.shutdown().await;
                    }
                }
                if let Some(server) = mcp.lock().await.take() {
                    server.shutdown();
                }
            });
        }
    }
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
                .open_session(
                    &launch,
                    launch_fingerprint,
                    effective_resume_id,
                    &system_prompt_append,
                    &mcp_tool_specs,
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
        live.tenant.install_turn(ActiveTurnMcpSlot {
            tools: bound_tools,
            tool_timeout: self.config.tool_timeout,
            cancellation: request.cancellation.clone(),
            correlator: Arc::clone(&correlator),
            team_tail_appender: team_tail_appender.clone(),
        });

        struct ClearTurnGuard<'a>(&'a McpTenantHandle);
        impl Drop for ClearTurnGuard<'_> {
            fn drop(&mut self) {
                self.0.clear_turn();
            }
        }
        let _turn_guard = ClearTurnGuard(&live.tenant);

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
                            while let Ok(trailing) = update_rx.try_recv() {
                                apply_config_update(&trailing, &mut live.config_options);
                                projector.handle_update(&trailing).await?;
                            }
                            if !projector.has_unsettled_tools() {
                                pending_steer_signal = false;
                                if request.sink.has_pending_steering() {
                                    projector.mark_steered();
                                    projector.flush_open_wave_for_steer().await?;
                                    while let Some(steer_text) = request.sink.claim_steering() {
                                        spawn_prompt_waiter(
                                            &live.client,
                                            &live.acp_session_id,
                                            &steer_text,
                                            team_tail_appender.as_deref(),
                                            timeout,
                                            &mut in_flight_prompts,
                                            &mut prompt_seq,
                                            &prompt_done_tx,
                                        )
                                        .await?;
                                    }
                                }
                            }
                        }
                    }
                    maybe_steer = request.steer_rx.recv(), if steer_open && !cancel_sent => {
                        let Some(()) = maybe_steer else {
                            steer_open = false;
                            continue;
                        };
                        // Drain any already-queued ACP updates so pre-steer streaming chunks
                        // are captured into the current wave before flushing ahead of steer input.
                        while let Ok(trailing) = update_rx.try_recv() {
                            apply_config_update(&trailing, &mut live.config_options);
                            projector.handle_update(&trailing).await?;
                        }
                        if projector.has_unsettled_tools() {
                            pending_steer_signal = true;
                            continue;
                        }
                        // `agy acp >= 1.5.0` steers an active turn when another `session/prompt`
                        // arrives mid-turn: flush any open pre-steer assistant wave FIRST, then
                        // bind the steer input into Session history so chronological order holds.
                        if request.sink.has_pending_steering() {
                            projector.mark_steered();
                            projector.flush_open_wave_for_steer().await?;
                            while let Some(steer_text) = request.sink.claim_steering() {
                                spawn_prompt_waiter(
                                    &live.client,
                                    &live.acp_session_id,
                                    &steer_text,
                                    team_tail_appender.as_deref(),
                                    timeout,
                                    &mut in_flight_prompts,
                                    &mut prompt_seq,
                                    &prompt_done_tx,
                                )
                                .await?;
                            }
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
                        // Drain trailing ACP updates before checking for any raced steer so
                        // pre-steer output is flushed strictly ahead of the steer input.
                        while let Ok(trailing) = update_rx.try_recv() {
                            apply_config_update(&trailing, &mut live.config_options);
                            projector.handle_update(&trailing).await?;
                        }
                        if !cancel_sent
                            && last_error.is_none()
                            && best_result.is_some()
                            && !projector.has_unsettled_tools()
                            && request.sink.has_pending_steering()
                        {
                            projector.mark_steered();
                            projector.flush_open_wave_for_steer().await?;
                            let mut pending = Vec::new();
                            while let Some(text) = request.sink.claim_steering() {
                                pending.push(text);
                            }
                            if !pending.is_empty() {
                                spawn_prompt_waiter(
                                    &live.client,
                                    &live.acp_session_id,
                                    &pending.join("\n\n"),
                                    team_tail_appender.as_deref(),
                                    timeout,
                                    &mut in_flight_prompts,
                                    &mut prompt_seq,
                                    &prompt_done_tx,
                                )
                                .await?;
                                continue;
                            }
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

    async fn open_session(
        &self,
        launch: &AgyLaunchSpec,
        launch_fingerprint: String,
        resume_session_id: Option<&str>,
        system_prompt_append: &str,
        mcp_tool_specs: &[ToolSpec],
    ) -> Result<LiveAgySession, Fault> {
        let mcp_server = self.manager.ensure_mcp_server().await?;
        let tenant = mcp_server.register_tenant(mcp_tool_specs.to_vec())?;

        let client = AcpClient::spawn(
            &launch.command,
            &launch.args,
            &self.config.workspace_cwd,
            &launch.env,
        )?;
        let init = match client
            .initialize("minicore", env!("CARGO_PKG_VERSION"), INIT_TIMEOUT)
            .await
        {
            Ok(init) => init,
            Err(err) => {
                client.shutdown().await;
                return Err(err);
            }
        };

        let supports_system_prompt_append = init.supports_system_prompt_append();
        if !supports_system_prompt_append && !mcp_tool_specs.is_empty() {
            // Harness does not support `systemPrompt.append`; fall back to
            // embedding the runtime agent-directory note in MCP `agent` tool docs.
            tenant.update_specs((self.config.mcp_specs_builder)(true));
        }

        let mcp_servers = if mcp_tool_specs.is_empty() {
            Vec::new()
        } else if !init.supports_http_mcp() {
            client.shutdown().await;
            return Err(Fault::new(
                FaultKind::TurnModelRequestFailed,
                "Antigravity ACP server did not advertise HTTP MCP support",
            ));
        } else {
            vec![tenant.mcp_server_entry()]
        };
        let meta = if !system_prompt_append.trim().is_empty() && supports_system_prompt_append {
            Some(json!({
                "antigravity": {
                    "systemPrompt": {
                        "append": system_prompt_append
                    }
                }
            }))
        } else {
            None
        };

        let opened = if let Some(resume_id) = resume_session_id {
            let mut params = json!({
                "sessionId": resume_id,
                "cwd": self.config.workspace_cwd.display().to_string(),
                "mcpServers": mcp_servers,
            });
            if let Some(m) = &meta {
                params["_meta"] = m.clone();
            }
            match client.session_resume(params, SESSION_OPEN_TIMEOUT).await {
                Ok(mut resumed) => {
                    if resumed.session_id.is_empty() {
                        resumed.session_id = resume_id.to_owned();
                    }
                    resumed
                }
                Err(err) if is_missing_external_session_error(&err) => {
                    // External session expired/pruned on AGY side; open a fresh ACP session.
                    open_new_acp_session(
                        &client,
                        &self.config.workspace_cwd,
                        &mcp_servers,
                        meta.as_ref(),
                    )
                    .await?
                }
                Err(err) => {
                    client.shutdown().await;
                    return Err(err);
                }
            }
        } else {
            open_new_acp_session(
                &client,
                &self.config.workspace_cwd,
                &mcp_servers,
                meta.as_ref(),
            )
            .await?
        };

        if !mcp_tool_specs.is_empty() {
            let _ = tenant.wait_for_tools_listed(MCP_DISCOVERY_WAIT).await;
        }

        Ok(LiveAgySession {
            client,
            acp_session_id: opened.session_id,
            config_options: opened.config_options,
            tenant,
            launch_fingerprint,
            supports_system_prompt_append,
            last_team_snapshot: Arc::new(Mutex::new(None)),
        })
    }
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

fn build_launch_fingerprint(
    launch: &AgyLaunchSpec,
    workspace_cwd: &Path,
    system_prompt_append: &str,
    mcp_tool_specs: &[ToolSpec],
) -> String {
    let mut hash = Fnv1a64::new();
    hash.write_str(system_prompt_append);
    hash.write_u64(mcp_tool_specs.len() as u64);
    for spec in mcp_tool_specs {
        hash.write_str(spec.name().as_str());
        hash.write_str(spec.description().as_str());
        if let Ok(schema_json) = serde_json::to_string(spec.input_schema()) {
            hash.write_str(&schema_json);
        }
    }
    format!(
        "{}|{:?}|{}|{}|{:016x}",
        launch.command,
        launch.args,
        launch.gemini_dir.display(),
        workspace_cwd.display(),
        hash.finish()
    )
}

struct Fnv1a64(u64);

impl Fnv1a64 {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    fn write_bytes(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }

    fn write_u64(&mut self, v: u64) {
        self.write_bytes(&v.to_le_bytes());
    }

    fn write_str(&mut self, s: &str) {
        self.write_u64(s.len() as u64);
        self.write_bytes(s.as_bytes());
    }

    fn finish(&self) -> u64 {
        self.0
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

fn is_missing_external_session_error(err: &Fault) -> bool {
    if matches!(
        err.kind(),
        Some(
            FaultKind::TurnModelUpstreamAuthenticationFailed
                | FaultKind::TurnModelUpstreamRateLimited
        )
    ) {
        return false;
    }

    let message = err.message().to_ascii_lowercase();
    // Only inspect the server's detail for session-related text, not the RPC method name.
    let (code, detail) = message
        .strip_prefix("acp `session/resume` failed (code ")
        .and_then(|rpc| rpc.split_once("): "))
        .unwrap_or(("", message.as_str()));
    let detail = detail.trim().trim_end_matches('.');
    if code == "-32601"
        || detail.contains("method not found")
        || detail.contains("connection closed")
    {
        return false;
    }

    (code == "-32002" && detail == "resource not found")
        || matches!(detail, "not found" | "expired")
        || [
            "unknown session",
            "session does not exist",
            "no such session",
            "invalid session",
            "session not found",
            "session was not found",
            "session expired",
            "session has expired",
            "missing sessionid",
            "missing session_id",
            "invalid sessionid",
            "invalid session_id",
        ]
        .iter()
        .any(|phrase| detail.contains(phrase))
        || ((detail.contains("sessionid") || detail.contains("session_id"))
            && (detail.contains("invalid")
                || detail.contains("unknown")
                || detail.contains("missing")
                || detail.contains("not found")
                || detail.contains("expired")))
        || (detail.starts_with("session ")
            && (detail.ends_with(" not found") || detail.ends_with(" expired")))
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

async fn open_new_acp_session(
    client: &AcpClient,
    cwd: &Path,
    mcp_servers: &[Value],
    meta: Option<&Value>,
) -> Result<crate::protocol::AcpSessionOpened, Fault> {
    let mut params = json!({
        "cwd": cwd.display().to_string(),
        "mcpServers": mcp_servers,
    });
    if let Some(m) = meta {
        params["_meta"] = m.clone();
    }
    match client.session_new(params, SESSION_OPEN_TIMEOUT).await {
        Ok(opened) => Ok(opened),
        Err(err) => {
            client.shutdown().await;
            Err(err)
        }
    }
}

/// Strictly selects `provider_model` and optional `reasoning` on the ACP session.
/// Never falls back silently if AGY does not offer the requested model or refuses it.
async fn apply_model_and_reasoning_strict(
    client: &AcpClient,
    session_id: &str,
    config_options: &mut Vec<AcpConfigOption>,
    provider_model: &str,
    reasoning: ReasoningPreference,
) -> Result<(), Fault> {
    let model_opt = config_options
        .iter()
        .find(|o| o.id == "model" || o.category.as_deref() == Some("model"));
    let Some(model_opt) = model_opt else {
        return Err(Fault::new(
            FaultKind::SessionConfigInvalid,
            format!(
                "Antigravity session did not advertise a selectable model option for `{provider_model}`"
            ),
        ));
    };
    let available = model_opt.values();
    if !available.is_empty() && !available.iter().any(|v| v == provider_model) {
        return Err(Fault::new(
            FaultKind::SessionConfigInvalid,
            format!(
                "Antigravity does not offer model `{provider_model}` for this profile (available: {})",
                available.join(", ")
            ),
        ));
    }
    let model_config_id = model_opt.id.clone();
    if model_opt.current_value.as_deref() != Some(provider_model) {
        let updated = client
            .session_set_config_option(session_id, &model_config_id, provider_model, CONFIG_TIMEOUT)
            .await?;
        if !updated.is_empty() {
            *config_options = updated;
        }
        let actual = config_options
            .iter()
            .find(|o| o.id == model_config_id || o.category.as_deref() == Some("model"))
            .and_then(|o| o.current_value.as_deref());
        if actual != Some(provider_model) {
            return Err(Fault::new(
                FaultKind::SessionConfigInvalid,
                format!(
                    "Antigravity kept model {:?} after requesting `{provider_model}`",
                    actual.unwrap_or("<unknown>")
                ),
            ));
        }
    }

    if let Some(target_effort) = reasoning_to_agy_effort(reasoning)
        && let Some(effort_opt) = config_options
            .iter()
            .find(|o| o.category.as_deref() == Some("thought_level") || o.id == "thought_level")
    {
        let offered = effort_opt.values();
        if !offered.is_empty()
            && !offered
                .iter()
                .any(|v| v.eq_ignore_ascii_case(target_effort))
        {
            return Err(Fault::new(
                FaultKind::SessionConfigInvalid,
                format!(
                    "Antigravity model `{provider_model}` does not support reasoning `{target_effort}` (available: {})",
                    offered.join(", ")
                ),
            ));
        }
        let matched = offered
            .iter()
            .find(|v| v.eq_ignore_ascii_case(target_effort))
            .map(String::as_str)
            .unwrap_or(target_effort)
            .to_owned();
        let effort_id = effort_opt.id.clone();
        if effort_opt.current_value.as_deref() != Some(matched.as_str()) {
            let updated = client
                .session_set_config_option(session_id, &effort_id, &matched, CONFIG_TIMEOUT)
                .await?;
            if !updated.is_empty() {
                *config_options = updated;
            }
        }
    }

    Ok(())
}

fn reasoning_to_agy_effort(pref: ReasoningPreference) -> Option<&'static str> {
    match pref {
        ReasoningPreference::Auto | ReasoningPreference::Disabled => None,
        ReasoningPreference::Low => Some("low"),
        ReasoningPreference::Medium => Some("medium"),
        ReasoningPreference::High => Some("high"),
        ReasoningPreference::XHigh => Some("xhigh"),
        ReasoningPreference::Max | ReasoningPreference::Ultra => Some("max"),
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

fn build_permission_handler(
    approval: ApprovalMode,
    builtin_tools: BuiltinToolsPolicy,
    sink: Arc<dyn HarnessTurnSink>,
) -> PermissionHandler {
    Arc::new(move |params: Value| {
        let sink = Arc::clone(&sink);
        Box::pin(async move {
            let call_id = params
                .pointer("/toolCall/toolCallId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            // Interactive user questions share `session/request_permission` in AGY;
            // never blindly auto-approve them as tool permissions.
            if call_id.starts_with("interaction_") {
                return json!({ "outcome": { "outcome": "cancelled" } });
            }

            let is_minicore = is_minicore_mcp_permission(&params);
            let options = params
                .get("options")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();

            if !is_minicore && builtin_tools == BuiltinToolsPolicy::Deny {
                return pick_permission_outcome(&options, false);
            }

            match approval {
                ApprovalMode::Auto => pick_permission_outcome(&options, true),
                ApprovalMode::Ask => {
                    let title = params
                        .pointer("/toolCall/title")
                        .and_then(Value::as_str)
                        .unwrap_or("External harness tool");
                    let tool_name = params
                        .pointer("/toolCall/name")
                        .and_then(Value::as_str)
                        .unwrap_or("acp_tool");
                    let approved = sink
                        .request_approval(
                            &call_id,
                            tool_name,
                            format!("Allow Antigravity action: {title}?"),
                            ApprovalRiskData::Medium,
                        )
                        .await
                        .unwrap_or(false);
                    pick_permission_outcome(&options, approved)
                }
            }
        })
    })
}

fn pick_permission_outcome(options: &[Value], allow: bool) -> Value {
    let found = options.iter().find(|opt| {
        let kind = opt
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let id = opt
            .get("optionId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        if allow {
            kind.contains("allow") || id == "allow" || id.contains("allow_once")
        } else {
            kind.contains("reject")
                || kind.contains("deny")
                || id == "deny"
                || id.contains("reject")
        }
    });
    if let Some(option_id) = found
        .and_then(|o| o.get("optionId"))
        .and_then(Value::as_str)
    {
        json!({ "outcome": { "outcome": "selected", "optionId": option_id } })
    } else if allow
        && let Some(first_id) = options
            .first()
            .and_then(|o| o.get("optionId"))
            .and_then(Value::as_str)
    {
        json!({ "outcome": { "outcome": "selected", "optionId": first_id } })
    } else {
        json!({ "outcome": { "outcome": "cancelled" } })
    }
}

impl HarnessRunner for AgyHarnessRunner {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.config.descriptor
    }

    fn usage_source(&self) -> Option<&ModelUsageSource> {
        Some(&self.config.usage_source)
    }

    fn attach_tool_output(&self, output: ToolOutputBinding) {
        let mut guard = self.tools.lock().expect("tools mutex poisoned");
        *guard = guard.map_tools(|tool, spec| output.wrap(tool, spec.clone()));
    }

    fn run_turn(
        self: Arc<Self>,
        request: HarnessTurnRequest,
    ) -> Pin<Box<dyn Future<Output = Result<(), Fault>> + Send>> {
        Box::pin(async move { self.run_turn_inner(request).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::AcpUsage;

    #[test]
    fn prompt_stop_reason_and_usage_follow_dispatch_order() {
        for replies in [[1_u64, 2, 3], [3, 2, 1]] {
            let mut best_result = None;
            let mut usage_seq = 0;
            for seq in replies {
                select_prompt_result(
                    &mut best_result,
                    &mut usage_seq,
                    seq,
                    AcpPromptResult {
                        stop_reason: Some(format!("reason-{seq}")),
                        usage: (seq < 3).then(|| AcpUsage {
                            total_tokens: Some(seq * 100),
                            ..Default::default()
                        }),
                    },
                );
            }
            let (seq, result) = best_result.unwrap();
            assert_eq!(seq, 3);
            assert_eq!(result.stop_reason.as_deref(), Some("reason-3"));
            assert_eq!(result.usage.unwrap().total_tokens, Some(200));
        }
    }

    #[test]
    fn prompt_failure_takes_precedence_over_success_unless_cancelled() {
        let result = Some((1, AcpPromptResult::default()));
        let err = Fault::new(FaultKind::TurnModelRequestFailed, "steer prompt failed");
        let failure = finish_prompt_result(result.clone(), Some(err.clone()), false).unwrap_err();
        assert_eq!(failure, err);
        assert!(finish_prompt_result(result, Some(err), true).is_ok());
    }

    #[test]
    fn resume_falls_back_only_for_missing_or_invalid_sessions() {
        use FaultKind::*;

        for (kind, message, missing) in [
            (TurnModelRequestFailed, "Session abc NOT FOUND", true),
            (TurnModelRequestFailed, "Session expired", true),
            (TurnModelRequestFailed, "Unknown session abc", true),
            (TurnModelRequestFailed, "Invalid sessionId", true),
            (
                SessionConfigInvalid,
                "ACP `session/resume` failed (code -32602): invalid sessionId",
                true,
            ),
            (
                SessionConfigInvalid,
                "ACP `session/resume` failed (code -32602): Invalid params",
                false,
            ),
            (
                SessionConfigInvalid,
                "ACP `session/resume` failed (code -32602): invalid cwd",
                false,
            ),
            (
                TurnModelRequestFailed,
                "ACP `session/resume` failed (code -32002): Resource not found",
                true,
            ),
            (
                TurnModelUpstreamAuthenticationFailed,
                "Session expired, authenticate again",
                false,
            ),
            (TurnModelUpstreamRateLimited, "Session expired", false),
            (
                TurnModelRequestFailed,
                "ACP request `session/resume` timed out after 60s",
                false,
            ),
            (
                TurnModelRequestFailed,
                "ACP connection closed during `session/resume`: unknown session",
                false,
            ),
            (
                TurnModelRequestFailed,
                "ACP `session/resume` failed (code -32601): Method not found",
                false,
            ),
            (
                TurnModelRequestFailed,
                "ACP `session/resume` failed (code -32601): Unknown session command",
                false,
            ),
            (
                TurnModelRequestFailed,
                "ACP `session/resume` failed (code -32603): Storage not found",
                false,
            ),
            (
                TurnModelRequestFailed,
                "OAuth token expired while resuming session",
                false,
            ),
        ] {
            assert_eq!(
                is_missing_external_session_error(&Fault::new(kind, message)),
                missing,
                "{message}"
            );
        }
    }

    #[test]
    fn launch_fingerprint_tracks_prompt_and_tool_spec_changes() {
        let home = PathBuf::from("/tmp/fp-home");
        let cwd = PathBuf::from("/tmp/fp-ws");
        let launch = crate::profile::resolve_agy_launch_with_home(None, &home).unwrap();
        let read_spec = ToolSpec::new(
            "read".parse().unwrap(),
            "read file",
            json!({"type":"object"}),
        )
        .unwrap();
        let edit_spec = ToolSpec::new(
            "edit".parse().unwrap(),
            "edit file",
            json!({"type":"object"}),
        )
        .unwrap();

        let fp1 =
            build_launch_fingerprint(&launch, &cwd, "prompt-v1", std::slice::from_ref(&read_spec));
        let fp1_same =
            build_launch_fingerprint(&launch, &cwd, "prompt-v1", std::slice::from_ref(&read_spec));
        assert_eq!(fp1, fp1_same);

        let fp_prompt_changed =
            build_launch_fingerprint(&launch, &cwd, "prompt-v2", std::slice::from_ref(&read_spec));
        assert_ne!(fp1, fp_prompt_changed);

        let fp_tools_changed =
            build_launch_fingerprint(&launch, &cwd, "prompt-v1", &[read_spec, edit_spec]);
        assert_ne!(fp1, fp_tools_changed);
    }
}
