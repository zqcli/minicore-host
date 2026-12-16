//! Per-session ACP process lifecycle pooling, launch fingerprinting,
//! session open/resume, and strict model/reasoning configuration.

use crate::{
    AcpAdapter, AcpLaunchSpec,
    mcp::{McpServer, McpTenantHandle},
    protocol::{AcpClient, AcpConfigOption},
};
use minicore_host_protocol::{Fault, FaultKind, ReasoningPreference, SessionId};
use minicore_host_runtime::tools::ToolSpec;
use serde_json::json;
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Mutex as AsyncMutex;

const INIT_TIMEOUT: Duration = Duration::from_secs(60);
const SESSION_OPEN_TIMEOUT: Duration = Duration::from_secs(60);
const CONFIG_TIMEOUT: Duration = Duration::from_secs(30);
const MCP_DISCOVERY_WAIT: Duration = Duration::from_secs(8);

pub(super) struct LiveAcpSession {
    pub(super) client: AcpClient,
    pub(super) acp_session_id: String,
    pub(super) config_options: Vec<AcpConfigOption>,
    pub(super) tenant: McpTenantHandle,
    pub(super) launch_fingerprint: String,
    pub(super) process_fingerprint: String,
    pub(super) supports_system_prompt_append: bool,
    pub(super) last_team_snapshot: Arc<Mutex<Option<String>>>,
}

pub(super) type SessionSlot = Arc<AsyncMutex<Option<LiveAcpSession>>>;

/// Shared registry of live per-Session ACP processes and the loopback
/// Streamable HTTP MCP server.
pub struct AcpSessionManager {
    pub adapter: Arc<dyn AcpAdapter>,
    mcp: AsyncMutex<Option<McpServer>>,
    sessions: Mutex<HashMap<SessionId, SessionSlot>>,
    tracker: minicore_host_core::extensions::ShutdownTracker,
    runtime: std::sync::OnceLock<tokio::runtime::Handle>,
}

impl AcpSessionManager {
    pub fn new(adapter: Arc<dyn AcpAdapter>) -> Self {
        Self {
            adapter,
            mcp: Default::default(),
            sessions: Default::default(),
            tracker: Default::default(),
            runtime: Default::default(),
        }
    }

    pub(super) async fn ensure_mcp_server(&self) -> Result<McpServer, Fault> {
        let mut guard = self.mcp.lock().await;
        if let Some(server) = guard.as_ref() {
            if server.is_alive() {
                return Ok(server.clone());
            }
            return Err(Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "loopback MCP server is no longer running",
            ));
        }
        let server = McpServer::bind().await?;
        *guard = Some(server.clone());
        Ok(server)
    }

    fn session_slot(&self, session_id: &SessionId) -> Result<SessionSlot, Fault> {
        let mut guard = self.sessions.lock().expect("sessions mutex poisoned");
        if self.tracker.business_token().is_none() {
            return Err(Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "ACP sessions are shutting down",
            ));
        }
        self.runtime.get_or_init(tokio::runtime::Handle::current);
        Ok(Arc::clone(
            guard
                .entry(session_id.clone())
                .or_insert_with(|| Arc::new(AsyncMutex::new(None))),
        ))
    }

    pub(super) async fn lock_session(
        &self,
        id: &SessionId,
    ) -> Result<tokio::sync::OwnedMutexGuard<Option<LiveAcpSession>>, Fault> {
        let slot = self.session_slot(id)?;
        let guard = slot.clone().lock_owned().await;
        // Close may have detached and drained this slot while we were queued.
        if !self
            .sessions
            .lock()
            .expect("sessions mutex poisoned")
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(current, &slot))
        {
            return Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "ACP session closed during acquisition",
            ));
        }
        Ok(guard)
    }

    // Both close and shutdown hold the sessions mutex until cleanup is tracked.
    // After the shutdown fence no new slot can be added or detached.
    fn schedule_close(&self, slot: SessionSlot) {
        let task = self
            .runtime
            .get()
            .expect("runtime recorded when opening slot")
            .spawn(async move {
                if let Some(live) = slot.lock().await.take() {
                    live.client.session_close(&live.acp_session_id).await;
                    live.client.shutdown().await?;
                }
                Ok(())
            });
        self.tracker
            .register_cleanup(task)
            .expect("cleanup registered before drain fence");
    }
    pub fn close_session(&self, session_id: &SessionId) {
        let mut sessions = self.sessions.lock().expect("sessions mutex poisoned");
        if let Some(slot) = sessions.get(session_id) {
            self.schedule_close(Arc::clone(slot));
            sessions.remove(session_id);
        }
    }

    pub async fn shutdown_all(&self) -> Result<(), Fault> {
        {
            let mut sessions = self.sessions.lock().expect("sessions mutex poisoned");
            self.tracker.stop_new_business();
            for slot in sessions.values() {
                self.schedule_close(Arc::clone(slot));
            }
            sessions.clear();
        }
        let mut first_err = self
            .tracker
            .cancel_and_drain()
            .await
            .err()
            .and_then(|errors| errors.into_iter().next());
        let server = self.mcp.lock().await.clone();
        if let Some(server) = server {
            match server.shutdown().await {
                Ok(()) => *self.mcp.lock().await = None,
                Err(err) => {
                    first_err.get_or_insert(err);
                }
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    pub(super) async fn discard(&self, client: AcpClient) -> Result<(), Fault> {
        client.force_close();
        let task = tokio::spawn(async move { client.shutdown().await });
        if let Err(task) = self.tracker.register_cleanup(task) {
            task.await.map_err(|_| {
                Fault::new(
                    FaultKind::HostInternalUnexpected,
                    "ACP client cleanup task failed",
                )
            })??;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn open_session(
        &self,
        launch: &AcpLaunchSpec,
        workspace_cwd: &Path,
        launch_fingerprint: String,
        resume_session_id: Option<&str>,
        system_prompt_append: &str,
        mcp_tool_specs: &[ToolSpec],
        mcp_specs_builder: &(dyn Fn(bool) -> Vec<ToolSpec> + Send + Sync),
    ) -> Result<LiveAcpSession, Fault> {
        let mcp_server = self.ensure_mcp_server().await?;
        let tenant =
            mcp_server.register_tenant(mcp_tool_specs.to_vec(), self.adapter.mcp_tool_meta())?;

        let client = AcpClient::spawn(
            &launch.command,
            &launch.args,
            workspace_cwd,
            &launch.env,
            self.adapter.auth_required_message(),
            self.adapter.auth_prompt_prefix(),
        )?;
        let mut opening = DirtyClient(Some(client.clone()));
        let result = async {
            let init = client
                .initialize("minicore", env!("CARGO_PKG_VERSION"), INIT_TIMEOUT)
                .await?;

            let supports_system_prompt_append = self
                .adapter
                .parse_peer_capabilities(&init.agent_capabilities)
                .system_prompt_append;
            if !supports_system_prompt_append && !mcp_tool_specs.is_empty() {
                // External agent does not support `systemPrompt.append`; fall back to
                // embedding the runtime agent-directory note in MCP `agent` tool docs.
                tenant.update_specs(mcp_specs_builder(true));
            }

            let mcp_servers = if mcp_tool_specs.is_empty() {
                Vec::new()
            } else if !init.supports_http_mcp() {
                return Err(Fault::new(
                    FaultKind::TurnModelRequestFailed,
                    "ACP server did not advertise HTTP MCP support",
                ));
            } else {
                vec![tenant.mcp_server_entry()]
            };
            let meta = if !system_prompt_append.trim().is_empty() && supports_system_prompt_append {
                self.adapter.session_meta(system_prompt_append)
            } else {
                None
            };

            let mut params = json!({
                "cwd": workspace_cwd.display().to_string(),
                "mcpServers": mcp_servers,
            });
            if let Some(m) = meta {
                params["_meta"] = m;
            }
            let opened = if let Some(resume_id) = resume_session_id {
                params["sessionId"] = json!(resume_id);
                let mut resumed = client.session_resume(params, SESSION_OPEN_TIMEOUT).await?;
                if resumed.session_id.is_empty() {
                    resumed.session_id = resume_id.to_owned();
                } else if resumed.session_id != resume_id {
                    return Err(Fault::new(
                        FaultKind::TurnModelRequestFailed,
                        "ACP resumed a different conversation than requested",
                    ));
                }
                resumed
            } else {
                client.session_new(params, SESSION_OPEN_TIMEOUT).await?
            };

            if !mcp_tool_specs.is_empty() {
                let _ = tenant.wait_for_tools_listed(MCP_DISCOVERY_WAIT).await;
            }

            Ok((opened, supports_system_prompt_append))
        }
        .await;
        opening.0 = None;
        let (opened, supports_system_prompt_append) = match result {
            Ok(value) => value,
            Err(error) => {
                self.discard(client).await?;
                return Err(error);
            }
        };
        Ok(LiveAcpSession {
            client,
            acp_session_id: opened.session_id,
            config_options: opened.config_options,
            tenant,
            launch_fingerprint,
            process_fingerprint: build_launch_fingerprint(launch, workspace_cwd, "", &[]),
            supports_system_prompt_append,
            last_team_snapshot: Arc::new(Mutex::new(None)),
        })
    }
}

pub(super) struct DirtyClient(pub Option<AcpClient>);
impl Drop for DirtyClient {
    fn drop(&mut self) {
        if let Some(client) = &self.0 {
            client.force_close();
        }
    }
}

pub(super) fn build_launch_fingerprint(
    launch: &AcpLaunchSpec,
    workspace_cwd: &Path,
    system_prompt_append: &str,
    mcp_tool_specs: &[ToolSpec],
) -> String {
    let mut hash = Fnv1a64::new();
    hash.write_u64(launch.env.len() as u64);
    for (key, value) in &launch.env {
        hash.write_str(key);
        hash.write_str(value);
    }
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
        launch.profile_name,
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

/// Strictly selects `provider_model` and optional `reasoning` on the ACP session.
/// Never falls back silently if ACP does not offer the requested model or refuses it.
pub(super) async fn apply_model_and_reasoning_strict(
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
                "ACP session did not advertise a selectable model option for `{provider_model}`"
            ),
        ));
    };
    let available = model_opt.values();
    if !available.is_empty() && !available.iter().any(|v| v == provider_model) {
        return Err(Fault::new(
            FaultKind::SessionConfigInvalid,
            format!(
                "ACP does not offer model `{provider_model}` for this profile (available: {})",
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
                    "ACP kept model {:?} after requesting `{provider_model}`",
                    actual.unwrap_or("<unknown>")
                ),
            ));
        }
    }

    if let Some(target_effort) = reasoning_to_effort(reasoning) {
        let effort_opt = config_options
            .iter()
            .find(|o| o.category.as_deref() == Some("thought_level") || o.id == "thought_level")
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionConfigInvalid,
                    format!(
                        "ACP model `{provider_model}` did not advertise a selectable reasoning option for `{target_effort}`"
                    ),
                )
            })?;
        let offered = effort_opt.values();
        let matched = offered
            .iter()
            .find(|v| v.eq_ignore_ascii_case(target_effort))
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionConfigInvalid,
                    format!(
                        "ACP model `{provider_model}` does not support reasoning `{target_effort}` (available: {})",
                        offered.join(", ")
                    ),
                )
            })?;
        let effort_id = effort_opt.id.clone();
        if effort_opt.current_value.as_deref() != Some(matched.as_str()) {
            let updated = client
                .session_set_config_option(session_id, &effort_id, matched, CONFIG_TIMEOUT)
                .await?;
            if !updated.is_empty() {
                *config_options = updated;
            }
            let actual = config_options
                .iter()
                .find(|o| o.id == effort_id || o.category.as_deref() == Some("thought_level"))
                .and_then(|o| o.current_value.as_deref());
            if actual != Some(matched.as_str()) {
                return Err(Fault::new(
                    FaultKind::SessionConfigInvalid,
                    format!(
                        "ACP kept reasoning {:?} after requesting `{target_effort}`",
                        actual.unwrap_or("<unknown>")
                    ),
                ));
            }
        }
    }

    Ok(())
}

fn reasoning_to_effort(pref: ReasoningPreference) -> Option<&'static str> {
    match pref {
        ReasoningPreference::Auto => None,
        ReasoningPreference::Disabled => Some("disabled"),
        ReasoningPreference::Low => Some("low"),
        ReasoningPreference::Medium => Some("medium"),
        ReasoningPreference::High => Some("high"),
        ReasoningPreference::XHigh => Some("xhigh"),
        ReasoningPreference::Max => Some("max"),
        ReasoningPreference::Ultra => Some("ultra"),
    }
}
