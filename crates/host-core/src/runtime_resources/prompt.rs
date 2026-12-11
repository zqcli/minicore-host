//! Frozen Host, Role, Agent, canonical Workspace, and Turn-static delegation
//! context for model prompts. History preparation continues through core's
//! existing provenance adapter.
pub(super) use crate::runtime_resources::prompt_cache::{PrefixConfigKey, SessionPrefixCache};
use crate::runtime_resources::team_tail::TeamTailAttachment;
pub(super) use crate::runtime_resources::team_tail::TeamTailRegistry;
use crate::tools::ScopeManager;
use crate::workspace::Workspace;
use crate::{AgentInfo, TurnCapability, TurnSource};
use minicore_host_protocol::SessionId;
use minicore_host_runtime::{
    model::ModelMessage,
    prompt::{PromptFuture, PromptProvider, PromptRequest},
};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{Arc, OnceLock},
};

/// Maximum bytes read from a workspace root `AGENTS.md` for top-level Sessions.
pub(super) const MAX_WORKSPACE_AGENTS_MD_BYTES: usize = 32 * 1024;

fn wrap_tag(tag: &str, body: &str) -> String {
    format!("<{tag}>\n{}\n</{tag}>", body.trim())
}

fn build_host_instructions(framework: &str) -> String {
    wrap_tag("host_instructions", framework)
}

fn wrap_session_context(payload: serde_json::Map<String, Value>) -> String {
    format!(
        "<session_context>\n{}\n</session_context>",
        Value::Object(payload)
    )
}

/// Static Turn-frozen context for Sessions that have the built-in `agent` tool.
/// Computed on the Turn's first active `PromptProvider::prepare` call and cached
/// in `OnceLock` (and optionally pinned across Turns/reloads in
/// `SessionPrefixCache`) so `[System 0..5]` stays byte-for-byte immutable across
/// steps and reloads until compaction.
pub(super) struct AgentPromptContext {
    pub(super) source: TurnSource,
    pub(super) models: Vec<String>,
    pub(super) capability: TurnCapability,
    pub(super) scopes: Arc<ScopeManager>,
    pub(super) subagent_protocol: Arc<str>,
    pin: Option<(SessionPrefixCache, SessionId, PrefixConfigKey)>,
    cached: OnceLock<Vec<ModelMessage>>,
}

impl AgentPromptContext {
    pub(super) fn new(
        source: TurnSource,
        models: Vec<String>,
        capability: TurnCapability,
        scopes: Arc<ScopeManager>,
        subagent_protocol: Arc<str>,
    ) -> Self {
        let subagent_protocol = if subagent_protocol.contains('\r') {
            Arc::from(subagent_protocol.replace("\r\n", "\n").replace('\r', "\n"))
        } else {
            subagent_protocol
        };
        Self {
            source,
            models,
            capability,
            scopes,
            subagent_protocol,
            pin: None,
            cached: OnceLock::new(),
        }
    }

    pub(super) fn with_prefix_pin(
        mut self,
        cache: SessionPrefixCache,
        session_id: SessionId,
        key: PrefixConfigKey,
    ) -> Self {
        self.pin = Some((cache, session_id, key));
        self
    }

    fn messages(&self) -> &[ModelMessage] {
        self.cached.get_or_init(|| {
            if let Some((cache, session_id, key)) = &self.pin
                && let Some(pinned) = cache.get_native_agent_context(session_id, key)
            {
                return pinned;
            }
            let (session_context, is_delegated) =
                render_session_context(&self.source, &self.models, &self.capability, &self.scopes);
            let mut messages = Vec::with_capacity(2);
            messages.push(ModelMessage::System(Arc::from(session_context)));
            if is_delegated && !self.subagent_protocol.trim().is_empty() {
                messages.push(ModelMessage::System(Arc::from(wrap_tag(
                    "subagent_protocol",
                    &self.subagent_protocol,
                ))));
            }
            if let Some((cache, session_id, key)) = &self.pin {
                cache.set_native_agent_context(session_id, key, messages.clone());
            }
            messages
        })
    }
}

/// Fixed instruction/workspace messages are assembled once at Turn binding.
/// Delegation context retains its existing lazy, Turn-frozen snapshot; history
/// is projected afresh for each Step. New bindings after reload rebuild both.
pub(super) struct BoundPrompt {
    prefix: Vec<ModelMessage>,
    // The workspace cache is weak. Keep the shared mutation binding alive for this Turn.
    _workspace: Option<Arc<Workspace>>,
    agent_context: Option<AgentPromptContext>,
    team_tail: Option<TeamTailAttachment>,
}

impl BoundPrompt {
    pub(super) fn new(
        framework: &str,
        role: &str,
        instructions: &str,
        workspace: Option<Arc<Workspace>>,
    ) -> Self {
        let mut prefix = Vec::new();
        if !framework.trim().is_empty() {
            prefix.push(ModelMessage::System(Arc::from(build_host_instructions(
                framework,
            ))));
        }
        let instructions_block = instruction_sections(role, instructions).join("\n\n");
        if !instructions_block.is_empty() {
            prefix.push(ModelMessage::System(Arc::from(instructions_block)));
        }
        if let Some(workspace) = &workspace {
            prefix.push(ModelMessage::System(Arc::from(wrap_tag(
                "workspace_context",
                &format!("Workspace directory: {}", workspace.root().display()),
            ))));
        }
        Self {
            prefix,
            _workspace: workspace,
            agent_context: None,
            team_tail: None,
        }
    }

    pub(super) fn from_prefix(
        prefix: Vec<ModelMessage>,
        workspace: Option<Arc<Workspace>>,
    ) -> Self {
        Self {
            prefix,
            _workspace: workspace,
            agent_context: None,
            team_tail: None,
        }
    }

    pub(super) fn prefix(&self) -> &[ModelMessage] {
        &self.prefix
    }

    pub(super) fn with_workspace_agents_md(mut self, content: Option<String>) -> Self {
        if let Some(content) = content {
            self.prefix.push(ModelMessage::System(Arc::from(content)));
        }
        self
    }

    pub(super) fn with_agent_context(mut self, context: AgentPromptContext) -> Self {
        self.agent_context = Some(context);
        self
    }

    pub(super) fn with_pinned_agent_context(mut self, context: Vec<ModelMessage>) -> Self {
        self.prefix.extend(context);
        self
    }

    pub(super) fn with_team_tail(
        mut self,
        session_id: SessionId,
        registry: TeamTailRegistry,
        snapshot: Arc<dyn Fn() -> Option<String> + Send + Sync>,
    ) -> Self {
        self.team_tail = Some(TeamTailAttachment {
            session_id,
            registry,
            snapshot,
        });
        self
    }
}

/// Safely loads `<workspace_root>/AGENTS.md` for top-level (non-delegated) Sessions.
pub(super) async fn load_workspace_agents_md(root: PathBuf) -> Option<String> {
    tokio::task::spawn_blocking(move || {
        let (trimmed, truncated) =
            crate::workspace::read_agents_md_sync(&root, MAX_WORKSPACE_AGENTS_MD_BYTES)?;
        Some(if truncated {
            format!(
                "<workspace_instructions source=\"AGENTS.md\">\n{trimmed}\n\n[... AGENTS.md truncated at 32 KiB ...]\n</workspace_instructions>"
            )
        } else {
            format!(
                "<workspace_instructions source=\"AGENTS.md\">\n{trimmed}\n</workspace_instructions>"
            )
        })
    })
    .await
    .ok()
    .flatten()
}

fn agent_selector(info: &AgentInfo) -> String {
    info.configuration_source
        .as_ref()
        .map(|src| src.key.clone())
        .unwrap_or_else(|| info.id.as_str().to_owned())
}

fn instruction_sections(role: &str, instructions: &str) -> Vec<String> {
    let mut out = Vec::with_capacity(2);
    if !role.trim().is_empty() {
        out.push(wrap_tag("role_instructions", role));
    }
    if !instructions.trim().is_empty() {
        out.push(wrap_tag("agent_instructions", instructions));
    }
    out
}

/// Shared `<session_context>` builder used by native prompts, external harness
/// `systemPrompt.append`, and MCP `agent` tool fallback descriptions.
fn render_session_context(
    source: &TurnSource,
    models: &[String],
    capability: &TurnCapability,
    scopes: &ScopeManager,
) -> (String, bool) {
    let infos = capability.agent_infos().unwrap_or_default();
    let self_agent = infos
        .iter()
        .find(|info| info.id == source.session.agent_id)
        .map(agent_selector)
        .unwrap_or_else(|| source.session.agent_id.as_str().to_owned());
    let delegation = scopes.member_prompt_snapshot(&source.session);
    let include_catalog = delegation
        .as_ref()
        .is_none_or(|snapshot| snapshot.allow_delegation);

    let mut payload = serde_json::Map::new();
    payload.insert("host_id".into(), json!(source.host_id));
    payload.insert("agent_id".into(), json!(source.session.agent_id));
    payload.insert("session_id".into(), json!(source.session.session_id));
    if include_catalog {
        let available = crate::tools::available_agents_from_infos(&infos, &source.session.agent_id);
        payload.insert("available_models".into(), json!(models));
        payload.insert("available_agents".into(), json!(available));
    }
    let is_delegated = delegation.is_some();
    if let Some(snapshot) = delegation {
        payload.insert(
            "delegation".into(),
            json!({
                "self": {
                    "member": snapshot.self_member,
                    "agent": self_agent,
                },
                "parent": { "kind": "parent" },
                "allow_delegation": snapshot.allow_delegation,
            }),
        );
    }
    (wrap_session_context(payload), is_delegated)
}

/// Structured system prompt assembled for non-native external harnesses (`!source.is_native()`).
pub(super) fn build_external_harness_prompt(
    framework: &str,
    role: &str,
    instructions: &str,
    agent_context: Option<&str>,
) -> String {
    let mut sections = Vec::with_capacity(4);
    if !framework.trim().is_empty() {
        sections.push(build_host_instructions(framework));
    }
    sections.extend(instruction_sections(role, instructions));
    if let Some(ctx) = agent_context {
        let trimmed = ctx.trim();
        if !trimmed.is_empty() {
            sections.push(trimmed.to_owned());
        }
    }
    sections.join("\n\n")
}

/// Runtime `<session_context>` + optional `<subagent_protocol>` section injected
/// into an external harness's `systemPrompt.append`.
pub(super) fn build_external_harness_agent_context(
    source: &TurnSource,
    models: &[String],
    capability: &TurnCapability,
    scopes: &ScopeManager,
    subagent_protocol: &str,
) -> String {
    let (context_block, is_delegated) = render_session_context(source, models, capability, scopes);
    if is_delegated {
        let normalized = if subagent_protocol.contains('\r') {
            subagent_protocol.replace("\r\n", "\n").replace('\r', "\n")
        } else {
            subagent_protocol.to_owned()
        };
        let trimmed = normalized.trim();
        if !trimmed.is_empty() {
            return format!(
                "{context_block}\n\n{}",
                wrap_tag("subagent_protocol", trimmed)
            );
        }
    }
    context_block
}

/// Fallback runtime agent-directory JSON appended to the MCP `agent` tool's
/// description ONLY when an external harness does not advertise `systemPrompt.append`.
pub(super) fn build_mcp_agent_context_note(
    source: &TurnSource,
    models: &[String],
    capability: &TurnCapability,
    scopes: &ScopeManager,
) -> String {
    let (context_line, _) = render_session_context(source, models, capability, scopes);
    format!("\n\n{context_line}")
}

impl PromptProvider for BoundPrompt {
    fn prepare<'a>(&'a self, request: PromptRequest<'a>) -> PromptFuture<'a> {
        Box::pin(async move {
            let first_item = request.history.iter().next();
            let mut prompt = crate::prepare_prompt_history(request).await?;
            let (projected_history, history_indices) = if let Some(tail) = &self.team_tail {
                let latest = (tail.snapshot)();
                tail.registry.project_with_anchors(
                    &tail.session_id,
                    first_item,
                    prompt.messages,
                    latest,
                )
            } else {
                (prompt.messages, None)
            };
            let context = self
                .agent_context
                .as_ref()
                .map_or(&[][..], |context| context.messages());
            let prefix_len = self.prefix.len() + context.len();
            let mut prefix = Vec::with_capacity(prefix_len + projected_history.len());
            prefix.extend_from_slice(&self.prefix);
            prefix.extend_from_slice(context);
            prefix.extend(projected_history);
            prompt.messages = prefix;
            prompt.history_indices = history_indices
                .map(|indices| indices.into_iter().map(|i| prefix_len + i).collect());
            Ok(prompt)
        })
    }
}

#[cfg(test)]
#[path = "prompt_tests.rs"]
mod tests;
