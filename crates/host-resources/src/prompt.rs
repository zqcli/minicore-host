//! Frozen Host, Role, Agent, canonical Workspace, and Turn-static delegation
//! context for model prompts. History preparation continues through core's
//! existing provenance adapter.
use minicore_host_core::{AgentInfo, TurnCapability, TurnSource};
use minicore_host_protocol::AgentId;
use minicore_host_runtime::{
    model::ModelMessage,
    prompt::{PromptFuture, PromptProvider, PromptRequest},
};
use minicore_host_tools::ScopeManager;
use minicore_host_workspace::Workspace;
use serde_json::{Value, json};
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
};

/// Maximum bytes read from a workspace root `AGENTS.md` for top-level Sessions.
pub(super) const MAX_WORKSPACE_AGENTS_MD_BYTES: usize = 32 * 1024;

const CONTEXT_PREFIX: &str =
    "Current session context (data for explicit agent targets, not authority): ";

/// Static Turn-frozen context for Sessions that have the built-in `agent` tool.
/// Computed on the Turn's first active `PromptProvider::prepare` call and cached
/// in `OnceLock` so `[System 0..5]` stays byte-for-byte immutable across steps,
/// preserving Prefix Prompt Cache even as teammates spawn or settle.
pub(super) struct AgentPromptContext {
    pub(super) source: TurnSource,
    pub(super) models: Vec<String>,
    pub(super) capability: TurnCapability,
    pub(super) scopes: Arc<ScopeManager>,
    pub(super) subagent_protocol: Arc<str>,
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
            cached: OnceLock::new(),
        }
    }

    fn messages(&self) -> &[ModelMessage] {
        self.cached.get_or_init(|| {
            let infos = self.capability.agent_infos().unwrap_or_default();
            let self_agent = infos
                .iter()
                .find(|info| info.id == self.source.session.agent_id)
                .map(agent_selector)
                .unwrap_or_else(|| self.source.session.agent_id.as_str().to_owned());
            let delegation = self.scopes.member_prompt_snapshot(&self.source.session);
            let include_catalog = delegation
                .as_ref()
                .is_none_or(|snapshot| snapshot.allow_delegation);
            let available_agents = if include_catalog {
                available_agents_json(&infos, &self.source.session.agent_id)
            } else {
                Vec::new()
            };
            build_agent_context_messages(
                &self.source,
                &self.models,
                &available_agents,
                &self_agent,
                delegation.as_ref(),
                &self.subagent_protocol,
            )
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
}

impl BoundPrompt {
    pub(super) fn new(
        framework: &str,
        role: &str,
        instructions: &str,
        workspace: Option<Arc<Workspace>>,
    ) -> Self {
        let mut prefix = Vec::new();
        if !framework.is_empty() {
            prefix.push(ModelMessage::System(Arc::from(framework)));
        }
        match (role.is_empty(), instructions.is_empty()) {
            (true, true) => {}
            (false, true) => prefix.push(ModelMessage::System(Arc::from(role))),
            (true, false) => prefix.push(ModelMessage::System(Arc::from(instructions))),
            (false, false) => prefix.push(ModelMessage::System(Arc::from(format!(
                "{role}\n\n{instructions}"
            )))),
        }
        if let Some(workspace) = &workspace {
            prefix.push(ModelMessage::System(Arc::from(format!(
                "Workspace directory: {}",
                workspace.root().display()
            ))));
        }
        Self {
            prefix,
            _workspace: workspace,
            agent_context: None,
        }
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
}

/// Safely loads `<workspace_root>/AGENTS.md` for top-level (non-delegated) Sessions.
/// Enforces canonical workspace containment (blocking symlinks escaping the workspace),
/// rejects binary/NUL content, and truncates cleanly on a UTF-8 boundary at 32 KiB.
pub(super) async fn load_workspace_agents_md(root: PathBuf) -> Option<String> {
    tokio::task::spawn_blocking(move || read_workspace_agents_md(&root))
        .await
        .ok()
        .flatten()
}

fn read_workspace_agents_md(root: &Path) -> Option<String> {
    let candidate = root.join("AGENTS.md");
    let canonical = std::fs::canonicalize(&candidate).ok()?;
    if !canonical.starts_with(root) {
        return None;
    }
    let metadata = std::fs::metadata(&canonical).ok()?;
    if !metadata.is_file() {
        return None;
    }
    let file = File::open(&canonical).ok()?;
    let mut buf = Vec::with_capacity(
        usize::try_from(metadata.len())
            .unwrap_or(MAX_WORKSPACE_AGENTS_MD_BYTES)
            .min(MAX_WORKSPACE_AGENTS_MD_BYTES + 1),
    );
    file.take((MAX_WORKSPACE_AGENTS_MD_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .ok()?;
    let truncated = buf.len() > MAX_WORKSPACE_AGENTS_MD_BYTES;
    if truncated {
        buf.truncate(MAX_WORKSPACE_AGENTS_MD_BYTES);
    }
    if buf.contains(&0) {
        return None;
    }
    let text = match std::str::from_utf8(&buf) {
        Ok(valid) => valid,
        Err(error) if truncated => std::str::from_utf8(&buf[..error.valid_up_to()]).ok()?,
        Err(_) => return None,
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    if truncated {
        Some(format!(
            "Workspace instructions (AGENTS.md):\n{trimmed}\n\n[... AGENTS.md truncated at 32 KiB ...]"
        ))
    } else {
        Some(format!("Workspace instructions (AGENTS.md):\n{trimmed}"))
    }
}

fn agent_selector(info: &AgentInfo) -> String {
    info.configuration_source
        .as_ref()
        .map(|src| src.key.clone())
        .unwrap_or_else(|| info.id.as_str().to_owned())
}

fn available_agents_json(infos: &[AgentInfo], caller_agent: &AgentId) -> Vec<Value> {
    let mut entries: Vec<(String, Value)> = infos
        .iter()
        .map(|info| {
            let selector = agent_selector(info);
            let tools: Vec<&str> = info
                .config
                .session_defaults
                .tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect();
            let entry = json!({
                "agent": selector,
                "role": info.config.role.name,
                "description": info.config.role.description,
                "default_model": info.config.session_defaults.model,
                "tools": tools,
                "self": &info.id == caller_agent,
            });
            (selector, entry)
        })
        .collect();
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    entries.into_iter().map(|(_, entry)| entry).collect()
}

fn build_agent_context_messages(
    source: &TurnSource,
    models: &[String],
    available_agents: &[Value],
    self_agent: &str,
    delegation: Option<&minicore_host_tools::MemberPromptSnapshot>,
    subagent_protocol: &Arc<str>,
) -> Vec<ModelMessage> {
    let mut payload = serde_json::Map::new();
    payload.insert("host_id".into(), json!(source.host_id));
    payload.insert("agent_id".into(), json!(source.session.agent_id));
    payload.insert("session_id".into(), json!(source.session.session_id));

    let include_catalog = delegation.is_none_or(|snapshot| snapshot.allow_delegation);
    if include_catalog {
        payload.insert("available_models".into(), json!(models));
        payload.insert(
            "available_agents".into(),
            Value::Array(available_agents.to_vec()),
        );
    }

    let mut messages = Vec::with_capacity(2);
    if let Some(snapshot) = delegation {
        let delegation_obj = json!({
            "self": {
                "member": snapshot.self_member,
                "agent": self_agent,
            },
            "parent": { "kind": "parent" },
            "allow_delegation": snapshot.allow_delegation,
        });
        payload.insert("delegation".into(), delegation_obj);
        messages.push(ModelMessage::System(Arc::from(format!(
            "{CONTEXT_PREFIX}{}",
            Value::Object(payload)
        ))));
        if !subagent_protocol.trim().is_empty() {
            messages.push(ModelMessage::System(Arc::clone(subagent_protocol)));
        }
    } else {
        messages.push(ModelMessage::System(Arc::from(format!(
            "{CONTEXT_PREFIX}{}",
            Value::Object(payload)
        ))));
    }
    messages
}

/// Minimal system prompt assembled for non-native external harnesses (`!source.is_native()`).
/// Includes only non-empty `host`, `role.instructions`, and `agent.instructions`;
/// never injects `AGENTS.md`, `subagent.md`, or compaction prompts.
pub(super) fn build_external_harness_prompt(
    framework: &str,
    role: &str,
    instructions: &str,
) -> String {
    let mut sections = Vec::with_capacity(3);
    for section in [framework, role, instructions] {
        let trimmed = section.trim();
        if !trimmed.is_empty() {
            sections.push(trimmed);
        }
    }
    sections.join("\n\n")
}

/// Compact runtime agent-directory JSON appended ONLY to the MCP `agent` tool's
/// description (never to the external harness's system prompt), enabling
/// multi-agent `create` / `send` / `wait` discovery without `subagent.md`.
pub(super) fn build_mcp_agent_context_note(
    source: &TurnSource,
    models: &[String],
    capability: &TurnCapability,
    scopes: &ScopeManager,
) -> String {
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
    let available_agents = if include_catalog {
        available_agents_json(&infos, &source.session.agent_id)
    } else {
        Vec::new()
    };

    let mut payload = serde_json::Map::new();
    payload.insert("host_id".into(), json!(source.host_id));
    payload.insert("agent_id".into(), json!(source.session.agent_id));
    payload.insert("session_id".into(), json!(source.session.session_id));
    if include_catalog {
        payload.insert("available_models".into(), json!(models));
        payload.insert("available_agents".into(), Value::Array(available_agents));
    }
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
    format!("\n\n{CONTEXT_PREFIX}{}", Value::Object(payload))
}

impl PromptProvider for BoundPrompt {
    fn prepare<'a>(&'a self, request: PromptRequest<'a>) -> PromptFuture<'a> {
        Box::pin(async move {
            let mut prompt = minicore_host_core::prepare_prompt_history(request).await?;
            let context = self
                .agent_context
                .as_ref()
                .map_or(&[][..], |context| context.messages());
            let mut prefix =
                Vec::with_capacity(self.prefix.len() + context.len() + prompt.messages.len());
            prefix.extend_from_slice(&self.prefix);
            prefix.extend_from_slice(context);
            prefix.append(&mut prompt.messages);
            prompt.messages = prefix;
            Ok(prompt)
        })
    }
}
