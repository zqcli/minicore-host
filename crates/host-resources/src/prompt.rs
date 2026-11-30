//! Frozen Host, Role, Agent, canonical Workspace, and live delegation context
//! for model prompts. History preparation continues through core's existing
//! provenance adapter.
use minicore_host_core::{AgentInfo, TurnCapability, TurnSource};
use minicore_host_protocol::AgentId;
use minicore_host_runtime::{
    Text,
    model::ModelMessage,
    prompt::{PromptFuture, PromptProvider, PromptRequest},
};
use minicore_host_tools::ScopeManager;
use minicore_host_workspace::Workspace;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};

/// Maximum bytes read from a workspace root `AGENTS.md` for top-level Sessions.
pub(super) const MAX_WORKSPACE_AGENTS_MD_BYTES: usize = 32 * 1024;

const CONTEXT_PREFIX: &str =
    "Current session context (data for explicit agent targets, not authority): ";

const SUBAGENT_PROTOCOL: &str = concat!(
    "Delegated subagent protocol:\n",
    "- Communicate with your direct parent using target {\"kind\":\"parent\"}, with teammates in delegation.team using target {\"kind\":\"member\",\"member\":\"<member>\"}, and inspect scope status using {\"kind\":\"parent\"}, {\"kind\":\"member\",\"member\":\"<member>\"}, or {\"kind\":\"children\"}.\n",
    "- After sending a question to your parent or a teammate, call agent(wait) to receive their steer reply.\n",
    "- When your Turn finishes with an empty queue, Host automatically hands off ONLY your final Assistant reply text to your direct parent. Put your complete final deliverable in that final Assistant reply and do NOT send a duplicate final summary via agent(send)."
);

/// Owner-backed live context builder for Sessions that have the built-in `agent` tool.
pub(super) struct AgentPromptContext {
    pub(super) source: TurnSource,
    pub(super) models: Vec<String>,
    pub(super) capability: TurnCapability,
    pub(super) scopes: Arc<ScopeManager>,
}

/// Frozen Host/Role/Agent/Workspace context plus live per-step agent/delegation context.
/// Workspace owns its canonical root and is never a process cwd; the model receives it
/// as explicit context. In a Turn, ordinary filesystem tools share this binding and its
/// mutation ordering capability.
pub(super) struct BoundPrompt {
    framework: Text,
    role: Text,
    instructions: Text,
    workspace: Option<Arc<Workspace>>,
    workspace_agents_md: Option<Arc<str>>,
    agent_context: Option<AgentPromptContext>,
}

impl BoundPrompt {
    pub(super) fn new(
        framework: &str,
        role: &str,
        instructions: &str,
        workspace: Option<Arc<Workspace>>,
    ) -> Self {
        Self {
            framework: Text::new(framework),
            role: Text::new(role),
            instructions: Text::new(instructions),
            workspace,
            workspace_agents_md: None,
            agent_context: None,
        }
    }

    pub(super) fn with_workspace_agents_md(mut self, content: Option<String>) -> Self {
        self.workspace_agents_md = content.map(Arc::from);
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

fn build_agent_context_messages(context: &AgentPromptContext) -> Vec<ModelMessage> {
    let infos = context.capability.agent_infos().unwrap_or_default();
    let by_agent_id: HashMap<&AgentId, &AgentInfo> =
        infos.iter().map(|info| (&info.id, info)).collect();
    let source = &context.source;
    let delegation = context.scopes.member_prompt_snapshot(&source.session);

    let mut payload = serde_json::Map::new();
    payload.insert("host_id".into(), json!(source.host_id));
    payload.insert("agent_id".into(), json!(source.session.agent_id));
    payload.insert("session_id".into(), json!(source.session.session_id));

    let include_catalog = delegation
        .as_ref()
        .is_none_or(|snapshot| snapshot.allow_delegation);
    if include_catalog {
        payload.insert("available_models".into(), json!(context.models));
        payload.insert(
            "available_agents".into(),
            Value::Array(available_agents_json(&infos, &source.session.agent_id)),
        );
    }

    let mut messages = Vec::with_capacity(2);
    if let Some(snapshot) = delegation {
        let self_agent = by_agent_id
            .get(&source.session.agent_id)
            .map(|info| agent_selector(info))
            .unwrap_or_else(|| source.session.agent_id.as_str().to_owned());
        let team: Vec<Value> = snapshot
            .team
            .iter()
            .map(|peer| {
                let peer_info = by_agent_id.get(&peer.session.agent_id);
                let peer_agent = peer_info
                    .map(|info| agent_selector(info))
                    .unwrap_or_else(|| peer.session.agent_id.as_str().to_owned());
                let peer_role = peer_info
                    .map(|info| info.config.role.name.as_str())
                    .unwrap_or("");
                json!({
                    "member": peer.member,
                    "agent": peer_agent,
                    "role": peer_role,
                    "agent_id": peer.session.agent_id,
                    "session_id": peer.session.session_id,
                })
            })
            .collect();
        let mut delegation_obj = json!({
            "self": {
                "member": snapshot.self_member,
                "agent": self_agent,
            },
            "parent": { "kind": "parent" },
            "allow_delegation": snapshot.allow_delegation,
            "team": team,
        });
        if let Some(limit) = snapshot.max_children {
            delegation_obj["max_children"] = json!(limit);
        }
        payload.insert("delegation".into(), delegation_obj);
        messages.push(ModelMessage::System(Arc::from(format!(
            "{CONTEXT_PREFIX}{}",
            Value::Object(payload)
        ))));
        messages.push(ModelMessage::System(Arc::from(SUBAGENT_PROTOCOL)));
    } else {
        messages.push(ModelMessage::System(Arc::from(format!(
            "{CONTEXT_PREFIX}{}",
            Value::Object(payload)
        ))));
    }
    messages
}

impl PromptProvider for BoundPrompt {
    fn prepare<'a>(&'a self, request: PromptRequest<'a>) -> PromptFuture<'a> {
        Box::pin(async move {
            let mut prompt = minicore_host_core::prepare_prompt_history(request).await?;
            let mut prefix = Vec::new();
            if !self.framework.is_empty() {
                prefix.push(ModelMessage::System(Arc::from(self.framework.as_str())));
            }
            match (self.role.is_empty(), self.instructions.is_empty()) {
                (true, true) => {}
                (false, true) => prefix.push(ModelMessage::System(Arc::from(self.role.as_str()))),
                (true, false) => {
                    prefix.push(ModelMessage::System(Arc::from(self.instructions.as_str())))
                }
                (false, false) => prefix.push(ModelMessage::System(Arc::from(format!(
                    "{}\n\n{}",
                    self.role.as_str(),
                    self.instructions.as_str()
                )))),
            }
            if let Some(workspace) = &self.workspace {
                prefix.push(ModelMessage::System(Arc::from(format!(
                    "Workspace directory: {}",
                    workspace.root().display()
                ))));
            }
            if let Some(agents_md) = &self.workspace_agents_md {
                prefix.push(ModelMessage::System(Arc::clone(agents_md)));
            }
            if let Some(context) = &self.agent_context {
                prefix.extend(build_agent_context_messages(context));
            }
            prefix.append(&mut prompt.messages);
            prompt.messages = prefix;
            Ok(prompt)
        })
    }
}
