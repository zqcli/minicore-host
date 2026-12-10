//! Frozen Host, Role, Agent, canonical Workspace, and Turn-static delegation
//! context for model prompts. History preparation continues through core's
//! existing provenance adapter.
use minicore_host_core::{AgentInfo, TurnCapability, TurnSource};
use minicore_host_protocol::{
    AgentId, AgentSource, Role, SessionConfig, SessionId, ToolBinding, WorkspaceRef,
};
use minicore_host_runtime::{
    HistoryItem,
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
    sync::{Arc, Mutex, OnceLock},
};

/// Maximum bytes read from a workspace root `AGENTS.md` for top-level Sessions.
pub(super) const MAX_WORKSPACE_AGENTS_MD_BYTES: usize = 32 * 1024;

fn wrap_tag(tag: &str, body: &str) -> String {
    format!("<{tag}>\n{}\n</{tag}>", body.trim())
}

fn build_host_instructions(framework: &str) -> String {
    wrap_tag("host_instructions", framework)
}

fn wrap_session_context(payload: &serde_json::Map<String, Value>) -> String {
    format!(
        "<session_context>\n{}\n</session_context>",
        Value::Object(payload.clone())
    )
}

/// Session-local structural key for pinned prompt prefixes. Changes to any of
/// these fields (for example via explicit `session.update`) immediately bust
/// the Session's pinned prefix, whereas Host-level prompt/catalog reloads keep
/// existing Sessions pinned until their next compaction boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PrefixConfigKey {
    source: AgentSource,
    role: Role,
    instructions: String,
    workspace: Option<WorkspaceRef>,
    tools: Vec<ToolBinding>,
}

impl PrefixConfigKey {
    pub(super) fn from_config(config: &SessionConfig) -> Self {
        Self {
            source: config.source,
            role: config.role.clone(),
            instructions: config.instructions.clone(),
            workspace: config.workspace.clone(),
            tools: config.tools.clone(),
        }
    }
}

enum PinnedSessionPrefix {
    Native {
        key: PrefixConfigKey,
        prefix: Vec<ModelMessage>,
        agent_context: Option<Vec<ModelMessage>>,
    },
    External {
        key: PrefixConfigKey,
        system_prompt_append: String,
    },
}

/// In-memory per-Session prompt prefix cache shared across `host.reload`
/// publications. Existing Sessions retain their bound prompt prefix across
/// reloads to preserve Prefix KV Cache, and invalidate on compaction so the
/// next model request reassembles from current Host/Agent configuration.
#[derive(Clone, Default)]
pub(super) struct SessionPrefixCache {
    sessions: Arc<Mutex<HashMap<SessionId, PinnedSessionPrefix>>>,
}

impl SessionPrefixCache {
    pub(super) fn get_native_prefix(
        &self,
        session_id: &SessionId,
        key: &PrefixConfigKey,
    ) -> Option<Vec<ModelMessage>> {
        let map = self.sessions.lock().expect("session prefix cache poisoned");
        match map.get(session_id) {
            Some(PinnedSessionPrefix::Native {
                key: stored,
                prefix,
                ..
            }) if stored == key => Some(prefix.clone()),
            _ => None,
        }
    }

    pub(super) fn set_native_prefix(
        &self,
        session_id: SessionId,
        key: PrefixConfigKey,
        prefix: Vec<ModelMessage>,
    ) {
        let mut map = self.sessions.lock().expect("session prefix cache poisoned");
        let existing_agent_context = match map.get(&session_id) {
            Some(PinnedSessionPrefix::Native {
                key: stored,
                prefix: stored_prefix,
                agent_context,
            }) if stored == &key && stored_prefix == &prefix => agent_context.clone(),
            _ => None,
        };
        map.insert(
            session_id,
            PinnedSessionPrefix::Native {
                key,
                prefix,
                agent_context: existing_agent_context,
            },
        );
    }

    pub(super) fn get_native_agent_context(
        &self,
        session_id: &SessionId,
        key: &PrefixConfigKey,
    ) -> Option<Vec<ModelMessage>> {
        let map = self.sessions.lock().expect("session prefix cache poisoned");
        match map.get(session_id) {
            Some(PinnedSessionPrefix::Native {
                key: stored,
                agent_context: Some(messages),
                ..
            }) if stored == key => Some(messages.clone()),
            _ => None,
        }
    }

    pub(super) fn set_native_agent_context(
        &self,
        session_id: &SessionId,
        key: &PrefixConfigKey,
        messages: Vec<ModelMessage>,
    ) {
        let mut map = self.sessions.lock().expect("session prefix cache poisoned");
        if let Some(PinnedSessionPrefix::Native {
            key: stored,
            agent_context,
            ..
        }) = map.get_mut(session_id)
            && stored == key
        {
            *agent_context = Some(messages);
        }
    }

    pub(super) fn get_external(
        &self,
        session_id: &SessionId,
        key: &PrefixConfigKey,
    ) -> Option<String> {
        let map = self.sessions.lock().expect("session prefix cache poisoned");
        match map.get(session_id) {
            Some(PinnedSessionPrefix::External {
                key: stored,
                system_prompt_append,
            }) if stored == key => Some(system_prompt_append.clone()),
            _ => None,
        }
    }

    pub(super) fn set_external(
        &self,
        session_id: SessionId,
        key: PrefixConfigKey,
        system_prompt_append: String,
    ) {
        self.sessions
            .lock()
            .expect("session prefix cache poisoned")
            .insert(
                session_id,
                PinnedSessionPrefix::External {
                    key,
                    system_prompt_append,
                },
            );
    }

    pub(super) fn invalidate(&self, session_id: &SessionId) {
        self.sessions
            .lock()
            .expect("session prefix cache poisoned")
            .remove(session_id);
    }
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
            let messages = build_agent_context_messages(
                &self.source,
                &self.models,
                &available_agents,
                &self_agent,
                delegation.as_ref(),
                &self.subagent_protocol,
            );
            if let Some((cache, session_id, key)) = &self.pin {
                cache.set_native_agent_context(session_id, key, messages.clone());
            }
            messages
        })
    }
}

#[derive(Default)]
struct TeamTailState {
    last_sent: Option<String>,
    /// Append-only `(after_history_len, block)` anchors so previously emitted
    /// `<current-team>` blocks stay at their exact historical index and never
    /// mutate earlier prompt prefixes.
    anchors: Vec<(usize, Arc<str>)>,
    first_item_marker: Option<String>,
}

/// Per-Session append-only `<current-team>` projection state shared across
/// Turns (and across reloads) without mutating persisted Session history.
#[derive(Clone, Default)]
pub(super) struct TeamTailRegistry {
    sessions: Arc<Mutex<HashMap<SessionId, TeamTailState>>>,
}

impl TeamTailRegistry {
    pub(super) fn remove(&self, session_id: &SessionId) {
        self.sessions
            .lock()
            .expect("team tail mutex poisoned")
            .remove(session_id);
    }

    fn project_with_anchors(
        &self,
        session_id: &SessionId,
        history: &[HistoryItem],
        mut projected: Vec<ModelMessage>,
        latest_block: Option<String>,
    ) -> (Vec<ModelMessage>, Option<Vec<usize>>) {
        let msg_len = projected.len();
        let first_marker = history.first().map(history_head_marker);
        let anchors_snapshot = {
            let mut map = self.sessions.lock().expect("team tail mutex poisoned");
            let state = map.entry(session_id.clone()).or_default();
            // Reset anchors if compaction shortened or replaced the history head.
            let head_changed =
                state.first_item_marker.is_some() && state.first_item_marker != first_marker;
            let shrunk = state.anchors.last().is_some_and(|(pos, _)| *pos > msg_len);
            if head_changed || shrunk {
                state.anchors.clear();
                state.last_sent = None;
            }
            if state.first_item_marker.is_none() || head_changed {
                state.first_item_marker = first_marker;
            }
            if let Some(block) = latest_block
                && state.last_sent.as_deref() != Some(block.as_str())
            {
                state.last_sent = Some(block.clone());
                let shared: Arc<str> = Arc::from(block);
                if let Some((pos, existing)) = state.anchors.last_mut()
                    && *pos == msg_len
                {
                    *existing = shared;
                } else {
                    state.anchors.push((msg_len, shared));
                }
            }
            if state.anchors.is_empty() {
                return (projected, None);
            }
            state.anchors.clone()
        };

        let mut out = Vec::with_capacity(projected.len() + anchors_snapshot.len());
        let mut indices = Vec::with_capacity(projected.len());
        let mut anchor_idx = 0;
        let total = projected.len();
        let mut iter = projected.drain(..);
        for item_idx in 0..=total {
            while anchor_idx < anchors_snapshot.len() && anchors_snapshot[anchor_idx].0 == item_idx
            {
                out.push(ModelMessage::User(Arc::clone(
                    &anchors_snapshot[anchor_idx].1,
                )));
                anchor_idx += 1;
            }
            if let Some(msg) = iter.next() {
                indices.push(out.len());
                out.push(msg);
            }
        }
        while anchor_idx < anchors_snapshot.len() {
            out.push(ModelMessage::User(Arc::clone(
                &anchors_snapshot[anchor_idx].1,
            )));
            anchor_idx += 1;
        }
        (out, Some(indices))
    }
}

fn history_head_marker(item: &HistoryItem) -> String {
    match item {
        HistoryItem::Summary(s) => format!("summary:{}", s.content.as_str()),
        HistoryItem::User(u) => format!("user:{}", u.loop_id),
        HistoryItem::Assistant(a) => format!("assistant:{}:{}", a.loop_id, a.request_index),
        HistoryItem::ToolResult(t) => format!("tool:{}:{}", t.loop_id, t.call_id),
    }
}

struct TeamTailAttachment {
    session_id: SessionId,
    registry: TeamTailRegistry,
    snapshot: Arc<dyn Fn() -> Option<String> + Send + Sync>,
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
        match (role.trim().is_empty(), instructions.trim().is_empty()) {
            (true, true) => {}
            (false, true) => prefix.push(ModelMessage::System(Arc::from(wrap_tag(
                "role_instructions",
                role,
            )))),
            (true, false) => prefix.push(ModelMessage::System(Arc::from(wrap_tag(
                "agent_instructions",
                instructions,
            )))),
            (false, false) => prefix.push(ModelMessage::System(Arc::from(format!(
                "{}\n\n{}",
                wrap_tag("role_instructions", role),
                wrap_tag("agent_instructions", instructions),
            )))),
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
            "<workspace_instructions source=\"AGENTS.md\">\n{trimmed}\n\n[... AGENTS.md truncated at 32 KiB ...]\n</workspace_instructions>"
        ))
    } else {
        Some(format!(
            "<workspace_instructions source=\"AGENTS.md\">\n{trimmed}\n</workspace_instructions>"
        ))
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
        messages.push(ModelMessage::System(Arc::from(wrap_session_context(
            &payload,
        ))));
        if !subagent_protocol.trim().is_empty() {
            messages.push(ModelMessage::System(Arc::from(wrap_tag(
                "subagent_protocol",
                subagent_protocol,
            ))));
        }
    } else {
        messages.push(ModelMessage::System(Arc::from(wrap_session_context(
            &payload,
        ))));
    }
    messages
}

/// Structured system prompt assembled for non-native external harnesses (`!source.is_native()`).
/// Includes XML-segmented `<host_instructions>`, `<role_instructions>`, `<agent_instructions>`,
/// and `<session_context>` (plus `<subagent_protocol>` only when delegated); never injects
/// `<workspace_context>`, `AGENTS.md`, or compaction prompts.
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
    if !role.trim().is_empty() {
        sections.push(wrap_tag("role_instructions", role));
    }
    if !instructions.trim().is_empty() {
        sections.push(wrap_tag("agent_instructions", instructions));
    }
    if let Some(ctx) = agent_context {
        let trimmed = ctx.trim();
        if !trimmed.is_empty() {
            sections.push(trimmed.to_owned());
        }
    }
    sections.join("\n\n")
}

/// Builds the `<session_context>` block and optional `delegation` snapshot
/// shared by both external harness `systemPrompt.append` and the MCP `agent`
/// tool fallback description.
fn render_external_agent_context_json(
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
    (wrap_session_context(&payload), is_delegated)
}

/// Runtime `<session_context>` + optional `<subagent_protocol>` section injected
/// into an external harness's `systemPrompt.append`. Includes `<subagent_protocol>`
/// ONLY when the current session is a delegated child member (matching native).
pub(super) fn build_external_harness_agent_context(
    source: &TurnSource,
    models: &[String],
    capability: &TurnCapability,
    scopes: &ScopeManager,
    subagent_protocol: &str,
) -> String {
    let (context_block, is_delegated) =
        render_external_agent_context_json(source, models, capability, scopes);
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
/// description ONLY when an external harness does not advertise
/// `systemPrompt.append` support.
pub(super) fn build_mcp_agent_context_note(
    source: &TurnSource,
    models: &[String],
    capability: &TurnCapability,
    scopes: &ScopeManager,
) -> String {
    let (context_line, _) = render_external_agent_context_json(source, models, capability, scopes);
    format!("\n\n{context_line}")
}

impl PromptProvider for BoundPrompt {
    fn prepare<'a>(&'a self, request: PromptRequest<'a>) -> PromptFuture<'a> {
        Box::pin(async move {
            let history_items: Vec<HistoryItem> = request.history.iter().cloned().collect();
            let mut prompt = minicore_host_core::prepare_prompt_history(request).await?;
            let (projected_history, history_indices) = if let Some(tail) = &self.team_tail {
                let latest = (tail.snapshot)();
                tail.registry.project_with_anchors(
                    &tail.session_id,
                    &history_items,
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
mod tests {
    use super::*;
    use minicore_host_runtime::history::{SummaryHistory, UserHistory, UserMessageKind};
    use minicore_host_runtime::{LoopId, Text, UserInput};

    fn user_item(text: &str) -> HistoryItem {
        HistoryItem::User(UserHistory {
            loop_id: LoopId::new().unwrap(),
            kind: UserMessageKind::Prompt,
            input: UserInput::text(text).unwrap(),
        })
    }

    fn summary_item(text: &str) -> HistoryItem {
        HistoryItem::Summary(SummaryHistory {
            content: Text::new(text),
        })
    }

    fn user_msg(text: &str) -> ModelMessage {
        ModelMessage::user(text).unwrap()
    }

    #[test]
    fn team_tail_registry_anchors_append_only_and_resets_on_compaction() {
        let registry = TeamTailRegistry::default();
        let session_id = "0123456789abcdefghjk".parse::<SessionId>().unwrap();

        // Step 0: no subagents -> zero overhead, no extra message.
        let u0 = user_item("start");
        let h0 = vec![u0.clone()];
        let (out0, idx0) =
            registry.project_with_anchors(&session_id, &h0, vec![user_msg("start")], None);
        assert_eq!(out0, vec![user_msg("start")]);
        assert_eq!(idx0, None);

        // Step 1: subagent spawned -> appended at tail (index 1).
        let snap1 = "<current-team>\ncapacity: 1/12 (running=1, idle=0, closed=0)\n- w1 | state=running\n</current-team>";
        let (out1, idx1) = registry.project_with_anchors(
            &session_id,
            &h0,
            vec![user_msg("start")],
            Some(snap1.to_owned()),
        );
        assert_eq!(out1, vec![user_msg("start"), user_msg(snap1)]);
        assert_eq!(idx1, Some(vec![0]));

        // Step 2: history grows, snapshot unchanged -> snap1 stays anchored at index 1, nothing new appended.
        let h2 = vec![u0, user_item("follow")];
        let (out2, idx2) = registry.project_with_anchors(
            &session_id,
            &h2,
            vec![user_msg("start"), user_msg("follow")],
            Some(snap1.to_owned()),
        );
        assert_eq!(
            out2,
            vec![user_msg("start"), user_msg(snap1), user_msg("follow")]
        );
        assert_eq!(idx2, Some(vec![0, 2]));

        // Step 3: snapshot changes -> snap1 stays verbatim at index 1, snap2 appended at tail!
        let snap2 = "<current-team>\ncapacity: 0/12 (running=0, idle=1, closed=0)\n- w1 | state=idle\n</current-team>";
        let (out3, idx3) = registry.project_with_anchors(
            &session_id,
            &h2,
            vec![user_msg("start"), user_msg("follow")],
            Some(snap2.to_owned()),
        );
        assert_eq!(
            out3,
            vec![
                user_msg("start"),
                user_msg(snap1),
                user_msg("follow"),
                user_msg(snap2),
            ]
        );
        assert_eq!(idx3, Some(vec![0, 2]));

        // Step 4: compaction replaces head with Summary -> old anchors cleared, latest snap2 appended cleanly at tail.
        let compacted = vec![summary_item("sum-1"), user_item("resume")];
        let (out4, idx4) = registry.project_with_anchors(
            &session_id,
            &compacted,
            vec![
                ModelMessage::system("<compaction-summary>\nsum-1\n</compaction-summary>").unwrap(),
                user_msg("resume"),
            ],
            Some(snap2.to_owned()),
        );
        assert_eq!(
            out4,
            vec![
                ModelMessage::system("<compaction-summary>\nsum-1\n</compaction-summary>").unwrap(),
                user_msg("resume"),
                user_msg(snap2),
            ]
        );
        assert_eq!(idx4, Some(vec![0, 1]));
    }

    #[test]
    fn external_harness_prompt_wraps_layers_in_snake_case_tags() {
        let prompt = build_external_harness_prompt(
            "HOST RULE",
            "ROLE RULE",
            "AGENT RULE",
            Some("<session_context>\n{\"host_id\":\"h1\"}\n</session_context>"),
        );
        assert!(prompt.contains("<host_instructions>\nHOST RULE\n</host_instructions>"));
        assert!(prompt.contains("<role_instructions>\nROLE RULE\n</role_instructions>"));
        assert!(prompt.contains("<agent_instructions>\nAGENT RULE\n</agent_instructions>"));
        assert!(prompt.contains("<session_context>\n{\"host_id\":\"h1\"}\n</session_context>"));
    }
}
