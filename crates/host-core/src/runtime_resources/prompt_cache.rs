//! In-memory per-Session prompt prefix cache shared across `host.reload`
//! publications to preserve prefix KV cache until compaction.

use minicore_host_protocol::{
    AgentSource, Role, SessionConfig, SessionId, ToolBinding, WorkspaceRef,
};
use minicore_host_runtime::model::ModelMessage;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

/// Session-local structural key for pinned prompt prefixes. Changes to any of
/// these fields (for example via explicit `session.update`) immediately bust
/// the Session's pinned prefix, whereas Host-level prompt/catalog reloads keep
/// existing Sessions pinned until their next compaction boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PrefixConfigKey {
    source: AgentSource,
    pub(super) role: Role,
    pub(super) instructions: String,
    workspace: Option<WorkspaceRef>,
    tools: Vec<ToolBinding>,
}

impl PrefixConfigKey {
    pub(super) fn from_config(config: &SessionConfig) -> Self {
        Self {
            source: config.source.clone(),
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
