//! Built-in default prompt templates and resolved Host prompt configuration.
use minicore_host_protocol::Fault;
use serde::{Deserialize, Serialize};
use std::sync::OnceLock;

use crate::config::invalid;

const RAW_HOST_PROMPT: &str = include_str!("../../prompts/host.md");
const RAW_SUBAGENT_PROMPT: &str = include_str!("../../prompts/subagent.md");
const RAW_COMPACTION_PROMPT: &str = include_str!("../../prompts/compaction.md");
const RAW_COMPACTION_CONTINUATION_PROMPT: &str =
    include_str!("../../prompts/compaction-continuation.md");
const RAW_CODING_ROLE_PROMPT: &str = include_str!("../../prompts/role-coding.md");

fn normalize_default_template(slot: &'static OnceLock<String>, raw: &'static str) -> &'static str {
    slot.get_or_init(|| {
        raw.replace("\r\n", "\n")
            .trim_end_matches(['\r', '\n'])
            .to_owned()
    })
    .as_str()
}

/// Built-in default Host prompt written by configuration scaffolding.
pub fn default_host_prompt() -> &'static str {
    static TEXT: OnceLock<String> = OnceLock::new();
    normalize_default_template(&TEXT, RAW_HOST_PROMPT)
}

/// Built-in default delegated subagent collaboration protocol prompt.
pub fn default_subagent_prompt() -> &'static str {
    static TEXT: OnceLock<String> = OnceLock::new();
    normalize_default_template(&TEXT, RAW_SUBAGENT_PROMPT)
}

/// Built-in default context compaction system prompt.
pub fn default_compaction_prompt() -> &'static str {
    static TEXT: OnceLock<String> = OnceLock::new();
    normalize_default_template(&TEXT, RAW_COMPACTION_PROMPT)
}

/// Built-in default mid-turn compaction continuation directive.
pub fn default_compaction_continuation_prompt() -> &'static str {
    static TEXT: OnceLock<String> = OnceLock::new();
    normalize_default_template(&TEXT, RAW_COMPACTION_CONTINUATION_PROMPT)
}

/// Built-in default coding role instructions written by configuration scaffolding.
pub fn default_coding_role_prompt() -> &'static str {
    static TEXT: OnceLock<String> = OnceLock::new();
    normalize_default_template(&TEXT, RAW_CODING_ROLE_PROMPT)
}

/// Resolved plain-text Host prompts.
///
/// File paths exist only in `host.json`; owners and runtime resources receive
/// plain text. `None` on optional fields means use the built-in default prompt.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HostPrompts {
    /// Global Host framework instructions (`System 0`). Empty omits the message.
    /// Native serialization retains empty strings for strict durable-record reads.
    #[serde(default)]
    pub host: String,
    /// Delegated subagent collaboration protocol. `None` uses the built-in default;
    /// `Some("")` explicitly disables protocol injection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent: Option<String>,
    /// Context compaction system prompt. `None` uses the built-in default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<String>,
    /// Mid-turn compaction continuation directive. `None` uses the built-in default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_continuation: Option<String>,
}

impl HostPrompts {
    /// True when all prompt overrides are absent and `host` is empty.
    pub fn is_default(&self) -> bool {
        self.host.is_empty()
            && self.subagent.is_none()
            && self.compaction.is_none()
            && self.compaction_continuation.is_none()
    }

    /// Validates all resolved prompt strings.
    pub fn validate(&self) -> Result<(), Fault> {
        if self.host.contains('\0') {
            return Err(invalid("Host prompt must not contain NUL bytes"));
        }
        if let Some(subagent) = &self.subagent
            && subagent.contains('\0')
        {
            return Err(invalid("subagent prompt must not contain NUL bytes"));
        }
        if let Some(compaction) = &self.compaction
            && (compaction.contains('\0') || compaction.trim().is_empty())
        {
            return Err(invalid(
                "compaction prompt must be nonblank and contain no NUL bytes",
            ));
        }
        if let Some(continuation) = &self.compaction_continuation
            && (continuation.contains('\0') || continuation.trim().is_empty())
        {
            return Err(invalid(
                "compaction continuation prompt must be nonblank and contain no NUL bytes",
            ));
        }
        Ok(())
    }

    /// Effective delegated subagent collaboration protocol prompt.
    pub fn effective_subagent(&self) -> &str {
        match self.subagent.as_deref() {
            Some(prompt) => prompt,
            None => default_subagent_prompt(),
        }
    }

    /// Effective context compaction system prompt.
    pub fn effective_compaction(&self) -> &str {
        match self.compaction.as_deref() {
            Some(prompt) => prompt,
            None => default_compaction_prompt(),
        }
    }

    /// Effective mid-turn compaction continuation directive.
    pub fn effective_compaction_continuation(&self) -> &str {
        match self.compaction_continuation.as_deref() {
            Some(prompt) => prompt,
            None => default_compaction_continuation_prompt(),
        }
    }
}
