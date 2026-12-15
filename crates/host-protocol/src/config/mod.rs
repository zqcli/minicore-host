mod external_agent;
mod patch;

pub use external_agent::*;
pub use patch::*;

use crate::{ValidationError, invalid, validated_dto};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{collections::BTreeSet, fmt, str::FromStr};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ModelRefError {
    InvalidLength,
    InvalidGrammar,
}
impl fmt::Display for ModelRefError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLength => f.write_str("model reference must be 1..=256 bytes"),
            Self::InvalidGrammar => {
                f.write_str("model reference violates its stable symbolic grammar")
            }
        }
    }
}
impl std::error::Error for ModelRefError {}
impl From<ModelRefError> for ValidationError {
    fn from(error: ModelRefError) -> Self {
        Self(error.to_string())
    }
}

/// Preserves Runtime's full reference string, including provider/namespace.
/// The 256-byte grammar restriction is inherited from Runtime, not a Host quota.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ModelRef(Box<str>);
impl ModelRef {
    pub fn new(value: impl AsRef<str>) -> Result<Self, ModelRefError> {
        let value = value.as_ref();
        Self::validate(value)?;
        Ok(Self(value.into()))
    }
    fn validate(value: &str) -> Result<(), ModelRefError> {
        if value.is_empty() || value.len() > 256 {
            return Err(ModelRefError::InvalidLength);
        }
        if !value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b':' | b'/')
        }) {
            return Err(ModelRefError::InvalidGrammar);
        }
        Ok(())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl FromStr for ModelRef {
    type Err = ModelRefError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}
impl TryFrom<String> for ModelRef {
    type Error = ModelRefError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::validate(&value)?;
        Ok(Self(value.into_boxed_str()))
    }
}
impl TryFrom<&str> for ModelRef {
    type Error = ModelRefError;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}
impl AsRef<str> for ModelRef {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}
impl fmt::Display for ModelRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl fmt::Debug for ModelRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
impl Serialize for ModelRef {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.0)
    }
}
impl<'de> Deserialize<'de> for ModelRef {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?
            .try_into()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(
    Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ReasoningPreference {
    #[default]
    Auto,
    Disabled,
    Low,
    Medium,
    High,
    #[serde(rename = "xhigh")]
    XHigh,
    Max,
    Ultra,
}
impl ReasoningPreference {
    pub const ALL: [Self; 8] = [
        Self::Auto,
        Self::Disabled,
        Self::Low,
        Self::Medium,
        Self::High,
        Self::XHigh,
        Self::Max,
        Self::Ultra,
    ];
}

/// Execution policy for this Session's tools, frozen with the next public Turn.
/// An omitted value defaults to `Ask`, including older saved configurations.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalMode {
    Auto,
    #[default]
    Ask,
}

validated_dto!(Role, RoleWire, "RoleWire" {
    name: String,
    description: String,
    #[serde(default)]
    instructions: String,
});
impl Role {
    pub fn validate(&self) -> Result<(), ValidationError> {
        nonblank(&self.name, "role name")
    }
}
impl Default for Role {
    fn default() -> Self {
        Self {
            name: "Assistant".into(),
            description: String::new(),
            instructions: String::new(),
        }
    }
}

validated_dto!(ToolBinding, ToolBindingWire, "ToolBindingWire" { name: String });
impl ToolBinding {
    pub fn validate(&self) -> Result<(), ValidationError> {
        nonblank(&self.name, "tool name")
    }
}
validated_dto!(WorkspaceRef, WorkspaceRefWire, "WorkspaceRefWire" { path: String });
impl WorkspaceRef {
    pub fn validate(&self) -> Result<(), ValidationError> {
        nonblank(&self.path, "workspace path")
    }
}

fn default_compaction_enabled() -> bool {
    true
}
fn default_compaction_trigger_percent() -> u8 {
    95
}
fn default_compaction_target_percent() -> u8 {
    50
}

validated_dto!(CompactionSettings, CompactionSettingsWire, "CompactionSettingsWire" {
    #[serde(default = "default_compaction_enabled")]
    enabled: bool,
    #[serde(default = "default_compaction_trigger_percent")]
    trigger_percent: u8,
    #[serde(default = "default_compaction_target_percent")]
    target_percent: u8,
});
impl Default for CompactionSettings {
    fn default() -> Self {
        Self {
            enabled: default_compaction_enabled(),
            trigger_percent: default_compaction_trigger_percent(),
            target_percent: default_compaction_target_percent(),
        }
    }
}
impl CompactionSettings {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.target_percent == 0
            || self.target_percent >= self.trigger_percent
            || self.trigger_percent > 100
        {
            Err(invalid(
                "compaction requires 0 < target_percent < trigger_percent <= 100",
            ))
        } else {
            Ok(())
        }
    }
}

fn default_model_timeout_ms() -> u64 {
    600_000
}
fn default_tool_timeout_ms() -> u64 {
    1_800_000
}
fn default_model_retry_base_delay_ms() -> u64 {
    100
}

validated_dto!(
    /// Supported execution values only. No application capacities, counts,
    /// entity quotas, input-size caps, or mutable process-global directory.
    ExecutionSettings, ExecutionSettingsWire, "ExecutionSettingsWire" {
        #[serde(default)]
        approval: ApprovalMode,
        #[serde(default = "default_model_timeout_ms")]
        model_timeout_ms: u64,
        #[serde(default = "default_tool_timeout_ms")]
        tool_timeout_ms: u64,
        #[serde(default = "default_model_retry_base_delay_ms")]
        model_retry_base_delay_ms: u64,
        #[serde(default)]
        compaction: CompactionSettings,
    }
);
impl Default for ExecutionSettings {
    fn default() -> Self {
        Self {
            approval: ApprovalMode::default(),
            model_timeout_ms: default_model_timeout_ms(),
            tool_timeout_ms: default_tool_timeout_ms(),
            model_retry_base_delay_ms: default_model_retry_base_delay_ms(),
            compaction: CompactionSettings::default(),
        }
    }
}
impl ExecutionSettings {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.model_timeout_ms == 0 || self.tool_timeout_ms == 0 {
            return Err(invalid("execution timeouts must be positive milliseconds"));
        }
        // These are the existing Runtime driver's legal retry/deadline ranges.
        if self.model_timeout_ms > 86_400_000
            || !(1..=30_000).contains(&self.model_retry_base_delay_ms)
        {
            return Err(invalid(
                "execution model timing or retry value is outside Runtime's supported range",
            ));
        }
        self.compaction.validate()
    }
}

/// An explicit per-session or model default mode for provider-hosted web search.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WebSearchMode {
    Off,
    Live,
    Cached,
}

validated_dto!(SessionDefaults, SessionDefaultsWire, "SessionDefaultsWire" {
    model: ModelRef,
    #[serde(default)]
    reasoning: ReasoningPreference,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    web_search: Option<WebSearchMode>,
    #[serde(default)]
    tools: Vec<ToolBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workspace: Option<WorkspaceRef>,
    #[serde(default)]
    execution: ExecutionSettings,
});
impl Default for SessionDefaults {
    /// `default` is a selection reference, not proof of a configured provider.
    /// Direct owners still resolve it using their current Host resources.
    fn default() -> Self {
        Self {
            model: "default"
                .parse()
                .expect("literal has valid Runtime grammar"),
            reasoning: ReasoningPreference::Auto,
            web_search: None,
            tools: Vec::new(),
            workspace: None,
            execution: ExecutionSettings::default(),
        }
    }
}
impl SessionDefaults {
    pub fn validate(&self) -> Result<(), ValidationError> {
        validate_session_fields(&self.execution, &self.tools, self.workspace.as_ref())
    }
}
fn validate_session_fields(
    execution: &ExecutionSettings,
    tools: &[ToolBinding],
    workspace: Option<&WorkspaceRef>,
) -> Result<(), ValidationError> {
    execution.validate()?;
    let mut names = BTreeSet::new();
    for tool in tools {
        tool.validate()?;
        if !names.insert(&tool.name) {
            return Err(invalid("duplicate tool binding"));
        }
    }
    if let Some(workspace) = workspace {
        workspace.validate()?;
    }
    Ok(())
}

validated_dto!(#[derive(Default)] AgentConfig, AgentConfigWire, "AgentConfigWire" {
    #[serde(default, skip_serializing_if = "AgentSource::is_native")]
    source: AgentSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    external_agent: Option<Box<ExternalAgentConfig>>,
    role: Role,
    #[serde(default)]
    instructions: String,
    session_defaults: SessionDefaults,
});
impl AgentConfig {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.source.is_native() && self.external_agent.is_some() {
            return Err(invalid(
                "external agent configuration is only allowed for non-native agent sources",
            ));
        }
        if let Some(external_agent) = &self.external_agent {
            external_agent.validate()?;
        }
        self.role.validate()?;
        self.session_defaults.validate()
    }
}

validated_dto!(SessionConfig, SessionConfigWire, "SessionConfigWire" {
    #[serde(default, skip_serializing_if = "AgentSource::is_native")]
    source: AgentSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    external_agent: Option<Box<ExternalAgentConfig>>,
    role: Role,
    #[serde(default)]
    instructions: String,
    model: ModelRef,
    reasoning: ReasoningPreference,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    web_search: Option<WebSearchMode>,
    tools: Vec<ToolBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workspace: Option<WorkspaceRef>,
    execution: ExecutionSettings,
});
impl Default for SessionConfig {
    fn default() -> Self {
        Self::from_agent(&AgentConfig::default(), &SessionOverrides::default())
            .expect("defaults are structurally valid")
    }
}
impl SessionConfig {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.source.is_native() && self.external_agent.is_some() {
            return Err(invalid(
                "external agent configuration is only allowed for non-native session sources",
            ));
        }
        if let Some(external_agent) = &self.external_agent {
            external_agent.validate()?;
        }
        self.role.validate()?;
        validate_session_fields(&self.execution, &self.tools, self.workspace.as_ref())
    }
    /// Structural validation is insufficient for current resource availability.
    /// Host supplies the narrow validator without changing the selected values.
    pub fn validate_resources(
        &self,
        resources: &impl ConfigResources,
    ) -> Result<(), ValidationError> {
        self.validate()?;
        resources.validate_model(&self.model, self.reasoning)?;
        for tool in &self.tools {
            resources.validate_tool(tool)?;
        }
        if let Some(workspace) = &self.workspace {
            resources.validate_workspace(workspace)?;
        }
        Ok(())
    }
}

/// Read-only resource validation. Implementations must not invoke a model or
/// execute tools to check configuration, or substitute a different resource.
pub trait ConfigResources {
    fn validate_model(
        &self,
        model: &ModelRef,
        reasoning: ReasoningPreference,
    ) -> Result<(), ValidationError>;
    fn validate_tool(&self, tool: &ToolBinding) -> Result<(), ValidationError>;
    fn validate_workspace(&self, workspace: &WorkspaceRef) -> Result<(), ValidationError>;
}

pub(super) fn nonblank(value: &str, name: &str) -> Result<(), ValidationError> {
    if value.trim().is_empty() || value.contains('\0') {
        Err(invalid(format!(
            "{name} must be nonblank and contain no NUL"
        )))
    } else {
        Ok(())
    }
}
