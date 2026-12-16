use crate::ValidationError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::{
    AgentConfig, AgentSource, ExecutionSettings, ExternalAgentConfig, ModelRef,
    ReasoningPreference, Role, SessionConfig, SessionDefaults, ToolBinding, WebSearchMode,
    WorkspaceRef,
};

impl AgentConfig {
    /// Build a complete independent candidate. A failed candidate leaves the
    /// original untouched; ownership/version/resource checks remain with owner.
    pub fn apply_patch(&self, patch: &AgentConfigPatch) -> Result<Self, ValidationError> {
        let source = patch.source.clone().unwrap_or_else(|| self.source.clone());
        let external_agent = match &patch.external_agent {
            NullablePatch::Unchanged => self.external_agent.clone(),
            NullablePatch::Set(value) => Some(Box::new(value.clone())),
            NullablePatch::Clear => None,
        };
        let candidate = Self {
            source,
            external_agent,
            role: patch.role.clone().unwrap_or_else(|| self.role.clone()),
            instructions: patch
                .instructions
                .clone()
                .unwrap_or_else(|| self.instructions.clone()),
            session_defaults: patch
                .session_defaults
                .clone()
                .unwrap_or_else(|| self.session_defaults.clone()),
        };
        candidate.validate()?;
        Ok(candidate)
    }
}

impl SessionConfig {
    pub fn from_agent(
        agent: &AgentConfig,
        overrides: &SessionOverrides,
    ) -> Result<Self, ValidationError> {
        agent.validate()?;
        let defaults = &agent.session_defaults;
        Self {
            source: agent.source.clone(),
            external_agent: agent.external_agent.clone(),
            role: agent.role.clone(),
            instructions: agent.instructions.clone(),
            model: defaults.model.clone(),
            reasoning: defaults.reasoning,
            web_search: defaults.web_search,
            tools: defaults.tools.clone(),
            workspace: defaults.workspace.clone(),
            execution: defaults.execution.clone(),
        }
        .with_patch(&overrides.0)
    }

    pub fn apply_patch(&self, patch: &SessionConfigPatch) -> Result<Self, ValidationError> {
        self.clone().with_patch(patch)
    }

    fn with_patch(mut self, patch: &SessionConfigPatch) -> Result<Self, ValidationError> {
        match &patch.external_agent {
            NullablePatch::Unchanged => {}
            NullablePatch::Set(value) => self.external_agent = Some(Box::new(value.clone())),
            NullablePatch::Clear => self.external_agent = None,
        }
        if let Some(value) = &patch.role {
            self.role = value.clone();
        }
        if let Some(value) = &patch.instructions {
            self.instructions = value.clone();
        }
        if let Some(value) = &patch.model {
            self.model = value.clone();
        }
        if let Some(value) = patch.reasoning {
            self.reasoning = value;
        }
        if let Some(value) = patch.web_search {
            self.web_search = Some(value);
        }
        if let Some(value) = &patch.tools {
            self.tools = value.clone();
        }
        if let Some(value) = &patch.execution {
            self.execution = value.clone();
        }
        match &patch.workspace {
            NullablePatch::Unchanged => {}
            NullablePatch::Set(value) => self.workspace = Some(value.clone()),
            NullablePatch::Clear => self.workspace = None,
        }
        self.validate()?;
        Ok(self)
    }
}

/// Omission retains the current value; explicit null clears it.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum NullablePatch<T> {
    #[default]
    Unchanged,
    Set(T),
    Clear,
}
impl<T> NullablePatch<T> {
    pub fn is_unchanged(&self) -> bool {
        matches!(self, Self::Unchanged)
    }
}
impl<T: Serialize> Serialize for NullablePatch<T> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Set(value) => value.serialize(s),
            Self::Clear => s.serialize_none(),
            Self::Unchanged => Err(serde::ser::Error::custom("unchanged patch must be omitted")),
        }
    }
}
impl<'de, T: Deserialize<'de>> Deserialize<'de> for NullablePatch<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Option::<T>::deserialize(d).map(|value| value.map(Self::Set).unwrap_or(Self::Clear))
    }
}

fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionConfigPatch {
    #[serde(default, skip_serializing_if = "NullablePatch::is_unchanged")]
    pub external_agent: NullablePatch<ExternalAgentConfig>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub role: Option<Role>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub instructions: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub model: Option<ModelRef>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub reasoning: Option<ReasoningPreference>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub web_search: Option<WebSearchMode>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub tools: Option<Vec<ToolBinding>>,
    #[serde(default, skip_serializing_if = "NullablePatch::is_unchanged")]
    pub workspace: NullablePatch<WorkspaceRef>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub execution: Option<ExecutionSettings>,
}
impl SessionConfigPatch {
    pub fn is_empty(&self) -> bool {
        self.external_agent.is_unchanged()
            && self.role.is_none()
            && self.instructions.is_none()
            && self.model.is_none()
            && self.reasoning.is_none()
            && self.web_search.is_none()
            && self.tools.is_none()
            && self.workspace.is_unchanged()
            && self.execution.is_none()
    }
}

/// Creation omission inherits the single selected Agent version; this remains
/// a distinct type from updates, whose omissions retain existing Session data.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionOverrides(pub SessionConfigPatch);

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentConfigPatch {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub source: Option<AgentSource>,
    #[serde(default, skip_serializing_if = "NullablePatch::is_unchanged")]
    pub external_agent: NullablePatch<ExternalAgentConfig>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub role: Option<Role>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub instructions: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub session_defaults: Option<SessionDefaults>,
}
impl AgentConfigPatch {
    pub fn is_empty(&self) -> bool {
        self.source.is_none()
            && self.external_agent.is_unchanged()
            && self.role.is_none()
            && self.instructions.is_none()
            && self.session_defaults.is_none()
    }
}
