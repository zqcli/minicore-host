//! Read one complete declaration set; publication belongs to Host owners.
use crate::config::{
    HostConfig, HostPrompts, LogSettings, NetworkProfile, RemoteSettings, invalid,
    provider_file::{self, ModelFile, ProviderFile},
};
use minicore_host_protocol::{
    AgentConfig, AgentSource, ApprovalMode, CompactionSettings, ExecutionSettings,
    ExternalAgentConfig, Fault, ModelRef, ReasoningPreference, Role, SessionDefaults, ToolBinding,
    WebSearchMode, WorkspaceRef,
};
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    path::{Component, Path, PathBuf},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AgentDefinition {
    pub key: String,
    pub name: String,
    pub config: AgentConfig,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LoadedConfiguration {
    /// Canonical directory bound to this candidate's source.
    pub directory: PathBuf,
    pub host: HostConfig,
    pub agents: Vec<AgentDefinition>,
}

// Prompt paths exist only in file declarations; owners receive plain text.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct HostPromptsFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) subagent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compaction: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compaction_continuation: Option<String>,
}
impl HostPromptsFile {
    fn is_empty(&self) -> bool {
        self.host.is_none()
            && self.subagent.is_none()
            && self.compaction.is_none()
            && self.compaction_continuation.is_none()
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HostFile {
    pub(crate) name: String,
    #[serde(default, skip_serializing_if = "HostPromptsFile::is_empty")]
    pub(crate) prompts: HostPromptsFile,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) default_model: Option<ModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) default_network: Option<String>,
    #[serde(default)]
    pub(crate) providers: BTreeMap<String, ProviderFile>,
    pub(crate) models: Vec<ModelFile>,
    #[serde(default = "crate::config::host::default_model_retries")]
    pub(crate) model_retries: u8,
    pub(crate) tools: Vec<ToolBinding>,
    #[serde(default = "crate::config::host::default_max_active_team_members")]
    pub(crate) max_active_team_members: NonZeroUsize,
    #[serde(default)]
    pub(crate) workspace_roots: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) network: BTreeMap<String, NetworkProfile>,
    #[serde(default, skip_serializing_if = "RemoteSettings::is_default")]
    pub(crate) remote: RemoteSettings,
    pub(crate) logging: LogSettings,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct AgentExecutionFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) approval: Option<ApprovalMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) model_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) tool_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) model_retry_base_delay_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compaction: Option<CompactionSettings>,
}
impl AgentExecutionFile {
    fn from_settings(settings: ExecutionSettings) -> Self {
        Self {
            approval: Some(settings.approval),
            model_timeout_ms: Some(settings.model_timeout_ms),
            tool_timeout_ms: Some(settings.tool_timeout_ms),
            model_retry_base_delay_ms: Some(settings.model_retry_base_delay_ms),
            compaction: Some(settings.compaction),
        }
    }

    fn into_settings(
        self,
        source: AgentSource,
        flat_approval: Option<ApprovalMode>,
    ) -> Result<ExecutionSettings, Fault> {
        if flat_approval.is_some() && self.approval.is_some() {
            return Err(invalid(
                "specify either session_defaults.approval or session_defaults.execution.approval, not both",
            ));
        }
        let defaults = ExecutionSettings::default();
        Ok(ExecutionSettings {
            approval: self
                .approval
                .or(flat_approval)
                .unwrap_or(if source.is_native() {
                    ApprovalMode::Ask
                } else {
                    ApprovalMode::Auto
                }),
            model_timeout_ms: self.model_timeout_ms.unwrap_or(defaults.model_timeout_ms),
            tool_timeout_ms: self.tool_timeout_ms.unwrap_or(defaults.tool_timeout_ms),
            model_retry_base_delay_ms: self
                .model_retry_base_delay_ms
                .unwrap_or(defaults.model_retry_base_delay_ms),
            compaction: self.compaction.unwrap_or(defaults.compaction),
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentSessionDefaultsFile {
    pub(crate) model: ModelRef,
    #[serde(default)]
    pub(crate) reasoning: ReasoningPreference,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) web_search: Option<WebSearchMode>,
    #[serde(default)]
    pub(crate) tools: Vec<ToolBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) workspace: Option<WorkspaceRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) approval: Option<ApprovalMode>,
    #[serde(default)]
    pub(crate) execution: AgentExecutionFile,
}
impl AgentSessionDefaultsFile {
    pub(crate) fn from_defaults(defaults: SessionDefaults) -> Self {
        Self {
            model: defaults.model,
            reasoning: defaults.reasoning,
            web_search: defaults.web_search,
            tools: defaults.tools,
            workspace: defaults.workspace,
            approval: None,
            execution: AgentExecutionFile::from_settings(defaults.execution),
        }
    }
    fn into_defaults(self, source: AgentSource) -> Result<SessionDefaults, Fault> {
        Ok(SessionDefaults {
            model: self.model,
            reasoning: self.reasoning,
            web_search: self.web_search,
            tools: self.tools,
            workspace: self.workspace,
            execution: self.execution.into_settings(source, self.approval)?,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentFile {
    pub(crate) key: String,
    pub(crate) name: String,
    #[serde(default, skip_serializing_if = "AgentSource::is_native")]
    pub(crate) source: AgentSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) external_agent: Option<ExternalAgentConfig>,
    pub(crate) role: String,
    #[serde(
        default,
        deserialize_with = "present_string",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) instructions: Option<String>,
    #[serde(
        default,
        deserialize_with = "present_string",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) instructions_file: Option<String>,
    pub(crate) session_defaults: AgentSessionDefaultsFile,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RoleFile {
    pub(crate) name: String,
    pub(crate) description: String,
    #[serde(
        default,
        deserialize_with = "present_string",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) instructions: Option<String>,
    #[serde(
        default,
        deserialize_with = "present_string",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) instructions_file: Option<String>,
}

fn present_string<'de, D: Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
    String::deserialize(input).map(Some)
}

fn read_prompt_file(root: &Path, declaration: &Path, file: &str) -> Result<String, Fault> {
    let relative = Path::new(file);
    if relative.has_root()
        || file.contains(['\\', ':', '\0'])
        || relative.extension().and_then(|ext| ext.to_str()) != Some("md")
    {
        return Err(file_error(
            declaration,
            "load prompt",
            "use a relative .md path with / separators",
        ));
    }
    let path = root.join(relative);
    let resolved = path
        .canonicalize()
        .map_err(|error| file_error(&path, "resolve prompt file", error))?;
    if !resolved.starts_with(root) || !resolved.is_file() {
        return Err(file_error(
            &path,
            "load prompt",
            "expected a regular file inside the configuration directory",
        ));
    }
    std::fs::read_to_string(&resolved).map_err(|error| file_error(&path, "read prompt file", error))
}

fn resolve_instructions(
    root: &Path,
    declaration: &Path,
    inline: Option<String>,
    file: Option<String>,
) -> Result<String, Fault> {
    let Some(file) = file else {
        return Ok(inline.unwrap_or_default());
    };
    if inline.is_some() {
        return Err(file_error(
            declaration,
            "load instructions",
            "use inline instructions or an instructions file, not both",
        ));
    }
    read_prompt_file(root, declaration, &file)
}

fn resolve_host_prompts(
    root: &Path,
    host_path: &Path,
    prompts: HostPromptsFile,
) -> Result<HostPrompts, Fault> {
    let host = match prompts.host {
        Some(path) => read_prompt_file(root, host_path, &path)?,
        None => String::new(),
    };
    let subagent = prompts
        .subagent
        .map(|path| read_prompt_file(root, host_path, &path))
        .transpose()?;
    let compaction = prompts
        .compaction
        .map(|path| read_prompt_file(root, host_path, &path))
        .transpose()?;
    let compaction_continuation = prompts
        .compaction_continuation
        .map(|path| read_prompt_file(root, host_path, &path))
        .transpose()?;
    Ok(HostPrompts {
        host,
        subagent,
        compaction,
        compaction_continuation,
    })
}

/// Load Host, extension, Agent and Role declarations. Missing extensions.json
/// and Agent/Role directories mean empty declaration sets; host.json is required.
/// This performs filesystem I/O synchronously and must run outside owner locks.
pub fn load_config_directory(root: impl AsRef<Path>) -> Result<LoadedConfiguration, Fault> {
    let root = root.as_ref();
    let directory = root
        .canonicalize()
        .map_err(|error| file_error(root, "resolve configuration directory", error))?;
    if !directory.is_dir() {
        return Err(invalid(format!(
            "configuration root is not a directory: {}",
            directory.display()
        )));
    }
    let host_path = directory.join("host.json");
    let extensions_path = directory.join("extensions.json");
    let mut file: HostFile = read_json(&host_path)?;
    let expanded = provider_file::expand(&file.providers, file.models, &mut file.network)
        .map_err(|error| file_error(&host_path, "validate model declarations", error))?;
    let host = HostConfig {
        name: file.name,
        prompts: resolve_host_prompts(&directory, &host_path, file.prompts)?,
        default_model: file.default_model,
        default_network: file.default_network,
        providers: expanded.providers,
        models: expanded.models,
        model_retries: file.model_retries,
        inline_secrets: expanded.inline_secrets,
        extensions: read_json_or(&extensions_path, Some(ExtensionsFile::default()))?.extensions,
        tools: file.tools,
        max_active_team_members: file.max_active_team_members,
        workspace_roots: file.workspace_roots,
        network: file.network,
        remote: file.remote,
        logging: file.logging,
    };
    host.validate_host()
        .map_err(|error| file_error(&host_path, "validate configuration", error))?;
    host.validate_extensions()
        .map_err(|error| file_error(&extensions_path, "validate configuration", error))?;

    let mut roles = BTreeMap::new();
    for path in json_files(&directory.join("roles"))? {
        let stem = path
            .file_stem()
            .and_then(|value| value.to_str())
            .ok_or_else(|| invalid(format!("role filename is not UTF-8: {}", path.display())))?;
        validate_role_reference(stem)
            .map_err(|error| file_error(&path, "validate role filename", error))?;
        let file: RoleFile = read_json(&path)?;
        let role = Role {
            name: file.name,
            description: file.description,
            instructions: resolve_instructions(
                &directory,
                &path,
                file.instructions,
                file.instructions_file,
            )?,
        };
        role.validate()
            .map_err(|error| file_error(&path, "validate Role declaration", error))?;
        roles.insert(stem.to_owned(), role);
    }

    let mut keys = BTreeSet::new();
    let mut agents = Vec::new();
    for path in json_files(&directory.join("agents"))? {
        let file: AgentFile = read_json(&path)?;
        validate_label(&file.key, "Agent configuration key")
            .and_then(|()| validate_label(&file.name, "Agent name"))
            .and_then(|()| validate_role_reference(&file.role))
            .map_err(|error| file_error(&path, "validate Agent declaration", error))?;
        if !keys.insert(file.key.clone()) {
            return Err(invalid(format!(
                "duplicate Agent configuration key {:?} in {}",
                file.key,
                path.display()
            )));
        }
        let role = roles.get(&file.role).ok_or_else(|| {
            invalid(format!(
                "Agent declaration {} references missing Role {}",
                path.display(),
                directory
                    .join("roles")
                    .join(format!("{}.json", file.role))
                    .display()
            ))
        })?;
        let session_defaults = file
            .session_defaults
            .into_defaults(file.source.clone())
            .map_err(|error| file_error(&path, "validate Agent declaration", error))?;
        if file.source.is_external() {
            let model_entry = host
                .models
                .iter()
                .find(|entry| entry.model == session_defaults.model)
                .ok_or_else(|| {
                    file_error(
                        &path,
                        "validate Agent configuration",
                        format!(
                            "{} agent {:?} references unconfigured model {}",
                            file.source, file.key, session_defaults.model
                        ),
                    )
                })?;
            let provider = host.provider_for(model_entry);
            if !provider.is_some_and(|p| p.api.compatible_with_source(&file.source)) {
                return Err(file_error(
                    &path,
                    "validate Agent configuration",
                    format!(
                        "{} agent {:?} model {} must use a compatible {} provider",
                        file.source, file.key, session_defaults.model, file.source
                    ),
                ));
            }
        } else if let Some(model_entry) = host
            .models
            .iter()
            .find(|entry| entry.model == session_defaults.model)
            && let Some(required) = host
                .provider_for(model_entry)
                .and_then(|p| p.api.required_agent_source())
        {
            return Err(file_error(
                &path,
                "validate Agent configuration",
                format!(
                    "native agent {:?} cannot use model {} (requires agent source {:?})",
                    file.key,
                    session_defaults.model,
                    required.as_str()
                ),
            ));
        }
        let config = AgentConfig {
            source: file.source,
            external_agent: file.external_agent.map(Box::new),
            role: role.clone(),
            instructions: resolve_instructions(
                &directory,
                &path,
                file.instructions,
                file.instructions_file,
            )?,
            session_defaults,
        };
        config
            .validate()
            .map_err(|error| file_error(&path, "validate Agent configuration", error))?;
        agents.push(AgentDefinition {
            key: file.key,
            name: file.name,
            config,
        });
    }
    // Source filenames are not identity. Deterministic key order also keeps
    // equivalent declaration sets stable after a source file rename.
    agents.sort_by(|left, right| left.key.cmp(&right.key));
    Ok(LoadedConfiguration {
        directory,
        host,
        agents,
    })
}

fn validate_label(value: &str, label: &str) -> Result<(), Fault> {
    if value.trim().is_empty() || value.contains('\0') {
        return Err(invalid(format!(
            "{label} must be nonblank and contain no NUL"
        )));
    }
    Ok(())
}

fn validate_role_reference(value: &str) -> Result<(), Fault> {
    validate_label(value, "Role reference")?;
    let mut components = Path::new(value).components();
    if value.contains(['/', '\\'])
        || !matches!(components.next(), Some(Component::Normal(_)))
        || components.next().is_some()
    {
        return Err(invalid("Role reference must be a single filename stem"));
    }
    Ok(())
}

fn json_files(directory: &Path) -> Result<Vec<PathBuf>, Fault> {
    let entries = match std::fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(file_error(directory, "read configuration directory", error)),
    };
    let mut paths = Vec::new();
    for entry in entries {
        let entry = entry
            .map_err(|error| file_error(directory, "read configuration directory entry", error))?;
        let path = entry.path();
        if path
            .extension()
            .is_some_and(|extension| extension == "json")
        {
            paths.push(path);
        }
    }
    paths.sort();
    Ok(paths)
}

#[derive(Default, Serialize)]
pub(super) struct ExtensionsFile {
    extensions: BTreeMap<minicore_host_protocol::ExtensionId, super::ExtensionDeclaration>,
}

impl<'de> Deserialize<'de> for ExtensionsFile {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use crate::storage::strict_json::ObjectFields;
        use serde::de::Error;

        let ObjectFields(fields) = ObjectFields::deserialize(d)?;
        let [(key, raw)] = fields.as_slice() else {
            return Err(D::Error::custom("expected only extensions"));
        };
        if key != "extensions" {
            return Err(D::Error::unknown_field(key, &["extensions"]));
        }
        let ObjectFields(entries) = serde_json::from_str(raw.get()).map_err(D::Error::custom)?;
        let mut extensions = BTreeMap::new();
        for (id, entry) in entries {
            let id = id.parse().map_err(D::Error::custom)?;
            let mut decoder = serde_json::Deserializer::from_str(entry.get());
            let declaration = super::extensions::object(&mut decoder).map_err(D::Error::custom)?;
            extensions.insert(id, declaration);
        }
        Ok(Self { extensions })
    }
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T, Fault> {
    read_json_or(path, None)
}

fn read_json_or<T: DeserializeOwned>(path: &Path, missing: Option<T>) -> Result<T, Fault> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) => {
            if error.kind() == std::io::ErrorKind::NotFound
                && let Some(default) = missing
            {
                return Ok(default);
            }
            return Err(file_error(path, "read configuration", error));
        }
    };
    serde_json::from_str(&text).map_err(|error| {
        // Serde's Display can include the supplied scalar (including a secret
        // put in the wrong field). Keep the useful location without echoing it.
        let reason = match error.classify() {
            serde_json::error::Category::Io => "JSON read failed",
            serde_json::error::Category::Syntax => "invalid JSON syntax",
            serde_json::error::Category::Data
                if error.to_string().starts_with("unknown field ") =>
            {
                "unknown configuration field"
            }
            serde_json::error::Category::Data => {
                "value or field does not match the configuration schema"
            }
            serde_json::error::Category::Eof => "unexpected end of JSON",
        };
        file_error(
            path,
            "parse JSON configuration",
            format_args!(
                "{reason} at line {} column {}",
                error.line(),
                error.column()
            ),
        )
    })
}

pub(crate) fn file_error(path: &Path, action: &str, error: impl std::fmt::Display) -> Fault {
    invalid(format!("cannot {action} {}: {error}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_config_and_flat_or_nested_approval_parse_cleanly() {
        let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../example-config");
        let loaded = load_config_directory(&example).unwrap();
        assert_eq!(loaded.agents.len(), 1);
        assert_eq!(
            loaded.agents[0].config.session_defaults.execution.approval,
            ApprovalMode::Ask
        );

        let flat: AgentSessionDefaultsFile = serde_json::from_value(serde_json::json!({
            "model": "provider/chat",
            "approval": "auto"
        }))
        .unwrap();
        assert_eq!(
            flat.into_defaults(AgentSource::Native)
                .unwrap()
                .execution
                .approval,
            ApprovalMode::Auto
        );

        let nested: AgentSessionDefaultsFile = serde_json::from_value(serde_json::json!({
            "model": "provider/chat",
            "execution": { "approval": "auto" }
        }))
        .unwrap();
        assert_eq!(
            nested
                .into_defaults(AgentSource::Native)
                .unwrap()
                .execution
                .approval,
            ApprovalMode::Auto
        );

        let conflict: AgentSessionDefaultsFile = serde_json::from_value(serde_json::json!({
            "model": "provider/chat",
            "approval": "ask",
            "execution": { "approval": "auto" }
        }))
        .unwrap();
        assert!(conflict.into_defaults(AgentSource::Native).is_err());
    }
}
