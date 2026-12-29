//! Initial examples are native configuration values and never contain secrets.
use crate::config::{
    DEFAULT_MAX_ACTIVE_DELEGATIONS, DEFAULT_MAX_DELEGATION_DEPTH, LogOutput, LogSettings,
    ProviderApi, RemoteSettings, default_coding_role_prompt,
    default_compaction_continuation_prompt, default_compaction_prompt, default_host_prompt,
    default_subagent_prompt,
    directory::{
        AgentFile, AgentSessionDefaultsFile, ExtensionsFile, HostFile, HostPromptsFile, RoleFile,
        file_error,
    },
    invalid,
    provider_file::{ModelFile, ProviderFile},
};
use minicore_host_protocol::{AgentSource, Fault, SessionDefaults, ToolBinding, WorkspaceRef};
use std::{
    collections::BTreeMap,
    io::Write,
    path::{Path, PathBuf},
};

/// Create missing example Host, Role and Agent files without replacing any
/// existing file. The initial workspace is explicit or the current directory;
/// subsequent loads never apply the caller's cwd to saved Session values.
pub fn create_config_directory(
    root: impl AsRef<Path>,
    workspace: Option<&Path>,
) -> Result<Vec<PathBuf>, Fault> {
    let root = root.as_ref();
    let workspace = match workspace {
        Some(path) => path.to_path_buf(),
        None => std::env::current_dir()
            .map_err(|error| invalid(format!("cannot locate initial workspace: {error}")))?,
    };
    let workspace = workspace
        .canonicalize()
        .map_err(|error| file_error(&workspace, "resolve initial workspace", error))?;
    if !workspace.is_dir() {
        return Err(invalid(format!(
            "initial workspace is not a directory: {}",
            workspace.display()
        )));
    }
    let workspace = utf8_path(&workspace, "initial workspace")?;
    std::fs::create_dir_all(root)
        .map_err(|error| file_error(root, "create configuration directory", error))?;
    let root = root
        .canonicalize()
        .map_err(|error| file_error(root, "resolve configuration directory", error))?;
    let tools = ["read", "write", "edit", "bash", "agent"]
        .map(|name| ToolBinding { name: name.into() })
        .to_vec();
    let model: minicore_host_protocol::ModelRef =
        "provider/chat".parse().expect("literal model reference");
    let log_dir = crate::config::paths::default_root()?.join("logs");
    std::fs::create_dir_all(&log_dir)
        .map_err(|error| file_error(&log_dir, "create log directory", error))?;
    let log_dir = log_dir
        .canonicalize()
        .map_err(|error| file_error(&log_dir, "resolve log directory", error))?;
    let host = HostFile {
        name: "MiniCore Host".into(),
        prompts: HostPromptsFile {
            host: Some("prompts/host.md".into()),
            subagent: Some("prompts/subagent.md".into()),
            compaction: Some("prompts/compaction.md".into()),
            compaction_continuation: Some("prompts/compaction-continuation.md".into()),
        },
        default_model: None,
        default_network: None,
        providers: BTreeMap::from([(
            "provider".into(),
            ProviderFile {
                baseurl: "https://provider.example.invalid/v1".into(),
                api: ProviderApi::ChatCompletions,
                api_key: "$MINICORE_MODEL_KEY".into(),
                stream: None,
                request_timeout_ms: None,
                network: None,
                headers: None,
            },
        )]),
        models: vec![ModelFile {
            name: model.clone(),
            provider: "provider".into(),
            model: "replace-with-provider-model".into(),
            context_window: 128_000,
            reasoning: vec![Default::default()],
            stream: None,
            default_reasoning: None,
            supports_tools: true,
            web_search: None,
        }],
        tools: tools.clone(),
        model_retries: crate::config::host::default_model_retries(),
        max_active_delegations: DEFAULT_MAX_ACTIVE_DELEGATIONS,
        max_delegation_depth: DEFAULT_MAX_DELEGATION_DEPTH,
        workspace_roots: vec![workspace.clone()],
        network: BTreeMap::new(),
        remote: RemoteSettings::default(),
        logging: LogSettings {
            output: LogOutput::File {
                path: utf8_path(&log_dir.join("host.log"), "log file")?,
            },
            ..LogSettings::default()
        },
    };
    let role = RoleFile {
        name: "Coding assistant".into(),
        description: "Works in the selected workspace".into(),
        instructions: None,
        instructions_file: Some("prompts/roles/coding.md".into()),
    };
    let agent = AgentFile {
        key: "assistant".into(),
        name: "Assistant".into(),
        source: AgentSource::Native,
        external_agent: None,
        role: "coding".into(),
        instructions: None,
        instructions_file: None,
        session_defaults: AgentSessionDefaultsFile::from_defaults(SessionDefaults {
            model,
            tools,
            workspace: Some(WorkspaceRef { path: workspace }),
            ..SessionDefaults::default()
        }),
    };
    let mut created = Vec::new();
    for (path, text) in [
        (root.join("host.json"), json(&host)?),
        (
            root.join("extensions.json"),
            json(&ExtensionsFile::default())?,
        ),
        (
            root.join("prompts/host.md"),
            format!("{}\n", default_host_prompt()),
        ),
        (
            root.join("prompts/subagent.md"),
            format!("{}\n", default_subagent_prompt()),
        ),
        (
            root.join("prompts/compaction.md"),
            format!("{}\n", default_compaction_prompt()),
        ),
        (
            root.join("prompts/compaction-continuation.md"),
            format!("{}\n", default_compaction_continuation_prompt()),
        ),
        (
            root.join("prompts/roles/coding.md"),
            format!("{}\n", default_coding_role_prompt()),
        ),
        (root.join("roles/coding.json"), json(&role)?),
        (root.join("agents/assistant.json"), json(&agent)?),
    ] {
        if create_new(&path, &text)? {
            created.push(path);
        }
    }
    Ok(created)
}

fn utf8_path(path: &Path, label: &str) -> Result<String, Fault> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| invalid(format!("{label} must be representable as UTF-8")))
}

fn json(value: &impl serde::Serialize) -> Result<String, Fault> {
    serde_json::to_string_pretty(value)
        .map(|text| format!("{text}\n"))
        .map_err(|error| invalid(format!("cannot encode initial configuration: {error}")))
}

fn create_new(path: &Path, text: &str) -> Result<bool, Fault> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| file_error(parent, "create configuration directory", error))?;
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    match options.open(path) {
        Ok(mut file) => {
            file.write_all(text.as_bytes())
                .map_err(|error| file_error(path, "write initial configuration", error))?;
            Ok(true)
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(error) => Err(file_error(path, "create initial configuration", error)),
    }
}
