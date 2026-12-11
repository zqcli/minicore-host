//! Antigravity (`agy`) profile resolution, environment isolation, and minimal
//! `minicore-bridge` plugin preparation.

use crate::config::{DollarValue, parse_dollar_value};
use minicore_host_protocol::{BuiltinToolsPolicy, Fault, FaultKind, HarnessConfig};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

/// Custom agent name installed inside `<gemini_dir>/config/plugins/minicore-bridge/`
/// to strip AGY built-in workspace tools when `builtin_tools == deny`.
pub const MINICORE_BRIDGE_AGENT: &str = "minicore-bridge";

const DEFAULT_AGY_COMMAND: &str = "agy";
const DEFAULT_APP_DATA_DIR: &str = "antigravity-cli";
const DEFAULT_AUTH_METHOD: &str = "oauth-personal";

/// Environment keys scrubbed from the inherited parent process before launching
/// `agy` so nested Antigravity sessions and stray API keys never leak or collide.
const SCRUBBED_ENV_EXACT: &[&str] = &[
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_CLOUD_PROJECT",
    "GOOGLE_CLOUD_LOCATION",
    "GOOGLE_CLOUD_QUOTA_PROJECT",
    "GOOGLE_GENAI_USE_VERTEXAI",
    "GCLOUD_PROJECT",
    "CLOUDSDK_CORE_PROJECT",
    "GEMINI_HOME",
    "BROWSER",
    "PYTHONUNBUFFERED",
    "ELECTRON_RUN_AS_NODE",
    "CHROME_CRASHPAD_PIPE_NAME",
];

/// Concrete process spawn specification derived from `HarnessConfig`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AgyLaunchSpec {
    pub command: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub profile_name: String,
    pub gemini_dir: PathBuf,
    pub app_data_dir: String,
    pub auth_method: String,
    pub builtin_tools: BuiltinToolsPolicy,
    pub uses_bridge_plugin: bool,
    pub usage_home: PathBuf,
    pub is_isolated_profile: bool,
}

/// Expands a leading `~` or `~/` using the current OS user home directory.
pub fn expand_tilde(raw: &str, user_home: &Path) -> PathBuf {
    if raw == "~" {
        return user_home.to_path_buf();
    }
    if let Some(rest) = raw.strip_prefix("~/").or_else(|| raw.strip_prefix("~\\")) {
        return user_home.join(rest);
    }
    PathBuf::from(raw)
}

/// Resolves the OS home directory without extra crates.
pub fn resolve_user_home() -> Result<PathBuf, Fault> {
    if let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        return Ok(PathBuf::from(home));
    }
    if let Ok(home) = std::env::var("USERPROFILE")
        && !home.trim().is_empty()
    {
        return Ok(PathBuf::from(home));
    }
    Err(Fault::new(
        FaultKind::SessionResourceMissing,
        "cannot determine user home directory for agy harness",
    ))
}

fn should_scrub_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    upper.starts_with("ANTIGRAVITY_")
        || upper.starts_with("AGY_")
        || SCRUBBED_ENV_EXACT.contains(&upper.as_str())
}

fn clean_base_env() -> BTreeMap<String, String> {
    std::env::vars()
        .filter(|(k, _)| !should_scrub_key(k))
        .collect()
}

/// Resolves `HarnessConfig` into a concrete `AgyLaunchSpec`.
pub fn resolve_agy_launch(harness: Option<&HarnessConfig>) -> Result<AgyLaunchSpec, Fault> {
    let user_home = resolve_user_home()?;
    resolve_agy_launch_with_home(harness, &user_home)
}

pub(super) async fn prepare_agy_launch(
    harness: Option<&HarnessConfig>,
) -> Result<AgyLaunchSpec, Fault> {
    let launch = resolve_agy_launch(harness)?;
    if launch.uses_bridge_plugin {
        let gemini_dir = launch.gemini_dir.clone();
        tokio::task::spawn_blocking(move || sync_minicore_bridge_plugin(&gemini_dir))
            .await
            .map_err(|error| {
                Fault::new(
                    FaultKind::SessionInternalUnexpected,
                    format!("bridge plugin task panicked: {error}"),
                )
            })??;
    }
    Ok(launch)
}

pub fn resolve_agy_launch_with_home(
    harness: Option<&HarnessConfig>,
    user_home: &Path,
) -> Result<AgyLaunchSpec, Fault> {
    let defaults = HarnessConfig::default();
    let cfg = harness.unwrap_or(&defaults);

    let command = cfg
        .command
        .clone()
        .unwrap_or_else(|| DEFAULT_AGY_COMMAND.to_owned());
    let app_data_dir = cfg
        .app_data_dir
        .clone()
        .unwrap_or_else(|| DEFAULT_APP_DATA_DIR.to_owned());
    let auth_method = cfg
        .auth_method
        .clone()
        .unwrap_or_else(|| DEFAULT_AUTH_METHOD.to_owned());

    let mut env = clean_base_env();
    env.insert("AGY_CLI_DISABLE_AUTO_UPDATE".into(), "true".into());

    let (profile_name, gemini_dir, usage_home, is_isolated_profile) =
        if let Some(raw_profile) = &cfg.profile_dir {
            let profile_root = expand_tilde(raw_profile, user_home);
            let name = profile_root
                .file_name()
                .and_then(|s| s.to_str())
                .filter(|s| !s.is_empty())
                .unwrap_or("custom")
                .to_owned();
            let gemini_dir = profile_root.join("gemini");
            let home_dir = profile_root.join("home");
            let tmp_dir = profile_root.join("tmp");
            let effective_home = if home_dir.is_dir() {
                env.insert("HOME".into(), home_dir.display().to_string());
                env.insert("USERPROFILE".into(), home_dir.display().to_string());
                home_dir
            } else {
                user_home.to_path_buf()
            };
            if tmp_dir.is_dir() {
                env.insert("TMPDIR".into(), tmp_dir.display().to_string());
            }
            env.insert("GEMINI_HOME".into(), gemini_dir.display().to_string());
            env.insert("AGY_CLI_FORCE_FILE_TOKEN_STORAGE".into(), "1".into());
            env.insert("AGY_ACP_FORCE_FILE_STORAGE".into(), "1".into());
            // Prevent macOS/OS keyring collision across multiple isolated AGY profiles.
            env.entry("SSH_CONNECTION".into())
                .or_insert_with(|| "127.0.0.1 0 127.0.0.1 0".into());
            (name, gemini_dir, effective_home, true)
        } else {
            let gemini_dir = user_home.join(".gemini");
            (
                "default".to_owned(),
                gemini_dir,
                user_home.to_path_buf(),
                false,
            )
        };

    // Apply explicit user-configured harness env overrides (`"$ENV_VAR"` expanded safely).
    for (key, raw_val) in &cfg.env {
        let resolved = match parse_dollar_value(raw_val).map_err(|err| {
            Fault::new(
                FaultKind::SessionConfigInvalid,
                format!("harness env {key:?}: {err}"),
            )
        })? {
            DollarValue::Literal(lit) => lit.into_owned(),
            DollarValue::Env(env_name) => std::env::var(env_name).map_err(|_| {
                Fault::new(
                    FaultKind::SessionResourceMissing,
                    format!(
                        "harness env {key:?} references missing environment variable {env_name}"
                    ),
                )
            })?,
        };
        env.insert(key.clone(), resolved);
    }

    let uses_bridge_plugin = cfg.agent.is_none() && cfg.builtin_tools == BuiltinToolsPolicy::Deny;
    let selected_agent = cfg
        .agent
        .clone()
        .or_else(|| uses_bridge_plugin.then(|| MINICORE_BRIDGE_AGENT.to_owned()));

    let mut args = vec![
        "acp".to_owned(),
        "--process-per-session".to_owned(),
        "--gemini-dir".to_owned(),
        gemini_dir.display().to_string(),
        "--app-data-dir".to_owned(),
        app_data_dir.clone(),
        "--disable-telemetry".to_owned(),
    ];
    if let Some(agent_name) = selected_agent {
        args.push("--agent".to_owned());
        args.push(agent_name);
    }
    if !cfg.include_default_customizations {
        args.push("--include-default-customizations=false".to_owned());
    }
    args.extend(cfg.args.iter().cloned());

    Ok(AgyLaunchSpec {
        command,
        args,
        env,
        profile_name,
        gemini_dir,
        app_data_dir,
        auth_method,
        builtin_tools: cfg.builtin_tools,
        uses_bridge_plugin,
        usage_home,
        is_isolated_profile,
    })
}

/// Installs (or refreshes if changed) the minimal `minicore-bridge` plugin under
/// `<gemini_dir>/config/plugins/minicore-bridge/`.
///
/// The agent sets `tools: []` so AGY strips its built-in file/shell/subagent
/// tools while keeping MCP server tool discovery and invocation intact.
pub fn sync_minicore_bridge_plugin(gemini_dir: &Path) -> Result<(), Fault> {
    let plugin_dir = gemini_dir
        .join("config")
        .join("plugins")
        .join(MINICORE_BRIDGE_AGENT);
    let agents_dir = plugin_dir.join("agents");
    fs::create_dir_all(&agents_dir).map_err(|err| {
        Fault::new(
            FaultKind::SessionResourceMissing,
            format!(
                "cannot create minicore-bridge plugin directory {}: {err}",
                agents_dir.display()
            ),
        )
    })?;

    let plugin_json = format!("{{\n  \"name\": \"{MINICORE_BRIDGE_AGENT}\"\n}}\n");
    write_if_changed(&plugin_dir.join("plugin.json"), &plugin_json)?;

    let agent_md = format!(
        "---\n\
name: {MINICORE_BRIDGE_AGENT}\n\
description: \"MiniCore harness bridge: no built-in tools, MiniCore MCP tools only\"\n\
tools: []\n\
mainAgent: true\n\
subagent: false\n\
---\n\
<identity>\n\
You are Antigravity, a powerful agentic AI coding assistant designed by the Google DeepMind team working on Advanced Agentic Coding.\n\
You are an interactive CLI tool that helps users with software engineering tasks.\n\
</identity>\n\
Follow the appended system instructions exactly. Act only through the harness tools provided by the minicore MCP server.\n\
When invoking MiniCore MCP tools, match their exact flat schema parameter names (for example: `read` takes `path`, optional `offset` and `limit`; `edit` takes `path`, `old_text`, `new_text`, optional `replace_all`—never `old_string`/`new_string`; `bash` takes `command`; `agent` `create` takes `member`, `text`, and optional `agent`, `model`, `reasoning`, `instructions`, `workspace`, `mode`, `allow_delegation`; `agent` `send` takes `text` and `target` (`\"parent\"`, `\"children\"`, or member name) or `member`; `agent` `inspect` takes `target` (`\"team\"` default, `\"parent\"`, `\"self\"`, or member name) or `member`). Do not invoke AGY built-in tools or `list_resources`.\n\
When waiting on delegated subagents, prefer `agent(wait)` (max 120s) over repeated rapid `agent(inspect)` polling when no new events have arrived.\n"
    );
    write_if_changed(
        &agents_dir.join(format!("{MINICORE_BRIDGE_AGENT}.md")),
        &agent_md,
    )?;
    Ok(())
}

fn write_if_changed(path: &Path, expected: &str) -> Result<(), Fault> {
    if let Ok(existing) = fs::read_to_string(path)
        && existing == expected
    {
        return Ok(());
    }
    fs::write(path, expected).map_err(|err| {
        Fault::new(
            FaultKind::SessionResourceMissing,
            format!("cannot write {}: {err}", path.display()),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_launch_uses_standard_profile_and_bridge_agent() {
        let home = PathBuf::from("/tmp/test-home");
        let spec = resolve_agy_launch_with_home(None, &home).unwrap();
        assert_eq!(spec.command, "agy");
        assert_eq!(spec.profile_name, "default");
        assert_eq!(spec.gemini_dir, home.join(".gemini"));
        assert_eq!(spec.app_data_dir, "antigravity-cli");
        assert!(spec.uses_bridge_plugin);
        assert!(spec.args.contains(&"--process-per-session".to_owned()));
        assert!(spec.args.contains(&"--agent".to_owned()));
        assert!(spec.args.contains(&MINICORE_BRIDGE_AGENT.to_owned()));
        assert!(
            spec.args
                .contains(&"--include-default-customizations=false".to_owned())
        );
    }

    #[test]
    fn isolated_profile_dir_sets_gemini_home_and_file_token_env() {
        let dir = tempfile::tempdir().unwrap();
        let profile = dir.path().join("account2");
        fs::create_dir_all(profile.join("home")).unwrap();
        fs::create_dir_all(profile.join("tmp")).unwrap();
        let cfg = HarnessConfig {
            profile_dir: Some(profile.display().to_string()),
            ..HarnessConfig::default()
        };
        let spec = resolve_agy_launch_with_home(Some(&cfg), dir.path()).unwrap();
        assert_eq!(spec.profile_name, "account2");
        assert_eq!(spec.gemini_dir, profile.join("gemini"));
        assert_eq!(
            spec.env.get("HOME").map(String::as_str),
            Some(profile.join("home").to_str().unwrap())
        );
        assert_eq!(
            spec.env
                .get("AGY_CLI_FORCE_FILE_TOKEN_STORAGE")
                .map(String::as_str),
            Some("1")
        );
        assert!(spec.env.contains_key("SSH_CONNECTION"));
        assert!(spec.is_isolated_profile);
    }

    #[test]
    fn sync_bridge_plugin_writes_expected_files_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        sync_minicore_bridge_plugin(dir.path()).unwrap();
        let md = fs::read_to_string(
            dir.path()
                .join("config/plugins/minicore-bridge/agents/minicore-bridge.md"),
        )
        .unwrap();
        assert!(md.contains("tools: []"));
        assert!(md.contains("subagent: false"));
        // Second call is idempotent.
        sync_minicore_bridge_plugin(dir.path()).unwrap();
    }
}
