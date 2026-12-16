//! Extension declarations in host.json. Only capability descriptions leave the host.
use super::{HostConfig, invalid};
use minicore_host_protocol::{ExtensionKind, Fault, OrderedJsonObject};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt, time::Duration};

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(from = "DeclarationFile")]
pub struct ExtensionDeclaration {
    pub enabled: bool,
    pub kind: ExtensionKind,
    #[serde(skip_serializing_if = "empty_settings")]
    pub settings: OrderedJsonObject,
    pub grants: ExtensionGrants,
    pub required: ExtensionRequirements,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub process: Option<ProcessExtensionDeclaration>,
}

fn empty_settings(settings: &OrderedJsonObject) -> bool {
    settings.entries().is_empty()
}

impl fmt::Debug for ExtensionDeclaration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExtensionDeclaration")
            .field("enabled", &self.enabled)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

// Distinguish omission from an explicit empty grant set. An explicit null must
// not be accepted as an implicit grant of all builtin capabilities.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeclarationFile {
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default = "builtin")]
    kind: ExtensionKind,
    #[serde(default)]
    settings: OrderedJsonObject,
    #[serde(default, deserialize_with = "explicit_grants")]
    grants: Option<ExtensionGrants>,
    #[serde(default)]
    required: ExtensionRequirements,
    process: Option<ProcessExtensionDeclaration>,
}
fn explicit_grants<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<ExtensionGrants>, D::Error> {
    ExtensionGrants::deserialize(d).map(Some)
}
fn default_true() -> bool {
    true
}
fn builtin() -> ExtensionKind {
    ExtensionKind::Builtin
}

impl From<DeclarationFile> for ExtensionDeclaration {
    fn from(file: DeclarationFile) -> Self {
        let builtin = file.kind == ExtensionKind::Builtin;
        Self {
            enabled: file.enabled,
            kind: file.kind,
            settings: file.settings,
            grants: file.grants.unwrap_or(ExtensionGrants {
                tools: builtin,
                hooks_before_prompt: builtin,
                hooks_before_toolcall: builtin,
                hooks_observe: builtin,
                hooks_observe_payload: false,
                commands: builtin,
                driver: builtin,
                quota: builtin,
            }),
            required: file.required,
            process: file.process,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ExtensionGrants {
    pub tools: bool,
    pub hooks_before_prompt: bool,
    pub hooks_before_toolcall: bool,
    pub hooks_observe: bool,
    pub hooks_observe_payload: bool,
    pub commands: bool,
    pub driver: bool,
    pub quota: bool,
}
impl ExtensionGrants {
    pub(crate) fn names(&self) -> Vec<String> {
        [
            (self.tools, "tools"),
            (self.hooks_before_prompt, "hooks.before_prompt"),
            (self.hooks_before_toolcall, "hooks.before_toolcall"),
            (self.hooks_observe, "hooks.observe"),
            (self.hooks_observe_payload, "hooks.observe.payload"),
            (self.commands, "commands"),
            (self.driver, "driver"),
            (self.quota, "quota"),
        ]
        .into_iter()
        .filter(|(enabled, _)| *enabled)
        .map(|(_, name)| name.to_owned())
        .collect()
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ExtensionRequirements {
    pub tools: Vec<String>,
    pub commands: Vec<String>,
    pub hooks_before_prompt: Vec<String>,
    pub hooks_before_toolcall: Vec<String>,
    pub hooks_observe: Vec<String>,
    pub driver: bool,
    pub quota: bool,
}
impl ExtensionRequirements {
    pub fn is_empty(&self) -> bool {
        self == &Self::default()
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessExtensionDeclaration {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    pub cwd: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default = "startup_timeout")]
    pub startup_timeout_ms: u64,
    #[serde(default = "call_timeout")]
    pub call_timeout_ms: u64,
    #[serde(default = "shutdown_timeout")]
    pub shutdown_timeout_ms: u64,
    #[serde(default = "max_concurrency")]
    pub max_concurrency: usize,
}
fn startup_timeout() -> u64 {
    10_000
}
fn call_timeout() -> u64 {
    30_000
}
fn shutdown_timeout() -> u64 {
    5_000
}
fn max_concurrency() -> usize {
    4
}

impl From<&ProcessExtensionDeclaration> for crate::extensions::process::ProcessLaunchConfig {
    fn from(p: &ProcessExtensionDeclaration) -> Self {
        Self {
            command: p.command.clone(),
            args: p.args.clone(),
            cwd: p.cwd.as_ref().map(Into::into),
            env: p.env.clone(),
            startup_timeout: Duration::from_millis(p.startup_timeout_ms),
            call_timeout: Duration::from_millis(p.call_timeout_ms),
            shutdown_timeout: Duration::from_millis(p.shutdown_timeout_ms),
            max_concurrency: p.max_concurrency,
        }
    }
}

impl HostConfig {
    pub(super) fn validate_extensions(&self) -> Result<(), Fault> {
        if self.extensions.is_empty() {
            return Ok(());
        }
        let credentials = self.credential_environment_names();
        for (id, decl) in &self.extensions {
            if !decl.enabled && !decl.required.is_empty() {
                return Err(invalid(format!("disabled extension {id} has requirements")));
            }
            match (decl.kind, &decl.process) {
                (ExtensionKind::Builtin, Some(_)) => {
                    return Err(invalid(format!(
                        "builtin extension {id} cannot configure process"
                    )));
                }
                (ExtensionKind::Process, p)
                    if decl.enabled && p.as_ref().is_none_or(|p| p.command.trim().is_empty()) =>
                {
                    return Err(invalid(format!(
                        "extension {id} requires a process command"
                    )));
                }
                (_, Some(p)) => {
                    if p.env.keys().any(|name| {
                        name.is_empty()
                            || name.contains(['=', '\0'])
                            || credentials.iter().any(|n| n.eq_ignore_ascii_case(name))
                    }) {
                        return Err(invalid(format!(
                            "invalid or excluded environment key for extension {id}"
                        )));
                    }
                    if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&p.max_concurrency)
                        || p.startup_timeout_ms == 0
                        || p.call_timeout_ms == 0
                        || p.shutdown_timeout_ms == 0
                    {
                        return Err(invalid(format!(
                            "invalid process limits for extension {id}"
                        )));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}
