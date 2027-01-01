//! Extension declarations in extensions.json. Only capability descriptions leave the host.
use super::{HostConfig, invalid};
use minicore_host_protocol::{AgentId, ExtensionId, ExtensionKind, Fault, OrderedJsonObject};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

pub const MAX_AUTOMATION_EXTENSIONS: usize = 16;

pub(super) fn declarations<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<ExtensionId, ExtensionDeclaration>, D::Error> {
    use serde::de::{Error, MapAccess, Visitor};
    struct Entries;
    impl<'de> Visitor<'de> for Entries {
        type Value = BTreeMap<ExtensionId, ExtensionDeclaration>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an extension declaration map")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut entries = BTreeMap::new();
            while let Some(id) = map.next_key::<ExtensionId>()? {
                if entries.contains_key(&id) {
                    return Err(A::Error::custom(format!("duplicate extension {id}")));
                }
                entries.insert(id, map.next_value()?);
            }
            Ok(entries)
        }
    }
    d.deserialize_map(Entries)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ExtensionDeclaration {
    pub enabled: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<ExtensionId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backend: Option<ExtensionBackendDeclaration>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeclarationFile {
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default)]
    depends_on: Vec<ExtensionId>,
    #[serde(default, deserialize_with = "explicit")]
    backend: Option<ExtensionBackendDeclaration>,
    #[serde(default, rename = "ui")]
    _ui: serde::de::IgnoredAny,
}

impl<'de> Deserialize<'de> for ExtensionDeclaration {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let file: DeclarationFile = object(d)?;
        Ok(Self {
            enabled: file.enabled,
            depends_on: file.depends_on,
            backend: file.backend,
        })
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "BackendFile")]
pub struct ExtensionBackendDeclaration {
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

impl fmt::Debug for ExtensionBackendDeclaration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExtensionBackendDeclaration")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

// Distinguish omission from an explicit empty grant set. An explicit null must
// not be accepted as an implicit grant of all builtin capabilities.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BackendFile {
    #[serde(default = "builtin")]
    kind: ExtensionKind,
    #[serde(default)]
    settings: OrderedJsonObject,
    #[serde(default, deserialize_with = "explicit")]
    grants: Option<ExtensionGrants>,
    #[serde(default, deserialize_with = "object")]
    required: ExtensionRequirements,
    #[serde(default, deserialize_with = "explicit")]
    process: Option<ProcessExtensionDeclaration>,
}

// Serde structs otherwise accept positional sequences in place of named fields.
pub(super) fn object<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<T, D::Error> {
    use serde::de::{MapAccess, Visitor, value::MapAccessDeserializer};
    use std::marker::PhantomData;

    struct Object<T>(PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON object")
        }
        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }
    d.deserialize_map(Object(PhantomData))
}

fn explicit<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    object(d).map(Some)
}
fn default_true() -> bool {
    true
}
fn builtin() -> ExtensionKind {
    ExtensionKind::Builtin
}

impl ExtensionBackendDeclaration {
    fn validate_settings_and_grants(&self) -> Result<(), &'static str> {
        if self.kind == ExtensionKind::Builtin && !empty_settings(&self.settings) {
            return Err("builtin extension cannot configure settings");
        }
        if let Some(grant) = &self.grants.automation {
            if self.kind == ExtensionKind::Builtin {
                return Err("builtin extension cannot configure automation");
            }
            if grant.agents.is_empty() {
                return Err("automation requires at least one agent");
            }
            let mut seen = BTreeSet::new();
            if grant.agents.iter().any(|agent| !seen.insert(agent)) {
                return Err("duplicate agent in automation grant");
            }
        }
        Ok(())
    }
}

impl TryFrom<BackendFile> for ExtensionBackendDeclaration {
    type Error = &'static str;
    fn try_from(file: BackendFile) -> Result<Self, Self::Error> {
        let builtin = file.kind == ExtensionKind::Builtin;
        let declaration = Self {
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
                driver_approval: false,
                model_provider: false,
                automation: None,
            }),
            required: file.required,
            process: file.process,
        };
        declaration.validate_settings_and_grants()?;
        Ok(declaration)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AutomationGrant {
    pub agents: Vec<AgentId>,
    #[serde(default)]
    pub allow_steer: bool,
    #[serde(default)]
    pub allow_delegate: bool,
    #[serde(default)]
    pub allow_root_delegate: bool,
    #[serde(default)]
    pub allow_message_events: bool,
    #[serde(default)]
    pub allow_output_events: bool,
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
    pub driver_approval: bool,
    pub model_provider: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "explicit"
    )]
    pub automation: Option<AutomationGrant>,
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
            (self.driver_approval, "driver.approval"),
            (self.model_provider, "model.provider"),
            (self.automation.is_some(), "automation"),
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
}
impl ExtensionRequirements {
    pub fn is_empty(&self) -> bool {
        self == &Self::default()
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessLogMode {
    #[default]
    None,
    Own,
    Host,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessLogging {
    pub kind: ProcessLogMode,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessExtensionDeclaration {
    pub command: String,
    #[serde(default, deserialize_with = "object")]
    pub logging: ProcessLogging,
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

pub(crate) struct ExtensionPlan {
    pub levels: BTreeMap<ExtensionId, usize>,
    pub credentials: BTreeSet<String>,
}

impl HostConfig {
    // Iterative postorder DFS keeps deep declarations off the call stack.
    // Undeclared dependencies may be builtins; the registry resolves those.
    fn extension_levels(&self) -> Result<BTreeMap<ExtensionId, usize>, Fault> {
        let mut levels = BTreeMap::new();
        let mut visiting = BTreeSet::new();
        let mut stack = Vec::new();
        for root in self.extensions.keys() {
            stack.push((root, false));
            while let Some((id, finish)) = stack.pop() {
                if levels.contains_key(id) {
                    continue;
                }
                let deps = &self.extensions[id].depends_on;
                if finish {
                    visiting.remove(id);
                    let level = deps
                        .iter()
                        .filter_map(|dep| levels.get(dep))
                        .max()
                        .map_or(0usize, |n| n + 1);
                    levels.insert(id.clone(), level);
                } else {
                    if !visiting.insert(id) {
                        return Err(invalid(format!("extension dependency cycle at {id}")));
                    }
                    stack.push((id, true));
                    stack.extend(
                        deps.iter()
                            .filter(|dep| self.extensions.contains_key(*dep))
                            .map(|dep| (dep, false)),
                    );
                }
            }
        }
        Ok(levels)
    }

    pub(super) fn validate_extensions(&self) -> Result<ExtensionPlan, Fault> {
        let credentials = self.credential_environment_names();
        let mut automation_count = 0;
        for (id, entry) in &self.extensions {
            let mut seen = BTreeSet::new();
            for dep in &entry.depends_on {
                if id == dep || !seen.insert(dep) {
                    return Err(invalid(format!(
                        "self or duplicate dependency {dep} for extension {id}"
                    )));
                }
            }
            let Some(decl) = &entry.backend else {
                continue;
            };
            decl.validate_settings_and_grants().map_err(invalid)?;
            if entry.enabled && decl.grants.automation.is_some() {
                automation_count += 1;
                if automation_count > MAX_AUTOMATION_EXTENSIONS {
                    return Err(invalid(format!(
                        "at most {MAX_AUTOMATION_EXTENSIONS} enabled extensions may use automation"
                    )));
                }
            }
            if !entry.enabled && !decl.required.is_empty() {
                return Err(invalid(format!("disabled extension {id} has requirements")));
            }
            match (decl.kind, &decl.process) {
                (ExtensionKind::Builtin, Some(_)) => {
                    return Err(invalid(format!(
                        "builtin extension {id} cannot configure process"
                    )));
                }
                (ExtensionKind::Process, p)
                    if p.as_ref().map_or(entry.enabled, |p| {
                        p.command.trim().is_empty() || p.command.contains('\0')
                    }) =>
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
        Ok(ExtensionPlan {
            levels: self.extension_levels()?,
            credentials,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn automation_requires_an_explicit_process_grant_with_distinct_agents() {
        let agent = AgentId::new().unwrap();
        let omitted: ExtensionGrants = serde_json::from_str("{}").unwrap();
        assert!(json!(omitted).get("automation").is_none());
        for grant in [
            json!(null),
            json!([[agent]]),
            json!({"agents": []}),
            json!({"agents": [agent, agent]}),
            json!({"agents": [agent], "unknown": true}),
        ] {
            let backend = json!({"kind": "process", "grants": {"automation": grant}});
            assert!(serde_json::from_value::<ExtensionBackendDeclaration>(backend).is_err());
        }
        let builtin = json!({"grants": {"automation": {"agents": [agent]}}});
        assert!(serde_json::from_value::<ExtensionBackendDeclaration>(builtin).is_err());
    }

    #[test]
    fn only_enabled_automation_extensions_count_toward_the_limit() {
        let entry: ExtensionDeclaration = serde_json::from_value(json!({"backend": {
            "kind": "process", "process": {"command": "test"},
            "grants": {"automation": {"agents": [AgentId::new().unwrap()]}}
        }}))
        .unwrap();
        let grants = &entry.backend.as_ref().unwrap().grants;
        assert_eq!(grants.names(), ["automation"]);
        let grant = grants.automation.as_ref().unwrap();
        assert!(
            !grant.allow_steer
                && !grant.allow_delegate
                && !grant.allow_root_delegate
                && !grant.allow_message_events
                && !grant.allow_output_events
        );
        let mut config = HostConfig::default();
        for index in 0..=MAX_AUTOMATION_EXTENSIONS {
            config
                .extensions
                .insert(format!("auto{index}").parse().unwrap(), entry.clone());
        }
        assert!(config.validate_extensions().is_err());
        config.extensions.get_mut("auto0").unwrap().enabled = false;
        config.validate_extensions().unwrap();
    }
}
