use crate::config::ProcessLogMode;
pub(super) use crate::present;
pub(super) use minicore_host_protocol::RpcRawError as RpcError;
use minicore_host_protocol::{ApprovalRisk, ExtensionCommandDescription, ExternalAgentConfig};
use minicore_host_runtime::tools::ToolSpec;
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};

pub const EXT_PROTOCOL_VERSION: u32 = 4;
pub(crate) fn host_capabilities() -> Vec<String> {
    [
        "driver.steering",
        "driver.observed_tool_lifecycle",
        "driver.approval",
        "driver.dynamic_prompt_fragments",
        "driver.strict_recovery",
        "driver.idle_timeout",
        "driver.host_tool_cancel",
        "turn.task_message_id",
        "ext.log",
        "model.provider",
        "automation",
    ]
    .map(String::from)
    .into()
}
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub struct InitializeParams {
    pub ext_protocol_version: u32,
    pub extension_id: String,
    pub instance_id: u64,
    pub logging: ProcessLogMode,
    pub host_capabilities: Vec<String>,
    pub settings: Value,
    pub grants: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InitializeResult {
    pub ext_protocol_version: u32,
    #[serde(default)]
    pub tools: Vec<ProcessToolDecl>,
    #[serde(default)]
    pub hooks: Vec<ProcessHookDecl>,
    #[serde(default)]
    pub commands: Vec<ProcessCommandDecl>,
    #[serde(default, deserialize_with = "driver_object")]
    pub driver: Option<DriverCaps>,
    pub model_provider: Option<ModelProviderCaps>,
    pub automation: Option<AutomationCaps>,
}

// Only named capabilities may opt a driver into strict recovery. A derived
// struct decoder would also accept a positional array of capability values.
fn driver_object<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<DriverCaps>, D::Error> {
    use serde::de::{MapAccess, Visitor, value::MapAccessDeserializer};

    struct Driver;
    impl<'de> Visitor<'de> for Driver {
        type Value = Option<DriverCaps>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a driver object or null")
        }
        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            DriverCaps::deserialize(MapAccessDeserializer::new(map)).map(Some)
        }
    }
    deserializer.deserialize_any(Driver)
}

fn no_resume() -> minicore_host_protocol::ExternalResumeCapability {
    minicore_host_protocol::ExternalResumeCapability::None
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DriverCaps {
    #[serde(default)]
    pub system_prompt_append: bool,
    #[serde(default)]
    pub dynamic_prompt_fragments: bool,
    #[serde(default)]
    pub compaction: bool,
    #[serde(default)]
    pub approval: bool,
    #[serde(default = "no_resume")]
    pub resume_capability: minicore_host_protocol::ExternalResumeCapability,
    #[serde(default)]
    pub structured_history_replay: bool,
    #[serde(default)]
    pub chunked_history_import: bool,
    #[serde(default)]
    pub separate_session_prepare: bool,
    #[serde(default)]
    pub strict_recovery: bool,
    #[serde(default)]
    pub idle_timeout: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_domain: Option<String>,
}

pub(crate) const MAX_IDLE_TIMEOUT_MS: u64 = 86_400_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ConfigInspectMode {
    Validate,
    Runtime,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ConfigInspectParams {
    pub mode: ConfigInspectMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_agent: Option<ExternalAgentConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excluded_env_vars: Vec<String>,
}

// Derived struct decoders also accept positional arrays. Require a JSON object
// without routing ordered driver config through a serde_json::Value map.
fn inspect_object<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    let raw = <&RawValue>::deserialize(deserializer)?;
    if !raw.get().trim_start().starts_with('{') {
        return Err(serde::de::Error::custom("expected JSON object"));
    }
    serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)
}

#[derive(Serialize)]
pub(crate) struct ConfigValidateResult {
    pub normalized_config: Option<ExternalAgentConfig>,
}

impl<'de> Deserialize<'de> for ConfigValidateResult {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fields {
            // Only an explicit null may clear config.
            #[serde(deserialize_with = "Option::deserialize")]
            normalized_config: Option<ExternalAgentConfig>,
        }
        let Fields { normalized_config } = inspect_object(deserializer)?;
        Ok(Self { normalized_config })
    }
}

#[derive(Serialize)]
pub(crate) struct ConfigRuntimeResult {
    pub recovery_scope: Option<String>,
    pub profile_name: Option<String>,
    pub idle_timeout_ms: Option<u64>,
}

impl<'de> Deserialize<'de> for ConfigRuntimeResult {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fields {
            recovery_scope: Option<String>,
            profile_name: Option<String>,
            idle_timeout_ms: Option<u64>,
        }
        let fields: Fields = inspect_object(deserializer)?;
        Ok(Self {
            recovery_scope: fields.recovery_scope,
            profile_name: fields.profile_name,
            idle_timeout_ms: fields.idle_timeout_ms,
        })
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ModelProviderCaps {}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct AutomationCaps {}

// Deserialization uses the runtime's checked ToolName, description and schema.
pub type ProcessToolDecl = ToolSpec;
pub type ProcessCommandDecl = ExtensionCommandDescription;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProcessHookDecl {
    #[serde(default)]
    pub scope: crate::HookScope,
    pub hook_id: String,
    pub point: crate::HookPoint,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub required: bool,
}

#[derive(Serialize, Deserialize)]
pub struct ToolsCallParams<A = Value> {
    pub context: Value,
    /// Model-provided ID, scoped to its turn. Echo the enclosing JSON-RPC
    /// request ID as `tool.output.params.invocation_id` for streaming.
    pub call_id: String,
    pub name: String,
    pub arguments: A,
    pub workspace: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct ToolsCallResult {
    pub status: ToolStatus,
    pub output: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolStatus {
    Completed,
    Failed,
}

#[derive(Deserialize)]
pub(super) struct OutputParams {
    pub invocation_id: u64,
    pub stream: Stream,
    pub chunk: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Stream {
    Stdout,
    Stderr,
}

#[derive(Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum GateResult {
    Allow {},
    Deny { reason: String },
    RequireApproval { prompt: String, risk: ApprovalRisk },
}

#[derive(Deserialize)]
pub(super) struct PromptResult {
    pub fragment: Option<String>,
}

// Preserve explicit null results and duplicate-field errors (notably gate decisions).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    jsonrpc: String,
    #[serde(default, deserialize_with = "present")]
    id: Option<RpcId>,
    #[serde(default, deserialize_with = "present")]
    method: Option<String>,
    #[serde(default, deserialize_with = "present")]
    params: Option<Box<RawValue>>,
    #[serde(default, deserialize_with = "present")]
    result: Option<Box<RawValue>>,
    #[serde(default, deserialize_with = "present")]
    error: Option<RpcError>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub(super) enum RpcId {
    Number(u64),
    String(String),
    Invalid(Value),
}

pub(super) struct Callback {
    pub id: Option<RpcId>,
    pub method: String,
    pub params: Box<RawValue>,
}

#[derive(Deserialize)]
struct CancelParams {
    id: RpcId,
    #[serde(default, deserialize_with = "present")]
    callback_token: Option<String>,
}

pub(super) enum Incoming {
    ModelEvent(Box<RawValue>, usize),
    Callback(Callback, usize),
    CancelRequest {
        id: RpcId,
        callback_token: Option<String>,
    },
    HostRpc {
        id: Option<RpcId>,
        method: String,
        params: Option<Box<RawValue>>,
        size: usize,
    },
    Log(Option<Box<RawValue>>),
    Response {
        id: u64,
        result: Result<Box<RawValue>, RpcError>,
    },
    Output(OutputParams),
}

fn is_driver_callback(method: &str) -> bool {
    matches!(
        method,
        "turn.delta"
            | "turn.progress"
            | "turn.remote_creation"
            | "turn.dispatched"
            | "driver.env_exclusions"
            | "turn.observed_tool_start"
            | "turn.observed_tool_output"
            | "turn.observed_tool_finish"
            | "turn.request_approval"
            | "turn.execute_host_tool"
            | "turn.context_usage"
            | "turn.title"
            | "turn.external_compaction"
            | "turn.wave_finish"
            | "turn.claim_steering"
            | "turn.try_complete"
    )
}

pub(super) fn decode(bytes: &[u8]) -> Option<Incoming> {
    let frame: Envelope = serde_json::from_slice(bytes).ok()?;
    if frame.jsonrpc != "2.0" {
        return None;
    }
    match (
        frame.id,
        frame.method.as_deref(),
        frame.params,
        frame.result,
        frame.error,
    ) {
        (Some(RpcId::Number(id)), None, None, Some(result), None) => Some(Incoming::Response {
            id,
            result: Ok(result),
        }),
        (Some(RpcId::Number(id)), None, None, None, Some(error)) => Some(Incoming::Response {
            id,
            result: Err(error),
        }),
        (None, Some("$/cancelRequest"), Some(params), None, None) => {
            // Serde also accepts positional tuples for structs; cancellation requires an object.
            if !params.get().starts_with('{') {
                return None;
            }
            let CancelParams { id, callback_token } = serde_json::from_str(params.get()).ok()?;
            if matches!(id, RpcId::Invalid(_)) {
                return None;
            }
            Some(Incoming::CancelRequest { id, callback_token })
        }
        (_, Some("$/cancelRequest"), ..) => None,
        (None, Some("ext.log"), params, None, None) => Some(Incoming::Log(params)),
        (None, Some("model.event"), Some(params), None, None) => {
            Some(Incoming::ModelEvent(params, bytes.len()))
        }
        (None, Some("tool.output"), Some(params), None, None) => serde_json::from_str(params.get())
            .ok()
            .map(Incoming::Output),
        (id, Some(method), params, None, None) if is_driver_callback(method) => {
            if matches!(id, Some(RpcId::Invalid(_))) {
                return None;
            }
            Some(Incoming::Callback(
                Callback {
                    id,
                    method: frame.method?,
                    params: params.unwrap_or_default(),
                },
                bytes.len(),
            ))
        }
        (id, Some(_), params, None, None) => Some(Incoming::HostRpc {
            id,
            method: frame.method?,
            params,
            size: bytes.len(),
        }),
        _ => None,
    }
}

#[test]
fn reverse_cancellation_requires_a_notification_with_a_valid_request_id() {
    assert!(matches!(
        decode(br#"{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":42}}"#),
        Some(Incoming::CancelRequest {
            id: RpcId::Number(42),
            callback_token: None
        })
    ));
    assert!(matches!(
        decode(br#"{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":"tool","callback_token":"turn"}}"#),
        Some(Incoming::CancelRequest { id: RpcId::String(id), callback_token: Some(token) }) if id == "tool" && token == "turn"
    ));
    for wire in [
        r#"{"jsonrpc":"2.0","id":1,"method":"$/cancelRequest","params":{"id":42}}"#,
        r#"{"jsonrpc":"2.0","method":"$/cancelRequest"}"#,
        r#"{"jsonrpc":"2.0","method":"$/cancelRequest","params":{}}"#,
        r#"{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":null}}"#,
        r#"{"jsonrpc":"2.0","method":"$/cancelRequest","params":[42]}"#,
    ] {
        assert!(decode(wire.as_bytes()).is_none());
    }
}

#[test]
fn driver_declaration_is_optional_and_allows_extension_keys() {
    for wire in [
        r#"{"ext_protocol_version":4}"#,
        r#"{"ext_protocol_version":4,"driver":null}"#,
    ] {
        let init: InitializeResult = serde_json::from_str(wire).unwrap();
        assert!(init.driver.is_none());
    }
    let wire = r#"{"ext_protocol_version":4,"driver":{"strict_recovery":true,"future":[]}}"#;
    let init: InitializeResult = serde_json::from_str(wire).unwrap();
    assert!(init.driver.unwrap().strict_recovery);
}

#[test]
fn config_inspection_preserves_driver_key_order() {
    let result: ConfigValidateResult =
        serde_json::from_str(r#"{"normalized_config":{"z":1,"a":2}}"#).unwrap();
    let params = ConfigInspectParams {
        mode: ConfigInspectMode::Runtime,
        external_agent: result.normalized_config,
        excluded_env_vars: vec![],
    };
    assert_eq!(
        serde_json::to_string(&params).unwrap(),
        r#"{"mode":"runtime","external_agent":{"z":1,"a":2}}"#
    );
}

#[test]
fn config_inspection_requires_explicit_normalization_and_matching_mode() {
    let clear = r#"{"normalized_config":null}"#;
    let runtime = r#"{"recovery_scope":"scope-A"}"#;
    let result: ConfigValidateResult = serde_json::from_str(clear).unwrap();
    assert!(result.normalized_config.is_none());
    assert!(serde_json::from_str::<ConfigValidateResult>("{}").is_err());
    assert!(serde_json::from_str::<ConfigValidateResult>(runtime).is_err());
    let unknown = r#"{"normalized_config":null,"unknown":true}"#;
    assert!(serde_json::from_str::<ConfigValidateResult>(unknown).is_err());
    assert!(serde_json::from_str::<ConfigRuntimeResult>(runtime).is_ok());
    assert!(serde_json::from_str::<ConfigRuntimeResult>(clear).is_err());
}

#[test]
fn config_inspection_rejects_positional_results() {
    for wire in [
        "[null]",
        r#"[{"z":1,"a":2}]"#,
        r#"["scope-A"]"#,
        r#"["scope-A", "default", 1000]"#,
    ] {
        assert!(serde_json::from_str::<ConfigValidateResult>(wire).is_err());
        assert!(serde_json::from_str::<ConfigRuntimeResult>(wire).is_err());
    }
    let wire = r#"{"recovery_scope":"scope-A","profile_name":"default","idle_timeout_ms":1000}"#;
    let result: ConfigRuntimeResult = serde_json::from_str(wire).unwrap();
    assert_eq!(serde_json::to_string(&result).unwrap(), wire);
}
