use crate::config::ProcessLogMode;
pub(super) use crate::present;
pub(super) use minicore_host_protocol::RpcRawError as RpcError;
use minicore_host_protocol::{ApprovalRisk, ExtensionCommandDescription};
use minicore_host_runtime::tools::ToolSpec;
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};

pub const EXT_PROTOCOL_VERSION: u32 = 4;
pub(crate) fn host_capabilities() -> Vec<String> {
    [
        "driver.steering",
        "driver.session.prepare",
        "driver.history.import",
        "driver.observed_tool_lifecycle",
        "driver.approval",
        "driver.dynamic_prompt_fragments",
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
    #[serde(default)]
    pub driver: Option<DriverCaps>,
    #[serde(default)]
    pub model_provider: Option<ModelProviderCaps>,
    #[serde(default)]
    pub automation: Option<AutomationCaps>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_domain: Option<String>,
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

pub(super) enum Incoming {
    ModelEvent(Box<RawValue>, usize),
    Callback(Callback, usize),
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
            | "turn.remote_session"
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
