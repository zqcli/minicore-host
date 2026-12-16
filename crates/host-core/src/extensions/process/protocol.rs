use minicore_host_protocol::{
    AgentSource, ApprovalRisk, ExtensionCommandDescription, ExternalAgentConfig, QuotaProfileRow,
    UsageQuotaRequest,
};
use minicore_host_runtime::tools::ToolSpec;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, value::RawValue};

pub const EXT_PROTOCOL_VERSION: u32 = 1;
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub struct InitializeParams {
    pub ext_protocol_version: u32,
    pub extension_id: String,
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
    pub supports_driver: bool,
    #[serde(default)]
    pub system_prompt_append: bool,
    #[serde(default)]
    pub compaction: bool,
    #[serde(default)]
    pub supports_quota: bool,
}

// Deserialization uses the runtime's checked ToolName, description and schema.
pub type ProcessToolDecl = ToolSpec;
pub type ProcessCommandDecl = ExtensionCommandDescription;

/// `quota.query` receives only the configured agents belonging to this extension.
#[derive(Serialize, Deserialize)]
pub struct QuotaQueryParams {
    pub request: UsageQuotaRequest,
    pub targets: Vec<QuotaQueryTarget>,
}

#[derive(Serialize, Deserialize)]
pub struct QuotaQueryTarget {
    pub agent_name: String,
    pub source: AgentSource,
    pub external_agent: Option<ExternalAgentConfig>,
}

/// Missing profiles must not be decoded as a successful empty probe.
#[derive(Serialize, Deserialize)]
pub struct QuotaQueryResult {
    pub profiles: Vec<QuotaProfileRow>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProcessHookDecl {
    pub hook_id: String,
    pub point: ProcessHookPoint,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub required: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub enum ProcessHookPoint {
    #[serde(rename = "prompt.before")]
    BeforePrompt,
    #[serde(rename = "toolcall.before")]
    BeforeToolcall,
    #[serde(rename = "session.created")]
    SessionCreated,
    #[serde(rename = "toolcall.decided")]
    ToolcallDecided,
    #[serde(rename = "toolcall.finished")]
    ToolcallFinished,
    #[serde(rename = "turn.finished")]
    TurnFinished,
    #[serde(rename = "session.closed")]
    SessionClosed,
}

#[derive(Serialize, Deserialize)]
pub struct ToolsCallParams<A = Value> {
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

#[derive(Serialize)]
pub(super) struct Request<'a, P> {
    pub jsonrpc: &'static str,
    pub id: u64,
    pub method: &'static str,
    pub params: &'a P,
}

#[derive(Serialize)]
pub(super) struct Notification<P> {
    pub jsonrpc: &'static str,
    pub method: &'static str,
    pub params: P,
}

// Preserve explicit null results and duplicate-field errors (notably gate decisions).
fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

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

// Neither peer-supplied message nor data may escape to diagnostics.
#[derive(Deserialize)]
struct RpcError {
    #[serde(rename = "code")]
    _code: i64,
    #[serde(rename = "message")]
    _message: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub(super) enum RpcId {
    Number(u64),
    String(String),
}

pub(super) struct Callback {
    pub id: Option<RpcId>,
    pub method: String,
    pub params: Box<RawValue>,
}

pub(super) enum Incoming {
    Callback(Callback),
    Response {
        id: u64,
        result: Option<Box<RawValue>>,
    },
    Output(OutputParams),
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
        (Some(RpcId::Number(id)), None, None, result, error)
            if result.is_some() != error.is_some() =>
        {
            Some(Incoming::Response { id, result })
        }
        (None, Some("tool.output"), Some(params), None, None) => serde_json::from_str(params.get())
            .ok()
            .map(Incoming::Output),
        (id, Some(method), Some(params), None, None) if method.starts_with("turn.") => {
            Some(Incoming::Callback(Callback {
                id,
                method: method.to_owned(),
                params,
            }))
        }
        _ => None,
    }
}
