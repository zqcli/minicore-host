//! One typed operation table drives direct calls and RPC dispatch.
use crate::diagnostics::Correlation;
use minicore_host_core::workspace::{
    ChangesListRequest, ChangesListResult, DiffRequest, DiffResult, FilesRequest, FilesResult,
    QueryContext, StatusResult,
};
use minicore_host_core::{
    AgentDetails, AgentListPage, AgentListRequest, CallerContext, Host, HostInfo,
    ModelTextSnapshot, SessionContextSnapshot, SessionForkSnapshot, SessionHistorySnapshot,
    SessionInfo, SessionListPage, SessionListRequest, SessionSnapshot,
    SessionTreeSelectionSnapshot, SessionTreeSnapshot, ToolCallSnapshot, ToolTextSnapshot,
    TurnResultSnapshot, WorkspaceSnapshot,
};
use minicore_host_protocol::*;
use minicore_host_runtime::tools::ToolSpec;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{future::Future, sync::Arc};

pub(crate) trait Operation: Serialize + DeserializeOwned + Send + 'static {
    const METHOD: Method;
    type Output: Serialize + DeserializeOwned + Send + 'static;
    fn correlate(&self) -> Correlation;
    fn execute(
        self,
        host: Arc<Host>,
        caller: CallerContext,
    ) -> impl Future<Output = Result<Self::Output, Fault>> + Send;
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ListSessionsRequest {
    pub target: AgentRef,
    #[serde(flatten)]
    pub query: SessionListRequest,
}

macro_rules! operations {
    (@correlation $params:expr, $p:ident, none) => { Correlation::default() };
    (@correlation $params:expr, $p:ident, op) => { Correlation::default().operation(&$params.operation_id) };
    (@correlation $params:expr, $p:ident, agent) => { Correlation::agent(&$params.target) };
    (@correlation $params:expr, $p:ident, agent_op) => { Correlation::agent(&$params.target).operation(&$params.operation_id) };
    (@correlation $params:expr, $p:ident, session) => { Correlation::session(&$params.target) };
    (@correlation $params:expr, $p:ident, session_op) => { Correlation::session(&$params.target).operation(&$params.operation_id) };
    (@correlation $params:expr, $p:ident, $custom:block) => {{ let $p = &$params; $custom }};
    ($($name:ident, $method:ident, $params:ty => $output:ty, $scope:tt, |$host:ident, $caller:ident, $p:ident| $body:block;)+) => {
        $(#[derive(Serialize, Deserialize)]
        #[serde(transparent)]
        pub(crate) struct $name(pub $params);
        impl Operation for $name {
            const METHOD: Method = Method::$method;
            type Output = $output;
            fn correlate(&self) -> Correlation {
                operations!(@correlation self.0, $p, $scope)
            }
            async fn execute(self, $host: Arc<Host>, $caller: CallerContext) -> Result<$output, Fault> {
                let $p = self.0;
                $body
            }
        })+

        /// Canonical resource methods backed by this adapter's real handlers.
        /// This route list is not a runtime capability negotiation.
        pub const SUPPORTED_METHODS: &[&str] = &[Method::EventsSubscribe.as_str(), $(Method::$method.as_str(),)+];

        pub(crate) async fn dispatch(host: Arc<Host>, caller: CallerContext, method: &str, params: Value, id: &RpcId) -> Result<Vec<u8>, RpcError> {
            match method.parse::<Method>() {
                $(Ok(Method::$method) => run::<$name>(host, caller, params, id).await,)+
                Ok(_) => Err(RpcError::business(Fault::new(
                    FaultKind::HostMethodUnavailable, "this method is not implemented by the current adapter",
                ))),
                Err(_) => Err(protocol_error(-32601, "Method not found")),
            }
        }
    };
}

operations! {
    Info, HostInfo, EmptyRequest => HostInfo, none, |h, c, _p| { h.info(&c) };
    GetConfig, HostConfigGet, EmptyRequest => HostConfigDescription, none, |h, c, _p| { h.config_get(&c) };
    HostExtensions, HostExtensions, EmptyRequest => HostExtensionsSnapshot, none, |h, c, _p| { h.extensions(&c) };
    ExtensionCall, ExtensionCall, ExtensionCallRequest => ExtensionCallResult, { p.session.as_ref().map(Correlation::session).unwrap_or_default().operation(&p.operation_id) }, |h, c, p| { h.extension_call(&c, p).await };
    Reload, HostReload, HostReloadRequest => HostReloadResult, op, |h, c, p| { h.reload(&c, p).await };
    ListProviders, ProviderList, EmptyRequest => Vec<ProviderDescription>, none, |h, c, _p| { h.provider_list(&c) };
    ListModels, ModelList, EmptyRequest => Vec<ModelDescription>, none, |h, c, _p| { h.model_list(&c) };
    ListNetworks, NetworkList, EmptyRequest => Vec<NetworkDescription>, none, |h, c, _p| { h.network_list(&c) };
    SelectNetwork, NetworkSelect, NetworkSelectRequest => NetworkSelectResult, none, |h, c, p| { h.network_select(&c, p) };
    QueryUsage, UsageQuery, UsageQueryRequest => UsageQueryResult, none, |h, c, p| { h.usage_query(&c, p).await };
    QueryUsageQuota, UsageQuota, UsageQuotaRequest => UsageQuotaResult, none, |h, c, p| { h.usage_quota(&c, p).await };
    WorkspaceRoots, WorkspaceRoots, EmptyRequest => DirectoryRoots, none, |h, c, _p| { h.workspace_roots(&c) };
    WorkspaceList, WorkspaceList, DirectoryListRequest => DirectoryListResult, none, |h, c, p| { h.workspace_list(&c, p).await };
    WorkspaceMkdir, WorkspaceMkdir, DirectoryMkdirRequest => DirectoryMkdirReceipt, op, |h, c, p| { h.workspace_mkdir(&c, p).await };
    ListTools, ToolList, ToolListRequest => Vec<ToolSpec>, { match p.target.as_ref() {
            Some(ToolListTarget::Agent(target)) => Correlation::agent(target),
            Some(ToolListTarget::Session(target)) => Correlation::session(target),
            None => Correlation::default(),
        } }, |h, c, p| {
        match p.target {
            None => h.tool_list(&c),
            Some(ToolListTarget::Agent(target)) => h.tool_list_for_agent(&c, &target),
            Some(ToolListTarget::Session(target)) => h.tool_list_for_session(&c, &target),
        }
    };
    Shutdown, HostShutdown, HostShutdownRequest => HostShutdownReceipt, op, |h, c, p| { h.shutdown(&c, p) };
    CreateAgent, AgentCreate, AgentCreate => AgentCreateReceipt, { Correlation::default().operation(&p.operation_id).initial_message(p.initial_message.as_ref()) }, |h, c, p| { h.create_agent_async(&c, p).await };
    GetAgent, AgentGet, AgentTargetRequest => AgentDetails, agent, |h, c, p| { h.agent_details(&c, &p.target) };
    ListAgents, AgentList, AgentListRequest => AgentListPage, none, |h, c, p| { h.list_agents(&c, &p) };
    StartAgent, AgentStart, AgentStartRequest => AgentStartReceipt, agent_op, |h, c, p| { h.agent_start(&c, p) };
    UpdateAgent, AgentUpdate, AgentUpdateRequest => AgentUpdateReceipt, agent_op, |h, c, p| { h.agent_update(&c, p).await };
    SetDefaultSession, AgentSetDefaultSession, AgentSetDefaultSessionRequest => AgentSetDefaultSessionReceipt, { Correlation::agent(&p.target).operation(&p.operation_id).session_id(p.session_id.as_ref()) }, |h, c, p| { h.agent_set_default_session(&c, p).await };
    StopAgent, AgentStop, AgentStopRequest => AgentStopReceipt, agent_op, |h, c, p| { h.agent_stop(&c, p) };
    DeleteAgent, AgentDelete, AgentDeleteRequest => AgentDeleteReceipt, agent_op, |h, c, p| { h.agent_delete(&c, p) };
    CreateSession, SessionCreate, SessionCreate => SessionCreateReceipt, { Correlation::agent(&p.target).operation(&p.operation_id).initial_message(p.initial_message.as_ref()) }, |h, c, p| { h.create_session_async(&c, p).await };
    GetSession, SessionGet, SessionTargetRequest => SessionInfo, session, |h, c, p| { h.session_info(&c, &p.target) };
    GetSessionContext, SessionContext, SessionTargetRequest => SessionContextSnapshot, session, |h, c, p| { h.session_context(&c, &p.target).await };
    ListSessions, SessionList, ListSessionsRequest => SessionListPage, agent, |h, c, p| { h.list_sessions(&c, &p.target, &p.query) };
    UpdateSession, SessionUpdate, SessionUpdateRequest => SessionUpdateReceipt, session_op, |h, c, p| { h.session_update(&c, p).await };
    ListInputs, InputList, SessionTargetRequest => InputList, session, |h, c, p| { h.input_list(&c, &p.target) };
    RemoveInput, InputRemove, InputRemoveRequest => InputRemoveReceipt, { Correlation::session(&p.target).operation(&p.operation_id).message(&p.message_id, None) }, |h, c, p| { h.input_remove(&c, p) };
    SessionState, SessionState, SessionTargetRequest => SessionSnapshot, session, |h, c, p| { h.session_state(&c, &p.target) };
    LoadSession, SessionLoad, SessionControlRequest => SessionControlReceipt, session_op, |h, c, p| { h.session_load(&c, p) };
    UnloadSession, SessionUnload, SessionControlRequest => SessionControlReceipt, session_op, |h, c, p| { h.session_unload(&c, p) };
    PauseSession, SessionPause, SessionControlRequest => SessionControlReceipt, session_op, |h, c, p| { h.session_pause(&c, p) };
    ResumeSession, SessionResume, SessionControlRequest => SessionControlReceipt, session_op, |h, c, p| { h.session_resume(&c, p) };
    CancelSession, SessionCancel, SessionCancelRequest => SessionCancelReceipt, session_op, |h, c, p| { h.session_cancel(&c, p) };
    CloseSession, SessionClose, SessionCloseRequest => SessionCloseReceipt, session_op, |h, c, p| { h.session_close(&c, p) };
    DeleteSession, SessionDelete, SessionDeleteRequest => SessionDeleteReceipt, session_op, |h, c, p| { h.session_delete(&c, p) };
    CompactSession, SessionCompact, CompactRequest => CompactReceipt, session_op, |h, c, p| { h.session_compact(&c, p) };
    CancelCompact, SessionCompactCancel, CompactCancelRequest => CompactCancelReceipt, { Correlation::session(&p.target).operation(&p.operation_id).target_operation(&p.target_operation_id) }, |h, c, p| { h.session_compact_cancel(&c, p) };
    SendMessageOp, MessageSend, SendMessage => MessageAccepted, { Correlation::send(p) }, |h, c, p| { h.send(&c, p) };
    CancelTurn, TurnCancel, TurnCancelRequest => TurnCancelReceipt, { Correlation::session(&p.target).operation(&p.operation_id).turn(&p.turn_id) }, |h, c, p| { h.turn_cancel(&c, p) };
    GetTurnResult, TurnResult, TurnTargetRequest => TurnResultSnapshot, { Correlation::session(&p.target).turn(&p.turn_id) }, |h, c, p| { h.turn_result_snapshot(&c, &p.target, &p.turn_id).await };
    ReadHistory, SessionHistoryRead, SessionScopedRequest<HistoryReadRequest> => SessionHistorySnapshot, session, |h, c, p| { h.history_read(&c, &p.target, &p.request).await };
    ReadSessionTree, SessionTreeGet, SessionScopedRequest<SessionTreeRequest> => SessionTreeSnapshot, session, |h, c, p| { h.session_tree(&c, &p.target, p.request).await };
    SelectSessionTree, SessionTreeSelect, SessionScopedRequest<SessionTreeSelectRequest> => SessionTreeSelectionSnapshot, session, |h, c, p| { h.session_tree_select(&c, &p.target, p.request).await };
    ForkSession, SessionFork, SessionScopedRequest<SessionForkRequest> => SessionForkSnapshot, { Correlation::session(&p.target).operation(&p.request.operation_id) }, |h, c, p| { h.session_fork(&c, &p.target, p.request).await };
    ReadModelOutput, TurnOutputRead, TurnOutputReadRequest => ModelTextSnapshot, { Correlation::session(&p.target).turn(&p.turn_id) }, |h, c, p| { h.turn_output_read(&c, &p.target, &p.turn_id, p.response_index, &p.request) };
    GetToolcall, ToolcallGet, ToolcallGetRequest => ToolCallSnapshot, { Correlation::session(&p.target).tool(&p.tool) }, |h, c, p| { h.toolcall_get(&c, &p.target, &p.tool) };
    ReadToolOutput, ToolcallOutputRead, ToolcallOutputReadRequest => ToolTextSnapshot, { Correlation::session(&p.target).tool(&p.tool) }, |h, c, p| { h.toolcall_output_read(&c, &p.target, &p.tool, &p.request) };
    WorkspaceFiles, WorkspaceFiles, SessionScopedRequest<FilesRequest> => WorkspaceSnapshot<FilesResult>, session, |h, c, p| { h.workspace_files(&c, &p.target, p.request, QueryContext::default()).await };
    ChangesList, ChangesList, SessionScopedRequest<ChangesListRequest> => WorkspaceSnapshot<ChangesListResult>, session, |h, c, p| { h.changes_list(&c, &p.target, p.request, QueryContext::default()).await };
    ChangesDiff, ChangesDiff, SessionScopedRequest<DiffRequest> => WorkspaceSnapshot<DiffResult>, session, |h, c, p| { h.changes_diff(&c, &p.target, p.request, QueryContext::default()).await };
    WorkspaceStatus, WorkspaceStatus, SessionTargetRequest => WorkspaceSnapshot<StatusResult>, session, |h, c, p| { h.workspace_status(&c, &p.target, QueryContext::default()).await };
    AnswerInteraction, InteractionAnswer, InteractionAnswerRequest => InteractionAnswerReceipt, session_op, |h, c, p| { h.answer_interaction(&c, p) };
    Unsubscribe, EventsUnsubscribe, UnsubscribeRequest => UnsubscribeResult, none, |h, c, p| { h.events_unsubscribe(&c, &p) };
}

async fn run<O: Operation>(
    host: Arc<Host>,
    caller: CallerContext,
    params: Value,
    id: &RpcId,
) -> Result<Vec<u8>, RpcError> {
    let request: O = serde_json::from_value(params)
        .map_err(|_| protocol_error(-32602, "Invalid method parameters"))?;
    let result = request
        .execute(host, caller)
        .await
        .map_err(RpcError::business)?;
    encode_success(id, result)
}

pub(crate) fn encode_success(id: &RpcId, result: impl Serialize) -> Result<Vec<u8>, RpcError> {
    // Finish encoding before reporting success or queuing a frame. A failed
    // result drops its partial bytes and keeps the original protocol error.
    serde_json::to_vec(&RpcResponse::success(id.clone(), result))
        .map_err(|_| protocol_error(-32603, "Unable to encode the business result"))
}

pub(crate) fn protocol_error(code: i64, message: &str) -> RpcError {
    RpcError {
        code,
        message: message.into(),
        data: None,
    }
}
