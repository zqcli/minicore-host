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
    (@client $name:ident, $params:ty, $output:ty, [$(#[$meta:meta])*] manual) => {};
    (@client $name:ident, $params:ty, $output:ty, [$(#[$meta:meta])*] host_empty($fn_name:ident)) => {
        impl crate::HostClient {
            $(#[$meta])*
            pub async fn $fn_name(&self, options: CallOptions) -> Result<$output, CallError> {
                self.call($name(EmptyRequest {}), options).await
            }
        }
    };
    (@client $name:ident, $params:ty, $output:ty, [$(#[$meta:meta])*] host($fn_name:ident)) => {
        impl crate::HostClient {
            $(#[$meta])*
            pub async fn $fn_name(
                &self,
                request: $params,
                options: CallOptions,
            ) -> Result<$output, CallError> {
                self.call($name(request), options).await
            }
        }
    };
    (@client $name:ident, $params:ty, $output:ty, [$(#[$meta:meta])*] session_get($fn_name:ident)) => {
        impl crate::SessionClient {
            $(#[$meta])*
            pub async fn $fn_name(&self, options: CallOptions) -> Result<$output, CallError> {
                self.client
                    .call(
                        $name(SessionTargetRequest {
                            target: self.target(),
                        }),
                        options,
                    )
                    .await
            }
        }
    };
    (@client $name:ident, $params:ty, $output:ty, [$(#[$meta:meta])*] session_control($fn_name:ident)) => {
        impl crate::SessionClient {
            $(#[$meta])*
            pub async fn $fn_name(
                &self,
                binding: BindingExpectation,
                operation_id: OperationId,
                options: CallOptions,
            ) -> Result<$output, CallError> {
                self.client
                    .call(
                        $name(SessionControlRequest {
                            target: self.target(),
                            binding,
                            operation_id,
                        }),
                        options,
                    )
                    .await
            }
        }
    };
    (@client $name:ident, $params:ty, $output:ty, [$(#[$meta:meta])*] session_scoped($fn_name:ident, $request:ty)) => {
        impl crate::SessionClient {
            $(#[$meta])*
            pub async fn $fn_name(
                &self,
                request: $request,
                options: CallOptions,
            ) -> Result<$output, CallError> {
                self.client
                    .call(
                        $name(SessionScopedRequest {
                            target: self.target(),
                            request,
                        }),
                        options,
                    )
                    .await
            }
        }
    };
    ($($name:ident, $method:ident, $params:ty => $output:ty, $scope:tt, $(#[$meta:meta])* $client_kind:ident $(($($client_arg:tt)*))?, |$host:ident, $caller:ident, $p:ident| $body:block;)+) => {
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
        }
        operations!(@client $name, $params, $output, [$(#[$meta])*] $client_kind $(($($client_arg)*))?);)+

        /// Canonical resource methods backed by this adapter's real handlers.
        /// This route list is not a runtime capability negotiation.
        pub const SUPPORTED_METHODS: &[&str] = &[Method::EventsSubscribe.as_str(), $(Method::$method.as_str(),)+];

        pub(crate) async fn dispatch_bounded(host: Arc<Host>, caller: CallerContext, method: &str, params: Value, id: &RpcId, max_bytes: usize) -> Result<Vec<u8>, RpcError> {
            match method.parse::<Method>() {
                $(Ok(Method::$method) => run::<$name>(host, caller, params, id, max_bytes).await,)+
                Ok(Method::EventsSubscribe) => Err(RpcError::business(Fault::new(
                    FaultKind::HostMethodUnavailable, "this method is not implemented by the current adapter",
                ))),
                Err(_) => Err(protocol_error(-32601, "Method not found")),
            }
        }
    };
}

operations! {
    Info, HostInfo, EmptyRequest => HostInfo, none, host_empty(info), |h, c, _p| { h.info(&c) };
    GetConfig, HostConfigGet, EmptyRequest => HostConfigDescription, none,
        /// Read committed values and credential source names, never private keys
        /// or executable resource handles. Available to read-only connections.
        host_empty(config), |h, c, _p| { h.config_get(&c) };
    HostExtensions, HostExtensions, EmptyRequest => HostExtensionsSnapshot, none,
        /// Read external agent capabilities for the current configuration revision.
        host_empty(host_extensions), |h, c, _p| { h.extensions(&c) };
    ExtensionCall, ExtensionCall, ExtensionCallRequest => ExtensionCallResult, { Correlation::default().session_id(p.session.as_ref().map(|s| &s.session_id)).operation(&p.operation_id) },
        host(extension_call), |h, c, p| { h.extension_call(&c, p).await };
    Reload, HostReload, HostReloadRequest => HostReloadResult, op,
        /// Reread the startup-bound directory at the Host configuration owner and
        /// await its terminal reload result.
        host(reload), |h, c, p| { h.reload(&c, p).await };
    ListProviders, ProviderList, EmptyRequest => Vec<ProviderDescription>, none,
        /// List configured providers in lexical order.
        host_empty(providers), |h, c, _p| { h.provider_list(&c) };
    ListModels, ModelList, EmptyRequest => Vec<ModelDescription>, none,
        /// List configured models by their full reference in lexical order.
        host_empty(models), |h, c, _p| { h.model_list(&c) };
    ListNetworks, NetworkList, EmptyRequest => Vec<NetworkDescription>, none,
        /// List built-in `"direct"` followed by configured outbound network profiles.
        host_empty(networks), |h, c, _p| { h.network_list(&c) };
    SelectNetwork, NetworkSelect, NetworkSelectRequest => NetworkSelectResult, none,
        /// Set or clear a runtime outbound network override for a provider or Host-wide.
        host(select_network), |h, c, p| { h.network_select(&c, p) };
    QueryUsage, UsageQuery, UsageQueryRequest => UsageQueryResult, none,
        /// Query cross-session token, rate, model, key-profile and daily usage facts.
        host(usage_query), |h, c, p| { h.usage_query(&c, p).await };
    WorkspaceRoots, WorkspaceRoots, EmptyRequest => DirectoryRoots, none, host_empty(workspace_roots), |h, c, _p| { h.workspace_roots(&c) };
    WorkspaceList, WorkspaceList, DirectoryListRequest => DirectoryListResult, none, host(workspace_list), |h, c, p| { h.workspace_list(&c, p).await };
    WorkspaceMkdir, WorkspaceMkdir, DirectoryMkdirRequest => DirectoryMkdirReceipt, op, host(workspace_mkdir), |h, c, p| { h.workspace_mkdir(&c, p).await };
    ListTools, ToolList, ToolListRequest => Vec<ToolSpec>, { match p.target.as_ref() {
            Some(ToolListTarget::Agent(target)) => Correlation::agent(target),
            Some(ToolListTarget::Session { session_id }) => Correlation::default().session_id(Some(session_id)),
            None => Correlation::default(),
        } },
        /// List the Host's available tools or an explicit owner's enabled set.
        /// Missing targets or selected resources preserve the owner's Fault.
        host(tools), |h, c, p| {
        match p.target {
            None => h.tool_list(&c),
            Some(ToolListTarget::Agent(target)) => h.tool_list_for_agent(&c, &target),
            Some(ToolListTarget::Session { session_id }) => h.tool_list_for_session(&c, &SessionTarget { session_id }),
        }
    };
    Shutdown, HostShutdown, HostShutdownRequest => HostShutdownReceipt, op, host(shutdown), |h, c, p| { h.shutdown(&c, p) };
    CreateAgent, AgentCreate, AgentCreate => AgentCreateReceipt, { Correlation::default().operation(&p.operation_id).initial_message(p.initial_message.as_ref()) }, host(create_agent), |h, c, p| { h.create_agent_async(&c, p).await };
    GetAgent, AgentGet, AgentTargetRequest => AgentDetails, agent, manual, |h, c, p| { h.agent_details(&c, &p.target) };
    ListAgents, AgentList, AgentListRequest => AgentListPage, none, host(list_agents), |h, c, p| { h.list_agents(&c, &p) };
    StartAgent, AgentStart, AgentStartRequest => AgentStartReceipt, agent_op,
        /// Enable only this Agent's scheduling. Explicit child pauses remain intact.
        host(start_agent), |h, c, p| { h.agent_start(&c, p) };
    UpdateAgent, AgentUpdate, AgentUpdateRequest => AgentUpdateReceipt, agent_op,
        /// Persistent metadata is accepted as saving, not yet committed. Inspect
        /// agent.get for completion; the original receipt stays unchanged.
        host(update_agent), |h, c, p| { h.agent_update(&c, p).await };
    StopAgent, AgentStop, AgentStopRequest => AgentStopReceipt, agent_op, host(stop_agent), |h, c, p| { h.agent_stop(&c, p) };
    DeleteAgent, AgentDelete, AgentDeleteRequest => AgentDeleteReceipt, agent_op,
        /// Delete only explicitly included owner data, after its lifecycle boundary.
        host(delete_agent), |h, c, p| { h.agent_delete(&c, p) };
    CreateSession, SessionCreate, SessionCreate => SessionCreateReceipt, { Correlation::agent(&p.target).operation(&p.operation_id).initial_message(p.initial_message.as_ref()) }, host(create_session), |h, c, p| { h.create_session_async(&c, p).await };
    GetSession, SessionGet, SessionTargetRequest => SessionInfo, session, session_get(info), |h, c, p| { h.session_info(&c, &p.target) };
    GetSessionContext, SessionContext, SessionTargetRequest => SessionContextSnapshot, session,
        /// Read only facts already held by the Session. Cold history stays unknown;
        /// this call does not load, prepare resources, or invoke a model.
        session_get(context), |h, c, p| { h.session_context(&c, &p.target).await };
    ListSessions, SessionList, ListSessionsRequest => SessionListPage, agent, manual, |h, c, p| { h.list_sessions(&c, &p.target, &p.query) };
    UpdateSession, SessionUpdate, SessionUpdateRequest => SessionUpdateReceipt, session_op, manual, |h, c, p| { h.session_update(&c, p).await };
    PreviewRebind, SessionRebindPreview, SessionRebindPreviewRequest => SessionRebindPreview, session, host(session_rebind_preview), |h, c, p| { h.session_rebind_preview(&c, p).await };
    RebindSession, SessionRebind, SessionRebindRequest => SessionRebindReceipt, session_op, host(session_rebind), |h, c, p| { h.session_rebind(&c, p).await };
    ReconcileSession, SessionReconcile, SessionReconcileRequest => SessionReconcileReceipt, { Correlation::session(&p.target).operation(&p.operation_id).target_operation(&p.reconcile_operation_id) }, host(session_reconcile), |h, c, p| { h.session_reconcile(&c, p).await };
    DelegateSession, SessionDelegate, SessionDelegateRequest => SessionDelegateReceipt, {
        let correlation = Correlation::session(&p.target).operation(&p.operation_id);
        match &p.message_id {
            Some(id) => correlation.message(id, None),
            None => correlation,
        }
    },
        /// Delegate one Turn to an existing Session, optionally specifying its task message ID.
        host(session_delegate), |h, c, p| { h.session_delegate(&c, p) };
    ListDelegations, SessionDelegations, SessionDelegationsRequest => SessionDelegationsResult, {
        let correlation = p.target.as_ref().map(Correlation::session).unwrap_or_default();
        match (&p.task_message_id, &p.operation_id) {
            (Some(id), _) => correlation.message(id, None),
            (_, Some(id)) => correlation.operation(id),
            _ => correlation,
        }
    },
        /// List a Session's delegations or look up one task by message or operation ID.
        host(session_delegations), |h, c, p| { h.session_delegations(&c, p) };
    ListInputs, InputList, SessionTargetRequest => InputList, session, session_get(inputs), |h, c, p| { h.input_list(&c, &p.target) };
    RemoveInput, InputRemove, InputRemoveRequest => InputRemoveReceipt, { Correlation::session(&p.target).operation(&p.operation_id).message(&p.message_id, None) }, manual, |h, c, p| { h.input_remove(&c, p) };
    SessionState, SessionState, SessionTargetRequest => SessionSnapshot, session, session_get(state), |h, c, p| { h.session_state(&c, &p.target) };
    LoadSession, SessionLoad, SessionControlRequest => SessionControlReceipt, session_op, session_control(load), |h, c, p| { h.session_load(&c, p) };
    UnloadSession, SessionUnload, SessionControlRequest => SessionControlReceipt, session_op, session_control(unload), |h, c, p| { h.session_unload(&c, p) };
    PauseSession, SessionPause, SessionControlRequest => SessionControlReceipt, session_op, session_control(pause), |h, c, p| { h.session_pause(&c, p) };
    ResumeSession, SessionResume, SessionControlRequest => SessionControlReceipt, session_op, session_control(resume), |h, c, p| { h.session_resume(&c, p) };
    CancelSession, SessionCancel, SessionCancelRequest => SessionCancelReceipt, session_op, manual, |h, c, p| { h.session_cancel(&c, p) };
    CloseSession, SessionClose, SessionCloseRequest => SessionCloseReceipt, session_op, manual, |h, c, p| { h.session_close(&c, p) };
    DeleteSession, SessionDelete, SessionDeleteRequest => SessionDeleteReceipt, session_op, manual, |h, c, p| { h.session_delete(&c, p) };
    CompactSession, SessionCompact, CompactRequest => CompactReceipt, session_op, manual, |h, c, p| { h.session_compact(&c, p) };
    CancelCompact, SessionCompactCancel, CompactCancelRequest => CompactCancelReceipt, { Correlation::session(&p.target).operation(&p.operation_id).target_operation(&p.target_operation_id) }, manual, |h, c, p| { h.session_compact_cancel(&c, p) };
    SendMessageOp, MessageSend, SendMessage => MessageAccepted, { Correlation::send(p) }, host(send_message), |h, c, p| { h.send(&c, p) };
    CancelTurn, TurnCancel, TurnCancelRequest => TurnCancelReceipt, { Correlation::session(&p.target).operation(&p.operation_id).turn(&p.turn_id) }, manual, |h, c, p| { h.turn_cancel(&c, p) };
    GetTurnResult, TurnResult, TurnTargetRequest => TurnResultSnapshot, { Correlation::session(&p.target).turn(&p.turn_id) }, manual, |h, c, p| { h.turn_result_snapshot(&c, &p.target, &p.turn_id).await };
    ReadHistory, SessionHistoryRead, SessionScopedRequest<HistoryReadRequest> => SessionHistorySnapshot, session, session_scoped(history, HistoryReadRequest), |h, c, p| { h.history_read(&c, &p.target, &p.request).await };
    ReadSessionTree, SessionTreeGet, SessionScopedRequest<SessionTreeRequest> => SessionTreeSnapshot, session, session_scoped(tree, SessionTreeRequest), |h, c, p| { h.session_tree(&c, &p.target, p.request).await };
    SelectSessionTree, SessionTreeSelect, SessionScopedRequest<SessionTreeSelectRequest> => SessionTreeSelectionSnapshot, session, session_scoped(tree_select, SessionTreeSelectRequest), |h, c, p| { h.session_tree_select(&c, &p.target, p.request).await };
    ForkSession, SessionFork, SessionScopedRequest<SessionForkRequest> => SessionForkSnapshot, { Correlation::session(&p.target).operation(&p.request.operation_id) }, session_scoped(fork_session, SessionForkRequest), |h, c, p| { h.session_fork(&c, &p.target, p.request).await };
    ReadModelOutput, TurnOutputRead, TurnOutputReadRequest => ModelTextSnapshot, { Correlation::session(&p.target).turn(&p.turn_id) }, manual, |h, c, p| { h.turn_output_read(&c, &p.target, &p.turn_id, p.response_index, &p.request) };
    GetToolcall, ToolcallGet, ToolcallGetRequest => ToolCallSnapshot, { Correlation::session(&p.target).tool(&p.tool) }, manual, |h, c, p| { h.toolcall_get(&c, &p.target, &p.tool) };
    ReadToolOutput, ToolcallOutputRead, ToolcallOutputReadRequest => ToolTextSnapshot, { Correlation::session(&p.target).tool(&p.tool) }, manual, |h, c, p| { h.toolcall_output_read(&c, &p.target, &p.tool, &p.request) };
    WorkspaceFiles, WorkspaceFiles, SessionScopedRequest<FilesRequest> => WorkspaceSnapshot<FilesResult>, session,
        /// Read only the explicitly addressed Session's committed workspace.
        session_scoped(workspace_files, FilesRequest), |h, c, p| { h.workspace_files(&c, &p.target, p.request, QueryContext::default()).await };
    ChangesList, ChangesList, SessionScopedRequest<ChangesListRequest> => WorkspaceSnapshot<ChangesListResult>, session, session_scoped(changes_list, ChangesListRequest), |h, c, p| { h.changes_list(&c, &p.target, p.request, QueryContext::default()).await };
    ChangesDiff, ChangesDiff, SessionScopedRequest<DiffRequest> => WorkspaceSnapshot<DiffResult>, session, session_scoped(changes_diff, DiffRequest), |h, c, p| { h.changes_diff(&c, &p.target, p.request, QueryContext::default()).await };
    WorkspaceStatus, WorkspaceStatus, SessionTargetRequest => WorkspaceSnapshot<StatusResult>, session, session_get(workspace_status), |h, c, p| { h.workspace_status(&c, &p.target, QueryContext::default()).await };
    AnswerInteraction, InteractionAnswer, InteractionAnswerRequest => InteractionAnswerReceipt, session_op, manual, |h, c, p| { h.answer_interaction(&c, p) };
    Unsubscribe, EventsUnsubscribe, UnsubscribeRequest => UnsubscribeResult, none, manual, |h, c, p| { h.events_unsubscribe(&c, &p) };
}

pub(crate) async fn dispatch(
    host: Arc<Host>,
    caller: CallerContext,
    method: &str,
    params: Value,
    id: &RpcId,
) -> Result<Vec<u8>, RpcError> {
    dispatch_bounded(host, caller, method, params, id, usize::MAX).await
}

async fn run<O: Operation>(
    host: Arc<Host>,
    caller: CallerContext,
    params: Value,
    id: &RpcId,
    max_bytes: usize,
) -> Result<Vec<u8>, RpcError> {
    let request: O = serde_json::from_value(params)
        .map_err(|_| protocol_error(-32602, "Invalid method parameters"))?;
    let result = request
        .execute(host, caller)
        .await
        .map_err(RpcError::business)?;
    if max_bytes == usize::MAX {
        encode_success(id, result)
    } else {
        encode_bounded(&RpcResponse::success(id.clone(), result), max_bytes)
    }
}

pub(crate) fn encode_success(id: &RpcId, result: impl Serialize) -> Result<Vec<u8>, RpcError> {
    // Finish encoding before reporting success or queuing a frame. A failed
    // result drops its partial bytes and keeps the original protocol error.
    serde_json::to_vec(&RpcResponse::success(id.clone(), result))
        .map_err(|_| protocol_error(-32603, "Unable to encode the business result"))
}

struct BoundedJsonWriter {
    buf: Vec<u8>,
    limit: usize,
}

impl std::io::Write for BoundedJsonWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.limit - self.buf.len() {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.buf.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) fn encode_bounded(value: &impl Serialize, limit: usize) -> Result<Vec<u8>, RpcError> {
    let mut writer = BoundedJsonWriter {
        buf: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut writer, value).map_err(|error| match error.io_error_kind() {
        Some(std::io::ErrorKind::FileTooLarge) => {
            protocol_error(-32603, "Automation response exceeds frame limit")
        }
        _ => protocol_error(-32603, "Unable to encode the business result"),
    })?;
    Ok(writer.buf)
}

pub(crate) fn protocol_error(code: i64, message: &str) -> RpcError {
    RpcError {
        code,
        message: message.into(),
        data: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_encoding_includes_envelope_and_stops_before_serializing_the_tail() {
        let id = RpcId::String("escaped\n".into());
        let response = RpcResponse::success(id.clone(), "\"body\"");
        let expected = encode_success(&id, "\"body\"").unwrap();
        assert_eq!(encode_bounded(&response, expected.len()).unwrap(), expected);
        assert_eq!(
            encode_bounded(&response, expected.len() - 1)
                .unwrap_err()
                .code,
            -32603
        );

        struct Unreachable;
        impl Serialize for Unreachable {
            fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                panic!("serialization continued after frame overflow")
            }
        }
        let result = ("x".repeat(1024), Unreachable);
        assert_eq!(
            encode_bounded(&RpcResponse::success(id, result), 128)
                .unwrap_err()
                .code,
            -32603
        );
    }
}
