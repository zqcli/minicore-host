//! Host and Agent calls over the client's existing connection.
use super::{SessionClient, connection::Connection};
use crate::operations::*;
use minicore_host_core::{
    AgentDetails, AgentListPage, AgentListRequest, AgentSummary, HostInfo, SessionListPage,
    SessionListRequest, SessionSummary,
};
use minicore_host_protocol::*;
use minicore_host_runtime::tools::ToolSpec;

/// Clones share one actual connection and its operation right. Creating a
/// SessionClient only bundles an address; it neither registers nor retains a
/// SessionController or Runner. Dropping the last client closes the connection.
#[derive(Clone)]
pub struct HostClient {
    pub(super) connection: Connection,
}
impl HostClient {
    pub fn session(&self, target: SessionRef) -> SessionClient {
        SessionClient {
            client: self.clone(),
            target,
        }
    }
    pub async fn info(&self, options: CallOptions) -> Result<HostInfo, CallError> {
        self.call(Info(EmptyRequest {}), options).await
    }
    /// Read committed values and credential source names, never private keys
    /// or executable resource handles. Available to read-only connections.
    pub async fn config(&self, options: CallOptions) -> Result<HostConfigDescription, CallError> {
        self.call(GetConfig(EmptyRequest {}), options).await
    }
    /// Read external agent capabilities for the current configuration revision.
    pub async fn host_extensions(&self) -> Result<HostExtensionsSnapshot, CallError> {
        self.call(HostExtensions(EmptyRequest {}), CallOptions::default())
            .await
    }
    pub async fn extension_call(
        &self,
        request: ExtensionCallRequest,
    ) -> Result<ExtensionCallResult, CallError> {
        self.call(ExtensionCall(request), CallOptions::default())
            .await
    }
    /// Reread the startup-bound directory at the Host configuration owner and
    /// await its terminal reload result.
    pub async fn reload(
        &self,
        request: HostReloadRequest,
        options: CallOptions,
    ) -> Result<HostReloadResult, CallError> {
        self.call(Reload(request), options).await
    }
    /// List configured providers in lexical order.
    pub async fn providers(
        &self,
        options: CallOptions,
    ) -> Result<Vec<ProviderDescription>, CallError> {
        self.call(ListProviders(EmptyRequest {}), options).await
    }
    /// List configured models by their full reference in lexical order.
    pub async fn models(&self, options: CallOptions) -> Result<Vec<ModelDescription>, CallError> {
        self.call(ListModels(EmptyRequest {}), options).await
    }
    /// List built-in `"direct"` followed by configured outbound network profiles.
    pub async fn networks(
        &self,
        options: CallOptions,
    ) -> Result<Vec<NetworkDescription>, CallError> {
        self.call(ListNetworks(EmptyRequest {}), options).await
    }
    /// Set or clear a runtime outbound network override for a provider or Host-wide.
    pub async fn select_network(
        &self,
        request: NetworkSelectRequest,
        options: CallOptions,
    ) -> Result<NetworkSelectResult, CallError> {
        self.call(SelectNetwork(request), options).await
    }
    /// Query cross-session token, rate, model, key-profile and daily usage facts.
    pub async fn usage_query(
        &self,
        request: UsageQueryRequest,
        options: CallOptions,
    ) -> Result<UsageQueryResult, CallError> {
        self.call(QueryUsage(request), options).await
    }
    /// On-demand account quota query for configured external agent profiles.
    pub async fn usage_quota(
        &self,
        request: UsageQuotaRequest,
        options: CallOptions,
    ) -> Result<UsageQuotaResult, CallError> {
        self.call(QueryUsageQuota(request), options).await
    }
    pub async fn workspace_roots(&self, options: CallOptions) -> Result<DirectoryRoots, CallError> {
        self.call(WorkspaceRoots(EmptyRequest {}), options).await
    }
    pub async fn workspace_list(
        &self,
        request: DirectoryListRequest,
        options: CallOptions,
    ) -> Result<DirectoryListResult, CallError> {
        self.call(WorkspaceList(request), options).await
    }
    pub async fn workspace_mkdir(
        &self,
        request: DirectoryMkdirRequest,
        options: CallOptions,
    ) -> Result<DirectoryMkdirReceipt, CallError> {
        self.call(WorkspaceMkdir(request), options).await
    }
    /// List the Host's available tools or an explicit owner's enabled set.
    /// Missing targets or selected resources preserve the owner's Fault.
    pub async fn tools(
        &self,
        request: ToolListRequest,
        options: CallOptions,
    ) -> Result<Vec<ToolSpec>, CallError> {
        self.call(ListTools(request), options).await
    }
    pub async fn shutdown(
        &self,
        request: HostShutdownRequest,
        options: CallOptions,
    ) -> Result<HostShutdownReceipt, CallError> {
        self.call(Shutdown(request), options).await
    }
    pub async fn create_agent(
        &self,
        request: AgentCreate,
        options: CallOptions,
    ) -> Result<AgentCreateReceipt, CallError> {
        self.call(CreateAgent(request), options).await
    }
    pub async fn agent(
        &self,
        target: AgentRef,
        options: CallOptions,
    ) -> Result<AgentDetails, CallError> {
        self.call(GetAgent(AgentTargetRequest { target }), options)
            .await
    }
    pub async fn agents(&self, options: CallOptions) -> Result<Vec<AgentSummary>, CallError> {
        Ok(self
            .list_agents(AgentListRequest::default(), options)
            .await?
            .items)
    }
    pub async fn list_agents(
        &self,
        request: AgentListRequest,
        options: CallOptions,
    ) -> Result<AgentListPage, CallError> {
        self.call(ListAgents(request), options).await
    }
    pub async fn stop_agent(
        &self,
        request: AgentStopRequest,
        options: CallOptions,
    ) -> Result<AgentStopReceipt, CallError> {
        self.call(StopAgent(request), options).await
    }
    /// Enable only this Agent's scheduling. Explicit child pauses remain intact.
    pub async fn start_agent(
        &self,
        request: AgentStartRequest,
        options: CallOptions,
    ) -> Result<AgentStartReceipt, CallError> {
        self.call(StartAgent(request), options).await
    }
    /// Persistent metadata is accepted as saving, not yet committed. Inspect
    /// agent.get for completion; the original receipt stays unchanged.
    pub async fn update_agent(
        &self,
        request: AgentUpdateRequest,
        options: CallOptions,
    ) -> Result<AgentUpdateReceipt, CallError> {
        self.call(UpdateAgent(request), options).await
    }
    pub async fn set_default_session(
        &self,
        request: AgentSetDefaultSessionRequest,
        options: CallOptions,
    ) -> Result<AgentSetDefaultSessionReceipt, CallError> {
        self.call(SetDefaultSession(request), options).await
    }
    /// Delete only explicitly included owner data, after its lifecycle boundary.
    pub async fn delete_agent(
        &self,
        request: AgentDeleteRequest,
        options: CallOptions,
    ) -> Result<AgentDeleteReceipt, CallError> {
        self.call(DeleteAgent(request), options).await
    }
    pub async fn create_session(
        &self,
        request: SessionCreate,
        options: CallOptions,
    ) -> Result<SessionCreateReceipt, CallError> {
        self.call(CreateSession(request), options).await
    }
    pub async fn sessions(
        &self,
        target: AgentRef,
        options: CallOptions,
    ) -> Result<Vec<SessionSummary>, CallError> {
        Ok(self
            .list_sessions(target, SessionListRequest::default(), options)
            .await?
            .items)
    }
    pub async fn list_sessions(
        &self,
        target: AgentRef,
        query: SessionListRequest,
        options: CallOptions,
    ) -> Result<SessionListPage, CallError> {
        self.call(ListSessions(ListSessionsRequest { target, query }), options)
            .await
    }
    pub async fn send(
        &self,
        request: SendMessage,
        options: CallOptions,
    ) -> Result<MessageAccepted, CallError> {
        self.call(SendMessageOp(request), options).await
    }
}
impl MessageClient for HostClient {
    async fn send(
        &self,
        request: SendMessage,
        options: CallOptions,
    ) -> Result<MessageAccepted, CallError> {
        HostClient::send(self, request, options).await
    }
}
