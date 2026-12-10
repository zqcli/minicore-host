//! Address-only Session calls; this context owns no Session or Runner state.
use super::HostClient;
use crate::operations::*;
use minicore_host_core::workspace::{
    ChangesListRequest, ChangesListResult, DiffRequest, DiffResult, FilesRequest, FilesResult,
    StatusResult,
};
use minicore_host_core::{
    ModelTextSnapshot, SessionContextSnapshot, SessionForkSnapshot, SessionHistorySnapshot,
    SessionInfo, SessionSnapshot, SessionTreeSelectionSnapshot, SessionTreeSnapshot,
    ToolCallSnapshot, ToolTextSnapshot, TurnResultSnapshot, WorkspaceSnapshot,
};
use minicore_host_protocol::*;

/// An address-only convenience context. Multiple Sessions can share a client
/// and issue concurrent calls without any server-side current-Session state.
#[derive(Clone)]
pub struct SessionClient {
    pub(super) client: HostClient,
    pub(super) target: SessionRef,
}
macro_rules! session_control {
    ($($name:ident, $operation:ident;)+) => {$(
        pub async fn $name(&self, operation_id: OperationId, options: CallOptions) -> Result<SessionControlReceipt, CallError> {
            self.client.call(
                $operation(SessionControlRequest { target: self.target.clone(), operation_id }),
                options,
            ).await
        }
    )+};
}
macro_rules! session_query {
    ($(#[$meta:meta])* $name:ident, $operation:ident => $output:ty) => {
        $(#[$meta])*
        pub async fn $name(&self, options: CallOptions) -> Result<$output, CallError> {
            self.client.call(
                $operation(SessionTargetRequest { target: self.target.clone() }),
                options,
            ).await
        }
    };
}
macro_rules! session_read {
    ($(#[$meta:meta])* $name:ident, $operation:ident, $request:ty => $output:ty) => {
        $(#[$meta])*
        pub async fn $name(&self, request: $request, options: CallOptions) -> Result<$output, CallError> {
            self.client.call(
                $operation(SessionScopedRequest { target: self.target.clone(), request }),
                options,
            ).await
        }
    };
}
impl SessionClient {
    pub fn target(&self) -> &SessionRef {
        &self.target
    }
    pub async fn send(
        &self,
        request: MessageInput,
        options: CallOptions,
    ) -> Result<MessageAccepted, CallError> {
        self.client
            .send(SendMessage::new(request, self.target.clone()), options)
            .await
    }
    session_query!(info, GetSession => SessionInfo);
    /// Changes commit as one candidate. A running Turn keeps its old binding.
    pub async fn update(
        &self,
        operation_id: OperationId,
        expected_config_revision: ConfigRevision,
        changes: SessionUpdateChanges,
        options: CallOptions,
    ) -> Result<SessionUpdateReceipt, CallError> {
        self.client
            .call(
                UpdateSession(SessionUpdateRequest {
                    target: self.target.clone(),
                    operation_id,
                    expected_config_revision,
                    changes,
                }),
                options,
            )
            .await
    }
    session_query!(inputs, ListInputs => InputList);
    pub async fn remove_input(
        &self,
        operation_id: OperationId,
        message_id: MessageId,
        expected_controller_revision: Option<ControllerRevision>,
        options: CallOptions,
    ) -> Result<InputRemoveReceipt, CallError> {
        self.client
            .call(
                RemoveInput(InputRemoveRequest {
                    target: self.target.clone(),
                    operation_id,
                    message_id,
                    expected_controller_revision,
                }),
                options,
            )
            .await
    }
    session_query!(
        /// Read only facts already held by the Session. Cold history stays unknown;
        /// this call does not load, prepare resources, or invoke a model.
        context, GetSessionContext => SessionContextSnapshot
    );
    session_query!(state, SessionState => SessionSnapshot);
    session_control! { pause, PauseSession; resume, ResumeSession; load, LoadSession; unload, UnloadSession; }
    /// Start manual compaction at the Session owner without creating a Turn or
    /// queuing a command. The receipt records acceptance, not completion. Read
    /// later progress from Session state; abandoning this wait does not cancel it.
    pub async fn compact(
        &self,
        operation_id: OperationId,
        options: CallOptions,
    ) -> Result<CompactReceipt, CallError> {
        self.client
            .call(
                CompactSession(CompactRequest {
                    target: self.target.clone(),
                    operation_id,
                }),
                options,
            )
            .await
    }
    /// Request cancellation of exactly the original manual operation. This
    /// does not clear either input queue, cancel a later operation, or promise
    /// rollback of an already committed history replacement.
    pub async fn cancel_compact(
        &self,
        operation_id: OperationId,
        target_operation_id: OperationId,
        options: CallOptions,
    ) -> Result<CompactCancelReceipt, CallError> {
        self.client
            .call(
                CancelCompact(CompactCancelRequest {
                    target: self.target.clone(),
                    operation_id,
                    target_operation_id,
                }),
                options,
            )
            .await
    }
    pub async fn cancel(
        &self,
        operation_id: OperationId,
        keep_inbox: bool,
        options: CallOptions,
    ) -> Result<SessionCancelReceipt, CallError> {
        self.client
            .call(
                CancelSession(SessionCancelRequest {
                    target: self.target.clone(),
                    operation_id,
                    keep_inbox,
                }),
                options,
            )
            .await
    }
    pub async fn close(
        &self,
        operation_id: OperationId,
        options: CallOptions,
    ) -> Result<SessionCloseReceipt, CallError> {
        self.client
            .call(
                CloseSession(SessionCloseRequest {
                    target: self.target.clone(),
                    operation_id,
                }),
                options,
            )
            .await
    }
    /// Admission is separate from later close, worker settlement and file removal.
    pub async fn delete(
        &self,
        operation_id: OperationId,
        close: bool,
        options: CallOptions,
    ) -> Result<SessionDeleteReceipt, CallError> {
        self.client
            .call(
                DeleteSession(SessionDeleteRequest {
                    target: self.target.clone(),
                    operation_id,
                    close,
                }),
                options,
            )
            .await
    }
    pub async fn cancel_turn(
        &self,
        operation_id: OperationId,
        turn_id: TurnId,
        keep_inbox: bool,
        options: CallOptions,
    ) -> Result<TurnCancelReceipt, CallError> {
        self.client
            .call(
                CancelTurn(TurnCancelRequest {
                    target: self.target.clone(),
                    operation_id,
                    turn_id,
                    keep_inbox,
                }),
                options,
            )
            .await
    }
    pub async fn turn_result(
        &self,
        turn_id: TurnId,
        options: CallOptions,
    ) -> Result<TurnResultSnapshot, CallError> {
        self.client
            .call(
                GetTurnResult(TurnTargetRequest {
                    target: self.target.clone(),
                    turn_id,
                }),
                options,
            )
            .await
    }
    pub async fn answer_interaction(
        &self,
        operation_id: OperationId,
        interaction_id: InteractionId,
        decision: ApprovalDecision,
        options: CallOptions,
    ) -> Result<InteractionAnswerReceipt, CallError> {
        self.client
            .call(
                AnswerInteraction(InteractionAnswerRequest {
                    target: self.target.clone(),
                    operation_id,
                    interaction_id,
                    decision,
                }),
                options,
            )
            .await
    }
    pub async fn turn_output(
        &self,
        turn_id: TurnId,
        response_index: u64,
        request: TextReadRequest,
        options: CallOptions,
    ) -> Result<ModelTextSnapshot, CallError> {
        self.client
            .call(
                ReadModelOutput(TurnOutputReadRequest {
                    target: self.target.clone(),
                    turn_id,
                    response_index,
                    request,
                }),
                options,
            )
            .await
    }
    pub async fn toolcall(
        &self,
        tool: ToolCallRef,
        options: CallOptions,
    ) -> Result<ToolCallSnapshot, CallError> {
        self.client
            .call(
                GetToolcall(ToolcallGetRequest {
                    target: self.target.clone(),
                    tool,
                }),
                options,
            )
            .await
    }
    pub async fn tool_output(
        &self,
        tool: ToolCallRef,
        request: TextReadRequest,
        options: CallOptions,
    ) -> Result<ToolTextSnapshot, CallError> {
        self.client
            .call(
                ReadToolOutput(ToolcallOutputReadRequest {
                    target: self.target.clone(),
                    tool,
                    request,
                }),
                options,
            )
            .await
    }
    session_read!(
        /// Read only the explicitly addressed Session's committed workspace.
        workspace_files, WorkspaceFiles, FilesRequest => WorkspaceSnapshot<FilesResult>
    );
    session_read!(changes_list, ChangesList, ChangesListRequest => WorkspaceSnapshot<ChangesListResult>);
    session_read!(changes_diff, ChangesDiff, DiffRequest => WorkspaceSnapshot<DiffResult>);
    session_query!(workspace_status, WorkspaceStatus => WorkspaceSnapshot<StatusResult>);

    session_read!(tree, ReadSessionTree, SessionTreeRequest => SessionTreeSnapshot);
    session_read!(tree_select, SelectSessionTree, SessionTreeSelectRequest => SessionTreeSelectionSnapshot);
    session_read!(fork_session, ForkSession, SessionForkRequest => SessionForkSnapshot);
    session_read!(history, ReadHistory, HistoryReadRequest => SessionHistorySnapshot);
}
