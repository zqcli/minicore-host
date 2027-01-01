//! Address-only Session calls; this context owns no Session or Runner state.
use super::HostClient;
use crate::operations::*;
use minicore_host_core::{
    ModelTextSnapshot, SessionSnapshot, StateEvent, ToolCallSnapshot, ToolTextSnapshot,
    TurnResultSnapshot,
};
use minicore_host_protocol::*;

/// An address-only convenience context. Multiple Sessions can share a client
/// and issue concurrent calls without any server-side current-Session state.
#[derive(Clone)]
pub struct SessionClient {
    pub(crate) client: HostClient,
    pub(crate) session_id: SessionId,
}
impl SessionClient {
    pub fn session_id(&self) -> &SessionId {
        &self.session_id
    }
    pub fn target(&self) -> SessionTarget {
        self.session_id().into()
    }
    pub async fn send(
        &self,
        binding: BindingExpectation,
        request: MessageInput,
        options: CallOptions,
    ) -> Result<MessageAccepted, CallError> {
        self.send_message(binding, request, None, options).await
    }
    pub async fn send_message(
        &self,
        binding: BindingExpectation,
        request: MessageInput,
        history_scope: Option<HistoryScope>,
        options: CallOptions,
    ) -> Result<MessageAccepted, CallError> {
        self.client
            .send_message(
                SendMessage {
                    binding,
                    history_scope,
                    ..SendMessage::new(request, self.target())
                },
                options,
            )
            .await
    }
    pub async fn rebind_preview(
        &self,
        target_agent_id: AgentId,
        overrides: RebindOverrides,
        options: CallOptions,
    ) -> Result<SessionRebindPreview, CallError> {
        self.client
            .session_rebind_preview(
                SessionRebindPreviewRequest {
                    target: self.target(),
                    target_agent_id,
                    overrides,
                },
                options,
            )
            .await
    }
    /// Apply exactly the previewed candidate, preserving its optimistic checks.
    pub async fn rebind(
        &self,
        operation_id: OperationId,
        preview: SessionRebindPreview,
        options: CallOptions,
    ) -> Result<SessionRebindReceipt, CallError> {
        if preview.session_id != self.session_id {
            return Err(CallError::Protocol {
                message: "rebind preview belongs to another Session".into(),
            });
        }
        self.client
            .session_rebind(
                SessionRebindRequest {
                    target: self.target(),
                    operation_id,
                    target_agent_id: preview.target_agent_id,
                    expected_host_incarnation: preview.host_incarnation,
                    expected_host_config_revision: preview.host_config_revision,
                    binding: BindingExpectation::Revision {
                        binding_revision: preview.binding_revision,
                    },
                    expected_session_config_revision: preview.session_config_revision,
                    expected_target_agent_config_revision: preview.target_agent_config_revision,
                    expected_route_generation: preview.route_generation,
                    expected_history_position: preview.history_position,
                    overrides: preview.overrides,
                },
                options,
            )
            .await
    }
    pub async fn reconcile(
        &self,
        host_incarnation: HostIncarnation,
        operation_id: OperationId,
        reconcile_operation_id: OperationId,
        options: CallOptions,
    ) -> Result<SessionReconcileReceipt, CallError> {
        self.client
            .session_reconcile(
                SessionReconcileRequest {
                    target: self.target(),
                    host_incarnation,
                    operation_id,
                    reconcile_operation_id,
                },
                options,
            )
            .await
    }
    /// Delegate one Turn to this Session with a Host-generated task message ID.
    pub async fn delegate(
        &self,
        binding: BindingExpectation,
        operation_id: OperationId,
        text: impl Into<String>,
        model: Option<ModelRef>,
        reasoning: Option<ReasoningPreference>,
        options: CallOptions,
    ) -> Result<SessionDelegateReceipt, CallError> {
        self.delegate_request(
            SessionDelegateRequest {
                target: self.target(),
                binding,
                operation_id,
                message_id: None,
                text: text.into(),
                model,
                reasoning,
                allow_delegation: None,
            },
            options,
        )
        .await
    }

    /// Submit the full request, including an optional caller-selected message ID.
    pub async fn delegate_request(
        &self,
        request: SessionDelegateRequest,
        options: CallOptions,
    ) -> Result<SessionDelegateReceipt, CallError> {
        if request.target.session_id != self.session_id {
            return Err(CallError::Protocol {
                message: "delegation request targets another Session".into(),
            });
        }
        self.client.session_delegate(request, options).await
    }

    /// Read incoming and outgoing delegations for this Session.
    pub async fn delegations(
        &self,
        options: CallOptions,
    ) -> Result<SessionDelegationsResult, CallError> {
        self.client
            .session_delegations(
                SessionDelegationsRequest {
                    target: Some(self.target()),
                    task_message_id: None,
                    operation_id: None,
                },
                options,
            )
            .await
    }

    /// Wait for local work and queued input to drain. A paused, blocked, closing
    /// or closed Session returns immediately with its actual state.
    pub async fn wait_idle(&self, options: CallOptions) -> Result<SessionSnapshot, CallError> {
        self.client
            .wait_for_state(
                SubscriptionScope::Session {
                    session_id: self.session_id.clone(),
                },
                options.clone(),
                || async {
                    let snapshot = self.state(options.clone()).await?;
                    let host = self.client.initial_info();
                    if snapshot.host_id != host.host_id
                        || snapshot.host_incarnation != host.host_incarnation
                        || snapshot.session_id != self.session_id
                    {
                        return Err(CallError::Protocol {
                            message:
                                "session.state returned a different Session or Host incarnation"
                                    .into(),
                        });
                    }
                    Ok(snapshot)
                },
                |snapshot| {
                    let data = &snapshot.data;
                    data.lifecycle != SessionLifecycle::Open
                        || matches!(data.status, SessionStatus::Blocked | SessionStatus::Paused)
                        || (data.active_turn_id.is_none()
                            && !data.owned_work.preparing
                            && data.owned_work.compaction.is_none()
                            && !data.owned_work.result_handoff
                            && data.next_step.is_empty()
                            && data.next_turn.is_empty()
                            && data.agent_next_step.is_empty()
                            && data.agent_next_turn.is_empty())
                },
                |current, event| {
                    if let StateEvent::Session { source, data } = event
                        && source.host_id == current.host_id
                        && source.host_incarnation == current.host_incarnation
                        && source.session_id == current.session_id
                        && data.controller_revision > current.data.controller_revision
                    {
                        current.agent_id = source.agent_id;
                        current.binding_revision = data.binding_revision;
                        current.data = *data;
                    }
                },
            )
            .await
    }

    /// Changes commit as one candidate. A running Turn keeps its old binding.
    pub async fn update(
        &self,
        binding: BindingExpectation,
        operation_id: OperationId,
        expected_config_revision: ConfigRevision,
        changes: SessionUpdateChanges,
        options: CallOptions,
    ) -> Result<SessionUpdateReceipt, CallError> {
        self.client
            .call(
                UpdateSession(SessionUpdateRequest {
                    target: self.target(),
                    binding,
                    operation_id,
                    expected_config_revision,
                    changes,
                }),
                options,
            )
            .await
    }
    pub async fn remove_input(
        &self,
        binding: BindingExpectation,
        operation_id: OperationId,
        message_id: MessageId,
        expected_controller_revision: Option<ControllerRevision>,
        options: CallOptions,
    ) -> Result<InputRemoveReceipt, CallError> {
        self.client
            .call(
                RemoveInput(InputRemoveRequest {
                    target: self.target(),
                    binding,
                    operation_id,
                    message_id,
                    expected_controller_revision,
                }),
                options,
            )
            .await
    }
    /// Start manual compaction at the Session owner without creating a Turn or
    /// queuing a command. The receipt records acceptance, not completion. Read
    /// later progress from Session state; abandoning this wait does not cancel it.
    pub async fn compact(
        &self,
        binding: BindingExpectation,
        operation_id: OperationId,
        options: CallOptions,
    ) -> Result<CompactReceipt, CallError> {
        self.client
            .call(
                CompactSession(CompactRequest {
                    target: self.target(),
                    binding,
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
        binding: BindingExpectation,
        operation_id: OperationId,
        target_operation_id: OperationId,
        options: CallOptions,
    ) -> Result<CompactCancelReceipt, CallError> {
        self.client
            .call(
                CancelCompact(CompactCancelRequest {
                    target: self.target(),
                    binding,
                    operation_id,
                    target_operation_id,
                }),
                options,
            )
            .await
    }
    pub async fn cancel(
        &self,
        binding: BindingExpectation,
        operation_id: OperationId,
        keep_inbox: bool,
        options: CallOptions,
    ) -> Result<SessionCancelReceipt, CallError> {
        self.client
            .call(
                CancelSession(SessionCancelRequest {
                    target: self.target(),
                    binding,
                    operation_id,
                    keep_inbox,
                }),
                options,
            )
            .await
    }
    pub async fn close(
        &self,
        binding: BindingExpectation,
        operation_id: OperationId,
        options: CallOptions,
    ) -> Result<SessionCloseReceipt, CallError> {
        self.client
            .call(
                CloseSession(SessionCloseRequest {
                    target: self.target(),
                    binding,
                    operation_id,
                }),
                options,
            )
            .await
    }
    /// Admission is separate from later close, worker settlement and file removal.
    pub async fn delete(
        &self,
        binding: BindingExpectation,
        operation_id: OperationId,
        close: bool,
        options: CallOptions,
    ) -> Result<SessionDeleteReceipt, CallError> {
        self.client
            .call(
                DeleteSession(SessionDeleteRequest {
                    target: self.target(),
                    binding,
                    operation_id,
                    close,
                }),
                options,
            )
            .await
    }
    pub async fn cancel_turn(
        &self,
        binding: BindingExpectation,
        operation_id: OperationId,
        turn_id: TurnId,
        keep_inbox: bool,
        options: CallOptions,
    ) -> Result<TurnCancelReceipt, CallError> {
        self.client
            .call(
                CancelTurn(TurnCancelRequest {
                    target: self.target(),
                    binding,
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
                    target: self.target(),
                    turn_id,
                }),
                options,
            )
            .await
    }
    pub async fn answer_interaction(
        &self,
        binding: BindingExpectation,
        operation_id: OperationId,
        interaction_id: InteractionId,
        decision: ApprovalDecision,
        options: CallOptions,
    ) -> Result<InteractionAnswerReceipt, CallError> {
        self.client
            .call(
                AnswerInteraction(InteractionAnswerRequest {
                    target: self.target(),
                    binding,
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
                    target: self.target(),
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
                    target: self.target(),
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
                    target: self.target(),
                    tool,
                    request,
                }),
                options,
            )
            .await
    }
}
