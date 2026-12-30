use super::{CollaborationRegistry, settlement::escape};
use crate::TurnCapability;
use crate::control::AutomationPolicy;
use minicore_host_protocol::*;
use std::fmt::Write;

impl CollaborationRegistry {
    pub fn task_snapshot(&self, task_message_id: &MessageId) -> Option<DelegationSnapshot> {
        self.lock()
            .snapshots()
            .find(|s| &s.task_message_id == task_message_id)
            .cloned()
    }

    pub fn baseline_snapshots(&self) -> Vec<DelegationSnapshot> {
        self.baseline_snapshots_matching(|_| true)
    }

    pub(crate) fn baseline_snapshots_matching(
        &self,
        matches: impl Fn(&DelegationSnapshot) -> bool,
    ) -> Vec<DelegationSnapshot> {
        self.lock()
            .snapshots()
            .filter(|s| !s.execution.is_terminal() || !s.delivery.is_settled())
            .filter(|s| matches(s))
            .cloned()
            .collect()
    }

    pub fn query_delegations(&self, req: &SessionDelegationsRequest) -> SessionDelegationsResult {
        self.query_delegations_for(req, None)
    }

    pub(crate) fn query_delegations_for(
        &self,
        req: &SessionDelegationsRequest,
        policy: Option<&AutomationPolicy>,
    ) -> SessionDelegationsResult {
        let mut result = SessionDelegationsResult {
            host_id: self.host_id.clone(),
            host_incarnation: self.host_incarnation.clone(),
            incoming: Vec::new(),
            outgoing: Vec::new(),
            lookup: None,
        };
        let state = self.lock();
        let visible = state
            .snapshots()
            .filter(|s| policy.is_none_or(|p| p.allows_delegation(s)));
        let target = req.target.as_ref().map(|t| &t.session_id);
        if req.task_message_id.is_some() || req.operation_id.is_some() {
            let found = visible.rev().find(|s| {
                target.is_none_or(|id| {
                    &s.target.session_id == id
                        || s.caller.as_ref().is_some_and(|c| &c.session_id == id)
                }) && req
                    .task_message_id
                    .as_ref()
                    .is_none_or(|id| &s.task_message_id == id)
                    && req
                        .operation_id
                        .as_ref()
                        .is_none_or(|id| s.operation_id.as_ref() == Some(id))
            });
            result.lookup = Some(match found {
                Some(s) => DelegationLookupStatus::Found {
                    delegation: Box::new(s.clone()),
                },
                None => DelegationLookupStatus::NotRetained {},
            });
        } else if let Some(id) = target {
            for s in visible {
                if &s.target.session_id == id {
                    result.incoming.push(s.clone());
                }
                if s.caller.as_ref().is_some_and(|c| &c.session_id == id) {
                    result.outgoing.push(s.clone());
                }
            }
        }
        result
    }

    pub fn render_delegations_tail(
        &self,
        caller: &SessionRef,
        cap: &TurnCapability,
    ) -> Option<String> {
        if &cap.source().session != caller || cap.source().host_incarnation != self.host_incarnation
        {
            return None;
        }
        let mut out = String::new();
        let state = self.lock();
        for s in state
            .snapshots()
            .filter(|s| s.caller.as_ref() == Some(caller))
        {
            if out.is_empty() {
                out.push_str("<delegations>");
            }
            let execution = match &s.execution {
                DelegationExecutionStatus::Queued {} => "queued",
                DelegationExecutionStatus::Running { .. } => "running",
                DelegationExecutionStatus::Completed { .. } => "completed",
                DelegationExecutionStatus::Cancelled { .. } => "cancelled",
                DelegationExecutionStatus::Failed { .. } => "failed",
                DelegationExecutionStatus::NotExecuted {} => "not_executed",
            };
            let delivery = match &s.delivery {
                DelegationDeliveryStatus::NotApplicable {} => "not_applicable",
                DelegationDeliveryStatus::Pending {} => "pending",
                DelegationDeliveryStatus::Accepted { .. } => "accepted",
                DelegationDeliveryStatus::Failed { .. } => "failed",
            };
            write!(
                &mut out,
                "\n- task_message_id={} session_id={} execution={execution} delivery={delivery}",
                s.task_message_id, s.target.session_id
            )
            .expect("String write");
            if let Some(label) = &s.label {
                out.push_str(" label=\"");
                escape(label, &mut out);
                out.push('"');
            }
        }
        if out.is_empty() {
            return None;
        }
        out.push_str("\n</delegations>");
        Some(out)
    }
}
