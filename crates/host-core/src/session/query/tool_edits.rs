//! Retained edit observations belong to the same Session as their actual tool.
use super::*;
use crate::workspace::{
    ChangeRef, ChangesListRequest, ChangesListResult, EditOutcome, EditRecord, FileSnapshot,
    WorkspaceError,
};

impl SessionController {
    pub(in crate::session) fn record_tool_edit(
        &self,
        lease: &ToolOutputLease,
        path: String,
        before: FileSnapshot,
        after: FileSnapshot,
        outcome: EditOutcome,
    ) -> Result<(), Fault> {
        let mut state = self.lock();
        if !lease.admitted(&state) {
            return Err(err(
                FaultKind::TurnInternalUnexpected,
                "edit observation no longer belongs to its live tool cleanup owner",
            ));
        }
        state
            .live_output
            .edits
            .append(EditRecord {
                tool_call: ToolCallRef {
                    turn_id: lease.source().turn.turn_id.clone(),
                    tool_call_id: lease.source().tool_call_id.clone(),
                },
                path,
                before,
                after,
                outcome,
            })
            .map(|_| ())
            .map_err(|e| err(FaultKind::TurnInternalUnexpected, e.to_string()))
    }

    pub(crate) fn changes_list(
        &self,
        caller: &CallerContext,
        request: ChangesListRequest,
    ) -> Result<ChangesListResult, Fault> {
        self.read_state(caller, |state| {
            if request.scope == crate::workspace::ChangeScope::Session && !state.live_output.edits_complete {
                return Err(err(FaultKind::SessionChangeSourceUnavailable, "prior Session edit observations were not retained across restart; current retained Turns can be queried separately"));
            }
            if let crate::workspace::ChangeScope::Turn { turn_id } = &request.scope && !state.live_output.turns.contains_key(turn_id) {
                return Err(err(FaultKind::SessionTurnNotFound, "Turn edit observations are not retained"));
            }
            state.live_output.edits.list(request).map_err(query_fault)
        })
    }

    pub(crate) fn change_record(
        &self,
        caller: &CallerContext,
        reference: &ChangeRef,
    ) -> Result<Arc<EditRecord>, Fault> {
        self.read_state(caller, |state| {
            state.live_output.edits.get(reference).map_err(query_fault)
        })
    }
}

fn query_fault(error: WorkspaceError) -> Fault {
    let kind = match error {
        WorkspaceError::ChangeNotFound => FaultKind::SessionChangeNotFound,
        WorkspaceError::InvalidCursor => FaultKind::SessionWorkspaceCursorInvalid,
        WorkspaceError::InvalidRange => FaultKind::SessionWorkspaceRangeInvalid,
        _ => FaultKind::SessionInternalUnexpected,
    };
    err(kind, error.to_string())
}
