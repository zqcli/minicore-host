use super::*;
use crate::agent::AgentEnabledReceipt;
use crate::session::{SessionCancelReceiptKind, SessionControlAction};

type CReq = SessionControlRequest;
type CRcpt = SessionControlReceipt;
type AUpd = AgentUpdateRequest;
type AUpdR = AgentUpdateReceipt;
type IRem = InputRemoveRequest;
type IRemR = InputRemoveReceipt;
type CCanc = CompactCancelRequest;
type CCancR = CompactCancelReceipt;
type IAns = InteractionAnswerRequest;
type IAnsR = InteractionAnswerReceipt;

macro_rules! fwd {
    ($f:ident, $q:ty, $r:ty, $m:ident) => {
        pub fn $f(&self, c: &CallerContext, r: $q) -> Result<$r, Fault> {
            let t = r.target.clone();
            self.session(c, &t)?.$m(c, r)
        }
    };
    (act $f:ident, $a:ident) => {
        pub fn $f(&self, c: &CallerContext, r: CReq) -> Result<CRcpt, Fault> {
            let t = r.target.clone();
            self.session(c, &t)?.control(c, r, SessionControlAction::$a)
        }
    };
    (en $f:ident, $q:ty, $r:ty, $b:expr, $v:ident) => {
        pub fn $f(&self, c: &CallerContext, r: $q) -> Result<$r, Fault> {
            self.check_host(&r.target.host_id)?;
            match self
                .agent(c, &r.target.agent_id)?
                .set_enabled(c, $b, Some(r.operation_id))?
            {
                Some(AgentEnabledReceipt::$v(x)) => Ok(x),
                _ => unreachable!(),
            }
        }
    };
    (cn $f:ident, $q:ty, $r:ty, $v:ident, $p:pat => $tid:expr, $lookup:ident $(, $method:ident)?) => {
        pub fn $f(&self, c: &CallerContext, r: $q) -> Result<$r, Fault> {
            let op = r.operation_id.clone();
            let tid = {
                let $p = &r;
                $tid
            };
            match self
                .$lookup(c, $(AutomationMethod::$method,)? &r.target)?
                .cancel(c, tid, r.keep_inbox, Some(op), r.binding)?
            {
                (_, Some(SessionCancelReceiptKind::$v(x))) => Ok(x),
                _ => unreachable!(),
            }
        }
    };
    (ameta $f:ident, $q:ty, $r:ty, $m:ident) => {
        pub async fn $f(&self, c: &CallerContext, r: $q) -> Result<$r, Fault> {
            self.check_host(&r.target.host_id)?;
            let id = r.target.agent_id.clone();
            self.agent(c, &id)?.$m(c, r).await
        }
    };
}

impl Host {
    #[cfg(test)]
    pub(crate) fn agent_for_test(&self, caller: &CallerContext, id: &AgentId) -> Arc<AgentOwner> {
        self.agent(caller, id).expect("registered fixture Agent")
    }

    pub(super) fn operation_id() -> Result<OperationId, Fault> {
        OperationId::new().map_err(|e| Fault::new(FaultKind::HostInternalUnexpected, e.to_string()))
    }
    fwd!(en agent_start, AgentStartRequest, AgentStartReceipt, true, Start);
    fwd!(en agent_stop, AgentStopRequest, AgentStopReceipt, false, Stop);
    fwd!(cn turn_cancel, TurnCancelRequest, TurnCancelReceipt, Turn, r => Some(&r.turn_id), session_allowed, TurnCancel);
    fwd!(cn session_cancel, SessionCancelRequest, SessionCancelReceipt, Session, _ => None, session);
    fwd!(input_remove, IRem, IRemR, remove_control);
    fwd!(session_compact, CompactRequest, CompactReceipt, compact);
    fwd!(session_compact_cancel, CCanc, CCancR, compact_cancel);
    fwd!(answer_interaction, IAns, IAnsR, answer_interaction);
    fwd!(act session_load, Load);
    fwd!(act session_unload, Unload);
    fwd!(ameta agent_update, AUpd, AUpdR, update_control);

    /// Update Session title/configuration through the public control contract.
    /// Metadata persistence commits atomically before returning.
    pub async fn session_update(
        &self,
        c: &CallerContext,
        r: SessionUpdateRequest,
    ) -> Result<SessionUpdateReceipt, Fault> {
        let t = r.target.clone();
        self.session(c, &t)?.update_control(c, r).await
    }
    fwd!(act session_pause, Pause);
    fwd!(act session_resume, Resume);
    pub fn session_close(
        &self,
        c: &CallerContext,
        req: SessionCloseRequest,
    ) -> Result<SessionCloseReceipt, Fault> {
        let session = self.session_allowed(c, AutomationMethod::SessionClose, &req.target)?;
        let agent = self.agent_allowed(c, AutomationMethod::SessionClose, &session.agent_id())?;
        let sid = req.target.session_id.clone();
        let receipt = agent.close_session(c, &sid, req)?;
        self.ensure_retirement_watch();
        agent.try_retire_empty_owned(Some(&receipt.operation_id));
        self.remove_retired_agents_owned();
        Ok(receipt)
    }
}
