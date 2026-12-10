use super::*;
use crate::agent::AgentEnabledReceipt;
use crate::session::{SessionCancelReceiptKind, SessionControlAction};

type CReq = SessionControlRequest;
type CRcpt = SessionControlReceipt;
type AUpd = AgentUpdateRequest;
type AUpdR = AgentUpdateReceipt;
type ADef = AgentSetDefaultSessionRequest;
type ADefR = AgentSetDefaultSessionReceipt;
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
    (cn $f:ident, $q:ty, $r:ty, $v:ident, $p:pat => $tid:expr) => {
        pub fn $f(&self, c: &CallerContext, r: $q) -> Result<$r, Fault> {
            let op = r.operation_id.clone();
            let tid = {
                let $p = &r;
                $tid
            };
            match self
                .session(c, &r.target)?
                .cancel(c, tid, r.keep_inbox, Some(op))?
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
    pub(super) fn operation_id() -> Result<OperationId, Fault> {
        OperationId::new().map_err(|e| Fault::new(FaultKind::HostInternalUnexpected, e.to_string()))
    }
    fwd!(en agent_start, AgentStartRequest, AgentStartReceipt, true, Start);
    fwd!(en agent_stop, AgentStopRequest, AgentStopReceipt, false, Stop);
    fwd!(cn turn_cancel, TurnCancelRequest, TurnCancelReceipt, Turn, r => Some(&r.turn_id));
    fwd!(cn session_cancel, SessionCancelRequest, SessionCancelReceipt, Session, _ => None);
    fwd!(input_remove, IRem, IRemR, remove_control);
    fwd!(session_compact, CompactRequest, CompactReceipt, compact);
    fwd!(session_compact_cancel, CCanc, CCancR, compact_cancel);
    fwd!(answer_interaction, IAns, IAnsR, answer_interaction);
    fwd!(act session_load, Load);
    fwd!(act session_unload, Unload);
    fwd!(ameta agent_update, AUpd, AUpdR, update_control);
    fwd!(ameta agent_set_default_session, ADef, ADefR, set_default_control);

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
    pub fn session_pause(&self, c: &CallerContext, r: CReq) -> Result<CRcpt, Fault> {
        let t = r.target.clone();
        let res = self
            .session(c, &t)?
            .control(c, r, SessionControlAction::Pause)?;
        self.cascade_parent_pause(&t, true);
        Ok(res)
    }
    pub fn session_resume(&self, c: &CallerContext, r: CReq) -> Result<CRcpt, Fault> {
        let t = r.target.clone();
        let res = self
            .session(c, &t)?
            .control(c, r, SessionControlAction::Resume)?;
        if !res.result.pause_reasons.contains(&PauseReason::Explicit) {
            self.cascade_parent_pause(&t, false);
        }
        Ok(res)
    }
    fn cascade_parent_pause(&self, ancestor: &SessionRef, paused: bool) {
        let agents: Vec<_> = self.lock_state().agents.values().cloned().collect();
        let map: std::collections::HashMap<_, _> = agents
            .into_iter()
            .flat_map(|a| a.session_handles())
            .map(|s| {
                let l = s.delegation_pause_link();
                (l.0, (s, l.1, l.2))
            })
            .collect();
        for (sref, (ctrl, parent, _)) in &map {
            if sref == ancestor {
                continue;
            }
            let (mut cur, mut blocked, mut steps) = (parent.as_ref(), false, 0usize);
            while let Some(c) = cur {
                if c == ancestor {
                    if paused || !blocked {
                        ctrl.set_parent_paused(paused);
                    }
                    break;
                }
                steps += 1;
                let Some((_, np, ne)) = (steps <= map.len()).then(|| map.get(c)).flatten() else {
                    break;
                };
                blocked |= *ne;
                cur = np.as_ref();
            }
        }
    }
    pub fn session_close(
        &self,
        c: &CallerContext,
        req: SessionCloseRequest,
    ) -> Result<SessionCloseReceipt, Fault> {
        let (agent, sid) = (
            self.agent(c, &req.target.agent_id)?,
            req.target.session_id.clone(),
        );
        let receipt = agent.close_session(c, &sid, req)?;
        self.ensure_retirement_watch();
        agent.try_retire_empty_owned(Some(&receipt.operation_id));
        self.remove_retired_agents_owned();
        Ok(receipt)
    }
}
