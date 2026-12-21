//! Ordinary reads resolve through each direct owner without loading execution.
use super::*;
use crate::{
    HistoryPageCursor as Cursor, SessionContextSnapshot as CtxSnap,
    SessionForkSnapshot as ForkSnap, SessionTreeSelectionSnapshot as TreeSelSnap,
    SessionTreeSnapshot as TreeSnap, TurnResultSnapshot as TurnSnap,
};

macro_rules! fwd {
    ($f:ident, $r:ty, $m:ident, $method:ident) => {
        pub fn $f(&self, c: &CallerContext, t: &SessionTarget) -> Result<$r, Fault> { self.session_allowed(c, AutomationMethod::$method, t)?.$m(c) }
    };
    (async $v:vis $f:ident($($a:ident: $t:ty),*) -> $r:ty => $m:ident, $method:ident) => {
        $v async fn $f(&self, c: &CallerContext, t: &SessionTarget $(, $a: $t)*) -> Result<$r, Fault> {
            self.session_allowed(c, AutomationMethod::$method, t)?.$m(c $(, $a)*).await
        }
    };
    (snap $f:ident, $q:ty, $r:ident, $m:ident) => {
        pub async fn $f(&self, c: &CallerContext, t: &SessionTarget, r: $q) -> Result<$r, Fault> {
            let session = self.session(c,t)?;
            Ok($r { source: self.session_identity(&session), data: session.$m(c, r).await? })
        }
    };
}

impl Host {
    pub fn info(&self, caller: &CallerContext) -> Result<HostInfo, Fault> {
        let control = self.access.snapshot(caller)?;
        let (name, capabilities, resources, facilities) = self.discovery_info();
        let s = self.lock_state();
        Ok(HostInfo {
            name,
            version: env!("CARGO_PKG_VERSION").to_owned(),
            capabilities,
            resources,
            facilities,
            host_id: self.id.clone(),
            host_incarnation: self.incarnation.clone(),
            lifecycle: s.lifecycle,
            shutdown_strategy: s.shutdown_strategy,
            shutdown_fault: s.shutdown_fault.clone(),
            control,
            logging: self.logging_status(),
        })
    }

    pub fn agent_info(&self, c: &CallerContext, target: &AgentRef) -> Result<AgentInfo, Fault> {
        self.check_agent_host(c, &target.host_id)?;
        self.agent_allowed(c, AutomationMethod::AgentGet, &target.agent_id)?
            .info(c)
    }

    pub fn input_list(&self, c: &CallerContext, t: &SessionTarget) -> Result<InputList, Fault> {
        self.session(c, t)?.input_list(c)
    }

    fwd!(session_info, SessionInfo, info, SessionGet);
    fwd!(session_state, SessionSnapshot, snapshot, SessionState);
    fwd!(async pub turn_result_snapshot(id: &TurnId) -> TurnSnap => turn_result_snapshot, TurnResult);
    fwd!(async pub history_read(req: &HistoryReadRequest) -> SessionHistorySnapshot => history_read, SessionHistoryRead);
    fwd!(async pub(crate) history_read_with_cursor(req: &HistoryReadRequest) -> (SessionHistorySnapshot, Cursor) => history_read_with_cursor, SessionHistoryRead);
    fwd!(async pub session_context() -> CtxSnap => context, SessionContext);
    fwd!(snap session_tree, SessionTreeRequest, TreeSnap, tree);
    fwd!(snap session_tree_select, SessionTreeSelectRequest, TreeSelSnap, tree_select);

    pub async fn session_fork(
        &self,
        c: &CallerContext,
        t: &SessionTarget,
        r: SessionForkRequest,
    ) -> Result<ForkSnap, Fault> {
        let session = self.session(c, t)?;
        let source = self.session_identity(&session);
        let data = self
            .agent(c, &source.agent_id)?
            .fork_session(c, &t.session_id, r)
            .await?;
        Ok(ForkSnap { source, data })
    }

    pub(super) fn session_identity(&self, session: &SessionController) -> SessionIdentity {
        SessionIdentity {
            host_id: self.id.clone(),
            host_incarnation: self.incarnation.clone(),
            agent_id: session.published_agent_id(),
            session_id: session.id.clone(),
        }
    }

    pub fn turn_output_read(
        &self,
        c: &CallerContext,
        t: &SessionTarget,
        tid: &TurnId,
        idx: u64,
        req: &TextReadRequest,
    ) -> Result<ModelTextSnapshot, Fault> {
        let (turn, data) = self.session(c, t)?.turn_output_read(c, tid, idx, req)?;
        Ok(ModelTextSnapshot {
            source: ModelOutputIdentity {
                turn,
                response_index: idx,
            },
            data,
        })
    }

    pub fn toolcall_output_read(
        &self,
        c: &CallerContext,
        t: &SessionTarget,
        tool: &ToolCallRef,
        req: &TextReadRequest,
    ) -> Result<ToolTextSnapshot, Fault> {
        let (source, data) =
            self.session(c, t)?
                .toolcall_output_read(c, &tool.turn_id, &tool.tool_call_id, req)?;
        Ok(ToolTextSnapshot { source, data })
    }

    pub fn toolcall_get(
        &self,
        c: &CallerContext,
        t: &SessionTarget,
        tool: &ToolCallRef,
    ) -> Result<ToolCallSnapshot, Fault> {
        let (source, data) = self
            .session(c, t)?
            .tool_get(c, &tool.turn_id, &tool.tool_call_id)?;
        Ok(ToolCallSnapshot { source, data })
    }
}
