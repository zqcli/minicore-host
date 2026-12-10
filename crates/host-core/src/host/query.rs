//! Ordinary reads resolve through each direct owner without loading execution.
use super::*;
use crate::{
    HistoryPageCursor as Cursor, SessionContextSnapshot as CtxSnap,
    SessionForkSnapshot as ForkSnap, SessionTreeSelectionSnapshot as TreeSelSnap,
    SessionTreeSnapshot as TreeSnap, TurnResultSnapshot as TurnSnap,
};

macro_rules! fwd {
    ($f:ident, $r:ty, $m:ident) => {
        pub fn $f(&self, c: &CallerContext, t: &SessionRef) -> Result<$r, Fault> { self.session(c, t)?.$m(c) }
    };
    (async $v:vis $f:ident($($a:ident: $t:ty),*) -> $r:ty => $m:ident) => {
        $v async fn $f(&self, c: &CallerContext, t: &SessionRef $(, $a: $t)*) -> Result<$r, Fault> {
            self.session(c, t)?.$m(c $(, $a)*).await
        }
    };
    (snap $f:ident, $q:ty, $r:ident, $m:ident) => {
        pub async fn $f(&self, c: &CallerContext, t: &SessionRef, r: $q) -> Result<$r, Fault> {
            Ok($r { source: self.session_identity(t), data: self.session(c, t)?.$m(c, r).await? })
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
        self.check_host(&target.host_id)?;
        self.agent(c, &target.agent_id)?.info(c)
    }

    fwd!(session_info, SessionInfo, info);
    fwd!(session_state, SessionSnapshot, snapshot);
    fwd!(input_list, InputList, input_list);
    fwd!(async pub turn_result_snapshot(id: &TurnId) -> TurnSnap => turn_result_snapshot);
    fwd!(async pub history_read(req: &HistoryReadRequest) -> SessionHistorySnapshot => history_read);
    fwd!(async pub(crate) history_read_with_cursor(req: &HistoryReadRequest) -> (SessionHistorySnapshot, Cursor) => history_read_with_cursor);
    fwd!(async pub session_context() -> CtxSnap => context);
    fwd!(snap session_tree, SessionTreeRequest, TreeSnap, tree);
    fwd!(snap session_tree_select, SessionTreeSelectRequest, TreeSelSnap, tree_select);

    pub async fn session_fork(
        &self,
        c: &CallerContext,
        t: &SessionRef,
        r: SessionForkRequest,
    ) -> Result<ForkSnap, Fault> {
        Ok(ForkSnap {
            source: self.session_identity(t),
            data: self
                .agent(c, &t.agent_id)?
                .fork_session(c, &t.session_id, r)
                .await?,
        })
    }

    pub(super) fn session_identity(&self, t: &SessionRef) -> SessionIdentity {
        SessionIdentity {
            host_id: self.id.clone(),
            host_incarnation: self.incarnation.clone(),
            agent_id: t.agent_id.clone(),
            session_id: t.session_id.clone(),
        }
    }

    pub fn turn_output_read(
        &self,
        c: &CallerContext,
        t: &SessionRef,
        tid: &TurnId,
        idx: u64,
        req: &TextReadRequest,
    ) -> Result<ModelTextSnapshot, Fault> {
        let s = self.session(c, t)?;
        let info = s.turn_info(c, tid)?;
        let data = s.output_read(c, tid, Some(idx), None, req)?;
        let turn = TurnIdentity {
            session: self.session_identity(t),
            turn_id: tid.clone(),
            load_id: Some(info.load_id),
        };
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
        t: &SessionRef,
        tool: &ToolCallRef,
        req: &TextReadRequest,
    ) -> Result<ToolTextSnapshot, Fault> {
        let s = self.session(c, t)?;
        let (source, _) = s.tool_get(c, &tool.turn_id, &tool.tool_call_id)?;
        let data = s.output_read(c, &tool.turn_id, None, Some(&tool.tool_call_id), req)?;
        Ok(ToolTextSnapshot { source, data })
    }

    pub fn toolcall_get(
        &self,
        c: &CallerContext,
        t: &SessionRef,
        tool: &ToolCallRef,
    ) -> Result<ToolCallSnapshot, Fault> {
        let (source, data) = self
            .session(c, t)?
            .tool_get(c, &tool.turn_id, &tool.tool_call_id)?;
        Ok(ToolCallSnapshot { source, data })
    }
}
