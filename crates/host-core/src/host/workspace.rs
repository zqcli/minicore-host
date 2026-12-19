//! Explicit Session targets and actual committed workspace/edit sources.
use super::*;
use crate::workspace::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkspaceSnapshot<T> {
    #[serde(flatten)]
    pub source: SessionIdentity,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub config_revision: Option<ConfigRevision>,
    pub data: T,
}

macro_rules! ws_op {
    ($self:expr, $c:expr, $t:expr, $ctx:expr, $ws:ident => $call:expr) => {{
        let info = $self.session($c, $t)?.info($c)?;
        $ctx.check().map_err(workspace_fault)?;
        let $ws = Workspace::bind(info.config.workspace.as_ref())
            .await
            .map_err(workspace_fault)?;
        $ctx.check().map_err(workspace_fault)?;
        let data = $call.await.map_err(workspace_fault)?;
        $self.workspace_result(
            $c,
            SessionIdentity {
                host_id: $self.id.clone(),
                host_incarnation: $self.incarnation.clone(),
                agent_id: info.agent_id,
                session_id: info.id,
            },
            Some(info.config_revision),
            data,
        )
    }};
}

impl Host {
    fn workspace_result<T>(
        &self,
        c: &CallerContext,
        source: SessionIdentity,
        rev: Option<ConfigRevision>,
        data: T,
    ) -> std::result::Result<WorkspaceSnapshot<T>, Fault> {
        self.access.read(c, || {
            Ok(WorkspaceSnapshot {
                source,
                config_revision: rev,
                data,
            })
        })
    }
    pub async fn workspace_files(
        &self,
        c: &CallerContext,
        t: &SessionTarget,
        req: FilesRequest,
        ctx: QueryContext,
    ) -> std::result::Result<WorkspaceSnapshot<FilesResult>, Fault> {
        ws_op!(self, c, t, ctx, ws => ws.files(req, ctx))
    }
    pub async fn workspace_status(
        &self,
        c: &CallerContext,
        t: &SessionTarget,
        ctx: QueryContext,
    ) -> std::result::Result<WorkspaceSnapshot<StatusResult>, Fault> {
        ws_op!(self, c, t, ctx, ws => ws.status(ctx))
    }
    pub async fn changes_list(
        &self,
        c: &CallerContext,
        t: &SessionTarget,
        req: ChangesListRequest,
        ctx: QueryContext,
    ) -> std::result::Result<WorkspaceSnapshot<ChangesListResult>, Fault> {
        if req.scope == ChangeScope::Workspace {
            ws_op!(self, c, t, ctx, ws => ws.changes_list(req, ctx))
        } else {
            let data = self.session_changes(c, t, req)?;
            ctx.check().map_err(workspace_fault)?;
            self.workspace_result(
                c,
                self.session_identity(self.session(c, t)?.as_ref()),
                None,
                data,
            )
        }
    }
    pub async fn changes_diff(
        &self,
        c: &CallerContext,
        t: &SessionTarget,
        req: DiffRequest,
        ctx: QueryContext,
    ) -> std::result::Result<WorkspaceSnapshot<DiffResult>, Fault> {
        match &req.change_ref {
            ChangeRef::Workspace { .. } => ws_op!(self, c, t, ctx, ws => ws.changes_diff(req, ctx)),
            ChangeRef::Tool { .. } => {
                let rec = self.session_change_record(c, t, &req.change_ref)?;
                self.workspace_result(
                    c,
                    self.session_identity(self.session(c, t)?.as_ref()),
                    None,
                    diff_edit(rec, req, ctx).await.map_err(workspace_fault)?,
                )
            }
        }
    }
    pub fn session_changes(
        &self,
        c: &CallerContext,
        t: &SessionTarget,
        req: ChangesListRequest,
    ) -> std::result::Result<ChangesListResult, Fault> {
        self.session(c, t)?.changes_list(c, req)
    }
    pub fn session_change_record(
        &self,
        c: &CallerContext,
        t: &SessionTarget,
        r: &ChangeRef,
    ) -> std::result::Result<Arc<EditRecord>, Fault> {
        self.session(c, t)?.change_record(c, r)
    }
}

fn workspace_fault(error: WorkspaceError) -> Fault {
    use FaultKind as K;
    use WorkspaceError::*;
    let kind = match &error {
        NotConfigured | InvalidRoot => K::SessionWorkspaceUnavailable,
        InvalidPath | OutsideWorkspace | NotFile | NotDirectory => K::SessionWorkspacePathInvalid,
        NotFound => K::SessionWorkspacePathNotFound,
        InvalidRange => K::SessionWorkspaceRangeInvalid,
        InvalidCursor => K::SessionWorkspaceCursorInvalid,
        Io(_) | Changed | GitUnavailable(_) | GitFailed { .. } | GitOutput(_) => {
            K::SessionWorkspaceReadFailed
        }
        Binary | NonUtf8Path | UnsupportedFilter | UnsupportedChange => {
            K::SessionWorkspaceUnsupported
        }
        NotRepository => K::SessionWorkspaceNotRepository,
        ChangeNotFound => K::SessionChangeNotFound,
        SnapshotUnavailable => K::SessionChangeSourceUnavailable,
        Cancelled => K::SessionWorkspaceQueryCancelled,
        Deadline => K::SessionWorkspaceQueryDeadline,
        WorkerFailed => K::SessionInternalUnexpected,
    };
    Fault::new(kind, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn missing_snapshots_and_io_diagnostics_keep_explicit_safe_faults() {
        let missing = workspace_fault(WorkspaceError::SnapshotUnavailable);
        assert_eq!(
            missing.kind(),
            Some(FaultKind::SessionChangeSourceUnavailable)
        );
        assert_eq!(missing.code(), 3810);
        let fault = workspace_fault(WorkspaceError::Io(std::io::Error::other(
            "private absolute path and raw diagnostic",
        )));
        assert_eq!(fault.kind(), Some(FaultKind::SessionWorkspaceReadFailed));
        assert_eq!(fault.message(), "the filesystem operation failed");
        assert!(!serde_json::to_string(&fault).unwrap().contains("private"));
        assert_eq!(
            serde_json::from_str::<Fault>(&serde_json::to_string(&missing).unwrap()).unwrap(),
            missing
        );
    }
}
