//! Host directory queries, optionally including a selected Session workspace.
use super::*;
use crate::workspace::DirectoryError;
use std::panic::{AssertUnwindSafe, catch_unwind};

impl Host {
    pub fn workspace_roots(&self, c: &CallerContext) -> Result<DirectoryRoots, Fault> {
        self.access.read(c, || {
            self.configuration
                .snapshot()
                .directories
                .roots()
                .map_err(directory_fault)
        })
    }

    pub async fn workspace_list(
        &self,
        c: &CallerContext,
        req: DirectoryListRequest,
    ) -> Result<DirectoryListResult, Fault> {
        let dirs = self.access.read(c, || {
            Ok(Arc::clone(&self.configuration.snapshot().directories))
        })?;
        let ws = match req.workspace_session.as_ref() {
            Some(t) if req.include_files => self.session_info(c, &t.into())?.config.workspace,
            _ => None,
        };
        let res = tokio::task::spawn_blocking(move || match ws {
            Some(w) => dirs.with_workspace(&w.path)?.list(req),
            None => dirs.list(req),
        })
        .await
        .map_err(|_| worker_fault())?
        .map_err(directory_fault)?;
        self.access.read(c, || Ok(res))
    }

    pub async fn workspace_mkdir(
        self: &Arc<Self>,
        c: &CallerContext,
        req: DirectoryMkdirRequest,
    ) -> Result<DirectoryMkdirReceipt, Fault> {
        let rt = tokio::runtime::Handle::try_current().map_err(|_| {
            Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "mkdir requires live Tokio runtime",
            )
        })?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.access.accept_business(c, || {
            let mut s = self.lock_state();
            if s.lifecycle != HostLifecycle::Running {
                return Err(Fault::new(
                    FaultKind::HostLifecycleUnavailable,
                    "Host not accepting mkdir",
                ));
            }
            let (dirs, op, owner) = (
                Arc::clone(&self.configuration.snapshot().directories),
                req.operation_id,
                Arc::clone(self),
            );
            s.directory_writes += 1;
            rt.spawn_blocking(move || {
                let res = catch_unwind(AssertUnwindSafe(|| {
                    #[cfg(test)]
                    if let Some(g) = owner.directory_gate.lock().unwrap().clone() {
                        g.wait();
                    }
                    dirs.mkdir(&req.parent, &req.name).map_err(directory_fault)
                }))
                .unwrap_or_else(|_| Err(worker_fault()));
                let result = match res {
                    Ok(path) => DirectoryMkdirResult::Created { path },
                    Err(error) => DirectoryMkdirResult::Failed { error },
                };
                let receipt = DirectoryMkdirReceipt {
                    host_id: owner.id.clone(),
                    host_incarnation: owner.incarnation.clone(),
                    operation_id: op,
                    result,
                };
                owner.lock_state().directory_writes -= 1;
                owner.changed.notify_waiters();
                let _ = tx.send(receipt);
            });
            Ok(())
        })?;
        rx.await.map_err(|_| worker_fault())
    }
}

fn worker_fault() -> Fault {
    Fault::new(
        FaultKind::HostInternalUnexpected,
        "directory worker did not finish",
    )
}
fn directory_fault(error: DirectoryError) -> Fault {
    use DirectoryError::*;
    let kind = match error {
        InvalidPath => FaultKind::HostWorkspacePathInvalid,
        OutsideRoots => FaultKind::HostWorkspaceOutsideRoots,
        NotFound => FaultKind::HostWorkspaceNotFound,
        NotDirectory => FaultKind::HostWorkspaceNotDirectory,
        AlreadyExists => FaultKind::HostWorkspaceAlreadyExists,
        InvalidRange => FaultKind::HostWorkspaceRangeInvalid,
        InvalidCursor => FaultKind::HostWorkspaceCursorInvalid,
        NonUtf8Path => FaultKind::HostWorkspaceUnsupported,
        Io(_) => FaultKind::HostWorkspaceIoFailed,
    };
    Fault::new(kind, error.to_string())
}

#[cfg(test)]
pub(super) mod tests;
