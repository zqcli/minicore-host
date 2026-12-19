use crate::TurnCapability;
use crate::collaboration::CreationCleanupPermit;
use crate::team::{
    diagnostics,
    registry::{ScopeCloseAccepted, TeamManager, TeamScope, id_fault},
};
use minicore_host_protocol::*;
use std::sync::Arc;

impl TeamManager {
    pub(crate) fn cancel_member(
        &self,
        cap: &TurnCapability,
        caller: &SessionRef,
        member: &str,
        keep_inbox: bool,
    ) -> Result<SessionCancelReceipt, Fault> {
        let target = self.resolve_member_session(caller, member)?;
        cap.cancel_session(SessionCancelRequest {
            target: target.into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().map_err(id_fault)?,
            keep_inbox,
        })
    }

    pub(crate) fn close_member(
        &self,
        cap: &TurnCapability,
        caller: &SessionRef,
        member: &str,
    ) -> Result<SessionCloseReceipt, Fault> {
        let target = self.resolve_member_session(caller, member)?;
        let receipt = cap.close_session(SessionCloseRequest {
            target: (&target).into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().map_err(id_fault)?,
        })?;
        let mut reg = self.registry();
        reg.retained_lru
            .retain(|(_, s)| s.session_id != target.session_id);
        if let Some(scope) = reg.caller_scope(caller)
            && let Some(entry) = scope.entries().get_mut(&target.session_id)
            && !entry.is_active()
        {
            entry.closed = true;
            entry.released = false;
            reg.members.remove(&target.session_id);
        }
        Ok(receipt)
    }

    pub(crate) fn close_scope(
        self: &Arc<Self>,
        cap: &TurnCapability,
    ) -> Result<ScopeCloseAccepted, Fault> {
        cap.check_active()?;
        let scope = self
            .registry()
            .roots
            .get(&cap.source().session.session_id)
            .cloned()
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionOwnershipMismatch,
                    "caller is not a root scope holder",
                )
            })?;
        scope.ensure_open()?;
        let operation_id = OperationId::new().map_err(id_fault)?;
        let rt = tokio::runtime::Handle::try_current().map_err(|_| {
            Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "scope cleanup requires a Tokio runtime",
            )
        })?;
        cap.seal_root_scope(&scope.root)?;
        scope.closing.cancel();
        let (mgr, op, hid, hinc) = (
            Arc::clone(self),
            operation_id.clone(),
            cap.source().host_id.clone(),
            cap.source().host_incarnation.clone(),
        );
        rt.spawn(async move {
            let _ = scope.cleanup_members(&mgr).await;
            if let Err(fault) = scope
                .host_handle
                .close_session_internal(&scope.root, op.clone())
                .await
            {
                diagnostics::delegation_scope_close_failed(&hid, &hinc, &scope.root, &op, &fault);
            }
        });
        Ok(ScopeCloseAccepted {
            operation_id,
            accepted: true,
        })
    }

    pub(crate) fn on_root_closed(self: &Arc<Self>, scope: &Arc<TeamScope>) {
        scope.closing.cancel();
        {
            let mut reg = self.registry();
            if !reg
                .roots
                .get(&scope.root.session_id)
                .is_some_and(|s| Arc::ptr_eq(s, scope))
            {
                return;
            }
            reg.retained_lru
                .retain(|(ws, _)| !ws.upgrade().is_some_and(|s| Arc::ptr_eq(&s, scope)));
        }
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let (mgr, sc) = (Arc::clone(self), Arc::clone(scope));
            rt.spawn(async move {
                if sc.cleanup_members(&mgr).await.is_ok() {
                    let mut reg = mgr.registry();
                    reg.remove_scope_members(&sc);
                    reg.remove_root_if_same(&sc);
                }
            });
        }
    }
}

impl TeamScope {
    pub(crate) async fn cleanup_members(
        self: &Arc<Self>,
        manager: &Arc<TeamManager>,
    ) -> Result<(), Fault> {
        self.closing.cancel();
        let res = self
            .cleanup_once
            .get_or_try_init(|| async {
                let (mut active, mut retained) = {
                    let mut entries = self.entries();
                    let (mut active, mut retained) = (Vec::new(), Vec::new());
                    for e in entries.values_mut() {
                        if e.is_active() {
                            active.push((e.depth, e.session.clone()));
                        } else if e.temporary && !e.closed && !e.released {
                            e.closed = true;
                            e.released = true;
                            retained.push((e.depth, e.session.clone()));
                        }
                    }
                    (active, retained)
                };
                active.sort_by_key(|(d, _)| std::cmp::Reverse(*d));
                retained.sort_by_key(|(d, _)| std::cmp::Reverse(*d));
                {
                    let mut reg = manager.registry();
                    reg.retained_lru
                        .retain(|(ws, _)| !ws.upgrade().is_some_and(|s| Arc::ptr_eq(&s, self)));
                }

                let mut first_err = None;
                for (_, s) in active {
                    match OperationId::new().map_err(id_fault) {
                        Ok(op) => {
                            if let Err(e) = self.host_handle.close_session_internal(&s, op).await {
                                first_err.get_or_insert(e);
                            }
                        }
                        Err(e) => {
                            first_err.get_or_insert(e);
                        }
                    }
                }
                for (_, s) in retained {
                    if let Err(e) = self.host_handle.reclaim_temporary(&s).await {
                        first_err.get_or_insert(e);
                    }
                }
                first_err.map_or(Ok(()), Err)
            })
            .await;
        res.copied()
    }
}

pub(crate) async fn cleanup_rejected(
    cleanup: Option<CreationCleanupPermit>,
    error: Fault,
) -> Fault {
    if let Some(c) = cleanup
        && let Err(ce) = c.cleanup().await
    {
        return Fault::new(
            FaultKind::HostInternalUnexpected,
            format!("task was not accepted ({error}); temporary cleanup failed ({ce})"),
        );
    }
    error
}
