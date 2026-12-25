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
        let target = self.resolve_close_member(caller, member)?;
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

    pub(crate) async fn close_scope(
        self: &Arc<Self>,
        cap: &TurnCapability,
    ) -> Result<ScopeCloseAccepted, Fault> {
        let root = &cap.source().session;
        let binding_revision = cap.session_snapshot(root)?.binding_revision;
        let operation_id = OperationId::new().map_err(id_fault)?;
        let scope = {
            let reg = self.registry();
            let scope = reg.roots.get(&root.session_id).ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionOwnershipMismatch,
                    "caller is not a root scope holder",
                )
            })?;
            let _lease = scope
                .operations
                .try_read()
                .map_err(|_| super::registry::closed())?;
            if reg.pending_count(root) != 0 {
                return Err(Fault::new(
                    FaultKind::SessionBusy,
                    "team creation in progress",
                ));
            }
            if scope.binding_revision != binding_revision || scope.work.lock().unwrap().retiring {
                return Err(super::registry::closed());
            }
            scope.closing.cancel();
            Arc::clone(scope)
        };
        scope.cleanup_members(self).await.inspect_err(|fault| {
            diagnostics::delegation_scope_close_failed(
                &scope.host_handle.host_id,
                &scope.host_handle.host_incarnation,
                root,
                Some(&operation_id),
                fault,
            );
        })?;
        Ok(ScopeCloseAccepted {
            operation_id,
            accepted: true,
        })
    }

    pub(crate) fn on_root_closed(self: &Arc<Self>, scope: &Arc<TeamScope>) {
        scope.closing.cancel();
        if !self
            .registry()
            .roots
            .get(&scope.root.session_id)
            .is_some_and(|s| Arc::ptr_eq(s, scope))
        {
            return;
        }
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let (mgr, sc) = (Arc::clone(self), Arc::clone(scope));
            rt.spawn(async move {
                if let Err(fault) = sc.cleanup_members(&mgr).await {
                    diagnostics::delegation_scope_close_failed(
                        &sc.host_handle.host_id,
                        &sc.host_handle.host_incarnation,
                        &sc.root,
                        None,
                        &fault,
                    );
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
                let mut active: Vec<_> = self
                    .entries()
                    .values()
                    .filter(|e| e.is_active())
                    .map(|e| (e.depth, e.session.clone()))
                    .collect();
                active.sort_by_key(|(d, _)| std::cmp::Reverse(*d));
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
                // Let already-started handoffs/evictions settle before retiring their bookkeeping.
                loop {
                    let changed = self.state_changed.notified();
                    let busy = {
                        let reg = manager.registry();
                        let entries = self.entries();
                        let work = self.work.lock().unwrap();
                        work.delivering != 0
                            || work.reclaiming != 0
                            || entries.keys().any(|id| reg.evicting.contains(id))
                    };
                    if !busy {
                        break;
                    }
                    changed.await;
                }
                let mut retained: Vec<_> = self
                    .entries()
                    .values()
                    .filter(|e| !e.is_active() && e.temporary && !e.closed && !e.released)
                    .map(|e| e.session.clone())
                    .collect();
                retained.extend(self.work.lock().unwrap().failed_reclaims.iter().cloned());
                for s in retained {
                    match self.host_handle.reclaim_temporary(&s).await {
                        Ok(()) => {
                            if let Some(e) = self.entries().get_mut(&s.session_id) {
                                e.closed = true;
                                e.released = true;
                            }
                            self.work
                                .lock()
                                .unwrap()
                                .failed_reclaims
                                .retain(|r| r != &s);
                        }
                        Err(e) => {
                            first_err.get_or_insert(e);
                        }
                    }
                }
                if let Some(fault) = first_err {
                    return Err(fault);
                }
                // In-flight operations must finish against the old team before a new team can bind.
                let _drained = self.operations.write().await;
                self.host_handle
                    .detach_root_scope(&self.root, &self.closing);
                let mut reg = manager.registry();
                reg.remove_scope_members(self);
                reg.remove_root_if_same(self);
                Ok(())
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
