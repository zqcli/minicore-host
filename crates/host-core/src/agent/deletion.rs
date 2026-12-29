use super::*;
use crate::persistence::disk;
use futures_util::FutureExt;
use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;

fn err(kind: FaultKind, msg: impl Into<String>) -> Fault {
    Fault::new(kind, msg)
}

impl AgentOwner {
    pub(crate) fn delete_session(
        self: &Arc<Self>,
        c: &CallerContext,
        id: &SessionId,
        req: SessionDeleteRequest,
    ) -> Result<SessionDeleteReceipt, Fault> {
        let rt = tokio::runtime::Handle::try_current().map_err(|_| {
            err(
                FaultKind::AgentLifecycleUnavailable,
                "deletion requires live Tokio runtime",
            )
        })?;
        let op = req.operation_id.clone();
        let (receipt, diags, session, dropped) = self.access.accept_execution(c, || {
            let child = {
                let mut s = self.lock_state();
                if s.deleting
                    || matches!(
                        s.info.lifecycle,
                        AgentLifecycle::Retiring | AgentLifecycle::Retired
                    )
                {
                    return Err(err(
                        FaultKind::AgentLifecycleUnavailable,
                        "Agent retirement owns its children",
                    ));
                }
                if s.close_running.contains(id) || s.deleting_sessions.contains(id) {
                    return Err(err(
                        FaultKind::SessionBusy,
                        "Session cleanup already has a direct owner",
                    ));
                }
                let child = self.session(id)?;
                s.deleting_sessions.insert(id.clone());
                child
            };
            let (accepted, mut diags, dropped) = child
                .claim_delete_owned(req.close, &req.operation_id, req.binding)
                .inspect_err(|_| {
                    self.lock_state().deleting_sessions.remove(id);
                })?;
            diags.push(self.session_delete_accepted_record(
                id,
                child.storage_mode(),
                req.close,
                &op,
            ));
            let receipt = SessionDeleteReceipt {
                host_id: self.host_id.clone(),
                host_incarnation: self.incarnation.clone(),
                agent_id: self.id.clone(),
                session_id: id.clone(),
                operation_id: req.operation_id,
                result: accepted,
            };
            let (owner, tid) = (Arc::clone(self), id.clone());
            let mut s = self.lock_state();
            s.closing.insert(id.clone());
            let session = child.clone();
            let task = rt.spawn(
                async move {
                    owner.run_session_delete(&child, &tid, req.close, &op).await;
                }
                .with_current_subscriber(),
            );
            s.delete_tasks.insert(id.clone(), task);
            Ok((receipt, diags, session, dropped))
        })?;
        session.settle_dropped_owned(dropped);
        crate::diagnostics::emit(diags);
        Ok(receipt)
    }

    async fn run_session_delete(
        self: &Arc<Self>,
        child: &Arc<SessionController>,
        id: &SessionId,
        close: bool,
        op: &OperationId,
    ) {
        let data = AssertUnwindSafe(self.delete_session_work(child, close, op))
            .catch_unwind()
            .await
            .unwrap_or_else(|_| DataDeletion::Failed {
                error: err(
                    FaultKind::SessionDeleteFailed,
                    "Session deletion worker panicked",
                ),
            });
        let mode = child.storage_mode();
        child.deletion_result_owned(data.clone());
        if data.removed() {
            self.session_delete_finished_record(id, mode, op).emit();
            self.remove_retired_session_owned(child, Some(op));
        }
        {
            let mut s = self.lock_state();
            s.deleting_sessions.remove(id);
            s.delete_tasks.remove(id);
        }
        self.changed.notify_waiters();
        self.try_retire_empty_owned(Some(op));
    }

    async fn delete_session_work(
        self: &Arc<Self>,
        child: &Arc<SessionController>,
        close: bool,
        op: &OperationId,
    ) -> DataDeletion {
        if close {
            child.begin_delete_close_owned();
        }
        let res = child.delete_data_owned(Some(op)).await.map_err(|f| {
            (
                f.clone(),
                child.storage_mode() == StorageMode::Persistent
                    && f.kind() == Some(FaultKind::HostStorageUnavailable),
            )
        });
        res.unwrap_or_else(|(error, logged)| {
            if !logged {
                self.session_delete_failed_record(&child.id, child.storage_mode(), op, &error)
                    .emit();
            }
            DataDeletion::Failed { error }
        })
    }

    pub(crate) fn claim_agent_delete_owned(
        &self,
        scope: &AgentDeleteScope,
        op: &OperationId,
        removed: &mut Vec<(
            Arc<SessionController>,
            Vec<crate::collaboration::DroppedDelegation>,
        )>,
    ) -> Result<(Vec<Arc<SessionController>>, Vec<crate::diagnostics::Record>), Fault> {
        scope
            .validate()
            .map_err(|e| err(FaultKind::AgentDeleteInvalid, e.to_string()))?;
        let meta_busy = self.metadata_io.try_lock().is_err();
        let mut s = self.lock_state();
        if meta_busy
            || s.metadata_saving != 0
            || s.deleting
            || !s.deleting_sessions.is_empty()
            || !s.close_running.is_empty()
            || s.creating != 0
            || !s.creation_committed
            || s.retirement_joining
            || s.resources_released
        {
            return Err(err(
                FaultKind::AgentDeleteInvalid,
                "Agent still owns active work",
            ));
        }
        let children = self.session_handles();
        if self
            .access
            .host_owned()?
            .unavailable_children(&self.id, s.info.mode)
        {
            return Err(err(
                FaultKind::AgentDeleteInvalid,
                "unavailable retained Sessions block deletion",
            ));
        }
        match scope {
            AgentDeleteScope::Empty {}
                if s.info.lifecycle != AgentLifecycle::Stopped || !children.is_empty() =>
            {
                return Err(err(
                    FaultKind::AgentDeleteInvalid,
                    "empty deletion requires stopped empty Agent",
                ));
            }
            AgentDeleteScope::Sessions { session_ids, close } => {
                if session_ids.iter().collect::<BTreeSet<_>>()
                    != children.iter().map(|c| &c.id).collect::<BTreeSet<_>>()
                {
                    return Err(err(
                        FaultKind::AgentDeleteInvalid,
                        "cascade scope must match retained Sessions",
                    ));
                }
                let ok = matches!(
                    s.info.lifecycle,
                    AgentLifecycle::Active | AgentLifecycle::Stopped | AgentLifecycle::Retiring
                );
                if !ok
                    || (!close
                        && !matches!(
                            s.info.lifecycle,
                            AgentLifecycle::Stopped | AgentLifecycle::Retiring
                        ))
                {
                    return Err(err(
                        FaultKind::AgentDeleteInvalid,
                        "cascade without close requires stopped Agent",
                    ));
                }
            }
            _ => {}
        }
        let mode = s.info.mode;
        let mut diags: Vec<_> = (s.info.lifecycle != AgentLifecycle::Retiring)
            .then(|| self.lifecycle_record("agent.retiring", "retiring", mode, Some(op.clone())))
            .into_iter()
            .collect();
        diags.push(self.agent_delete_accepted_record(mode, scope, op));
        (s.deleting, s.info.lifecycle) = (true, AgentLifecycle::Retiring);
        self.enabled.store(false, Ordering::SeqCst);
        s.info.deletion = Some(AgentDeletionState {
            scope: scope.clone(),
            sessions: Vec::new(),
            data: DataDeletion::Pending {},
        });

        drop(s);
        if matches!(scope, AgentDeleteScope::Sessions { close: true, .. }) {
            for c in &children {
                let (records, dropped) = c.fence_delete_close_owned(op);
                diags.extend(records);
                if !dropped.is_empty() {
                    removed.push((c.clone(), dropped));
                }
            }
        }
        self.changed.notify_waiters();
        Ok((children, diags))
    }

    pub(crate) async fn delete_agent_owned(
        self: &Arc<Self>,
        scope: AgentDeleteScope,
        children: Vec<Arc<SessionController>>,
        op: OperationId,
    ) {
        let mode = self.lock_state().info.mode;
        let res = AssertUnwindSafe(self.delete_agent_work(&scope, &children, &op, mode))
            .catch_unwind()
            .await
            .unwrap_or_else(|_| {
                let f = err(
                    FaultKind::AgentDeleteFailed,
                    "Agent deletion worker panicked",
                );
                self.resource_release_failure_record("delete_worker", mode, Some(&op), &f)
                    .emit();
                Err(f)
            });
        let mut s = self.lock_state();
        s.deleting = false;
        let diag = res
            .is_ok()
            .then(|| self.lifecycle_record("agent.retired", "retired", s.info.mode, Some(op)));
        if let Err(error) = res {
            s.info.deletion.as_mut().expect("accepted deletion").data =
                DataDeletion::Failed { error };
        }
        self.changed.notify_waiters();
        drop(s);
        crate::diagnostics::emit(diag);
    }

    fn update_cascade_entry(&self, id: &SessionId, result: SessionDeleteResult, clear_del: bool) {
        let mut s = self.lock_state();
        if clear_del {
            s.deleting_sessions.remove(id);
        }
        let entries = &mut s
            .info
            .deletion
            .as_mut()
            .expect("accepted deletion")
            .sessions;
        entries
            .iter_mut()
            .find(|e| &e.session_id == id)
            .expect("explicit child")
            .result = result;
        self.changed.notify_waiters();
    }

    async fn delete_agent_work(
        self: &Arc<Self>,
        scope: &AgentDeleteScope,
        children: &[Arc<SessionController>],
        op: &OperationId,
        mode: StorageMode,
    ) -> Result<(), Fault> {
        let close = matches!(scope, AgentDeleteScope::Sessions { close: true, .. });
        for c in children {
            if close {
                c.begin_delete_close_owned();
            } else {
                c.on_agent_enabled_changed(
                    &self.id,
                    c.binding_revision(),
                    self.lifecycle_epoch(),
                    false,
                    Some(op),
                );
            }
        }
        self.lock_state()
            .info
            .deletion
            .as_mut()
            .expect("accepted deletion")
            .sessions = children
            .iter()
            .map(|c| OwnedSessionDeleteResult {
                session_id: c.id.clone(),
                result: c.unattempted_deletion_owned(),
            })
            .collect();
        for c in children {
            loop {
                let changed = self.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                {
                    let mut s = self.lock_state();
                    if !s.close_running.contains(&c.id) {
                        s.deleting_sessions.insert(c.id.clone());
                        break;
                    }
                }
                changed.await;
            }
            let result = match c.claim_cascade_delete_owned(close) {
                Ok((_, diags, dropped)) => {
                    c.settle_dropped_owned(dropped);
                    crate::diagnostics::emit(diags);
                    self.update_cascade_entry(
                        &c.id,
                        SessionDeleteResult {
                            data: DataDeletion::Pending {},
                            ..c.unattempted_deletion_owned()
                        },
                        false,
                    );
                    c.deletion_result_owned(self.delete_session_work(c, close, op).await)
                }
                Err(error) => {
                    c.reclaimed_deletion_fact_owned()
                        .unwrap_or_else(|| SessionDeleteResult {
                            data: DataDeletion::Failed { error },
                            ..c.unattempted_deletion_owned()
                        })
                }
            };
            if result.data.removed() {
                self.remove_retired_session_owned(c, Some(op));
            }
            let failed = match &result.data {
                DataDeletion::Failed { error } => Some(error.clone()),
                _ => None,
            };
            self.update_cascade_entry(&c.id, result, true);
            if let Some(e) = failed {
                return Err(e);
            }
        }
        let tasks = {
            let mut s = self.lock_state();
            if !self.session_handles().is_empty() || s.creating != 0 || !s.close_running.is_empty()
            {
                drop(s);
                let f = err(
                    FaultKind::AgentDeleteFailed,
                    "Agent still retains owned work or children",
                );
                self.agent_delete_failed_record(mode, op, &f).emit();
                return Err(f);
            }
            AgentOwner::take_background_tasks(&mut s)
        };
        for t in tasks {
            t.await
                .map_err(|_| {
                    err(
                        FaultKind::AgentDeleteFailed,
                        "Agent worker did not join cleanly",
                    )
                })
                .inspect_err(|f| {
                    self.resource_release_failure_record("delete_join", mode, Some(op), f)
                        .emit()
                })?;
        }
        let data = if let Some(store) = self.store() {
            disk(FaultKind::AgentDeleteFailed, move || store.delete_empty())
                .await
                .inspect_err(|f| {
                    self.resource_release_failure_record("agent_record_delete", mode, Some(op), f)
                        .emit()
                })?;
            DataDeletion::Deleted {}
        } else {
            DataDeletion::Reclaimed {}
        };
        self.release_owner_handles();
        let mut s = self.lock_state();
        (s.resources_released, s.info.lifecycle) = (true, AgentLifecycle::Retired);
        s.info.deletion.as_mut().expect("accepted deletion").data = data;
        s.creations.clear();
        Ok(())
    }
}
