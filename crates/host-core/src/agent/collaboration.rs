use super::*;

impl AgentOwner {
    /// Accept an actual close worker before awaiting anything. Dropping any
    /// caller's permit wait cannot discard the accepted close/save/retirement.
    pub(crate) async fn close_internal_owned(
        self: &Arc<Self>,
        id: &SessionId,
        operation: OperationId,
    ) -> Result<(), Fault> {
        self.close_internal_inner(id, operation, false)
            .await
            .map(|_| ())
    }

    /// Atomically checks that the Session is idle before closing and retiring it.
    /// Returns `Ok(false)` without mutating or cancelling anything when active.
    pub(crate) async fn close_internal_if_idle_owned(
        self: &Arc<Self>,
        id: &SessionId,
        operation: OperationId,
    ) -> Result<bool, Fault> {
        self.close_internal_inner(id, operation, true).await
    }

    async fn close_internal_inner(
        self: &Arc<Self>,
        id: &SessionId,
        operation: OperationId,
        idle_only: bool,
    ) -> Result<bool, Fault> {
        let child = self.session(id)?;
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
            Fault::new(
                FaultKind::AgentLifecycleUnavailable,
                "close requires a live Tokio runtime",
            )
        })?;
        let mut diagnostics = Vec::new();
        let accepted = self.access.accept_internal_owned(|| {
            let first = {
                let mut state = self.lock_state();
                if state.deleting_sessions.contains(id) {
                    return Ok(!idle_only);
                }
                state.close_running.insert(id.clone())
            };
            if idle_only && !first {
                return Ok(false);
            }
            let records = if idle_only {
                match child.begin_close_if_idle_owned(operation.clone()) {
                    Ok(Some((_, records))) => records,
                    Ok(None) => {
                        if first {
                            self.lock_state().close_running.remove(id);
                        }
                        return Ok(false);
                    }
                    Err(error) => {
                        if first {
                            self.lock_state().close_running.remove(id);
                        }
                        return Err(error);
                    }
                }
            } else {
                match child.begin_close_owned(
                    operation.clone(),
                    BindingExpectation::Current {},
                    None,
                ) {
                    Ok((_, records)) => records,
                    Err(error) => {
                        if first {
                            self.lock_state().close_running.remove(id);
                        }
                        return Err(error);
                    }
                }
            };
            diagnostics.extend(records);
            let mut state = self.lock_state();
            state.closing.insert(id.clone());
            if first {
                let (owner, target, id, key) =
                    (Arc::clone(self), Arc::clone(&child), id.clone(), id.clone());
                let task = runtime.spawn(
                    async move {
                        target.handoff_delegation_owned();
                        if let Err((fault, _)) =
                            owner.finish_close_and_retire(&target, &operation).await
                        {
                            target.set_close_fault(fault);
                        }
                        {
                            let mut state = owner.lock_state();
                            state.close_running.remove(&id);
                            state.close_tasks.remove(&id);
                        }
                        owner.changed.notify_waiters();
                        owner.try_retire_empty_owned(Some(&operation));
                    }
                    .with_current_subscriber(),
                );
                state.close_tasks.insert(key, task);
            }
            Ok(true)
        });
        crate::diagnostics::emit(diagnostics);
        if !accepted? {
            return Ok(false);
        }
        child.close_external_session_owned();
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let pending = {
                let state = self.lock_state();
                state.close_running.contains(id) || state.deleting_sessions.contains(id)
            };
            if !pending {
                if let Some(error) = child.delete_close_failure_owned() {
                    return Err(error);
                }
                child.join_close_owned().await?;
                return Ok(true);
            }
            changed.await;
        }
    }
}
