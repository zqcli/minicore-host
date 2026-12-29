use super::*;

impl AgentOwner {
    /// Atomically check idleness and accept an owned close worker before awaiting.
    /// Dropping the wait cannot discard an accepted close/save/retirement.
    pub(crate) async fn close_internal_if_idle_owned(
        self: &Arc<Self>,
        id: &SessionId,
        operation: OperationId,
        revision: BindingRevision,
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
            {
                let mut state = self.lock_state();
                if state.deleting_sessions.contains(id) || !state.close_running.insert(id.clone()) {
                    return Ok(false);
                }
            }
            match child.begin_close_if_idle_owned(operation.clone(), revision) {
                Ok(Some((_, records))) => diagnostics.extend(records),
                result => {
                    self.lock_state().close_running.remove(id);
                    return result.map(|_| false);
                }
            }
            let mut state = self.lock_state();
            state.closing.insert(id.clone());
            let (owner, target, id, key) =
                (Arc::clone(self), Arc::clone(&child), id.clone(), id.clone());
            let task = runtime.spawn(
                async move {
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
