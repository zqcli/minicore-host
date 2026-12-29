//! Session deletion claims, settlement, and data reclamation.
use super::*;
use crate::collaboration::DroppedDelegation;
use crate::persistence::disk;
type DeleteClaim = (SessionDeleteAccepted, Vec<Record>, Vec<DroppedDelegation>);

impl SessionController {
    pub(crate) fn claim_delete_owned(
        &self,
        close: bool,
        operation: &OperationId,
        binding: BindingExpectation,
    ) -> Result<DeleteClaim, Fault> {
        self.claim_delete_state_owned(close, Some(operation.clone()), binding)
    }
    pub(crate) fn claim_cascade_delete_owned(&self, close: bool) -> Result<DeleteClaim, Fault> {
        self.claim_delete_state_owned(close, None, BindingExpectation::Current {})
    }

    fn claim_delete_state_owned(
        &self,
        close: bool,
        operation: Option<OperationId>,
        binding: BindingExpectation,
    ) -> Result<DeleteClaim, Fault> {
        let mut state = self.lock();
        Self::check_binding(&state, binding)?;
        if state.lifecycle.reclaimed {
            return Err(err(
                FaultKind::AgentSessionNotFound,
                "Session was reclaimed",
            ));
        }
        if state.lifecycle.deleting || state.lifecycle.releasing {
            return Err(err(
                FaultKind::SessionBusy,
                "Session cleanup already has an owner",
            ));
        }
        if !close
            && (state.lifecycle.lifecycle != SessionLifecycle::Closed
                || !Self::work_settled(&state))
        {
            return Err(err(
                FaultKind::SessionDeleteInvalid,
                "default deletion requires a closed, settled Session",
            ));
        }
        let previous = state.lifecycle.lifecycle;
        let cancellable = state
            .runner
            .active
            .as_ref()
            .is_some_and(runner::ActiveTurn::is_cancellable);
        state.lifecycle.deleting = true;
        state.lifecycle.deletion = Some(SessionDeletionState {
            close,
            data: DataDeletion::Pending {},
        });
        let dropped = if close {
            self.apply_close_locked(&mut state).1
        } else {
            Vec::new()
        };
        self.publish(&mut state);
        let records = self.close_records(&state, previous, cancellable, "delete", operation);
        Ok((
            SessionDeleteAccepted {
                lifecycle: match state.lifecycle.lifecycle {
                    SessionLifecycle::Closed => SessionCloseLifecycle::Closed,
                    _ => SessionCloseLifecycle::Closing,
                },
                close,
            },
            records,
            dropped,
        ))
    }

    pub(crate) fn fence_delete_close_owned(
        &self,
        operation: &OperationId,
    ) -> (Vec<Record>, Vec<DroppedDelegation>) {
        let mut state = self.lock();
        let previous = state.lifecycle.lifecycle;
        let cancellable = state
            .runner
            .active
            .as_ref()
            .is_some_and(runner::ActiveTurn::is_cancellable);
        let (_, dropped) = self.apply_close_locked(&mut state);
        self.publish(&mut state);
        (
            self.close_records(
                &state,
                previous,
                cancellable,
                "delete",
                Some(operation.clone()),
            ),
            dropped,
        )
    }

    pub(crate) fn begin_delete_close_owned(&self) {
        let handle = self
            .state
            .lock()
            .expect("Session mutex poisoned")
            .runner
            .active
            .as_ref()
            .map(|a| a.cancellation.clone());
        if let Some(h) = handle {
            h.cancel();
        }
        self.notify_idle_owned();
    }

    pub(crate) async fn settle_delete_owned(&self) -> Result<(), Fault> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = self.lock();
                if let Some(fault) = state.lifecycle.close_fault.clone().or_else(|| {
                    state
                        .runner
                        .active
                        .as_ref()
                        .and_then(|a| a.tool_cleanup.fault.clone())
                }) {
                    return Err(fault);
                }
                if Self::work_settled(&state) {
                    return Ok(());
                }
            }
            changed.await;
        }
    }

    pub(crate) async fn delete_data_owned(
        self: &Arc<Self>,
        operation: Option<&OperationId>,
    ) -> Result<DataDeletion, Fault> {
        self.settle_delete_owned().await?;
        self.finish_close_owned(operation).await?;
        self.join_close_owned().await?;
        let store = self.store_owned();
        let mode = self.storage_mode();
        if mode == StorageMode::Persistent && store.is_none() {
            return Err(err(
                FaultKind::SessionDeleteFailed,
                "persistent Session has no retained storage owner",
            ));
        }
        if let Ok(host) = self.access.host_owned() {
            host.retain_deleted_session_usage(self).await?;
        }
        self.release_resources(true).await?;
        if let Some(store) = store {
            let source = store.clone();
            if let Err(err) = disk(FaultKind::SessionDeleteFailed, move || {
                source.delete_closed()
            })
            .await
            {
                *self.store.lock().expect("Session store mutex poisoned") = Some(store);
                return Err(err);
            }
        }
        drop(
            self.store
                .lock()
                .expect("Session store mutex poisoned")
                .take(),
        );
        self.reclaim_bodies();
        Ok(match mode {
            StorageMode::Persistent => DataDeletion::Deleted {},
            StorageMode::Memory => DataDeletion::Reclaimed {},
        })
    }

    pub(crate) fn deletion_result_owned(&self, data: DataDeletion) -> SessionDeleteResult {
        let mut state = self.lock();
        state.lifecycle.deleting = false;
        if let Some(del) = &mut state.lifecycle.deletion {
            del.data = data.clone();
        }
        self.publish(&mut state);
        SessionDeleteResult {
            lifecycle: state.lifecycle.lifecycle,
            data,
        }
    }

    pub(crate) fn delete_close_failure_owned(&self) -> Option<Fault> {
        let state = self.lock();
        if state.lifecycle.lifecycle == SessionLifecycle::Closed {
            return None;
        }
        match state.lifecycle.deletion.as_ref().map(|d| &d.data) {
            Some(DataDeletion::Failed { error }) => Some(error.clone()),
            _ => None,
        }
    }

    pub(crate) fn reclaimed_deletion_fact_owned(&self) -> Option<SessionDeleteResult> {
        let s = self.lock();
        (s.lifecycle.reclaimed && s.info.mode == StorageMode::Memory).then_some(
            SessionDeleteResult {
                lifecycle: s.lifecycle.lifecycle,
                data: DataDeletion::Reclaimed {},
            },
        )
    }

    pub(crate) fn unattempted_deletion_owned(&self) -> SessionDeleteResult {
        let s = self.lock();
        SessionDeleteResult {
            lifecycle: s.lifecycle.lifecycle,
            data: DataDeletion::NotAttempted {},
        }
    }
}
