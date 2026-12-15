//! Shared pause, deadline, cancellation, and steering barriers across native and external agent Turns.
use super::*;
use crate::diagnostics::{self as diagnostic, Record};
use tokio_util::sync::CancellationToken;

impl SessionController {
    pub(in crate::session) fn stop_turn_locked(
        &self,
        state: &mut SessionState,
        turn_id: &TurnId,
        deadline: Option<tokio::time::Instant>,
    ) -> bool {
        let force = state.lifecycle.host_stopping || !self.access.execution_allowed_owned();
        let Some(a) = state
            .runner
            .active
            .as_mut()
            .filter(|a| &a.info.id == turn_id)
        else {
            return true;
        };
        let expired = deadline.is_some_and(|d| d <= tokio::time::Instant::now());
        if force
            || expired
            || a.cancellation.is_cancelled()
            || a.info.state == TurnState::Cancelling
        {
            if a.info.outcome.is_none() {
                a.info.state = TurnState::Cancelling;
                a._activation.expire();
            }
            a.deadline_expired |= expired;
            a.cancellation.cancel();
            true
        } else {
            a.info.outcome.is_some()
        }
    }

    pub(in crate::session) fn turn_stopped(
        &self,
        turn_id: &TurnId,
        deadline: Option<tokio::time::Instant>,
    ) -> bool {
        let mut s = self.lock();
        let stopped = self.stop_turn_locked(&mut s, turn_id, deadline);
        if stopped {
            self.publish(&mut s);
        }
        stopped
    }

    pub(in crate::session) async fn wait_while_paused(
        &self,
        turn_id: &TurnId,
        deadline: Option<tokio::time::Instant>,
        cancellation: &CancellationToken,
    ) -> bool {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut s = self.lock();
                if self.stop_turn_locked(&mut s, turn_id, deadline) {
                    self.publish(&mut s);
                    return false;
                }
                if !s.lifecycle.is_step_paused() {
                    return true;
                }
                if let Some(a) = s.runner.active.as_mut().filter(|a| &a.info.id == turn_id)
                    && a.info.phase.is_some()
                {
                    a.info.phase = None;
                    self.publish(&mut s);
                    continue;
                }
            }
            if let Some(dl) = deadline {
                tokio::select! { _ = changed => {} _ = cancellation.cancelled() => {} _ = tokio::time::sleep_until(dl) => {} }
            } else {
                tokio::select! { _ = changed => {} _ = cancellation.cancelled() => {} }
            }
        }
    }

    pub(in crate::session) fn claim_steering_locked(
        &self,
        state: &mut SessionState,
        turn_id: &TurnId,
        user_only: bool,
    ) -> Option<Vec<Record>> {
        let has_input = if user_only {
            state.inbox.user.has_next_step()
        } else {
            state.inbox.has_any_next_step()
        };
        let active = state.runner.active.as_ref();
        if !self.schedulable(state)
            || !has_input
            || active.is_none_or(|a| &a.info.id != turn_id || a.info.state != TurnState::Running)
        {
            return None;
        }
        let batch = take_batch(state, false, turn_id);
        let recs = self.accept_bound_inputs(state, batch);
        self.publish(state);
        Some(recs)
    }

    pub(super) fn consume_steering(&self, turn_id: &TurnId) -> bool {
        let recs = self.claim_steering_locked(&mut self.lock(), turn_id, false);
        let hit = recs.is_some();
        diagnostic::emit(recs.into_iter().flatten());
        hit
    }
}
