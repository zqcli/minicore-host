//! Read-only Session queries for snapshots, context, turn metadata, discovery, edits, and outputs.
mod context;
mod discovery;
mod output;
mod tool_edits;

use super::*;
use crate::{TurnResultOrigin, TurnResultSnapshot};

impl SessionController {
    pub(in crate::session) fn retained_result_snapshot(
        &self,
        caller: &CallerContext,
        id: &TurnId,
    ) -> Result<Option<TurnResultSnapshot>, Fault> {
        self.access.read(caller, || {
            let state = self.lock();
            if state.lifecycle.reclaimed {
                return Err(err(
                    FaultKind::AgentSessionNotFound,
                    "memory Session has been reclaimed",
                ));
            }
            let Some(result) = state.runner.completed.get(id) else {
                if state
                    .runner
                    .active
                    .as_ref()
                    .is_some_and(|a| &a.info.id == id)
                {
                    return Err(err(
                        FaultKind::SessionTurnNotFound,
                        "Turn is not available in this Session",
                    ));
                }
                Self::available(&state)?;
                return Ok(None);
            };
            let records = state
                .transcript
                .records
                .as_deref()
                .expect("retained history");
            let rows = records[result.records.clone()]
                .iter()
                .filter(|r| r.entry.turn_id() == Some(id))
                .map(|r| {
                    let mut row = HistoryRecordData::from_record(r, state.legacy_origin.as_ref())?;
                    row.position = state.transcript.tree.position(r.position as usize) as u64;
                    Ok::<_, Fault>(row)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let (records, _) = transcript::saved::project_records(id, rows);
            let identity = self.retained_identity(&state, &result.info)?;
            Ok(Some(TurnResultSnapshot {
                session: identity.session,
                turn_id: identity.turn_id,
                origin: TurnResultOrigin::Retained {
                    load_id: identity.load_id.expect("retained Turn has a LoadId"),
                    info: Box::new(Self::retained_turn_state(&state, &result.info)),
                    config: Box::new(result.info.config.clone()),
                    records,
                },
            }))
        })
    }

    pub(crate) fn command_context(
        &self,
        caller: &CallerContext,
        binding: BindingExpectation,
    ) -> Result<crate::extensions::CommandSessionContext, Fault> {
        self.read_state(caller, |s| {
            Self::check_binding(s, binding)?;
            Ok(crate::extensions::CommandSessionContext {
                session: SessionRef {
                    session_id: self.id.clone(),
                    agent_id: s.binding.agent_id.clone(),
                },
                session_config_revision: s.info.config_revision,
                workspace_root: s
                    .info
                    .config
                    .workspace
                    .as_ref()
                    .map(|w| w.path.clone().into()),
            })
        })
    }

    pub(crate) fn info(&self, caller: &CallerContext) -> Result<SessionInfo, Fault> {
        self.read_state(caller, |s| Ok(s.info.clone()))
    }

    pub(crate) fn snapshot(&self, caller: &CallerContext) -> Result<SessionSnapshot, Fault> {
        self.access.read(caller, || {
            self.ensure_visible()?;
            Ok(self.snapshots.borrow().clone())
        })
    }

    #[cfg(test)]
    pub(crate) fn history(&self, caller: &CallerContext) -> Result<Vec<HistoryItem>, Fault> {
        self.read_state(caller, |s| {
            if !s.transcript.loaded {
                return Err(err(
                    FaultKind::SessionHistoryLoadFailed,
                    "history has not yet been loaded and validated",
                ));
            }
            Ok(s.transcript.runtime_items.as_ref().clone())
        })
    }

    #[cfg(test)]
    pub(crate) fn turn_info(&self, caller: &CallerContext, id: &TurnId) -> Result<TurnInfo, Fault> {
        self.read_state(caller, |s| {
            s.runner
                .active
                .as_ref()
                .filter(|a| &a.info.id == id)
                .map(|a| a.info.clone())
                .or_else(|| s.runner.completed.get(id).map(|r| r.info.clone()))
                .ok_or_else(|| {
                    err(
                        FaultKind::SessionTurnNotFound,
                        "Turn is not held by this Session",
                    )
                })
        })
    }

    #[cfg(test)]
    pub(crate) fn turns(&self, caller: &CallerContext) -> Result<Vec<TurnInfo>, Fault> {
        self.read_state(caller, |s| {
            let mut turns: Vec<_> = s
                .runner
                .completion_order
                .iter()
                .filter_map(|id| s.runner.completed.get(id).map(|r| r.info.clone()))
                .collect();
            if let Some(a) = &s.runner.active {
                turns.push(a.info.clone());
            }
            Ok(turns)
        })
    }

    #[cfg(test)]
    pub(crate) fn turn_result(
        &self,
        caller: &CallerContext,
        id: &TurnId,
    ) -> Result<TurnResult, Fault> {
        self.read_state(caller, |s| {
            s.runner
                .completed
                .get(id)
                .map(|h| h.result.clone())
                .ok_or_else(|| {
                    err(
                        FaultKind::SessionTurnNotFound,
                        "completed Turn result is not held by this Session",
                    )
                })
        })
    }

    #[cfg(test)]
    pub(crate) async fn wait_turn(
        &self,
        caller: &CallerContext,
        id: &TurnId,
    ) -> Result<TurnResult, Fault> {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.turn_info(caller, id)?.state == TurnState::Finished {
                return self.turn_result(caller, id);
            }
            notified.await;
        }
    }

    pub(crate) fn input_list(&self, caller: &CallerContext) -> Result<InputList, Fault> {
        self.read_state(caller, |s| {
            Ok(InputList {
                host_id: self.host_id.clone(),
                host_incarnation: self.incarnation.clone(),
                agent_id: s.binding.agent_id.clone(),
                session_id: self.id.clone(),
                controller_revision: s.controller_revision,
                next_step: s.inbox.user.next_step_records(),
                next_turn: s.inbox.user.next_turn_records(),
                agent_next_step: s.inbox.agent.next_step_records(),
                agent_next_turn: s.inbox.agent.next_turn_records(),
            })
        })
    }
}

#[cfg(test)]
mod tests;
