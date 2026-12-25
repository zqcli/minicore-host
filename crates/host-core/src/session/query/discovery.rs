//! Discovery summaries and owned-work projections.
use super::*;
use crate::{OwnedCompactionWork, OwnedToolWork, SessionOwnedWork, SessionSummary, ToolCallState};

impl SessionController {
    pub(in crate::session) fn owned_work(state: &SessionState) -> Box<SessionOwnedWork> {
        let active = state.runner.active.as_ref();
        let tools = active
            .and_then(|a| state.live_output.turns.get(&a.info.id))
            .into_iter()
            .flat_map(|o| &o.tools)
            .filter(|(_, t)| t.data.state.state != ToolCallState::Finished)
            .map(|(id, t)| OwnedToolWork {
                tool_call_id: id.clone(),
                name: t.data.state.name.clone(),
                state: t.data.state.state,
            })
            .collect();
        Box::new(SessionOwnedWork {
            model: active.is_some_and(|a| {
                a.info.phase == Some(TurnPhase::Model) && a.info.outcome.is_none()
            }),
            tools,
            preparing: state.runner.preparing,
            compaction: state
                .compactor
                .active
                .as_ref()
                .map(|w| OwnedCompactionWork {
                    source: w.activity.source.clone(),
                    state: w.activity.state.clone(),
                    cancellation_requested: w.activity.cancellation_requested,
                }),
            tool_cleanup: active
                .is_some_and(|a| a.info.state == TurnState::Finalizing && a.tool_cleanup.pending()),
            scope_cleanup: state.team.is_root_scope
                && (state.team.root_sealed
                    || state
                        .team
                        .root_seal_token
                        .as_ref()
                        .is_some_and(|t| t.is_cancelled()))
                && state.team.root_close_hook.is_some(),
            result_handoff: state.team.handoff_pending,
        })
    }

    pub(crate) fn summary_for(
        &self,
        caller: &CallerContext,
        method: AutomationMethod,
    ) -> Result<Option<SessionSummary>, Fault> {
        self.access.read_allowed(caller, method, || {
            let state = self.lock();
            if state.lifecycle.reclaimed
                || caller.automation_policy().is_some_and(|policy| {
                    !policy.allows_agent(&state.binding.agent_id)
                        || !Self::is_automation_visible_locked(&state)
                })
            {
                return Ok(None);
            }
            let control = Self::control_facts(&state);
            let status = Self::session_status(&state, &control);
            Ok(Some(SessionSummary {
                origin: state.info.origin.clone(),
                created_at: state.info.created_at,
                last_activity_at: state.info.last_activity_at,
                workspace: state.info.config.workspace.clone(),
                model: state.info.config.model.clone(),
                reasoning: state.info.config.reasoning,
                role: state.info.config.role.name.clone(),
                id: self.id.clone(),
                agent_id: state.binding.agent_id.clone(),
                binding_revision: state.binding.binding_revision,
                title: state.info.title.clone(),
                first_user_preview: state.info.first_user_preview.clone(),
                tree_parent: state.info.tree_parent.clone(),
                forked_from: state.info.forked_from.clone(),
                mode: state.info.mode,
                config_revision: state.info.config_revision,
                lifecycle: state.lifecycle.lifecycle,
                status,
                last_outcome: state.runner.last_outcome,
                scheduling: control.scheduling,
                pause_reasons: control.pause_reasons,
                residency: state.lifecycle.residency,
                active_turn_id: state.runner.active.as_ref().map(|a| a.info.id.clone()),
                next_step: state.inbox.user.next_step_len(),
                next_turn: state.inbox.user.next_turn_len(),
                agent_next_step: state.inbox.agent.next_step_len(),
                agent_next_turn: state.inbox.agent.next_turn_len(),
                pending_interactions: usize::from(
                    state
                        .runner
                        .active
                        .as_ref()
                        .is_some_and(|a| a.pending_interaction.is_some()),
                ),
                owned_work: Self::owned_work(&state),
                block_reason: control.block_reason,
                deletion: state.lifecycle.deletion.as_ref().map(|d| d.data.clone()),
                end_reason: state.lifecycle.end_reason.clone(),
                delegated_by: state.info.delegated_by.clone(),
                delegation_root: state.info.delegation_root.clone(),
            }))
        })
    }
}
