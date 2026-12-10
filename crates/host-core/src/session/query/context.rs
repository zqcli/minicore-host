//! Read-only Session context and occupancy projection.
use super::*;
use crate::context::*;
use crate::session::compactor::ProjectionAtSource;

impl SessionController {
    pub(crate) fn attach_agent_prompts(
        &self,
        prompts: SharedAgentPrompts,
        sync_role: bool,
        sync_instructions: bool,
    ) {
        *self.agent_prompts.lock().expect("agent prompts poisoned") = Some(prompts);
        let mut s = self.lock();
        s.compactor.sync_role = sync_role;
        s.compactor.sync_instructions = sync_instructions;
    }

    pub(crate) fn compaction_prompt_sync_flags(&self) -> (bool, bool) {
        let s = self.lock();
        (s.compactor.sync_role, s.compactor.sync_instructions)
    }

    pub(crate) fn set_source_revision(&self, revision: ConfigRevision) {
        self.lock().info.agent_config_revision = revision;
    }

    pub(in crate::session) fn refresh_prompts_after_compaction_locked(
        self: &Arc<Self>,
        state: &mut SessionState,
    ) {
        if let Some(shared) = self
            .agent_prompts
            .lock()
            .expect("agent prompts poisoned")
            .clone()
        {
            let (role, instructions) = shared.lock().expect("agent prompts poisoned").clone();
            let mut next = state.info.config.clone();
            if state.compactor.sync_role {
                next.role = role;
            }
            if state.compactor.sync_instructions {
                next.instructions = instructions;
            }
            if next != state.info.config {
                let bump = state.info.mode == StorageMode::Memory
                    || state
                        .metadata
                        .record_base
                        .as_ref()
                        .is_some_and(|b| b.data.config_revision == state.info.config_revision);
                if bump && let Some(rev) = state.info.config_revision.checked_add(1) {
                    state.info.config_revision = rev;
                }
                state.info.config = next.clone();
                if let Some(active) = state.runner.active.as_mut() {
                    active.info.config = next;
                    active.info.config_revision = state.info.config_revision;
                }
                self.checkpoint_activity_locked(state);
            }
        }
        if let Ok(resolver) = self.resources_owned() {
            resolver.invalidate_session_prefix(&self.id);
        }
    }

    pub(crate) async fn context(
        &self,
        caller: &CallerContext,
    ) -> Result<SessionContextSnapshot, Fault> {
        self.access.read(caller, || {
            let state = self.lock();
            if state.lifecycle.reclaimed {
                return Err(err(
                    FaultKind::AgentSessionNotFound,
                    "memory Session has been reclaimed",
                ));
            }
            Ok(self.context_snapshot(&state))
        })
    }

    fn context_snapshot(&self, state: &SessionState) -> SessionContextSnapshot {
        let source = state.info.config.source;
        let active_turn = state.runner.active.as_ref().map(|a| ContextTurnBinding {
            turn_id: a.info.id.clone(),
            load_id: a.info.load_id.clone(),
            config_revision: a.info.config_revision,
            model: a.context_binding.model.clone(),
            reasoning: a.context_binding.reasoning,
            compaction_settings: a.context_binding.compaction_settings.clone(),
            context_used_tokens: a.info.context_used_tokens,
            context_window_tokens: a.info.context_window_tokens,
        });
        let active_model = active_turn
            .as_ref()
            .map_or(state.info.config.model.as_str(), |t| t.model.model.as_str());
        let history = state.transcript.records.as_ref().map(|_| {
            context_history(
                state.transcript.position,
                &state.transcript.runtime_items,
                source,
                active_model,
                state.transcript.projection.as_ref(),
            )
        });
        let occupancy =
            context_occupancy(state, active_turn.as_ref(), active_model, history.as_ref());
        SessionContextSnapshot {
            source: self.identity(),
            data: SessionContextData {
                controller_revision: state.controller_revision,
                residency: state.lifecycle.residency,
                load_id: state.lifecycle.load_id.clone(),
                history_loaded: state.transcript.loaded,
                config_revision: state.info.config_revision,
                model: state.info.config.model.clone(),
                source,
                occupancy: Some(occupancy),
                reasoning: state.info.config.reasoning,
                compaction_settings: state.info.config.execution.compaction.clone(),
                active_turn,
                queued_inputs: ContextQueuedInputs {
                    next_step: state.inbox.user.next_step_len() as u64,
                    next_turn: state.inbox.user.next_turn_len() as u64,
                    agent_next_step: state.inbox.agent.next_step_len() as u64,
                    agent_next_turn: state.inbox.agent.next_turn_len() as u64,
                },
                history,
                compaction: state
                    .compactor
                    .active
                    .as_ref()
                    .map(|w| w.activity.clone())
                    .or_else(|| state.compactor.last.clone()),
                block_reason: state.lifecycle.block_reason.clone(),
            },
        }
    }
}

fn context_occupancy(
    state: &SessionState,
    active_turn: Option<&ContextTurnBinding>,
    active_model: &str,
    history: Option<&ContextHistory>,
) -> ContextOccupancy {
    let active_window = active_turn.map(|t| t.model.context_window);
    if state.info.config.source.is_native() {
        if let Some(used_tokens) = history
            .and_then(|h| h.latest_response.as_ref())
            .filter(|r| r.valid_for_current_context)
            .and_then(|r| r.prompt_tokens)
        {
            return ContextOccupancy {
                used_tokens: Some(used_tokens),
                window_tokens: active_window,
                source: ContextOccupancySource::LastRequest,
            };
        }
    } else {
        let reported = active_turn
            .and_then(|t| Some((t.context_used_tokens?, t.context_window_tokens)))
            .or_else(|| {
                let snap = state.external.context.as_ref()?;
                let ref_ = state.external.session.as_ref()?;
                (snap.model.as_str() == active_model && snap.external_session_id == ref_.session_id)
                    .then_some((snap.used_tokens, snap.window_tokens))
            });
        if let Some((used_tokens, window_tokens)) = reported {
            return ContextOccupancy {
                used_tokens: Some(used_tokens),
                window_tokens: window_tokens.or(active_window),
                source: ContextOccupancySource::ExternalReported,
            };
        }
    }
    ContextOccupancy {
        used_tokens: None,
        window_tokens: active_window,
        source: ContextOccupancySource::Unknown,
    }
}

fn context_history(
    position: u64,
    raw: &[HistoryItem],
    source: AgentSource,
    active_model: &str,
    projection: Option<&ProjectionAtSource>,
) -> ContextHistory {
    let usage_from = projection.map_or(0, |p| p.source_items as u64);
    let projection = projection.map(|p| &p.marker);
    let covered = projection.map_or(0, |p| p.covered_items);
    let scope = UsageScope::for_source(source);
    ContextHistory {
        position,
        raw_items: raw.len() as u64,
        effective_items: raw.len() as u64 - covered + u64::from(projection.is_some()),
        projection: projection.map(|p| ContextProjection {
            source_position: p.source_position,
            covered_items: p.covered_items,
            summary: p.summary.clone(),
        }),
        latest_response: raw.iter().enumerate().rev().find_map(|(index, item)| {
            let HistoryItem::Assistant(r) = item else {
                return None;
            };
            if !source.is_native() && is_zero_placeholder_usage(&r.usage) {
                return None;
            }
            Some(ContextResponseUsage {
                raw_item_index: index as u64,
                model: r.model.clone(),
                covered_by_compaction: (index as u64) < covered,
                predates_compaction: (index as u64) < usage_from,
                scope,
                valid_for_current_context: scope == UsageScope::SingleRequest
                    && (index as u64) >= usage_from
                    && r.model.as_str() == active_model,
                usage: r.usage.with_provider_token_parts(None, None),
                prompt_tokens: usage_prompt_tokens(&r.usage),
                generated_tokens: usage_generated_tokens(&r.usage),
            })
        }),
    }
}

fn is_zero_placeholder_usage(u: &minicore_host_runtime::model::Usage) -> bool {
    [
        u.provider_total_tokens(),
        u.provider_input_tokens(),
        u.provider_output_tokens(),
        u.input_tokens(),
        u.output_tokens(),
        u.reasoning_tokens(),
        u.cache_read_tokens(),
        u.cache_write_tokens(),
    ]
    .into_iter()
    .all(|v| v == Some(0))
}

#[cfg(test)]
#[path = "../context_tests.rs"]
mod tests;
