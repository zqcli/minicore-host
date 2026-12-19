//! Read-only Session context and occupancy projection.
use super::*;
use crate::context::*;
use crate::session::compactor::ProjectionAtSource;
use crate::usage::{is_unmetered_tool_wave, is_zero_placeholder};

impl SessionController {
    pub(crate) fn attach_agent_prompts(
        &self,
        prompts: SharedAgentPrompts,
        inheritance: PromptInheritance,
    ) {
        *self.agent_prompts.lock().expect("agent prompts poisoned") = Some(prompts);
        self.lock().compactor.prompt_inheritance = inheritance;
    }

    pub(crate) fn fork_info(
        &self,
        caller: &CallerContext,
    ) -> Result<(SessionInfo, PromptInheritance), Fault> {
        self.read_state(caller, |s| {
            Ok((s.info.clone(), s.compactor.prompt_inheritance))
        })
    }

    pub(crate) fn set_source_revision(&self, revision: ConfigRevision) {
        self.lock().info.agent_config_revision = revision;
    }

    pub(in crate::session) fn refresh_prompts_after_compaction_locked(
        self: &Arc<Self>,
        state: &mut SessionState,
    ) -> bool {
        if let Some(shared) = self
            .agent_prompts
            .lock()
            .expect("agent prompts poisoned")
            .clone()
        {
            let (role, instructions) = shared.lock().expect("agent prompts poisoned").clone();
            let mut next = state.info.config.clone();
            if state.compactor.prompt_inheritance.role {
                next.role = role;
            }
            if state.compactor.prompt_inheritance.instructions {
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
        // Compaction changes the history prefix even when prompts are unchanged.
        !state.lifecycle.released && !state.lifecycle.reclaimed
    }

    pub(crate) async fn context(
        &self,
        caller: &CallerContext,
    ) -> Result<SessionContextSnapshot, Fault> {
        let (mut snapshot, saved) = self.access.read(caller, || {
            let state = self.lock();
            if state.lifecycle.reclaimed {
                return Err(err(
                    FaultKind::AgentSessionNotFound,
                    "memory Session has been reclaimed",
                ));
            }
            let saved = confirmed_reference(&state).map(|reference| {
                let instance = state
                    .external
                    .process_local
                    .as_ref()
                    .map(|p| p.extension_instance_id);
                (reference.clone(), instance)
            });
            Ok((self.context_snapshot(&state), saved))
        })?;
        let source = &snapshot.data.source;
        if source.is_external()
            && snapshot
                .data
                .active_turn
                .as_ref()
                .is_none_or(|turn| turn.context_used_tokens.is_none())
            && !self
                .resources_owned()
                .and_then(|owner| owner.current())
                .is_ok_and(|resolver| {
                    let domain = resolver.external_resume_domain(source);
                    let Some((reference, expected_instance)) = saved else {
                        return domain.accepts(None);
                    };
                    resolver
                        .external_resume_binding(source)
                        .is_some_and(|(caps, instance)| {
                            caps.accepts_checkpoint(
                                source,
                                &domain,
                                instance,
                                &reference,
                                expected_instance,
                            )
                        })
                })
        {
            snapshot.data.occupancy = None;
        }
        Ok(snapshot)
    }

    fn context_snapshot(&self, state: &SessionState) -> SessionContextSnapshot {
        let source = state.info.config.source.clone();
        let active_turn = state.runner.active.as_ref().map(|a| ContextTurnBinding {
            turn_id: a.info.id.clone(),
            load_id: a.info.load_id.clone(),
            config_revision: a.info.config_revision,
            model: a.context_binding.model.clone(),
            reasoning: a.context_binding.reasoning,
            compaction_settings: a.context_binding.compaction_settings.clone(),
            context_used_tokens: a
                .info
                .context_used_tokens
                .filter(|_| a.binding_epoch == state.binding_epoch),
            context_window_tokens: a
                .info
                .context_window_tokens
                .filter(|_| a.binding_epoch == state.binding_epoch),
        });
        let active_model = active_turn
            .as_ref()
            .map_or(state.info.config.model.as_str(), |t| t.model.model.as_str());
        let history = state.transcript.records.as_ref().map(|_| {
            let mut origins = state
                .transcript
                .assistant_origins(state.legacy_origin.as_ref())
                .peekable();
            context_history_with_origins(
                state.transcript.position,
                &state.transcript.runtime_items,
                |index| {
                    origins
                        .next_if(|(i, _)| *i == index)
                        .and_then(|(_, origin)| origin)
                        .map_or((UsageScope::Unknown, false), |origin| {
                            (
                                origin.usage_scope,
                                origin.agent_id == state.binding.agent_id
                                    && origin.source == source,
                            )
                        })
                },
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

fn confirmed_reference(state: &SessionState) -> Option<&ExternalSessionRef> {
    match state.external.current() {
        ExternalContinuity::Confirmed {
            reference,
            binding_revision,
            route_generation,
            ..
        } if *binding_revision == state.binding.binding_revision
            && reference.external_agent == state.info.config.source
            && (!state.transcript.loaded
                || *route_generation == state.transcript.tree.generation()) =>
        {
            Some(reference)
        }
        _ => None,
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
                let ref_ = confirmed_reference(state)?;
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

#[cfg(test)]
fn context_history(
    position: u64,
    raw: &[HistoryItem],
    source: &AgentSource,
    active_model: &str,
    projection: Option<&ProjectionAtSource>,
) -> ContextHistory {
    context_history_with_origins(
        position,
        raw,
        |_| (UsageScope::for_source(source), true),
        active_model,
        projection,
    )
}

fn context_history_with_origins(
    position: u64,
    raw: &[HistoryItem],
    mut origin: impl FnMut(usize) -> (UsageScope, bool),
    active_model: &str,
    projection: Option<&ProjectionAtSource>,
) -> ContextHistory {
    let usage_from = projection.map_or(0, |p| p.source_items as u64);
    let projection = projection.map(|p| &p.marker);
    let covered = projection.map_or(0, |p| p.covered_items);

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
            let (scope, same_executor) = origin(index);
            if scope == UsageScope::TurnAggregate
                && (is_unmetered_tool_wave(r) || is_zero_placeholder(&r.usage))
            {
                return None;
            }
            Some(ContextResponseUsage {
                raw_item_index: index as u64,
                model: r.model.clone(),
                covered_by_compaction: (index as u64) < covered,
                predates_compaction: (index as u64) < usage_from,
                scope,
                valid_for_current_context: same_executor
                    && scope == UsageScope::SingleRequest
                    && (index as u64) >= usage_from
                    && r.model.as_str() == active_model,
                usage: r.usage.with_provider_token_parts(None, None),
                prompt_tokens: usage_prompt_tokens(&r.usage),
                generated_tokens: usage_generated_tokens(&r.usage),
            })
        }),
    }
}

#[cfg(test)]
#[path = "../context_tests.rs"]
mod tests;
