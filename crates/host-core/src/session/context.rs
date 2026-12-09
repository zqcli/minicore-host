use super::compaction::ProjectionAtSource;
use super::*;
use crate::context::*;

impl SessionController {
    /// A pure owner snapshot: no file/resource reads, prompt preparation,
    /// Runner loading, input consumption, or changes to save/execution state.
    pub(crate) async fn context(
        &self,
        caller: &CallerContext,
    ) -> Result<SessionContextSnapshot, Fault> {
        self.access.read(caller, || {
            let state = self.state.lock().expect("Session mutex poisoned");
            visible_context(&state)?;
            Ok(self.context_snapshot(&state))
        })
    }

    fn context_snapshot(&self, state: &SessionState) -> SessionContextSnapshot {
        let source = state.info.config.source;
        let active_turn = state.active.as_ref().map(|active| ContextTurnBinding {
            turn_id: active.info.id.clone(),
            load_id: active.info.load_id.clone(),
            config_revision: active.info.config_revision,
            model: active.context_binding.model.clone(),
            reasoning: active.context_binding.reasoning,
            compaction_settings: active.context_binding.compaction_settings.clone(),
            context_used_tokens: active.info.context_used_tokens,
            context_window_tokens: active.info.context_window_tokens,
        });
        let active_model = active_turn
            .as_ref()
            .map_or(state.info.config.model.as_str(), |turn| {
                turn.model.model.as_str()
            });
        let history = state.readable_history.as_ref().map(|_| {
            context_history(
                state.history_position,
                &state.history,
                source,
                active_model,
                state.projection.as_ref(),
            )
        });
        let occupancy =
            context_occupancy(state, active_turn.as_ref(), active_model, history.as_ref());
        SessionContextSnapshot {
            source: self.identity(),
            data: SessionContextData {
                controller_revision: state.controller_revision,
                residency: state.residency,
                load_id: state.load_id.clone(),
                history_loaded: state.history_loaded,
                config_revision: state.info.config_revision,
                model: state.info.config.model.clone(),
                source,
                occupancy: Some(occupancy),
                reasoning: state.info.config.reasoning,
                compaction_settings: state.info.config.execution.compaction.clone(),
                active_turn,
                queued_inputs: ContextQueuedInputs {
                    next_step: state.user_inputs.next_step_len() as u64,
                    next_turn: state.user_inputs.next_turn_len() as u64,
                    agent_next_step: state.agent_inputs.next_step_len() as u64,
                    agent_next_turn: state.agent_inputs.next_turn_len() as u64,
                },
                history,
                compaction: state
                    .compaction
                    .as_ref()
                    .map(|work| work.activity.clone())
                    .or_else(|| state.last_compaction.clone()),
                history_save: ContextHistorySave {
                    pending: state.history_work.is_some(),
                    running: state.history_work.as_ref().is_some_and(|work| work.running),
                    fault: state
                        .history_work
                        .as_ref()
                        .and_then(|work| work.fault.clone()),
                },
                block_reason: state.block_reason.clone(),
            },
        }
    }
}

fn visible_context(state: &SessionState) -> Result<(), Fault> {
    if state.reclaimed {
        Err(Fault::new(
            FaultKind::AgentSessionNotFound,
            "memory Session has been reclaimed",
        ))
    } else {
        Ok(())
    }
}

fn context_occupancy(
    state: &SessionState,
    active_turn: Option<&ContextTurnBinding>,
    active_model: &str,
    history: Option<&ContextHistory>,
) -> ContextOccupancy {
    let active_window = active_turn.map(|turn| turn.model.context_window);
    if state.info.config.source.is_native() {
        if let Some(used_tokens) = history
            .and_then(|history| history.latest_response.as_ref())
            .filter(|response| response.valid_for_current_context)
            .and_then(|response| response.prompt_tokens)
        {
            return ContextOccupancy {
                used_tokens: Some(used_tokens),
                window_tokens: active_window,
                source: ContextOccupancySource::LastRequest,
            };
        }
    } else {
        let live = active_turn
            .and_then(|turn| Some((turn.context_used_tokens?, turn.context_window_tokens)));
        let reported = live.or_else(|| {
            let snapshot = state.external_context.as_ref()?;
            let reference = state.external_session.as_ref()?;
            (snapshot.model.as_str() == active_model
                && snapshot.external_session_id == reference.session_id)
                .then_some((snapshot.used_tokens, snapshot.window_tokens))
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
    // A request from the retained suffix can predate the summary as well.
    let usage_from = projection.map_or(0, |projection| projection.source_items as u64);
    let projection = projection.map(|projection| &projection.marker);
    let covered = projection.map_or(0, |projection| projection.covered_items);
    let scope = UsageScope::for_source(source);
    ContextHistory {
        position,
        raw_items: raw.len() as u64,
        effective_items: raw.len() as u64 - covered + u64::from(projection.is_some()),
        projection: projection.map(|projection| ContextProjection {
            source_position: projection.source_position,
            covered_items: projection.covered_items,
            summary: projection.summary.clone(),
        }),
        latest_response: raw.iter().enumerate().rev().find_map(|(index, item)| {
            let HistoryItem::Assistant(response) = item else {
                return None;
            };
            if !source.is_native() && is_zero_placeholder_usage(&response.usage) {
                return None;
            }
            Some(ContextResponseUsage {
                raw_item_index: index as u64,
                model: response.model.clone(),
                covered_by_compaction: (index as u64) < covered,
                predates_compaction: (index as u64) < usage_from,
                scope,
                valid_for_current_context: scope == UsageScope::SingleRequest
                    && (index as u64) >= usage_from
                    && response.model.as_str() == active_model,
                usage: response.usage.with_provider_token_parts(None, None),
                prompt_tokens: usage_prompt_tokens(&response.usage),
                generated_tokens: usage_generated_tokens(&response.usage),
            })
        }),
    }
}

fn is_zero_placeholder_usage(usage: &minicore_host_runtime::model::Usage) -> bool {
    usage.provider_total_tokens() == Some(0)
        && usage.provider_input_tokens() == Some(0)
        && usage.provider_output_tokens() == Some(0)
        && usage.input_tokens() == Some(0)
        && usage.output_tokens() == Some(0)
        && usage.reasoning_tokens() == Some(0)
        && usage.cache_read_tokens() == Some(0)
        && usage.cache_write_tokens() == Some(0)
}

#[cfg(test)]
#[path = "context_tests.rs"]
mod tests;
