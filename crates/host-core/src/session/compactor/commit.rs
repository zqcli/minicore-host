//! Direct backend append commit and settlement for compaction.
use super::*;
use crate::compaction::{self as engine, CompactionCandidate};
use crate::diagnostics::{self as diagnostic, Record};
use crate::storage::{CompactionProjection, UtilityUsageSample};
use minicore_host_runtime::model::Model;

struct PreparedCommit {
    record: HistoryRecord,
    projection: ProjectionAtSource,
    change: CompactionChange,
    diag: Record,
}

impl SessionController {
    pub(super) async fn commit_compaction(
        self: &Arc<Self>,
        binding: &CompactionBinding,
        candidate: &CompactionCandidate,
        model: &dyn Model,
    ) {
        let _guard = self.append_lock.lock().await;
        let prepared = match self.prepare_compaction_commit(binding, candidate, model) {
            Ok(v) => v,
            Err(fault) => {
                drop(_guard);
                self.fail_after_utility(binding, model, &candidate.utility_usage, fault)
                    .await;
                return;
            }
        };
        let (change, proj_at) = (prepared.change, prepared.projection);
        let ok = self
            .append_compaction_entry(
                binding,
                prepared.record,
                Some(prepared.diag),
                None,
                None,
                move |state| {
                    state.transcript.projection = Some(proj_at);
                    if let Some(a) = state.runner.active.as_mut() {
                        a.save_cursor = state.transcript.runtime_items.len();
                    }
                    CompactionOutcome::Compacted { change }
                },
            )
            .await;
        if ok {
            self.checkpoint_tree().await;
        }
    }

    fn prepare_compaction_commit(
        &self,
        binding: &CompactionBinding,
        candidate: &CompactionCandidate,
        model: &dyn Model,
    ) -> Result<PreparedCommit, Fault> {
        let mut state = self.lock();
        let work = state
            .compactor
            .active
            .as_ref()
            .filter(|w| &w.binding == binding)
            .ok_or_else(stale)?;
        if work.cancellation.is_cancelled()
            || state.lifecycle.host_stopping
            || !self.access.execution_allowed_owned()
            || state.lifecycle.lifecycle != SessionLifecycle::Open
        {
            return Err(failure("compaction cancelled before commit"));
        }
        let owner_ok = match binding {
            CompactionBinding::Manual {
                config_revision, ..
            } => {
                state.runner.active.is_none()
                    && !state.runner.preparing
                    && state.info.config_revision == *config_revision
            }
            CompactionBinding::Automatic {
                turn_id,
                load_id,
                loop_id,
                ..
            } => state.runner.active.as_ref().is_some_and(|a| {
                &a.info.id == turn_id
                    && &a.info.load_id == load_id
                    && a.loop_id == *loop_id
                    && a.info.state == TurnState::Running
            }),
        };
        let cov = state
            .transcript
            .projection
            .as_ref()
            .map_or(0, |p| p.marker.covered_items);
        if !owner_ok
            || state.transcript.position != candidate.source().revision
            || !candidate.matches(&work.source)
            || cov != work.previous_coverage
        {
            return Err(stale());
        }
        let covered = work.previous_coverage + candidate.covered().end as u64
            - u64::from(work.previous_coverage > 0);
        let source_position = state.transcript.position;
        let projection =
            CompactionProjection::new(source_position, covered, candidate.summary.clone());
        projection
            .validate(
                &state.transcript.runtime_items,
                source_position,
                work.previous_coverage,
            )
            .map_err(|e| failure(e.to_string()))?;
        let change = CompactionChange {
            source_position,
            covered_items: covered,
            before_tokens: candidate.before_tokens,
            after_tokens: candidate.after_tokens,
        };
        let recorded_at = Timestamp::now();
        let entry = projection
            .clone()
            .into_entry_with_tokens(Some(CompactionContextTokens {
                before_tokens: change.before_tokens,
                after_tokens: change.after_tokens,
            }));
        let mut record = HistoryRecord::at(self.id.clone(), source_position, recorded_at, entry);
        record.execution = Some(transcript::execution_origin(&state));
        attach_utility_usage(&mut record, model, &candidate.utility_usage);
        state.info.last_activity_at = state.info.last_activity_at.max(recorded_at);
        let proj_at = ProjectionAtSource {
            marker: projection,
            source_items: state.transcript.runtime_items.len(),
        };
        let active = state.compactor.active.as_mut().expect("checked work");
        active.activity.state = CompactionState::Committing {
            change: change.clone(),
        };
        let diag = diagnostics::compaction(
            &self.identity(),
            binding,
            &active.activity,
            diagnostics::CompactionEvent::Committing,
        );
        Ok(PreparedCommit {
            record,
            projection: proj_at,
            change,
            diag,
        })
    }

    pub(super) async fn fail_after_utility(
        self: &Arc<Self>,
        binding: &CompactionBinding,
        model: &dyn Model,
        usage: &[engine::UtilityUsage],
        fault: Fault,
    ) {
        let fault = fault.ensure_diagnostic_id();
        if !usage.iter().any(|s| s.usage.is_some()) {
            self.fail_compaction(binding, fault).await;
            return;
        }
        let _guard = self.append_lock.lock().await;
        let record = {
            let mut state = self.lock();
            let can_record = state.compactor.active.as_ref().is_some_and(|w| {
                &w.binding == binding
                    && !w.committing()
                    && state.transcript.position == w.source.revision
            });
            can_record.then(|| {
                let mut rec = HistoryRecord::new(
                    self.id.clone(),
                    state.transcript.position,
                    HistoryEntry::UtilityUsage,
                );
                rec.execution = Some(transcript::execution_origin(&state));
                attach_utility_usage(&mut rec, model, usage);
                state.info.last_activity_at = state.info.last_activity_at.max(rec.recorded_at);
                rec
            })
        };
        let Some(record) = record else {
            drop(_guard);
            self.fail_compaction(binding, stale()).await;
            return;
        };
        let f = fault.clone();
        self.append_compaction_entry(binding, record, None, Some(fault), None, move |_| {
            CompactionOutcome::Failed { fault: f }
        })
        .await;
    }

    pub(super) async fn append_compaction_entry(
        self: &Arc<Self>,
        binding: &CompactionBinding,
        entry: HistoryRecord,
        pre_diag: Option<Record>,
        force_err: Option<Fault>,
        after_append: Option<external::ExternalCommit>,
        on_ok: impl FnOnce(&mut SessionState) -> CompactionOutcome,
    ) -> bool {
        let (to_append, inherited, labels, ctx, pre) = {
            let mut state = self.lock();
            let mut to_append = state.transcript.unflush_tail();
            to_append.push(entry.clone());
            let (inherited, labels) = (
                state.transcript.inherited_len,
                Self::labels_from_state(&state, None),
            );
            self.checkpoint_activity_locked(&mut state);
            self.publish(&mut state);
            let pre =
                pre_diag.map(|d| d.published(state.controller_revision, state.runner_revision));
            (
                to_append,
                inherited,
                labels,
                diagnostics::compaction_context(&self.identity(), binding),
                pre,
            )
        };
        diagnostic::emit(pre);
        let usage_records = self.prepare_usage_records(&labels, inherited, &to_append);
        let save_res =
            transcript::append::checked_save(async { self.backend.append(to_append).await }).await;
        if save_res.is_ok() {
            self.push_filtered_usage_records(labels, usage_records);
        }
        let saved_ok = save_res.is_ok();
        let (diags, invalidate) = {
            // Prompt refresh changes Session config. Serialize publication with
            // pending metadata writes, without holding the lock during append.
            let _io = self.metadata_lock.lock().await;
            let save_res = save_res.and_then(|()| {
                let mut state = self.lock();
                state.transcript.push_record(entry)?;
                state.transcript.flushed_position = state.transcript.position;
                Ok(())
            });
            let save_res = match (save_res, after_append) {
                (Ok(()), Some(commit)) => self.publish_external_compaction(commit).await,
                (Err(fault), Some(commit)) => {
                    self.discard_external_compaction(commit.generation);
                    Err(fault)
                }
                (result, None) => result,
            };
            let mut state = self.lock();
            match save_res {
                Ok(()) => {
                    let outcome = on_ok(&mut state);
                    self.complete_compaction_locked(
                        &mut state,
                        binding,
                        outcome,
                        force_err.map_or(Ok(()), Err),
                    )
                }
                Err(err) => {
                    state.lifecycle.set_block_reason(err.clone());
                    let mut d = vec![
                        diagnostics::history_failed(
                            ctx,
                            &err,
                            "compaction",
                            state.controller_revision,
                        )
                        .published(state.controller_revision, state.runner_revision),
                    ];
                    let final_fault = force_err.unwrap_or(err);
                    let (finished, invalidate) = self.complete_compaction_locked(
                        &mut state,
                        binding,
                        CompactionOutcome::Failed {
                            fault: final_fault.clone(),
                        },
                        Err(final_fault),
                    );
                    d.extend(finished);
                    (d, invalidate)
                }
            }
        };
        if invalidate {
            self.finish_prefix_invalidation();
        }
        diagnostic::emit(diags);
        self.checkpoint_activity();
        saved_ok
    }

    pub(super) async fn fail_compaction(
        self: &Arc<Self>,
        binding: &CompactionBinding,
        fault: Fault,
    ) {
        let fault = fault.ensure_diagnostic_id();
        self.complete_compaction(
            binding,
            CompactionOutcome::Failed {
                fault: fault.clone(),
            },
            Err(fault),
        )
        .await;
    }

    pub(super) async fn complete_compaction(
        self: &Arc<Self>,
        binding: &CompactionBinding,
        result: CompactionOutcome,
        completion: Result<(), Fault>,
    ) {
        let (records, invalidate) = {
            let _io = self.metadata_lock.lock().await;
            self.complete_compaction_locked(&mut self.lock(), binding, result, completion)
        };
        if invalidate {
            self.finish_prefix_invalidation();
        }
        diagnostic::emit(records);
    }

    fn complete_compaction_locked(
        self: &Arc<Self>,
        state: &mut SessionState,
        binding: &CompactionBinding,
        mut result: CompactionOutcome,
        mut completion: Result<(), Fault>,
    ) -> (Vec<Record>, bool) {
        let Some(work) = state
            .compactor
            .active
            .as_ref()
            .filter(|w| &w.binding == binding)
        else {
            return (Vec::new(), false);
        };
        if work.committing()
            && !matches!(
                result,
                CompactionOutcome::Compacted { .. }
                    | CompactionOutcome::ExternalCompacted { .. }
                    | CompactionOutcome::Failed { .. }
            )
        {
            return (Vec::new(), false);
        }
        // Once dispatched, only the external backend can confirm cancellation.
        if !work.external_dispatched && !work.committing() && work.cancellation.is_cancelled() {
            result = CompactionOutcome::Cancelled {};
            completion = Err(failure("compaction cancelled"));
        }
        let mut work = state.compactor.active.take().expect("checked work");
        // Publish cleanup and completion together, including after a worker panic.
        if let Some(block) = work
            .unconfirmed_cleanup
            .as_ref()
            .and_then(|slot| slot.lock().unwrap_or_else(|e| e.into_inner()).take())
        {
            state.lifecycle.set_lifecycle_block(block);
        }
        work.activity.cancellation_requested |=
            work.cancellation.is_cancelled() && !work.committing();
        if let CompactionOutcome::Failed { fault } = &mut result {
            *fault = fault.clone().ensure_diagnostic_id();
            if let Err(e) = &mut completion
                && e.diagnostic_id().is_none()
            {
                *e = fault.clone();
            }
            if let CompactionBinding::Automatic {
                turn_id,
                load_id,
                loop_id,
                request_index,
            } = binding
                && let Some(a) = state.runner.active.as_mut().filter(|a| {
                    &a.info.id == turn_id
                        && &a.info.load_id == load_id
                        && a.loop_id == *loop_id
                        && a.info.requests == u64::from(*request_index)
                })
            {
                if a.info.outcome.is_some() {
                    a.info.cleanup_faults.push(fault.clone());
                } else {
                    a.claim_terminal(TurnOutcome::Failed, Some(fault.clone()));
                }
            }
        }
        if let CompactionBinding::Manual {
            operation_id,
            receipt_index,
            ..
        } = binding
        {
            state.compactor.finished_manual.insert(
                (operation_id.clone(), *receipt_index),
                FinishedManualCompaction {
                    outcome: result.clone(),
                    cancellation_requested: work.activity.cancellation_requested,
                },
            );
        }
        let invalidate = if matches!(
            work.activity.state,
            CompactionState::CommittingExternal { .. }
        ) || matches!(
            result,
            CompactionOutcome::Compacted { .. } | CompactionOutcome::ExternalCompacted { .. }
        ) || (matches!(binding, CompactionBinding::Manual { .. })
            && matches!(result, CompactionOutcome::Unchanged {}))
        {
            self.refresh_prompts_after_compaction_locked(state)
        } else {
            false
        };
        if invalidate {
            state.metadata.invalidating_prefix += 1;
        }
        work.activity.state = CompactionState::Finished { result };
        let record = diagnostics::compaction(
            &self.identity(),
            binding,
            &work.activity,
            diagnostics::CompactionEvent::Finished(work.started),
        );
        work.completion.send_replace(Some(completion));
        state.compactor.last = Some(work.activity.clone());
        let previous = state.lifecycle.lifecycle;
        Self::finish_memory_close(state);
        self.publish(state);
        let mut records = vec![record.published(state.controller_revision, state.runner_revision)];
        records.extend(self.closed_record(state, previous));
        (records, invalidate)
    }
}

fn attach_utility_usage(
    record: &mut HistoryRecord,
    model: &dyn Model,
    usage: &[engine::UtilityUsage],
) {
    record.usage_source = model.usage_source().cloned();
    record.usage_model = Some(model.descriptor().model_ref.clone());
    record.utility_usage = usage
        .iter()
        .map(|s| UtilityUsageSample::new(s.usage))
        .collect();
}
