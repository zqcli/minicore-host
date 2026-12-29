//! Same-session branch navigation, tree indexing, and fork export.
use super::*;
use crate::storage::HistoryTree;
use crate::{SessionTreeData, SessionTreeSelectionData};

impl SessionController {
    pub(in crate::session) async fn checkpoint_tree(&self) {
        if self.backend.mode() != StorageMode::Persistent {
            return;
        }
        let checkpoint = {
            let state = self.lock();
            if state.transcript.records.is_none()
                || state.transcript.flushed_position != state.transcript.position
            {
                return;
            }
            crate::backend::TreeCheckpoint {
                records_len: state.transcript.position,
                tree: Arc::clone(&state.transcript.tree),
            }
        };
        self.backend.checkpoint_tree(checkpoint).await;
    }

    pub(crate) async fn tree(
        &self,
        caller: &CallerContext,
        request: SessionTreeRequest,
    ) -> Result<SessionTreeData, Fault> {
        if request.limit == 0 || request.limit > SessionTreeRequest::MAX_LIMIT {
            return Err(err(
                FaultKind::SessionHistoryCursorInvalid,
                "tree limit must be 1..=256",
            ));
        }
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some(page) = self.read_state(caller, |s| {
                Ok(s.transcript
                    .records
                    .as_ref()
                    .map(|_| s.transcript.tree.page(request)))
            })? {
                return Ok(page);
            }
            if let Some(page) = self.backend.tree_page(request).await? {
                return self.read_state(caller, |s| {
                    Ok(if s.transcript.records.is_some() {
                        s.transcript.tree.page(request)
                    } else {
                        page
                    })
                });
            }
            if let Some(page) = self.read_state(caller, |s| {
                Ok(tree_index(&s.transcript).map(|t| t.page(request)))
            })? {
                return Ok(page);
            }
            let records = self.backend.read_cold().await?;
            let indexed = match records {
                Some(r) => Some(
                    tokio::task::spawn_blocking(move || HistoryTree::from_records(&r))
                        .await
                        .map_err(|_| {
                            err(
                                FaultKind::SessionHistoryLoadFailed,
                                "tree index worker did not return",
                            )
                        })?
                        .map_err(|e| err(FaultKind::SessionHistoryLoadFailed, e.to_string()))?,
                ),
                None => None,
            };
            let ready = self.read_state(caller, |s| {
                if tree_index(&s.transcript).is_some() {
                    return Ok(true);
                }
                if let Some(idx) = indexed {
                    s.transcript.cold_tree = Some(idx);
                    return Ok(true);
                }
                if !s.runner.preparing {
                    return Err(err(FaultKind::SessionBusy, "history is being loaded"));
                }
                Ok(false)
            })?;
            if !ready {
                changed.await;
            }
        }
    }

    pub(crate) async fn tree_select(
        self: &Arc<Self>,
        caller: &CallerContext,
        request: SessionTreeSelectRequest,
    ) -> Result<SessionTreeSelectionData, Fault> {
        self.ensure_executor()?;
        let (done, finished) = tokio::sync::oneshot::channel();
        self.access.accept(caller, || {
            let mut state = self.lock();
            let revision = Self::check_binding(&state, request.binding)?;
            tree_idle(&state)?;
            if state.external.has_remote() && !request.edit_prompt {
                return Err(err(
                    FaultKind::SessionTreeUnsupported,
                    "cannot change the route while a remote session exists or creation is protected; use /fork or /new",
                ));
            }
            state.runner.preparing = true;
            let owner = Arc::clone(self);
            let executor = state
                .runner
                .executor
                .as_ref()
                .expect("checked executor")
                .clone();
            state.runner.append_task = Some(executor.spawn(async move {
                let result = owner.select_tree_owned(request, revision).await;
                {
                    let mut s = owner.lock();
                    s.runner.preparing = false;
                    Self::finish_memory_close(&mut s);
                    owner.publish(&mut s);
                }
                owner.wake();
                let _ = done.send(result);
            }));
            self.publish(&mut state);
            Ok(())
        })?;
        finished.await.map_err(|_| {
            err(
                FaultKind::SessionInternalUnexpected,
                "tree selection worker did not return",
            )
        })?
    }

    async fn select_tree_owned(
        self: &Arc<Self>,
        request: SessionTreeSelectRequest,
        binding_revision: BindingRevision,
    ) -> Result<SessionTreeSelectionData, Fault> {
        // A standalone controller has no Host-owned outgoing work.
        if self
            .access
            .host_owned()
            .is_ok_and(|host| host.collaboration.has_outgoing_active_for_tree(&self.id))
        {
            return Err(err(
                FaultKind::SessionDelegationActive,
                "Cannot change branches with active outgoing delegations",
            ));
        }
        let needs_load = self.lock().transcript.records.is_none();
        let loaded = if needs_load {
            Some(self.backend.load().await?)
        } else {
            None
        };
        let _guard = self.append_lock.lock().await;
        let (record, draft) = {
            let mut state = self.lock();
            Self::check_binding(&state, BindingExpectation::Revision { binding_revision })?;
            Self::open(&state)?;
            if let Some(records) = loaded {
                state.replace_history_locked(records)?;
                state.transcript.loaded = true;
            }
            let (entry, prompt) = state
                .transcript
                .tree
                .selection_entry(request.anchor.as_ref(), request.edit_prompt)
                .map_err(|_| anchor_missing())?;
            let draft = prompt
                .map(|position| {
                    read_prompt(
                        state.transcript.records.as_deref().expect("loaded records"),
                        position,
                    )
                })
                .transpose()?;
            if state.external.has_remote() {
                return Ok(SessionTreeSelectionData {
                    selected: state.transcript.tree.selected().cloned(),
                    draft,
                    read_only: true,
                });
            }
            let mut record = HistoryRecord::new(self.id.clone(), state.transcript.position, entry);
            record.execution = Some(execution_origin(&state));
            (record, draft)
        };
        let position = record.position;
        let edit_prompt = request.edit_prompt;
        if let Err(fault) =
            append::checked_save(async { self.backend.append(vec![record.clone()]).await }).await
        {
            let failed_record = {
                let mut state = self.lock();
                if state.lifecycle.block_reason.is_none() {
                    state.lifecycle.block_reason = Some(fault.clone());
                }
                self.publish(&mut state);
                diagnostics::history_failed(
                    diagnostic::session_context(&self.identity()),
                    &fault,
                    "tree_select",
                    state.controller_revision,
                )
                .published(state.controller_revision, state.runner_revision)
            };
            failed_record.emit();
            return Err(fault);
        }
        let (selected, last_finished) =
            {
                let mut state = self.lock();
                state.transcript.push_record(record)?;
                state.transcript.flushed_position = state.transcript.position;
                state.runner.last_visible_result = None;
                let records = state.transcript.records.as_deref().expect("loaded records");
                let last_finished = state.transcript.tree.route().iter().rev().find_map(|&i| {
                    match &records[i].entry {
                        HistoryEntry::TurnFinished {
                            turn_id, outcome, ..
                        } => Some((turn_id.clone(), *outcome)),
                        _ => None,
                    }
                });
                state.runner.last_outcome = last_finished.as_ref().map(|(_, outcome)| *outcome);
                state.transcript.rebuild_context()?;
                state.transcript.loaded = true;
                state.transcript.cold_cache = None;
                state.transcript.cold_tree = None;
                self.publish(&mut state);
                (state.transcript.tree.selected().cloned(), last_finished)
            };
        self.checkpoint_tree().await;
        diagnostics::session_branch_selected(
            &self.identity(),
            last_finished.as_ref().map(|(id, _)| id),
            edit_prompt,
            position,
        )
        .emit();
        Ok(SessionTreeSelectionData {
            selected,
            draft,
            read_only: false,
        })
    }

    pub(crate) async fn export_for_fork(
        &self,
        caller: &CallerContext,
        anchor: Option<SessionTreeAnchor>,
        binding: BindingExpectation,
    ) -> Result<ForkHistory, Fault> {
        let (binding_revision, retained) = self.read_state(caller, |s| {
            let revision = Self::check_binding(s, binding)?;
            tree_idle(s)?;
            let rows = s
                .transcript
                .records
                .as_ref()
                .map(|r| branch_export(r, &s.transcript.tree, anchor.as_ref()))
                .transpose()?;
            Ok((revision, rows))
        })?;
        if let Some(records) = retained {
            return Ok(records);
        }
        let records = self
            .backend
            .read_cold()
            .await?
            .ok_or_else(|| err(FaultKind::SessionBusy, "history is loading"))?;
        let tree = HistoryTree::from_records(&records)
            .map_err(|e| err(FaultKind::SessionHistoryLoadFailed, e.to_string()))?;
        self.read_state(caller, |s| {
            Self::check_binding(s, BindingExpectation::Revision { binding_revision })?;
            tree_idle(s)?;
            if let Some(cur) = &s.transcript.records {
                branch_export(cur, &s.transcript.tree, anchor.as_ref())
            } else {
                branch_export(&records, &tree, anchor.as_ref())
            }
        })
    }

    pub(crate) fn with_fork_history(
        self: Arc<Self>,
        records: Vec<HistoryRecord>,
    ) -> Result<Arc<Self>, Fault> {
        if let Some(memory) =
            (self.backend.as_ref() as &dyn std::any::Any).downcast_ref::<crate::MemoryHistory>()
        {
            memory.seed(records.clone());
        }
        {
            let mut state = self.lock();
            let (count, preview, outcome) = (
                records.len() as u64,
                Self::history_preview(&records),
                Self::history_last_outcome(&records),
            );
            state.replace_history_locked(records)?;
            state.transcript.inherited_len = count;
            state.info.first_user_preview = preview;
            state.runner.last_outcome = outcome;
            state.transcript.loaded = true;
        }
        Ok(self)
    }

    pub(crate) fn history_preview(records: &[HistoryRecord]) -> Option<String> {
        records.iter().find_map(|r| match &r.entry {
            HistoryEntry::Input {
                source: MessageSource::User {},
                user,
                ..
            } => Some(input::first_user_preview(user.input.as_text())),
            _ => None,
        })
    }

    pub(crate) fn history_last_outcome(records: &[HistoryRecord]) -> Option<TurnOutcome> {
        records.iter().rev().find_map(|r| match &r.entry {
            HistoryEntry::TurnFinished { outcome, .. } => Some(*outcome),
            _ => None,
        })
    }
}

fn tree_index(t: &TranscriptState) -> Option<&HistoryTree> {
    if t.records.is_some() {
        Some(&t.tree)
    } else {
        t.cold_tree.as_ref()
    }
}

fn tree_idle(state: &SessionState) -> Result<(), Fault> {
    SessionController::open(state)?;
    if state.runner.active.is_some()
        || state.initial_delivery_pending
        || state.metadata.update_saving != 0
        || state.lifecycle.block_reason.is_some()
        || state.transcript.flushed_position != state.transcript.position
        || state.runner.preparing
        || state.compactor.active.is_some()
        || state.inbox.has_any_input()
        || state.pending_settlements > 0
    {
        return Err(err(
            FaultKind::SessionBusy,
            "tree navigation requires an idle Session with no queued input or pending work",
        ));
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct ForkHistory {
    pub records: Vec<HistoryRecord>,
    pub draft: Option<String>,
}

fn read_prompt(records: &[HistoryRecord], position: usize) -> Result<String, Fault> {
    match &records.get(position).ok_or_else(anchor_missing)?.entry {
        HistoryEntry::Input { user, .. } => Ok(user.input.as_text().to_owned()),
        _ => Err(anchor_missing()),
    }
}

fn branch_export(
    records: &[HistoryRecord],
    tree: &HistoryTree,
    anchor: Option<&SessionTreeAnchor>,
) -> Result<ForkHistory, Fault> {
    let (route, draft_position) = tree.route_to(anchor).map_err(|_| anchor_missing())?;
    let draft = draft_position
        .map(|p| read_prompt(records, p))
        .transpose()?;
    let records = route
        .into_iter()
        .enumerate()
        .map(|(pos, src)| {
            let mut r = records[src].clone();
            r.position = pos as u64;
            if let HistoryEntry::Compaction {
                source_position, ..
            } = &mut r.entry
            {
                *source_position = pos as u64;
            }
            r
        })
        .collect();
    Ok(ForkHistory { records, draft })
}

fn anchor_missing() -> Fault {
    err(
        FaultKind::SessionTurnNotFound,
        "tree anchor is not a selectable message or completed Turn",
    )
}
