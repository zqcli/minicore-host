//! Same-session branch navigation, tree indexing, and fork export.
use super::*;
use crate::storage::HistoryTree;
use crate::{SessionTreeData, SessionTreeNode, SessionTreeSelectionData};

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
            let total = state.transcript.tree.nodes().len();
            let page = crate::storage::TREE_INDEX_PAGE_SIZE as usize;
            let start = total.saturating_sub(1) / page * page;
            crate::backend::TreeCheckpoint {
                records_len: state.transcript.position,
                total_nodes: total as u64,
                selected: state.transcript.tree.selected().cloned(),
                selected_offset: state.transcript.tree.selected_offset(),
                tail: state.transcript.tree.index_nodes(start, total),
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
                    .map(|_| tree_page(&s.transcript.tree, request)))
            })? {
                return Ok(page);
            }
            if let Some(page) = self.backend.tree_page(request).await? {
                return self.read_state(caller, |s| {
                    Ok(if s.transcript.records.is_some() {
                        tree_page(&s.transcript.tree, request)
                    } else {
                        indexed_page(page)
                    })
                });
            }
            if let Some(page) = self.read_state(caller, |s| {
                Ok(tree_index(&s.transcript).map(|t| tree_page(t, request)))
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
            let reset = state.info.config.source.is_external()
                && matches!(
                    state.external.current(),
                    ExternalContinuity::Confirmed { .. }
                );
            if reset && !request.reset_remote {
                return Err(err(
                    FaultKind::SessionTreeUnsupported,
                    "selecting another route requires resetting the confirmed remote session",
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
                let result = owner.select_tree_owned(request, revision, reset).await;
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
        remote_reset: bool,
    ) -> Result<SessionTreeSelectionData, Fault> {
        let needs_load = self.lock().transcript.records.is_none();
        let loaded = if needs_load {
            Some(self.backend.load().await?)
        } else {
            None
        };
        let _guard = self.append_lock.lock().await;
        let (record, position, result) = {
            let mut state = self.lock();
            Self::check_binding(&state, BindingExpectation::Revision { binding_revision })?;
            Self::open(&state)?;
            if let Some(records) = loaded {
                state.replace_history_locked(records)?;
                state.transcript.loaded = true;
            }
            let node = request
                .turn_id
                .as_ref()
                .map(|id| state.transcript.tree.node(id).ok_or_else(anchor_missing))
                .transpose()?;
            let (selected, draft) = if request.edit_prompt {
                let node = node.ok_or_else(anchor_missing)?;
                let draft = node.prompt_position.and_then(|pos| {
                    match &state.transcript.records.as_ref()?[pos].entry {
                        HistoryEntry::Input { user, .. } => Some(user.input.as_text().to_owned()),
                        _ => None,
                    }
                });
                (node.parent.clone(), draft)
            } else {
                (request.turn_id, None)
            };
            let mut record = HistoryRecord::new(
                self.id.clone(),
                state.transcript.position,
                HistoryEntry::TreeSelected {
                    turn_id: selected.clone(),
                },
            );
            record.execution = Some(execution_origin(&state));
            let position = record.position;
            (
                record,
                position,
                SessionTreeSelectionData {
                    selected,
                    draft,
                    remote_reset,
                    route_changed: true,
                },
            )
        };
        if remote_reset {
            self.reset_remote_for_tree(binding_revision).await?;
        }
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
            if remote_reset {
                return Ok(SessionTreeSelectionData {
                    selected: self.lock().transcript.tree.selected().cloned(),
                    remote_reset: true,
                    route_changed: false,
                    draft: None,
                });
            }
            return Err(fault);
        }
        {
            let mut state = self.lock();
            state.transcript.push_record(record)?;
            state.transcript.flushed_position = state.transcript.position;
            state.runner.last_visible_result = None;
            state.runner.last_outcome = result.selected.as_ref().and_then(|t| {
                state
                    .transcript
                    .records
                    .as_deref()
                    .map(Vec::as_slice)
                    .unwrap_or_default()
                    .iter()
                    .rev()
                    .find_map(|e| match &e.entry {
                        HistoryEntry::TurnFinished {
                            turn_id, outcome, ..
                        } if turn_id == t => Some(*outcome),
                        _ => None,
                    })
            });
            state.transcript.rebuild_context()?;
            state.transcript.loaded = true;
            state.transcript.cold_cache = None;
            state.transcript.cold_tree = None;
            self.publish(&mut state);
        }
        self.checkpoint_tree().await;
        diagnostics::session_branch_selected(
            &self.identity(),
            result.selected.as_ref(),
            edit_prompt,
            position,
        )
        .emit();
        Ok(result)
    }

    pub(crate) async fn export_for_fork(
        &self,
        caller: &CallerContext,
        turn_id: Option<TurnId>,
        binding: BindingExpectation,
    ) -> Result<Vec<HistoryRecord>, Fault> {
        let (binding_revision, retained) = self.read_state(caller, |s| {
            let revision = Self::check_binding(s, binding)?;
            tree_idle(s)?;
            let rows = s
                .transcript
                .records
                .as_ref()
                .map(|r| {
                    branch_export(
                        r,
                        &s.transcript.tree,
                        turn_id.as_ref(),
                        s.legacy_origin.as_ref(),
                    )
                })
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
                branch_export(
                    cur,
                    &s.transcript.tree,
                    turn_id.as_ref(),
                    s.legacy_origin.as_ref(),
                )
            } else {
                branch_export(&records, &tree, turn_id.as_ref(), s.legacy_origin.as_ref())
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
    SessionController::check_team_admission(state)?;
    if state.runner.active.is_some()
        || state.initial_delivery_pending
        || state.metadata.update_saving != 0
        || state.lifecycle.block_reason.is_some()
        || state.transcript.flushed_position != state.transcript.position
        || state.runner.preparing
        || state.compactor.active.is_some()
        || state.inbox.has_any_input()
        || state.team.handoff_pending
    {
        return Err(err(
            FaultKind::SessionBusy,
            "tree navigation requires an idle Session with no queued input or pending work",
        ));
    }
    Ok(())
}

fn tree_page(tree: &HistoryTree, request: SessionTreeRequest) -> SessionTreeData {
    let offset = request.offset.unwrap_or_else(|| {
        tree.selected_offset()
            .unwrap_or(0)
            .saturating_sub(u64::from(request.limit) - 1)
    });
    let start = usize::try_from(offset)
        .unwrap_or(usize::MAX)
        .min(tree.nodes().len());
    let end = start
        .saturating_add(usize::from(request.limit))
        .min(tree.nodes().len());
    SessionTreeData {
        selected: tree.selected().cloned(),
        start_offset: start as u64,
        nodes: tree.nodes()[start..end]
            .iter()
            .map(|n| SessionTreeNode {
                turn_id: n.turn_id.clone(),
                parent: n.parent.clone(),
                depth: n.depth,
                prompt: n.prompt.clone(),
                reply: n.reply.clone(),
            })
            .collect(),
        next_offset: (end < tree.nodes().len()).then_some(end as u64),
    }
}

fn indexed_page(page: crate::storage::TreeIndexPage) -> SessionTreeData {
    let end = page.offset + page.nodes.len() as u64;
    SessionTreeData {
        selected: page.meta.selected,
        start_offset: page.offset,
        next_offset: (end < page.meta.total_nodes).then_some(end),
        nodes: page
            .nodes
            .into_iter()
            .map(|n| SessionTreeNode {
                turn_id: n.turn_id,
                parent: n.parent,
                depth: n.depth,
                prompt: n.prompt,
                reply: n.reply,
            })
            .collect(),
    }
}

fn branch_export(
    records: &[HistoryRecord],
    tree: &HistoryTree,
    turn_id: Option<&TurnId>,
    legacy: Option<&LegacyExecutionBaseline>,
) -> Result<Vec<HistoryRecord>, Fault> {
    let route = tree.route_to(turn_id).map_err(|_| anchor_missing())?;
    Ok(route
        .into_iter()
        .enumerate()
        .map(|(pos, src)| {
            let mut r = records[src].clone();
            r.execution = resolve_record_execution(&records[src], legacy);
            r.position = pos as u64;
            if let HistoryEntry::Compaction {
                source_position, ..
            } = &mut r.entry
            {
                *source_position = pos as u64;
            }
            r
        })
        .collect())
}

fn anchor_missing() -> Fault {
    err(
        FaultKind::SessionTurnNotFound,
        "tree anchor is not a completed Turn",
    )
}
