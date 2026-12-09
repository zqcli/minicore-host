//! Same-session navigation changes only the model/history route. Actual files,
//! usage, tool results and old branches remain owned by their original records.
use super::*;
use crate::{SessionTreeData, SessionTreeNode, SessionTreeSelectionData};
use minicore_host_storage::HistoryTree;

impl SessionController {
    pub(super) async fn checkpoint_tree(&self) {
        if self.backend.mode() != StorageMode::Persistent {
            return;
        }
        let checkpoint = {
            let state = self.state.lock().expect("Session mutex poisoned");
            if state.readable_history.is_none() || state.history_work.is_some() {
                return;
            }
            let total = state.tree.nodes().len();
            let start = total.saturating_sub(1)
                / minicore_host_storage::TREE_INDEX_PAGE_SIZE as usize
                * minicore_host_storage::TREE_INDEX_PAGE_SIZE as usize;
            crate::backend::TreeCheckpoint {
                records_len: state.history_position,
                total_nodes: total as u64,
                selected: state.tree.selected().cloned(),
                selected_offset: state.tree.selected_offset(),
                tail: state.tree.index_nodes(start, total),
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
            return Err(Fault::new(
                FaultKind::SessionHistoryCursorInvalid,
                "tree limit must be 1..=256",
            ));
        }
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some(page) = self.access.read(caller, || {
                self.ensure_visible()?;
                let state = self.state.lock().expect("Session mutex poisoned");
                Ok(state
                    .readable_history
                    .as_ref()
                    .map(|_| tree_page(&state.tree, request)))
            })? {
                return Ok(page);
            }
            if let Some(page) = self.backend.tree_page(request).await? {
                return self.access.read(caller, || {
                    self.ensure_visible()?;
                    let state = self.state.lock().expect("Session mutex poisoned");
                    Ok(if state.readable_history.is_some() {
                        tree_page(&state.tree, request)
                    } else {
                        indexed_page(page)
                    })
                });
            }
            // Custom backends without sidecar support retain their one cold
            // in-memory index; real disk backends always check their native stamp.
            if let Some(page) = self.access.read(caller, || {
                self.ensure_visible()?;
                let state = self.state.lock().expect("Session mutex poisoned");
                Ok(Self::tree_index(&state).map(|tree| tree_page(tree, request)))
            })? {
                return Ok(page);
            }
            let records = self.backend.read_cold().await?;
            let indexed = match records {
                Some(records) => Some(
                    tokio::task::spawn_blocking(move || HistoryTree::from_records(&records))
                        .await
                        .map_err(|_| {
                            Fault::new(
                                FaultKind::SessionHistoryLoadFailed,
                                "tree index worker did not return",
                            )
                        })?
                        .map_err(tree_load_fault)?,
                ),
                None => None,
            };
            let ready = self.access.read(caller, || {
                self.ensure_visible()?;
                let mut state = self.state.lock().expect("Session mutex poisoned");
                if Self::tree_index(&state).is_some() {
                    return Ok(true);
                }
                if let Some(indexed) = indexed {
                    state.cold_tree = Some(indexed);
                    return Ok(true);
                }
                if !state.preparing {
                    return Err(Fault::new(
                        FaultKind::SessionBusy,
                        "history is being loaded",
                    ));
                }
                Ok(false)
            })?;
            if !ready {
                changed.await;
            }
        }
    }
    fn tree_index(state: &SessionState) -> Option<&HistoryTree> {
        if state.readable_history.is_some() {
            Some(&state.tree)
        } else {
            state.cold_tree.as_ref()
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
            let mut state = self.state.lock().expect("Session mutex poisoned");
            if !state.info.config.source.is_native() {
                return Err(Fault::new(
                    FaultKind::SessionConfigInvalid,
                    "branch selection is not supported for external harness sessions",
                ));
            }
            tree_idle(&state)?;
            state.preparing = true;
            let owner = Arc::clone(self);
            let executor = state.executor.as_ref().expect("checked executor").clone();
            state.history_task = Some(executor.spawn(async move {
                let result = owner.select_tree_owned(request).await;
                {
                    let mut state = owner.state.lock().expect("Session mutex poisoned");
                    state.preparing = false;
                    Self::finish_memory_close(&mut state);
                    owner.publish(&mut state);
                }
                owner.wake();
                let _ = done.send(result);
            }));
            self.publish(&mut state);
            Ok(())
        })?;
        finished.await.map_err(|_| {
            Fault::new(
                FaultKind::SessionInternalUnexpected,
                "tree selection worker did not return",
            )
        })?
    }
    async fn select_tree_owned(
        self: &Arc<Self>,
        request: SessionTreeSelectRequest,
    ) -> Result<SessionTreeSelectionData, Fault> {
        let needs_load = self
            .state
            .lock()
            .expect("Session mutex poisoned")
            .readable_history
            .is_none();
        let loaded = if needs_load {
            Some(self.backend.load().await?)
        } else {
            None
        };
        let (binding, record, result) = {
            let mut state = self.state.lock().expect("Session mutex poisoned");
            if let Some(records) = loaded {
                state.replace_history(records)?;
            }
            let node = request
                .turn_id
                .as_ref()
                .map(|id| state.tree.node(id).ok_or_else(anchor_missing))
                .transpose()?;
            let (selected, draft) = if request.edit_prompt {
                let node = node.ok_or_else(anchor_missing)?;
                let draft = node.prompt_position.and_then(|position| {
                    match &state.readable_history.as_ref()?[position].entry {
                        HistoryEntry::Input { user, .. } => Some(user.input.as_text().to_owned()),
                        _ => None,
                    }
                });
                (node.parent.clone(), draft)
            } else {
                (request.turn_id, None)
            };
            let record = HistoryRecord::new(
                self.id.clone(),
                state.history_position,
                HistoryEntry::TreeSelected {
                    turn_id: selected.clone(),
                },
            );
            state.tree.push(&record.entry).map_err(tree_load_fault)?;
            state
                .readable_history
                .as_mut()
                .expect("loaded history")
                .push(record.clone());
            state.last_visible_result = None;
            state.last_outcome = selected.as_ref().and_then(|target_turn| {
                state
                    .readable_history
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .rev()
                    .find_map(|entry| match &entry.entry {
                        HistoryEntry::TurnFinished {
                            turn_id, outcome, ..
                        } if turn_id == target_turn => Some(*outcome),
                        _ => None,
                    })
            });
            state.rebuild_context()?;
            state.history_position += 1;
            state.history_loaded = true;
            state.cold_history = None;
            state.cold_tree = None;
            let binding = history::SaveBinding::TreeSelection(record.position);
            state.history_work = Some(history::HistorySaveWork {
                binding: binding.clone(),
                running: true,
                fault: None,
            });
            self.publish(&mut state);
            (
                binding,
                record,
                SessionTreeSelectionData { selected, draft },
            )
        };
        let edit_prompt = request.edit_prompt;
        let position = record.position;
        self.persist_registered(binding, vec![record]).await?;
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
    ) -> Result<Vec<HistoryRecord>, Fault> {
        if let Some(records) = self.access.read(caller, || {
            self.ensure_visible()?;
            let state = self.state.lock().expect("Session mutex poisoned");
            tree_idle(&state)?;
            state
                .readable_history
                .as_ref()
                .map(|records| branch_export(records, &state.tree, turn_id.as_ref()))
                .transpose()
        })? {
            return Ok(records);
        }
        let records = self
            .backend
            .read_cold()
            .await?
            .ok_or_else(|| Fault::new(FaultKind::SessionBusy, "history is loading"))?;
        let tree = HistoryTree::from_records(&records).map_err(tree_load_fault)?;
        self.access.read(caller, || {
            self.ensure_visible()?;
            let state = self.state.lock().expect("Session mutex poisoned");
            tree_idle(&state)?;
            if let Some(current) = &state.readable_history {
                branch_export(current, &state.tree, turn_id.as_ref())
            } else {
                branch_export(&records, &tree, turn_id.as_ref())
            }
        })
    }
    pub(crate) fn with_fork_history(
        self: Arc<Self>,
        records: Vec<HistoryRecord>,
    ) -> Result<Arc<Self>, Fault> {
        {
            let mut state = self.state.lock().expect("Session mutex poisoned");
            let count = records.len() as u64;
            let preview = Self::history_preview(&records);
            let outcome = Self::history_last_outcome(&records);
            state.replace_history(records)?;
            state.inherited_history_len = count;
            state.info.first_user_preview = preview;
            state.last_outcome = outcome;
            state.history_loaded = true;
        }
        Ok(self)
    }
    pub(crate) fn history_preview(records: &[HistoryRecord]) -> Option<String> {
        records.iter().find_map(|record| match &record.entry {
            HistoryEntry::Input {
                source: MessageSource::User,
                user,
                ..
            } => Some(input::first_user_preview(user.input.as_text())),
            _ => None,
        })
    }
    pub(crate) fn history_last_outcome(records: &[HistoryRecord]) -> Option<TurnOutcome> {
        records.iter().rev().find_map(|record| match &record.entry {
            HistoryEntry::TurnFinished { outcome, .. } => Some(*outcome),
            _ => None,
        })
    }
}
fn tree_idle(state: &SessionState) -> Result<(), Fault> {
    SessionController::open(state)?;
    if state.active.is_some()
        || state.preparing
        || state.compaction.is_some()
        || state.history_work.is_some()
        || state.has_any_input()
        || state.scope_cleanup_pending
        || state.handoff_pending
    {
        return Err(Fault::new(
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
            .map(|node| SessionTreeNode {
                turn_id: node.turn_id.clone(),
                parent: node.parent.clone(),
                depth: node.depth,
                prompt: node.prompt.clone(),
                reply: node.reply.clone(),
            })
            .collect(),
        next_offset: (end < tree.nodes().len()).then_some(end as u64),
    }
}
fn indexed_page(page: minicore_host_storage::TreeIndexPage) -> SessionTreeData {
    let end = page.offset + page.nodes.len() as u64;
    SessionTreeData {
        selected: page.meta.selected,
        start_offset: page.offset,
        next_offset: (end < page.meta.total_nodes).then_some(end),
        nodes: page
            .nodes
            .into_iter()
            .map(|node| SessionTreeNode {
                turn_id: node.turn_id,
                parent: node.parent,
                depth: node.depth,
                prompt: node.prompt,
                reply: node.reply,
            })
            .collect(),
    }
}
fn branch_export(
    records: &[HistoryRecord],
    tree: &HistoryTree,
    turn_id: Option<&TurnId>,
) -> Result<Vec<HistoryRecord>, Fault> {
    let route = tree.route_to(turn_id).map_err(|_| anchor_missing())?;
    Ok(route
        .into_iter()
        .enumerate()
        .map(|(position, source)| {
            let mut record = records[source].clone();
            record.position = position as u64;
            if let HistoryEntry::Compaction {
                source_position, ..
            } = &mut record.entry
            {
                *source_position = position as u64;
            }
            record
        })
        .collect())
}
fn anchor_missing() -> Fault {
    Fault::new(
        FaultKind::SessionTurnNotFound,
        "tree anchor is not a completed Turn",
    )
}
fn tree_load_fault(error: minicore_host_storage::HistoryProblem) -> Fault {
    Fault::new(FaultKind::SessionHistoryLoadFailed, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn default_tree_page_fills_fifty_rows_in_a_fifty_one_turn_session() {
        let id = SessionId::new().unwrap();
        let rows = (0..51)
            .map(|position| {
                HistoryRecord::new(
                    id.clone(),
                    position,
                    HistoryEntry::TurnFinished {
                        turn_id: TurnId::new().unwrap(),
                        finished_at: Timestamp::now(),
                        requests: 0,
                        tool_rounds: 0,
                        model_attempts: Vec::new(),
                        outcome: TurnOutcome::Completed,
                        reason: None,
                    },
                )
            })
            .collect::<Vec<_>>();
        let tree = minicore_host_storage::HistoryTree::from_records(&rows).unwrap();
        let page = tree_page(
            &tree,
            SessionTreeRequest {
                offset: None,
                limit: 50,
            },
        );
        assert_eq!(page.start_offset, 1);
        assert_eq!(page.nodes.len(), 50);
        assert_eq!(page.nodes[49].turn_id, page.selected.unwrap());
    }
}
