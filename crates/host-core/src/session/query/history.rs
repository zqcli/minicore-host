use super::*;
use crate::{
    HistoryItemData, HistoryPageCursor, HistoryRecordData, SessionHistorySnapshot, TurnTerminalData,
};

use minicore_host_storage::HistoryRecord;

type HistoryReadPage = (SessionHistorySnapshot, HistoryPageCursor);

impl HistoryItemData {
    pub(in crate::session) fn from_input(
        user: &minicore_host_runtime::UserHistory,
        received_at: Option<Timestamp>,
        message_id: &MessageId,
        source: &MessageSource,
        mode: MessageMode,
        in_reply_to: Option<&MessageId>,
    ) -> Self {
        Self::User {
            received_at,
            text: user.input.as_text().to_owned(),
            message_id: Some(message_id.clone()),
            source: Some(source.clone()),
            mode: Some(mode),
            in_reply_to: in_reply_to.cloned(),
        }
    }
    pub(in crate::session) fn from_entry(entry: &HistoryEntry) -> Option<Self> {
        match entry {
            HistoryEntry::TreeSelected { .. } | HistoryEntry::UtilityUsage => None,
            HistoryEntry::Input {
                received_at,
                user,
                message_id,
                source,
                mode,
                in_reply_to,
                ..
            } => Some(Self::from_input(
                user,
                Some(*received_at),
                message_id,
                source,
                *mode,
                in_reply_to.as_ref(),
            )),
            HistoryEntry::Runtime { item, .. } => Some(item.into()),
            HistoryEntry::Partial { partial, .. } => Some(Self::Partial {
                partial: partial.into(),
            }),
            HistoryEntry::Summary { summary } => Some(Self::Summary {
                text: summary.content.as_str().to_owned(),
            }),
            HistoryEntry::Compaction {
                source_position,
                covered_items,
                summary,
                context_tokens,
            } => Some(Self::Compaction {
                text: summary.content.as_str().to_owned(),
                source_position: *source_position,
                covered_items: *covered_items,
                context_tokens: *context_tokens,
            }),
            HistoryEntry::TurnFinished {
                finished_at,
                requests,
                tool_rounds,
                model_attempts,
                outcome,
                reason,
                ..
            } => Some(Self::TurnFinished {
                terminal: TurnTerminalData {
                    finished_at: *finished_at,
                    requests: *requests,
                    tool_rounds: *tool_rounds,
                    model_attempts: model_attempts.clone(),
                    outcome: *outcome,
                    reason: reason.clone(),
                },
            }),
        }
    }
}

impl SessionController {
    /// A content read does not create a Runner, consume input or reconcile saves.
    pub(crate) async fn history_read(
        &self,
        caller: &CallerContext,
        request: &HistoryReadRequest,
    ) -> Result<SessionHistorySnapshot, Fault> {
        self.history_read_with_cursor(caller, request)
            .await
            .map(|(snapshot, _)| snapshot)
    }

    pub(crate) async fn history_read_with_cursor(
        &self,
        caller: &CallerContext,
        request: &HistoryReadRequest,
    ) -> Result<HistoryReadPage, Fault> {
        request
            .validate()
            .map_err(|e| Fault::new(FaultKind::SessionHistoryCursorInvalid, e.to_string()))?;
        let window = self.history_cursor(request.cursor.as_deref(), request.direction)?;
        let (retained, source) = self.access.read(caller, || {
            self.ensure_visible()?;
            let mut state = self.state.lock().expect("Session mutex poisoned");
            // Unload retains accepted content, including unconfirmed saves.
            // Readability is independent of Runtime residency and persistence.
            if let Some(history) = &state.readable_history {
                return self
                    .history_page(
                        history,
                        &state.tree,
                        state.info.config.source,
                        window,
                        request,
                    )
                    .map(|page| (Some(page), state.info.config.source));
            }
            // Only a continuation can reuse a validated fixed window. A fresh
            // query must still read/validate the current file and capture its tail.
            if !state.preparing
                && state.block_reason.is_none()
                && let Some(window) = window
                && let Some(cache) = &state.cold_history
                && let Some(page) = self.cached_history_page(cache, window, request)?
            {
                Self::available(&state)?;
                if page.0.data.next_cursor.is_none() {
                    state.cold_history = None;
                }
                return Ok((Some(page), state.info.config.source));
            }
            state.cold_history = None;
            Ok((None, state.info.config.source))
        })?;
        if let Some(page) = retained {
            return Ok(page);
        }
        let revoked = async {
            if let Some(mut validity) = caller.read_revocation() {
                if *validity.borrow() {
                    let _ = validity.changed().await;
                }
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::pin!(revoked);
        let cold = tokio::select! {
            result = AssertUnwindSafe(async { self.backend.read_cold().await }).catch_unwind() => {
                result.unwrap_or_else(|_| Err(Fault::new(
                    FaultKind::SessionHistoryLoadFailed,
                    "history reader failed unexpectedly",
                )))
            }
            _ = &mut revoked => return Err(history_reader_revoked()),
        };
        // Only this actual backend attempt reports its failure. A query that
        // receives Ok(None) and waits for an existing loader must not repeat
        // that loader's primary ERROR when it later reads the retained Fault.
        let record = if let Err(fault) = &cold
            && fault.kind() == Some(FaultKind::SessionHistoryLoadFailed)
        {
            let state = self.state.lock().expect("Session mutex poisoned");
            Some(diagnostics::history_failed(
                diagnostic::session_context(&self.identity()),
                fault,
                "cold_read",
                state.controller_revision,
            ))
        } else {
            None
        };
        diagnostic::emit(record);
        let mut content = cold.and_then(|entries| {
            entries
                .map(|entries| self.cold_history_page(&entries, source, window, request))
                .transpose()
        });
        loop {
            // Register before checking publication, including when load completed
            // while the disk read was returning. No notification can be lost.
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let page = self.access.read(caller, || {
                self.ensure_visible()?;
                let mut state = self.state.lock().expect("Session mutex poisoned");
                if let Some(history) = &state.readable_history {
                    // The owner may already have accepted newer, unconfirmed
                    // records. Never replace them with a cold opening snapshot.
                    return self
                        .history_page(
                            history,
                            &state.tree,
                            state.info.config.source,
                            window,
                            request,
                        )
                        .map(Some);
                }
                Self::available(&state)?;
                match &mut content {
                    Ok(page @ Some(_)) => {
                        let (page, cache, tree) = page.take().expect("cold page");
                        if !state.preparing && state.block_reason.is_none() {
                            state.cold_history = cache;
                            state.cold_tree = Some(tree);
                        }
                        Ok(Some(page))
                    }
                    Ok(None) if state.preparing => Ok(None),
                    Ok(None) => Err(state.block_reason.clone().unwrap_or_else(|| {
                        Fault::new(
                            FaultKind::SessionHistoryLoadFailed,
                            "the history owner has no readable retained content",
                        )
                    })),
                    Err(fault) => Err(fault.clone()),
                }
            })?;
            if let Some(page) = page {
                return Ok(page);
            }
            tokio::select! {
                _ = changed => {}
                _ = &mut revoked => return Err(history_reader_revoked()),
            }
        }
    }
    fn cold_history_page(
        &self,
        history: &[HistoryRecord],
        source: AgentSource,
        window: Option<HistoryWindow>,
        request: &HistoryReadRequest,
    ) -> Result<
        (
            HistoryReadPage,
            Option<ColdHistoryCache>,
            minicore_host_storage::HistoryTree,
        ),
        Fault,
    > {
        // The backend validates the whole file. Keep only the requested page
        // and a bounded adjacent block for continuation, never the full transcript.
        let tree = minicore_host_storage::HistoryTree::from_records(history)
            .map_err(|error| Fault::new(FaultKind::SessionHistoryLoadFailed, error.to_string()))?;
        let cursor = self.history_range(tree.route().len(), tree.generation(), window, request)?;
        let range = cursor.range.clone();
        let upper = cursor.upper;
        let items = tree.route()[range.clone()]
            .iter()
            .map(|&index| route_record(&history[index], &tree, source))
            .collect();
        let page = self.history_snapshot(items, cursor)?;
        let cache = page.0.data.next_cursor.as_ref().and_then(|_| {
            ColdHistoryCache::capture(
                history,
                &tree,
                range.start,
                range.end,
                upper,
                request.direction,
                source,
            )
        });
        Ok((page, cache, tree))
    }
    fn cached_history_page(
        &self,
        cache: &ColdHistoryCache,
        window: HistoryWindow,
        request: &HistoryReadRequest,
    ) -> Result<Option<HistoryReadPage>, Fault> {
        if window.upper != cache.upper || window.generation != cache.generation {
            return Ok(None);
        }
        let cursor = self.history_range(cache.upper, cache.generation, Some(window), request)?;
        let (start, end) = (cursor.range.start, cursor.range.end);
        if start < cache.start || end > cache.start + cache.items.len() {
            return Ok(None);
        }
        let items = cache.items[start - cache.start..end - cache.start].to_vec();
        self.history_snapshot(items, cursor).map(Some)
    }
    fn history_page(
        &self,
        history: &[HistoryRecord],
        tree: &minicore_host_storage::HistoryTree,
        source: AgentSource,
        window: Option<HistoryWindow>,
        request: &HistoryReadRequest,
    ) -> Result<HistoryReadPage, Fault> {
        let cursor = self.history_range(tree.route().len(), tree.generation(), window, request)?;
        let items = tree.route()[cursor.range.clone()]
            .iter()
            .map(|&index| route_record(&history[index], tree, source))
            .collect();
        self.history_snapshot(items, cursor)
    }
    fn history_snapshot(
        &self,
        items: Vec<HistoryRecordData>,
        cursor: HistoryPageCursor,
    ) -> Result<HistoryReadPage, Fault> {
        let next_cursor = cursor.after(items.len())?;
        let upper_bound = cursor.upper as u64;
        Ok((
            SessionHistorySnapshot {
                source: self.identity(),
                data: HistoryPageData {
                    items,
                    next_cursor,
                    upper_bound,
                },
            },
            cursor,
        ))
    }
    fn history_range(
        &self,
        length: usize,
        generation: u64,
        window: Option<HistoryWindow>,
        request: &HistoryReadRequest,
    ) -> Result<HistoryPageCursor, Fault> {
        if window.is_some_and(|window| window.generation != generation) {
            return Err(Fault::new(
                FaultKind::SessionHistoryCursorInvalid,
                "history route changed; begin a fresh read",
            ));
        }
        let upper = window.map_or(length, |window| window.upper);
        let boundary = window.map_or_else(
            || match request.direction {
                HistoryDirection::Forward => 0,
                HistoryDirection::Backward => upper,
            },
            |window| window.boundary,
        );
        if boundary > upper || upper > length {
            return Err(history_cursor_beyond_tail());
        }
        let limit = usize::try_from(request.limit).unwrap_or(usize::MAX);
        let range = match request.direction {
            HistoryDirection::Forward => boundary..boundary.saturating_add(limit).min(upper),
            HistoryDirection::Backward => boundary.saturating_sub(limit)..boundary,
        };
        Ok(HistoryPageCursor {
            incarnation: self.incarnation.clone(),
            session_id: self.id.clone(),
            direction: request.direction,
            range,
            upper,
            generation,
        })
    }
    fn history_cursor(
        &self,
        cursor: Option<&str>,
        direction: HistoryDirection,
    ) -> Result<Option<HistoryWindow>, Fault> {
        let Some(cursor) = cursor else {
            return Ok(None);
        };
        let invalid = || {
            Fault::new(
                FaultKind::SessionHistoryCursorInvalid,
                "history cursor does not identify this Session, Host run, direction and fixed window",
            )
        };
        let mut parts = cursor.split('.');
        let expected_direction = match direction {
            HistoryDirection::Forward => "f",
            HistoryDirection::Backward => "b",
        };
        if parts.next() != Some("v3")
            || parts.next() != Some(self.incarnation.as_str())
            || parts.next() != Some(self.id.as_str())
            || parts.next() != Some(expected_direction)
        {
            return Err(invalid());
        }
        let boundary = parts
            .next()
            .ok_or_else(invalid)?
            .parse::<usize>()
            .map_err(|_| invalid())?;
        let upper = parts
            .next()
            .ok_or_else(invalid)?
            .parse::<usize>()
            .map_err(|_| invalid())?;
        let generation = parts
            .next()
            .ok_or_else(invalid)?
            .parse::<u64>()
            .map_err(|_| invalid())?;
        if parts.next().is_some() || boundary > upper {
            return Err(invalid());
        }
        Ok(Some(HistoryWindow {
            boundary,
            upper,
            generation,
        }))
    }
}

#[derive(Clone, Copy)]
struct HistoryWindow {
    generation: u64,
    boundary: usize,
    upper: usize,
}

/// One read-ahead block for an unloaded Session's fixed pagination window.
/// It is not execution history or persistence confirmation. Fresh reads replace
/// it, and finishing pagination or loading/retiring the owner releases it.
pub(in crate::session) struct ColdHistoryCache {
    generation: u64,
    start: usize,
    upper: usize,
    items: Vec<HistoryRecordData>,
}

impl ColdHistoryCache {
    const MAX_RECORDS: usize = 256;
    const MAX_BYTES: usize = 2 * 1024 * 1024;

    fn capture(
        history: &[HistoryRecord],
        tree: &minicore_host_storage::HistoryTree,
        start: usize,
        end: usize,
        upper: usize,
        direction: HistoryDirection,
        source: AgentSource,
    ) -> Option<Self> {
        let backward = direction == HistoryDirection::Backward;
        let count = if backward { end } else { upper - start }.min(Self::MAX_RECORDS);
        let mut budget = CacheByteBudget(Self::MAX_BYTES);
        let mut items = Vec::new();
        for offset in 0..count {
            let index = if backward {
                end - offset - 1
            } else {
                start + offset
            };
            let record = &history[tree.route()[index]];
            // Count the native serialized bytes without allocating another body.
            // Oversized records remain readable; only this optional cache skips them.
            if serde_json::to_writer(&mut budget, record).is_err() {
                break;
            }
            items.push(route_record(record, tree, source));
        }
        if items.is_empty() {
            return None;
        }
        let start = if backward {
            items.reverse();
            end - items.len()
        } else {
            start
        };
        Some(Self {
            generation: tree.generation(),
            start,
            upper,
            items,
        })
    }
}

struct CacheByteBudget(usize);
impl std::io::Write for CacheByteBudget {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.checked_sub(bytes.len()).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::WriteZero, "history read-ahead is full")
        })?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl HistoryRecordData {
    pub(in crate::session) fn from_record(record: &HistoryRecord, source: AgentSource) -> Self {
        let response_index = match &record.entry {
            HistoryEntry::Runtime {
                response_index,
                item: HistoryItem::Assistant(_) | HistoryItem::ToolResult(_),
                ..
            }
            | HistoryEntry::Partial { response_index, .. } => Some(u64::from(*response_index)),
            _ => None,
        };
        let mut item = HistoryItemData::from_entry(&record.entry)
            .expect("every native record has a public projection");
        if let HistoryItemData::Assistant { response } = &mut item {
            response.apply_recorded_usage(record.provider_tokens, source);
        }
        Self {
            position: record.position,
            recorded_at: record.recorded_at,
            turn_id: record.entry.turn_id().cloned(),
            response_index,
            delegations: record.delegations.clone(),
            item,
        }
    }
}

pub(crate) struct UsageHistoryDelta {
    pub(crate) info: crate::SessionInfo,
    pub(crate) member_name: Option<String>,
    pub(crate) records: Vec<HistoryRecord>,
    pub(crate) total_len: usize,
    pub(crate) confirmed: bool,
}

impl SessionController {
    /// Lightweight metadata snapshot for incremental usage watermark checks.
    pub(crate) fn usage_metadata(&self) -> Option<(crate::SessionInfo, Option<usize>)> {
        let state = self.state.lock().expect("Session mutex poisoned");
        (!state.reclaimed).then(|| {
            (
                state.info.clone(),
                state.readable_history.as_ref().map(Vec::len),
            )
        })
    }

    pub(crate) fn usage_source_is_live(&self) -> bool {
        !self.state.lock().expect("Session mutex poisoned").reclaimed
    }

    /// The synchronous close fast path is only for built-in MemoryHistory.
    pub(crate) fn usage_memory_history(&self) -> Option<UsageHistoryDelta> {
        let state = self.state.lock().expect("Session mutex poisoned");
        if state.reclaimed {
            return None;
        }
        state
            .readable_history
            .as_ref()
            .map(|history| Self::usage_delta(&state, history, 0, false))
    }

    /// Reads native records without loading an unloaded Session for execution.
    pub(crate) async fn usage_history_delta(
        &self,
        from_position: usize,
    ) -> Result<Option<UsageHistoryDelta>, Fault> {
        {
            let state = self.state.lock().expect("Session mutex poisoned");
            if state.reclaimed {
                return Ok(None);
            }
            if let Some(history) = &state.readable_history {
                return Ok(Some(Self::usage_delta(
                    &state,
                    history,
                    from_position,
                    false,
                )));
            }
        }
        let history = self.backend.read_cold().await;
        let state = self.state.lock().expect("Session mutex poisoned");
        if state.reclaimed {
            return Ok(None);
        }
        let Some(history) = history? else {
            return Ok(None);
        };
        Ok(Some(Self::usage_delta(
            &state,
            &history,
            from_position,
            true,
        )))
    }

    fn usage_delta(
        state: &SessionState,
        history: &[HistoryRecord],
        from_position: usize,
        cold: bool,
    ) -> UsageHistoryDelta {
        let total_len = history.len();
        let start = from_position
            .max(state.inherited_history_len as usize)
            .min(total_len);
        UsageHistoryDelta {
            info: state.info.clone(),
            member_name: state
                .delegation
                .as_ref()
                .filter(|slot| slot.has_accepted())
                .and_then(|slot| slot.relation.registration.name.clone()),
            records: history[start..]
                .iter()
                .filter(|record| !matches!(record.entry, HistoryEntry::TreeSelected { .. }))
                .cloned()
                .collect(),
            total_len,
            // Acceptance publishes readable history and advances history_position
            // before original save confirmation. Never checkpoint that range.
            confirmed: state.info.mode == StorageMode::Persistent
                && state.history_work.is_none()
                && state.record_work.is_none()
                && ((cold && state.readable_history.is_none())
                    || state.history_position == total_len as u64),
        }
    }
}

fn history_cursor_beyond_tail() -> Fault {
    Fault::new(
        FaultKind::SessionHistoryCursorInvalid,
        "history cursor is beyond the retained content",
    )
}

fn history_reader_revoked() -> Fault {
    Fault::new(
        FaultKind::HostAccessInvalid,
        "history reader connection is no longer valid",
    )
}

#[cfg(test)]
#[path = "history_tests.rs"]
mod tests;

fn route_record(
    record: &HistoryRecord,
    tree: &minicore_host_storage::HistoryTree,
    source: AgentSource,
) -> HistoryRecordData {
    let mut row = HistoryRecordData::from_record(record, source);
    row.position = tree.position(record.position as usize) as u64;
    if let HistoryItemData::Compaction {
        source_position, ..
    } = &mut row.item
    {
        *source_position = row.position;
    }
    row
}
