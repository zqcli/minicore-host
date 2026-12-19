//! Paginated history read (live and cold read-ahead).
use super::*;
use crate::{HistoryPageCursor, HistoryRecordData, SessionHistorySnapshot};

type HistoryReadPage = (SessionHistorySnapshot, HistoryPageCursor);

impl SessionController {
    pub(crate) async fn history_read(
        &self,
        caller: &CallerContext,
        request: &HistoryReadRequest,
    ) -> Result<SessionHistorySnapshot, Fault> {
        self.history_read_with_cursor(caller, request)
            .await
            .map(|(s, _)| s)
    }

    pub(crate) async fn history_read_with_cursor(
        &self,
        caller: &CallerContext,
        request: &HistoryReadRequest,
    ) -> Result<HistoryReadPage, Fault> {
        request
            .validate()
            .map_err(|e| err(FaultKind::SessionHistoryCursorInvalid, e.to_string()))?;
        let window = self.history_cursor(request.cursor.as_deref(), request.direction)?;
        let (retained, legacy) = self.read_state(caller, |state| {
            if let Some(history) = &state.transcript.records {
                return self
                    .history_page(
                        history,
                        &state.transcript.tree,
                        state.legacy_origin.as_ref(),
                        window,
                        request,
                    )
                    .map(|p| (Some(p), state.legacy_origin.clone()));
            }
            if !state.runner.preparing
                && state.lifecycle.block_reason.is_none()
                && let Some(w) = window
                && let Some(cache) = &state.transcript.cold_cache
                && let Some(page) = self.cached_history_page(cache, w, request)?
            {
                Self::available(state)?;
                if page.0.data.next_cursor.is_none() {
                    state.transcript.cold_cache = None;
                }
                return Ok((Some(page), state.legacy_origin.clone()));
            }
            state.transcript.cold_cache = None;
            Ok((None, state.legacy_origin.clone()))
        })?;
        if let Some(page) = retained {
            return Ok(page);
        }
        let revoked = read_revoked(caller);
        tokio::pin!(revoked);
        let cold = tokio::select! {
            r = AssertUnwindSafe(self.backend.read_cold()).catch_unwind() => r.unwrap_or_else(|_| Err(err(FaultKind::SessionHistoryLoadFailed, "history reader failed unexpectedly"))),
            _ = &mut revoked => return Err(err(FaultKind::HostAccessInvalid, "history reader connection is no longer valid")),
        };
        let failed = cold
            .as_ref()
            .err()
            .filter(|f| f.kind() == Some(FaultKind::SessionHistoryLoadFailed))
            .map(|f| {
                let rev = self.lock().controller_revision;
                diagnostics::history_failed(
                    diagnostic::session_context(&self.identity()),
                    f,
                    "cold_read",
                    rev,
                )
            });
        diagnostic::emit(failed);
        let mut content = cold.and_then(|rows| {
            rows.map(|r| self.cold_history_page(&r, legacy.as_ref(), window, request))
                .transpose()
        });
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let page = self.read_state(caller, |state| {
                if let Some(history) = &state.transcript.records {
                    return self
                        .history_page(
                            history,
                            &state.transcript.tree,
                            state.legacy_origin.as_ref(),
                            window,
                            request,
                        )
                        .map(Some);
                }
                Self::available(state)?;
                match &mut content {
                    Ok(page @ Some(_)) => {
                        let (page, cache, tree) = page.take().expect("cold page");
                        if !state.runner.preparing && state.lifecycle.block_reason.is_none() {
                            state.transcript.cold_cache = cache;
                            state.transcript.cold_tree = Some(tree);
                        }
                        Ok(Some(page))
                    }
                    Ok(None) if state.runner.preparing => Ok(None),
                    Ok(None) => Err(state.lifecycle.block_reason.clone().unwrap_or_else(|| {
                        err(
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
                _ = &mut revoked => return Err(err(FaultKind::HostAccessInvalid, "history reader connection is no longer valid")),
            }
        }
    }

    fn cold_history_page(
        &self,
        history: &[HistoryRecord],
        legacy: Option<&LegacyExecutionBaseline>,
        window: Option<HistoryWindow>,
        request: &HistoryReadRequest,
    ) -> Result<
        (
            HistoryReadPage,
            Option<ColdHistoryCache>,
            crate::storage::HistoryTree,
        ),
        Fault,
    > {
        let tree = crate::storage::HistoryTree::from_records(history)
            .map_err(|e| err(FaultKind::SessionHistoryLoadFailed, e.to_string()))?;
        let page = self.history_page(history, &tree, legacy, window, request)?;
        let cache = page
            .0
            .data
            .next_cursor
            .as_ref()
            .and_then(|_| ColdHistoryCache::capture(history, &tree, &page.1, legacy));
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
        self.history_snapshot(
            cache.items[start - cache.start..end - cache.start].to_vec(),
            cursor,
        )
        .map(Some)
    }

    fn history_page(
        &self,
        history: &[HistoryRecord],
        tree: &crate::storage::HistoryTree,
        legacy: Option<&LegacyExecutionBaseline>,
        window: Option<HistoryWindow>,
        request: &HistoryReadRequest,
    ) -> Result<HistoryReadPage, Fault> {
        let cursor = self.history_range(tree.route().len(), tree.generation(), window, request)?;
        let items = tree.route()[cursor.range.clone()]
            .iter()
            .map(|&i| saved::route_record(&history[i], tree, legacy))
            .collect::<Result<Vec<_>, _>>()?;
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
        if window.is_some_and(|w| w.generation != generation) {
            return Err(err(
                FaultKind::SessionHistoryCursorInvalid,
                "history route changed; begin a fresh read",
            ));
        }
        let upper = window.map_or(length, |w| w.upper);
        let boundary = window.map_or_else(
            || {
                if request.direction == HistoryDirection::Forward {
                    0
                } else {
                    upper
                }
            },
            |w| w.boundary,
        );
        if boundary > upper || upper > length {
            return Err(err(
                FaultKind::SessionHistoryCursorInvalid,
                "history cursor is beyond the retained content",
            ));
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
        let inv = || {
            err(
                FaultKind::SessionHistoryCursorInvalid,
                "history cursor does not identify this Session, Host run, direction and fixed window",
            )
        };
        let mut p = cursor.split('.');
        let dir = if direction == HistoryDirection::Forward {
            "f"
        } else {
            "b"
        };
        if p.next() != Some("v3")
            || p.next() != Some(self.incarnation.as_str())
            || p.next() != Some(self.id.as_str())
            || p.next() != Some(dir)
        {
            return Err(inv());
        }
        let next_num = |it: &mut std::str::Split<'_, char>| -> Result<u64, Fault> {
            it.next().ok_or_else(inv)?.parse().map_err(|_| inv())
        };
        let boundary = usize::try_from(next_num(&mut p)?).map_err(|_| inv())?;
        let upper = usize::try_from(next_num(&mut p)?).map_err(|_| inv())?;
        let generation = next_num(&mut p)?;
        if p.next().is_some() || boundary > upper {
            return Err(inv());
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

pub(in crate::session) struct ColdHistoryCache {
    generation: u64,
    start: usize,
    upper: usize,
    pub(in crate::session) items: Vec<HistoryRecordData>,
}
impl ColdHistoryCache {
    pub(in crate::session) const MAX_RECORDS: usize = 256;
    pub(in crate::session) const MAX_BYTES: usize = 2 * 1024 * 1024;
    fn capture(
        history: &[HistoryRecord],
        tree: &crate::storage::HistoryTree,
        page: &HistoryPageCursor,
        legacy: Option<&LegacyExecutionBaseline>,
    ) -> Option<Self> {
        let backward = page.direction == HistoryDirection::Backward;
        let (edge, available) = if backward {
            (page.range.start, page.range.start)
        } else {
            (page.range.end, page.upper - page.range.end)
        };
        let (mut budget, mut items) = (CacheByteBudget(Self::MAX_BYTES), Vec::new());
        for offset in 0..available.min(Self::MAX_RECORDS) {
            let index = if backward {
                edge - offset - 1
            } else {
                edge + offset
            };
            let record = &history[tree.route()[index]];
            if serde_json::to_writer(&mut budget, record).is_err() {
                break;
            }
            items.push(saved::route_record(record, tree, legacy).ok()?);
        }
        if items.is_empty() {
            return None;
        }
        let start = if backward {
            items.reverse();
            edge - items.len()
        } else {
            edge
        };
        Some(Self {
            generation: page.generation,
            start,
            upper: page.upper,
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

pub(in crate::session) async fn read_revoked(caller: &CallerContext) {
    if let Some(mut v) = caller.read_revocation() {
        if *v.borrow() {
            let _ = v.changed().await;
        }
    } else {
        std::future::pending::<()>().await;
    }
}
