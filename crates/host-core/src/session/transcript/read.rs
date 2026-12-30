//! Paginated history read (live and cold read-ahead).
use super::*;
use crate::session::history_projection::{LimitedByteCounter, measure_json_bounded};
use crate::{HistoryPageCursor, HistoryRecordData, SessionHistorySnapshot};

type HistoryReadPage = (SessionHistorySnapshot, HistoryPageCursor);
const MAX_AUTOMATION_HISTORY_BYTES: usize = 768 * 1024;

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
        let policy = caller.automation_policy().map(AsRef::as_ref);
        let retained =
            self.read_visible(caller, AutomationMethod::SessionHistoryRead, |state| {
                if let Some(history) = &state.transcript.records {
                    return self
                        .history_page(history, &state.transcript.tree, window, request, policy)
                        .map(Some);
                }
                if !state.runner.preparing
                    && state.lifecycle.block_reason.is_none()
                    && let Some(w) = window
                    && let Some(cache) = &state.transcript.cold_cache
                    && let Some(page) = self.cached_history_page(cache, w, request, policy)?
                {
                    Self::available(state)?;
                    if page.0.data.next_cursor.is_none() {
                        state.transcript.cold_cache = None;
                    }
                    return Ok(Some(page));
                }
                state.transcript.cold_cache = None;
                Ok(None)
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
            rows.map(|r| self.cold_history_page(&r, window, request, policy))
                .transpose()
        });
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            self.access.ensure_live_connection(caller)?;
            let page =
                self.read_visible(caller, AutomationMethod::SessionHistoryRead, |state| {
                    if let Some(history) = &state.transcript.records {
                        return self
                            .history_page(history, &state.transcript.tree, window, request, policy)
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
                        Ok(None) => {
                            Err(state.lifecycle.block_reason.clone().unwrap_or_else(|| {
                                err(
                                    FaultKind::SessionHistoryLoadFailed,
                                    "the history owner has no readable retained content",
                                )
                            }))
                        }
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
        window: Option<HistoryWindow>,
        request: &HistoryReadRequest,
        policy: Option<&AutomationPolicy>,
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
        let page = self.history_page(history, &tree, window, request, policy)?;
        let cache = page
            .0
            .data
            .next_cursor
            .as_ref()
            .and_then(|_| ColdHistoryCache::capture(history, &tree, &page.1));
        Ok((page, cache, tree))
    }

    fn cached_history_page(
        &self,
        cache: &ColdHistoryCache,
        window: HistoryWindow,
        request: &HistoryReadRequest,
        policy: Option<&AutomationPolicy>,
    ) -> Result<Option<HistoryReadPage>, Fault> {
        if window.upper != cache.upper || window.generation != cache.generation {
            return Ok(None);
        }
        let cursor = self.history_range(cache.upper, cache.generation, Some(window), request)?;
        let (start, end) = (cursor.range.start, cursor.range.end);
        if start < cache.start || end > cache.start + cache.items.len() {
            return Ok(None);
        }
        self.history_snapshot(cursor, policy, |i| Ok(cache.items[i - cache.start].clone()))
            .map(Some)
    }

    fn history_page(
        &self,
        history: &[HistoryRecord],
        tree: &crate::storage::HistoryTree,
        window: Option<HistoryWindow>,
        request: &HistoryReadRequest,
        policy: Option<&AutomationPolicy>,
    ) -> Result<HistoryReadPage, Fault> {
        let route = tree.route();
        let window = if let Some(turn) = &request.anchor_turn_id {
            let matches = |&index: &usize| history[index].entry.turn_id() == Some(turn);
            let boundary = match request.direction {
                HistoryDirection::Forward => route.iter().position(matches),
                HistoryDirection::Backward => route.iter().rposition(matches).map(|i| i + 1),
            }
            .ok_or_else(|| {
                err(
                    FaultKind::SessionTurnNotFound,
                    "Turn is not on the active history route",
                )
            })?;
            Some(HistoryWindow {
                boundary,
                upper: route.len(),
                generation: tree.generation(),
            })
        } else {
            window
        };
        let cursor = self.history_range(route.len(), tree.generation(), window, request)?;
        self.history_snapshot(cursor, policy, |i| {
            saved::route_record(&history[route[i]], tree)
        })
    }

    fn history_snapshot(
        &self,
        mut cursor: HistoryPageCursor,
        policy: Option<&AutomationPolicy>,
        row: impl Fn(usize) -> Result<HistoryRecordData, Fault>,
    ) -> Result<HistoryReadPage, Fault> {
        let mut snapshot = SessionHistorySnapshot {
            source: self.identity(),
            data: HistoryPageData {
                items: Vec::new(),
                next_cursor: None,
                upper_bound: cursor.upper as u64,
            },
        };
        if let Some(policy) = policy {
            let mut budget = LimitedByteCounter::new(MAX_AUTOMATION_HISTORY_BYTES);
            serde_json::to_writer(&mut budget, &snapshot).map_err(history_encoding_failed)?;
            let items = &mut snapshot.data.items;
            let backward = cursor.direction == HistoryDirection::Backward;
            // Advance from the requested edge; wire order remains chronological.
            for offset in 0..cursor.range.len() {
                let i = if backward {
                    cursor.range.end - 1 - offset
                } else {
                    cursor.range.start + offset
                };
                let mut item = row(i)?;
                policy.project_associations(&mut item.delegations);
                // The empty snapshot includes [] and a null cursor. A v3 cursor
                // is ASCII without escapes, replacing null with a quoted string.
                let cursor_bytes = cursor.after(offset + 1)?.map_or(0, |s| s.len() - 2);
                let fits = match serde_json::to_writer(&mut budget, &item) {
                    Ok(()) => budget.remaining() >= cursor_bytes + offset,
                    Err(e) if e.is_io() => false,
                    Err(e) => return Err(history_encoding_failed(e)),
                };
                if !fits {
                    if items.is_empty() {
                        return Err(err(
                            FaultKind::SessionHistoryLoadFailed,
                            "single history record exceeds automation byte budget",
                        ));
                    }
                    break;
                }
                items.push(item);
            }
            if backward {
                items.reverse();
                cursor.range.start = cursor.range.end - items.len();
            } else {
                cursor.range.end = cursor.range.start + items.len();
            }
        } else {
            snapshot.data.items = cursor.range.clone().map(row).collect::<Result<_, _>>()?;
        }
        snapshot.data.next_cursor = cursor.after(snapshot.data.items.len())?;
        Ok((snapshot, cursor))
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
    ) -> Option<Self> {
        let backward = page.direction == HistoryDirection::Backward;
        let (edge, available) = if backward {
            (page.range.start, page.range.start)
        } else {
            (page.range.end, page.upper - page.range.end)
        };
        let (mut remaining, mut items) = (Self::MAX_BYTES, Vec::new());
        for offset in 0..available.min(Self::MAX_RECORDS) {
            let index = if backward {
                edge - offset - 1
            } else {
                edge + offset
            };
            let record = &history[tree.route()[index]];
            let Ok(Some(size)) = measure_json_bounded(record, remaining) else {
                break;
            };
            remaining -= size;
            items.push(saved::route_record(record, tree).ok()?);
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

fn history_encoding_failed(error: serde_json::Error) -> Fault {
    err(FaultKind::SessionHistoryLoadFailed, error.to_string())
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
