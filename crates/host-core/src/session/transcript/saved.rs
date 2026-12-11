//! Record projection DTOs and cold saved turn snapshot reads.
use super::*;
use crate::{
    HistoryItemData, HistoryRecordData, SavedTurnTerminal, TurnHistoryItemData, TurnPartialData,
    TurnResultData, TurnResultSnapshot, TurnTerminalData,
};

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
            HistoryEntry::ExternalCompaction { compaction } => Some(Self::ExternalCompaction {
                compaction: compaction.clone(),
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
            response.apply_recorded_usage(source);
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

pub(super) fn route_record(
    record: &HistoryRecord,
    tree: &crate::storage::HistoryTree,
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

impl SessionController {
    pub(crate) async fn turn_result_snapshot(
        &self,
        caller: &CallerContext,
        id: &TurnId,
    ) -> Result<TurnResultSnapshot, Fault> {
        if let Some(result) = self.retained_result_snapshot(caller, id)? {
            return Ok(result);
        }
        let saved = tokio::select! {
            result = AssertUnwindSafe(self.backend.read_saved_turn(id)).catch_unwind() => {
                result.unwrap_or_else(|_| Err(err(FaultKind::SessionHistoryLoadFailed, "saved Turn reader failed unexpectedly")))
            }
            _ = read::read_revoked(caller) => return Err(err(FaultKind::HostAccessInvalid, "saved Turn reader connection is no longer valid")),
        };
        let failed = saved
            .as_ref()
            .err()
            .filter(|f| f.kind() == Some(FaultKind::SessionHistoryLoadFailed))
            .map(|fault| {
                diagnostics::history_failed(
                    diagnostic::session_context(&self.identity()),
                    fault,
                    "saved_turn_read",
                    self.lock().controller_revision,
                )
            });
        diagnostic::emit(failed);
        if let Some(result) = self.retained_result_snapshot(caller, id)? {
            return Ok(result);
        }
        let source = self.lock().info.config.source;
        let rows = saved?
            .iter()
            .map(|r| HistoryRecordData::from_record(r, source))
            .collect::<Vec<_>>();
        let (history, partials, terminal) = project_records(id, &rows);
        let data = TurnResultData {
            info: None,
            config: None,
            saved_terminal: Some(terminal.ok_or_else(|| {
                err(
                    FaultKind::SessionTurnNotFound,
                    "Turn is not available in this Session",
                )
            })?),
            history,
            partials,
        };
        if let Some(result) = self.retained_result_snapshot(caller, id)? {
            return Ok(result);
        }
        Ok(TurnResultSnapshot {
            source: TurnIdentity {
                session: self.identity(),
                turn_id: id.clone(),
                load_id: None,
            },
            data,
        })
    }
}

pub(in crate::session) fn project_records(
    id: &TurnId,
    rows: &[HistoryRecordData],
) -> (
    Vec<TurnHistoryItemData>,
    Vec<TurnPartialData>,
    Option<SavedTurnTerminal>,
) {
    let (mut history, mut partials, mut terminal) = (Vec::new(), Vec::new(), None);
    for row in rows.iter().filter(|r| r.turn_id.as_ref() == Some(id)) {
        match &row.item {
            HistoryItemData::Partial { partial } => partials.push(TurnPartialData {
                position: row.position,
                recorded_at: row.recorded_at,
                response_index: row.response_index.expect("native partial response index"),
                partial: partial.clone(),
            }),
            HistoryItemData::TurnFinished { terminal: facts } => {
                terminal = Some(SavedTurnTerminal {
                    position: row.position,
                    recorded_at: row.recorded_at,
                    terminal: facts.clone(),
                })
            }
            _ => history.push(TurnHistoryItemData {
                delegations: row.delegations.clone(),
                position: row.position,
                recorded_at: row.recorded_at,
                response_index: row.response_index,
                item: row.item.clone(),
            }),
        }
    }
    (history, partials, terminal)
}
