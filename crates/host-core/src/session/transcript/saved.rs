//! Record projection DTOs and cold saved turn snapshot reads.
use super::*;
use crate::extensions::MAX_AUTOMATION_OUTBOUND_BYTES;
use crate::session::history_projection::LimitedByteCounter;
use crate::{
    HistoryItemData, HistoryRecordData, SavedTurnTerminal, TurnHistoryItemData, TurnPartialData,
    TurnRecordData, TurnResultOrigin, TurnResultSnapshot, TurnTerminalData,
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

    pub(in crate::session) fn from_entry(
        entry: &HistoryEntry,
    ) -> Result<Option<Self>, &'static str> {
        match entry {
            HistoryEntry::TreeSelected { .. }
            | HistoryEntry::TreeMessageSelected { .. }
            | HistoryEntry::UtilityUsage => Ok(None),
            HistoryEntry::Input {
                received_at,
                user,
                message_id,
                source,
                mode,
                in_reply_to,
                ..
            } => Ok(Some(Self::from_input(
                user,
                Some(*received_at),
                message_id,
                source,
                *mode,
                in_reply_to.as_ref(),
            ))),
            HistoryEntry::Runtime { item, .. } => Self::try_from(item).map(Some),
            HistoryEntry::Partial { partial, .. } => Ok(Some(Self::Partial {
                partial: partial.into(),
            })),
            HistoryEntry::ExternalCompaction { compaction } => Ok(Some(Self::ExternalCompaction {
                compaction: compaction.clone(),
            })),
            HistoryEntry::Compaction {
                source_position,
                covered_items,
                summary,
                context_tokens,
            } => Ok(Some(Self::Compaction {
                text: summary.content.as_str().to_owned(),
                source_position: *source_position,
                covered_items: *covered_items,
                context_tokens: *context_tokens,
            })),
            HistoryEntry::TurnFinished {
                remote_delivery,
                finished_at,
                requests,
                tool_rounds,
                model_attempts,
                outcome,
                reason,
                ..
            } => Ok(Some(Self::TurnFinished {
                remote_delivery: *remote_delivery,
                terminal: TurnTerminalData {
                    finished_at: *finished_at,
                    requests: *requests,
                    tool_rounds: *tool_rounds,
                    model_attempts: model_attempts.clone(),
                    outcome: *outcome,
                    reason: reason.clone(),
                },
            })),
        }
    }
}

impl HistoryRecordData {
    pub(in crate::session) fn from_record(record: &HistoryRecord) -> Result<Self, Fault> {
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
            .map_err(|msg| err(FaultKind::SessionHistoryLoadFailed, msg))?
            .ok_or_else(|| {
                err(
                    FaultKind::SessionHistoryLoadFailed,
                    "history metadata record has no public projection",
                )
            })?;
        let execution = record.execution.clone();
        if let HistoryItemData::Assistant { response } = &mut item {
            response.usage_scope = execution
                .as_ref()
                .map_or(UsageScope::Unknown, |e| e.usage_scope);
        }
        Ok(Self {
            execution,
            position: record.position,
            recorded_at: record.recorded_at,
            turn_id: record.entry.turn_id().cloned(),
            response_index,
            delegations: record.delegations.clone(),
            item,
        })
    }
}

pub(in crate::session) fn route_record(
    record: &HistoryRecord,
    tree: &crate::storage::HistoryTree,
) -> Result<HistoryRecordData, Fault> {
    let mut row = HistoryRecordData::from_record(record)?;
    row.position = tree.position(record.position as usize) as u64;
    if let HistoryItemData::Compaction {
        source_position, ..
    } = &mut row.item
    {
        *source_position = row.position;
    }
    Ok(row)
}

impl SessionController {
    pub(crate) async fn turn_result_snapshot(
        &self,
        caller: &CallerContext,
        id: &TurnId,
    ) -> Result<TurnResultSnapshot, Fault> {
        self.access.ensure_live_connection(caller)?;
        if let Some(result) = self.retained_result_snapshot(caller, id)? {
            return Ok(result);
        }
        let resident = self.read_visible(caller, AutomationMethod::TurnResult, |s| {
            let transcript = &s.transcript;
            Ok(transcript.records.as_ref().map(|records| {
                (
                    records.clone(),
                    transcript.tree.clone(),
                    transcript.flushed_position,
                )
            }))
        })?;
        let project = async {
            let (records, tree, flushed_position) = match resident {
                Some((records, tree, flushed_position)) => (records, Some(tree), flushed_position),
                None => {
                    let records = self.backend.read_saved_history().await?;
                    let end = records.len() as u64;
                    (Arc::new(records), None, end)
                }
            };
            let id = id.clone();
            let policy = caller.automation_policy().cloned();
            tokio::task::spawn_blocking(move || {
                let records = confirmed_records(&records, flushed_position);
                let tree = match tree {
                    Some(tree) => tree,
                    None => Arc::new(
                        crate::storage::HistoryTree::from_records(records)
                            .map_err(|e| err(FaultKind::SessionHistoryLoadFailed, e.to_string()))?,
                    ),
                };
                project_records(&id, records, &tree, policy.as_deref())
            })
            .await
            .map_err(|_| saved_read_failed())?
        };
        let saved = tokio::select! {
            result = AssertUnwindSafe(project).catch_unwind() => result.unwrap_or_else(|_| Err(saved_read_failed())),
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
        self.access.ensure_live_connection(caller)?;
        if let Some(result) = self.retained_result_snapshot(caller, id)? {
            return Ok(result);
        }
        let mut projection = saved?;
        let terminal = projection.terminal.take().ok_or_else(|| {
            err(
                FaultKind::SessionTurnNotFound,
                "Turn is not available in this Session",
            )
        })?;
        self.read_visible(caller, AutomationMethod::TurnResult, |state| {
            let mut identity = self.identity();
            if let Some(agent_id) = projection.agent_id.take() {
                identity.agent_id = agent_id;
            } else if state.binding.binding_revision != 0 || state.info.forked_from.is_some() {
                // No unambiguous execution identity after rebind or inheritance.
                return Err(err(
                    FaultKind::SessionHistoryLoadFailed,
                    "saved Turn has no execution identity",
                ));
            }
            projection.finish(TurnResultSnapshot {
                session: identity,
                turn_id: id.clone(),
                origin: TurnResultOrigin::Saved {
                    terminal,
                    records: Vec::new(),
                },
            })
        })
    }
}

fn saved_read_failed() -> Fault {
    err(
        FaultKind::SessionHistoryLoadFailed,
        "saved Turn reader failed unexpectedly",
    )
}

pub(in crate::session) struct TurnProjection {
    agent_id: Option<AgentId>,
    terminal: Option<SavedTurnTerminal>,
    records: Vec<TurnRecordData>,
    budget: Option<LimitedByteCounter>,
}

impl TurnProjection {
    pub(in crate::session) fn finish(
        self,
        mut snapshot: TurnResultSnapshot,
    ) -> Result<TurnResultSnapshot, Fault> {
        // The empty records array accounts for the brackets; the individual
        // entries and separators have already been charged during projection.
        if let Some(budget) = self.budget {
            serde_json::to_writer(budget, &snapshot).map_err(turn_encoding_failed)?;
        }
        match &mut snapshot.origin {
            TurnResultOrigin::Retained { records, .. }
            | TurnResultOrigin::Saved { records, .. } => *records = self.records,
        }
        Ok(snapshot)
    }
}

fn turn_encoding_failed(error: serde_json::Error) -> Fault {
    if error.is_io() {
        err(
            FaultKind::HostObservationInvalid,
            "automation turn.result response exceeds size budget",
        )
    } else {
        err(FaultKind::SessionHistoryLoadFailed, error.to_string())
    }
}

pub(in crate::session) fn project_records(
    id: &TurnId,
    rows: &[HistoryRecord],
    tree: &crate::storage::HistoryTree,
    policy: Option<&AutomationPolicy>,
) -> Result<TurnProjection, Fault> {
    let mut projection = TurnProjection {
        agent_id: None,
        terminal: None,
        records: Vec::new(),
        budget: policy.map(|_| LimitedByteCounter::new(MAX_AUTOMATION_OUTBOUND_BYTES)),
    };
    for record in rows.iter().filter(|r| r.entry.turn_id() == Some(id)) {
        let mut row = route_record(record, tree)?;
        if let Some(policy) = policy {
            policy.project_associations(&mut row.delegations);
        }
        if projection.agent_id.is_none() {
            projection.agent_id = row.execution.map(|e| e.agent_id);
        }
        let item = match row.item {
            HistoryItemData::Partial { partial } => TurnRecordData::Partial(TurnPartialData {
                position: row.position,
                recorded_at: row.recorded_at,
                response_index: row.response_index.expect("native partial response index"),
                partial,
            }),
            HistoryItemData::TurnFinished {
                terminal: facts, ..
            } => {
                projection.terminal = Some(SavedTurnTerminal {
                    position: row.position,
                    recorded_at: row.recorded_at,
                    terminal: facts,
                });
                continue;
            }
            item => TurnRecordData::Item(TurnHistoryItemData {
                delegations: row.delegations,
                position: row.position,
                recorded_at: row.recorded_at,
                response_index: row.response_index,
                item,
            }),
        };
        if let Some(budget) = &mut projection.budget {
            if !projection.records.is_empty() {
                std::io::Write::write_all(budget, b",")
                    .map_err(serde_json::Error::io)
                    .map_err(turn_encoding_failed)?;
            }
            serde_json::to_writer(budget, &item).map_err(turn_encoding_failed)?;
        }
        projection.records.push(item);
    }
    Ok(projection)
}
