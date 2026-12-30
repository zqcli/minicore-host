//! Explicit test fixtures for real journal ownership and stored bytes.
//!
//! This non-default feature is for development dependencies. It does not provide
//! production persistence, recovery, or confirmation APIs. Callers synchronize
//! their scenarios before inspecting or corrupting an owned history file.

mod read;

pub use read::read_history_bytes;
use std::{io, path::Path};

use crate::storage::{
    HistoryEntry, HistoryRecord, LoadedHistory, SaveRange, SessionJournal, StorageError,
};
use minicore_host_runtime::history::HistoryItem;

pub trait JournalTestExt {
    fn append_entries(&mut self, entries: Vec<HistoryEntry>) -> Result<SaveRange, StorageError>;
}

pub trait LoadedHistoryTestExt {
    /// Original native transcript, never the compressed model projection.
    fn runtime_history(&self) -> Vec<HistoryItem>;
}

impl LoadedHistoryTestExt for LoadedHistory {
    fn runtime_history(&self) -> Vec<HistoryItem> {
        self.records
            .iter()
            .filter_map(HistoryRecord::runtime_item)
            .collect()
    }
}

#[derive(Clone, Copy, Debug)]
pub enum AppendFailure {
    BeforeWrite,
    AfterPrefix(usize),
    BeforeFileSync,
}

/// Run an atomic batch append, failing at the named existing storage seam.
pub fn append_batch_with_failure(
    journal: &mut SessionJournal,
    records: Vec<HistoryRecord>,
    failure: AppendFailure,
) -> Result<SaveRange, StorageError> {
    journal.append_batch_with_failure_for_test(records, failure)
}

/// Corrupt actual bytes through the existing owner's handle. This does not
/// update its stamp, accepted range, pending bytes, or persistence confirmation.
pub fn overwrite_owned_history(journal: &mut SessionJournal, bytes: &[u8]) -> io::Result<()> {
    journal.overwrite_owned_history_for_test(bytes)
}

pub fn read_history_text(path: impl AsRef<Path>) -> io::Result<String> {
    String::from_utf8(read_history_bytes(path)?)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// Launch and completed handoff for one task in the caller's native history.
#[cfg(test)]
pub(crate) fn delegation_records(
    parent: minicore_host_protocol::SessionRef,
    position: u64,
) -> [HistoryRecord; 2] {
    use minicore_host_protocol::{
        AgentMessageKind, AgentMessageRelation, AgentSenderContext, DelegationAssociation,
        DelegationTerminal, MessageId, MessageMode, MessageSource, SessionId, SessionRef,
        Timestamp, ToolCallId, ToolCallRef, TurnId, TurnOutcome,
    };
    use minicore_host_runtime::{
        LoopId, ToolResultHistory, UserHistory, UserInput, UserMessageKind,
        tools::{ToolOutput, ToolResultOutcome},
    };
    let mut task = DelegationAssociation {
        child: SessionRef {
            agent_id: parent.agent_id.clone(),
            session_id: SessionId::new().unwrap(),
        },
        parent,
        origin: ToolCallRef {
            turn_id: TurnId::new().unwrap(),
            tool_call_id: ToolCallId::new(format!("create-{position}")).unwrap(),
        },
        name: Some("worker".into()),
        task_message_id: MessageId::new().unwrap(),
        parent_task_message_id: None,
        terminal: None,
    };
    let mut launch = HistoryRecord::new(
        task.parent.session_id.clone(),
        position,
        HistoryEntry::Runtime {
            turn_id: task.origin.turn_id.clone(),
            response_index: 0,
            item: HistoryItem::ToolResult(ToolResultHistory {
                loop_id: LoopId::new().unwrap(),
                request_index: 0,
                call_id: task.origin.tool_call_id.clone(),
                tool_name: "agent".parse().unwrap(),
                outcome: ToolResultOutcome::Success,
                output: ToolOutput::new("accepted").unwrap(),
            }),
        },
    );
    launch.delegations.push(task.clone());
    let mut result = HistoryRecord::new(
        task.parent.session_id.clone(),
        position + 1,
        HistoryEntry::Input {
            received_at: Timestamp::now(),
            turn_id: TurnId::new().unwrap(),
            message_id: MessageId::new().unwrap(),
            source: MessageSource::agent_with(
                task.child.clone(),
                AgentSenderContext {
                    relation: Some(AgentMessageRelation::Child),
                    message_kind: Some(AgentMessageKind::Result),
                    ..Default::default()
                },
            ),
            mode: MessageMode::FollowUp,
            in_reply_to: Some(task.task_message_id.clone()),
            user: UserHistory {
                loop_id: LoopId::new().unwrap(),
                kind: UserMessageKind::Prompt,
                input: UserInput::text("child result\n完整结果").unwrap(),
            },
        },
    );
    task.terminal = Some(DelegationTerminal::Executed {
        turn_id: TurnId::new().unwrap(),
        outcome: TurnOutcome::Completed,
    });
    result.delegations.push(task);
    [launch, result]
}
