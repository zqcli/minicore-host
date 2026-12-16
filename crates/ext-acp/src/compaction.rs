//! Manual ACP compaction: a slash command is only successful when the agent
//! reports a completed compaction entity. A prompt response alone is not proof.

use super::protocol::{AcpClient, AcpPromptResult, AcpUsage};
use minicore_host_protocol::{Fault, FaultKind};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub(super) enum AcpCompactOutcome {
    Compacted {
        compaction_id: String,
        summary: Option<String>,
    },
    Cancelled,
}

pub(super) struct AcpCompactResult {
    pub outcome: Result<AcpCompactOutcome, Fault>,
    pub usage: Option<AcpUsage>,
    pub context: Option<(u64, Option<u64>)>,
}

/// The caller owns the session slot and must terminate the process on failure
/// so an unacknowledged prompt cannot continue into the next operation.
pub(super) async fn compact(
    client: &AcpClient,
    session_id: &str,
    command: &str,
    cancellation: &CancellationToken,
    timeout: Duration,
) -> AcpCompactResult {
    let supported = tokio::select! {
        biased;
        _ = cancellation.cancelled() => return AcpCompactResult {
            outcome: Ok(AcpCompactOutcome::Cancelled), usage: None, context: None,
        },
        result = client.wait_for_command(session_id, command, timeout) => result,
    };
    if !matches!(supported, Ok(true)) {
        return AcpCompactResult {
            outcome: Err(supported.err().unwrap_or_else(|| {
                failed(&format!(
                    "ACP did not advertise the /{command} command for this session"
                ))
            })),
            usage: None,
            context: None,
        };
    }

    let (tx, mut updates) = mpsc::unbounded_channel();
    client.attach_session(
        session_id.to_owned(),
        tx,
        Arc::new(|_| Box::pin(async { json!({ "outcome": { "outcome": "cancelled" } }) })),
    );
    // Initial usage belongs to session setup, not the compaction result.
    while updates.try_recv().is_ok() {}
    let mut report = CompactionReport::default();
    let mut usage = None;
    let response: Result<AcpPromptResult, Fault> = async {
        // Do not append a team snapshot: text following a command can ask the peer to
        // continue working, which must not gain authority from this operation.
        let pending = client
            .start_session_prompt(session_id, &format!("/{command}"))
            .await?;
        let response = pending.wait(Some(timeout));
        tokio::pin!(response);
        let mut cancel_sent = false;
        let result = loop {
            tokio::select! {
                biased;
                Some(update) = updates.recv() => report.observe(&update)?,
                result = &mut response => break result,
                _ = cancellation.cancelled(), if !cancel_sent => {
                    cancel_sent = true;
                    client.session_cancel(session_id).await;
                }
            }
        };
        usage = result
            .as_ref()
            .ok()
            .and_then(|response| response.usage.clone());
        // The reader delivers notifications before the terminal response.
        while let Ok(update) = updates.try_recv() {
            report.observe(&update)?;
        }
        result
    }
    .await;
    client.detach_session(session_id);

    let outcome = response.and_then(|result| report.finish(&result));
    AcpCompactResult {
        outcome,
        usage,
        context: report.context,
    }
}

#[derive(Default)]
struct CompactionReport {
    entries: Vec<CompactionEntry>,
    context: Option<(u64, Option<u64>)>,
}

struct CompactionEntry {
    id: String,
    status: String,
    summary: Option<String>,
    error: Option<String>,
}

impl CompactionReport {
    fn observe(&mut self, update: &Value) -> Result<(), Fault> {
        match update.get("sessionUpdate").and_then(Value::as_str) {
            Some("compaction_update" | "compaction_summary_chunk") => {
                let id = update
                    .get("compactionId")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| failed("ACP compaction update omitted its compactionId"))?;
                let index = self
                    .entries
                    .iter()
                    .position(|entry| entry.id == id)
                    .unwrap_or_else(|| {
                        self.entries.push(CompactionEntry {
                            id: id.to_owned(),
                            status: "in_progress".to_owned(),
                            summary: None,
                            error: None,
                        });
                        self.entries.len() - 1
                    });
                let entry = &mut self.entries[index];
                if update["sessionUpdate"] == "compaction_summary_chunk" {
                    if let Some(text) = update.get("content").and_then(text_content) {
                        entry.summary.get_or_insert_default().push_str(text);
                    }
                    return Ok(());
                }
                entry.status = update
                    .get("status")
                    .and_then(Value::as_str)
                    .ok_or_else(|| failed("ACP compaction update omitted its status"))?
                    .to_owned();
                if entry.status == "completed" {
                    // Pre-checkpoint usage_update values belong to the old context.
                    self.context = None;
                }
                if let Some(summary) = update.get("summary") {
                    entry.summary = summary
                        .as_array()
                        .map(|blocks| blocks.iter().filter_map(text_content).collect::<String>())
                        .filter(|text| !text.is_empty());
                }
                if let Some(error) = update.get("error") {
                    entry.error = error.as_str().map(str::to_owned);
                }
            }
            Some("usage_update") => {
                if let Some(used) = update.get("used").and_then(Value::as_u64) {
                    let size = update
                        .get("size")
                        .and_then(Value::as_u64)
                        .filter(|&size| size > 0);
                    self.context = Some((used, size));
                }
            }
            Some("tool_call" | "tool_call_update") => {
                return Err(failed("ACP attempted tool execution during compaction"));
            }
            _ => {}
        }
        Ok(())
    }

    fn finish(&self, response: &AcpPromptResult) -> Result<AcpCompactOutcome, Fault> {
        if let Some(entry) = self.entries.iter().find(|entry| entry.status == "failed") {
            return Err(failed(
                entry.error.as_deref().unwrap_or("ACP compaction failed"),
            ));
        }
        match self.entries.last() {
            Some(entry) if entry.status == "completed" => Ok(AcpCompactOutcome::Compacted {
                compaction_id: entry.id.clone(),
                summary: entry.summary.clone(),
            }),
            Some(entry) if entry.status == "cancelled" => Ok(AcpCompactOutcome::Cancelled),
            _ if response.stop_reason.as_deref() == Some("cancelled") => {
                Ok(AcpCompactOutcome::Cancelled)
            }
            _ => Err(failed(
                "ACP did not confirm compaction with a completed compaction_update; the context change is unconfirmed",
            )),
        }
    }
}

fn text_content(block: &Value) -> Option<&str> {
    (block.get("type").and_then(Value::as_str) == Some("text"))
        .then(|| block.get("text").and_then(Value::as_str))
        .flatten()
}

fn failed(message: &str) -> Fault {
    Fault::new(FaultKind::SessionCompactionFailed, message)
}

#[cfg(test)]
#[path = "compaction_tests.rs"]
mod tests;
