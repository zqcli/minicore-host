//! Manual utilities share the same conversation and process pool as Turns.
use super::{
    compaction::{self, AcpCompactOutcome},
    session_pool::{AcpSessionManager, apply_model_and_reasoning_strict, build_launch_fingerprint},
    usage::acp_usage_to_runtime,
};
use minicore_host_core::{ExternalAgentCompactionRequest, ExternalAgentCompactionResult};
use minicore_host_protocol::{
    CompactionContextTokens, CompactionOutcome, ExternalCompaction, ExternalContextSnapshot, Fault,
    FaultKind,
};
use minicore_host_runtime::model::{ModelCredentialSource, ModelUsageSource};
use std::{path::PathBuf, time::Duration};

impl AcpSessionManager {
    pub(crate) async fn compact_session(
        &self,
        request: ExternalAgentCompactionRequest,
        cwd: PathBuf,
        provider: String,
        provider_model: String,
    ) -> Result<ExternalAgentCompactionResult, Fault> {
        if request.external_session.external_agent
            != minicore_host_protocol::AgentSource::External(self.adapter.id().clone())
        {
            return Err(Fault::new(
                FaultKind::SessionCompactionFailed,
                "external conversation belongs to a different backend",
            ));
        }
        let command = self.adapter.compact_command().ok_or_else(|| {
            Fault::new(
                FaultKind::SessionCompactionFailed,
                "ACP adapter does not support compaction",
            )
        })?;
        let launch = self
            .adapter
            .prepare_launch(request.config.external_agent.as_deref())
            .await?;
        let fingerprint = build_launch_fingerprint(&launch, &cwd, "", &[]);
        let mut guard = self.lock_session(&request.session_id).await?;
        if guard.as_ref().is_none_or(|live| {
            !live.client.is_alive()
                || live.process_fingerprint != fingerprint
                || live.acp_session_id != request.external_session.session_id
        }) {
            if let Some(old) = guard.take() {
                old.client.session_close(&old.acp_session_id).await;
                old.client.shutdown().await?;
            }
            // Resume the original conversation without replacing its bound prompt.
            // Utility work never binds executable Host tools. A later Turn restores
            // the ordinary MCP declarations and refreshed prompt through the pool.
            *guard = Some(
                self.open_session(
                    &launch,
                    &cwd,
                    fingerprint,
                    Some(&request.external_session.session_id),
                    "",
                    &[],
                    &|_| Vec::new(),
                )
                .await?,
            );
        }
        let live = guard.as_mut().expect("opened external conversation");
        if let Err(fault) = apply_model_and_reasoning_strict(
            &live.client,
            &live.acp_session_id,
            &mut live.config_options,
            &provider_model,
            request.config.reasoning,
        )
        .await
        {
            if let Some(old) = guard.take() {
                let _ = self.discard(old.client).await;
            }
            return Err(fault);
        }
        let report = compaction::compact(
            &live.client,
            &live.acp_session_id,
            command,
            &request.cancellation,
            Duration::from_millis(request.config.execution.model_timeout_ms),
        )
        .await;
        let context = report
            .context
            .filter(|_| matches!(&report.outcome, Ok(AcpCompactOutcome::Compacted { .. })))
            .map(|(used_tokens, window_tokens)| ExternalContextSnapshot {
                model: request.config.model.clone(),
                external_session_id: live.acp_session_id.clone(),
                used_tokens,
                window_tokens,
            });
        let context_tokens = request
            .context
            .as_ref()
            .zip(context.as_ref())
            .filter(|(before, after)| {
                before.model == after.model
                    && before.external_session_id == after.external_session_id
            })
            .map(|(before, after)| CompactionContextTokens {
                before_tokens: before.used_tokens,
                after_tokens: after.used_tokens,
            });
        let outcome = match report.outcome {
            Ok(AcpCompactOutcome::Compacted {
                compaction_id,
                summary,
            }) => CompactionOutcome::ExternalCompacted {
                compaction: ExternalCompaction {
                    compaction_id,
                    summary,
                    context_tokens,
                },
            },
            Ok(AcpCompactOutcome::Cancelled) => CompactionOutcome::Cancelled,
            Err(fault) => {
                // A failed/timed-out request must not leak work into the next Turn.
                if let Some(old) = guard.take() {
                    self.discard(old.client).await?;
                }
                CompactionOutcome::Failed { fault }
            }
        };
        Ok(ExternalAgentCompactionResult {
            outcome,
            context,
            usage: report.usage.as_ref().map(acp_usage_to_runtime),
            usage_source: Some(ModelUsageSource {
                provider,
                credential: ModelCredentialSource::Profile(launch.profile_name),
            }),
        })
    }
}
