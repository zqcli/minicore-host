use super::*;
use minicore_host_runtime::{model::ModelMessage, prompt::PreparedPrompt};

pub struct PromptHookContext {
    pub host_id: HostId,
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub source: AgentSource,
    pub workspace: Option<PathBuf>,
    pub cancellation: CancellationToken,
}

pub trait BeforePromptHook: Send + Sync + 'static {
    fn meta(&self) -> HookMeta<'_>;
    fn scope(&self) -> HookScope {
        HookScope::All
    }
    fn timeout(&self) -> Duration {
        Duration::from_secs(2)
    }
    fn required(&self) -> bool {
        false
    }
    fn before_prompt<'a>(
        &'a self,
        ctx: &'a PromptHookContext,
    ) -> HookFuture<'a, Result<Option<String>, String>>;
}

impl HookRegistry {
    fn has_matching_required_prompt(&self, agent_id: &AgentId, session_id: &SessionId) -> bool {
        self.prompts
            .iter()
            .any(|hook| hook.scope().matches(agent_id, session_id) && hook.required())
    }

    pub async fn run_before_prompt(&self, ctx: &PromptHookContext) -> Result<Vec<String>, Fault> {
        let mut fragments = Vec::new();
        let mut failure = None;
        for hook in &self.prompts {
            if !hook.scope().matches(&ctx.agent_id, &ctx.session_id) {
                continue;
            }
            let id = hook.meta().hook_id;
            let required = hook.required();
            let reason = match bounded(&ctx.cancellation, hook.timeout(), async {
                hook.before_prompt(ctx).await
            })
            .await
            {
                Ok(Ok(None)) => continue,
                Ok(Ok(Some(text))) if text.trim().is_empty() => continue,
                Ok(Ok(Some(text))) if text.len() <= self.budget => {
                    fragments.push((id, required, text));
                    continue;
                }
                Ok(Ok(Some(_))) => "exceeded byte budget",
                Ok(Err(_)) => "failed",
                Err(reason) => reason,
            };
            if ctx.cancellation.is_cancelled() {
                return Err(prompt_error(id, "cancelled"));
            }
            if required {
                failure.get_or_insert_with(|| prompt_error(id, reason));
            } else {
                tracing::warn!(hook = id, reason, "skipping prompt.before hook");
            }
        }
        if let Some(fault) = failure {
            return Err(fault);
        }
        let mut remaining = self.budget;
        for (id, required, text) in &fragments {
            if *required {
                remaining = remaining
                    .checked_sub(text.len())
                    .ok_or_else(|| prompt_error(id, "exceeded byte budget"))?;
            }
        }
        Ok(fragments
            .into_iter()
            .filter_map(|(id, required, text)| {
                if !required {
                    if text.len() > remaining {
                        tracing::warn!(hook = id, "skipping oversized optional prompt fragment");
                        return None;
                    }
                    remaining -= text.len();
                }
                Some(text)
            })
            .collect())
    }
}

fn prompt_error(id: &str, reason: &str) -> Fault {
    Fault::new(
        FaultKind::TurnInternalUnexpected,
        format!("prompt.before hook {id} {reason}"),
    )
}

impl TurnHooks {
    pub(crate) async fn external_prompt(
        &self,
        supported: bool,
        cancellation: &CancellationToken,
    ) -> Result<Vec<String>, Fault> {
        if supported {
            return self.prompt(cancellation).await;
        }
        let session = &self.source.session;
        if self
            .registry
            .has_matching_required_prompt(&session.agent_id, &session.session_id)
        {
            return Err(Fault::new(
                FaultKind::SessionConfigInvalid,
                "external driver does not support required prompt.before hooks",
            ));
        }
        Ok(Vec::new())
    }

    pub(crate) fn has_prompts(&self) -> bool {
        !self.registry.prompts.is_empty()
    }
    pub(crate) async fn prompt(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<Vec<String>, Fault> {
        self.registry
            .run_before_prompt(&PromptHookContext {
                host_id: self.source.host_id.clone(),
                agent_id: self.source.session.agent_id.clone(),
                session_id: self.source.session.session_id.clone(),
                source: self.agent_source.clone(),
                workspace: self.workspace.clone(),
                cancellation: cancellation.child_token(),
            })
            .await
    }
}

/// Bound once per Turn and refreshed only after committed automatic compaction.
#[derive(Default)]
pub(crate) struct PromptFragments(Vec<ModelMessage>);
impl PromptFragments {
    pub(crate) async fn refresh(
        &mut self,
        binding: &crate::PreparedTurnBinding,
        cancellation: &CancellationToken,
    ) -> Result<(), Fault> {
        if let Some(hooks) = binding.hooks.as_ref().filter(|h| h.has_prompts()) {
            self.0 = hooks
                .prompt(cancellation)
                .await?
                .into_iter()
                .map(|s| ModelMessage::System(s.into()))
                .collect();
        }
        Ok(())
    }
    pub(crate) fn append(&self, prompt: &mut PreparedPrompt, history_len: usize) {
        if self.0.is_empty() {
            return;
        }
        // A compacted history may itself begin with a system message.
        let end = prompt
            .history_indices
            .as_ref()
            .and_then(|i| i.first())
            .copied()
            .unwrap_or_else(|| prompt.messages.len().saturating_sub(history_len));
        prompt.messages.splice(end..end, self.0.iter().cloned());
        if let Some(indices) = &mut prompt.history_indices {
            for index in indices.iter_mut().filter(|i| **i >= end) {
                *index += self.0.len();
            }
        }
    }
}
