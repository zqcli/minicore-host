use super::*;
use minicore_host_runtime::tools::ToolInvocation;

pub struct ToolcallHookContext {
    pub host_id: HostId,
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub turn_id: TurnId,
    pub task_message_id: Option<MessageId>,
    pub tool_call_id: ToolCallId,
    pub source: AgentSource,
    pub tool_name: String,
    pub arguments: Arc<serde_json::Value>,
    pub workspace: Option<PathBuf>,
    pub cancellation: CancellationToken,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolcallGateDecision {
    Allow,
    Deny { reason: String },
    RequireApproval { prompt: String, risk: ApprovalRisk },
}

pub trait BeforeToolcallHook: Send + Sync + 'static {
    fn meta(&self) -> HookMeta<'_>;
    fn scope(&self) -> HookScope {
        HookScope::All
    }
    fn timeout(&self) -> Duration {
        Duration::from_secs(2)
    }
    fn before_toolcall<'a>(
        &'a self,
        ctx: &'a ToolcallHookContext,
    ) -> HookFuture<'a, ToolcallGateDecision>;
}

impl HookRegistry {
    pub async fn run_before_toolcall(&self, ctx: &ToolcallHookContext) -> ToolcallGateDecision {
        use ToolcallGateDecision::*;
        let mut decision = Allow;
        for hook in &self.gates {
            if !hook.scope().matches(&ctx.agent_id, &ctx.session_id) {
                continue;
            }
            match bounded(&ctx.cancellation, hook.timeout(), async {
                hook.before_toolcall(ctx).await
            })
            .await
            {
                Ok(Allow) => (),
                Ok(deny @ Deny { .. }) => return deny,
                Err(failure) => {
                    return Deny {
                        reason: format!("toolcall.before hook {} {failure}", hook.meta().hook_id),
                    };
                }
                Ok(RequireApproval { prompt, risk }) => decision.merge_approval(prompt, risk),
            }
        }
        decision
    }
}

impl ToolcallGateDecision {
    pub(crate) fn merge_approval(&mut self, text: String, level: ApprovalRisk) {
        match self {
            Self::Allow => {
                *self = Self::RequireApproval {
                    prompt: text,
                    risk: level,
                }
            }
            Self::RequireApproval { prompt, risk } => {
                prompt.push('\n');
                prompt.push_str(&text);
                if matches!(
                    (*risk, level),
                    (ApprovalRisk::Low, _) | (_, ApprovalRisk::High)
                ) {
                    *risk = level;
                }
            }
            Self::Deny { .. } => (),
        }
    }
}

impl TurnHooks {
    pub(crate) fn has_gates(&self) -> bool {
        let session = &self.source.session;
        self.registry
            .gates
            .iter()
            .any(|hook| hook.scope().matches(&session.agent_id, &session.session_id))
    }
    pub(crate) async fn gate(
        &self,
        call: &ToolInvocation,
        cancellation: &CancellationToken,
    ) -> ToolcallGateDecision {
        self.registry
            .run_before_toolcall(&ToolcallHookContext {
                host_id: self.source.host_id.clone(),
                agent_id: self.source.session.agent_id.clone(),
                session_id: self.source.session.session_id.clone(),
                turn_id: self.source.turn.turn_id.clone(),
                task_message_id: self.source.task_message_id.clone(),
                tool_call_id: call.tool_call_id.clone(),
                source: self.agent_source.clone(),
                workspace: self.workspace.clone(),
                tool_name: call.tool_name.as_str().into(),
                arguments: call.shared_arguments(),
                cancellation: cancellation.child_token(),
            })
            .await
    }
}
