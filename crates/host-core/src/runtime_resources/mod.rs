//! Production model/tool/workspace composition, outside the Host owner locks.
//!
//! The builder prepares immutable Host candidates; the resolver binds selected
//! Turn implementations or declaration-only compaction resources; prompt
//! preparation retains frozen Host, Role, Agent and Workspace context.
//! No model requests, business tools, environment scans, dynamic module loading,
//! or process-wide cwd changes occur during preparation.

mod approval;
mod builder;
mod external_agent;
pub(crate) mod external_agent_config;
mod model;
mod outbound;
mod prompt;
mod prompt_cache;
mod resolver;
mod team_tail;
mod workspaces;

pub use builder::{HostCredentials, HostResourceBuilder};
#[cfg(test)]
pub(crate) use prompt::test_bound_prompt;

use crate::workspace::Workspace;
use minicore_host_protocol::{ApprovalMode, ExecutionSettings, Fault, WorkspaceRef};
use minicore_host_runtime::ExecutionOptions;
use std::{sync::Arc, time::Duration};

impl resolver::ProductionResources {
    async fn bind_workspace(
        &self,
        selection: Option<&WorkspaceRef>,
    ) -> Result<Option<Arc<Workspace>>, Fault> {
        match selection {
            Some(selection) => self.workspaces.bind(selection).await.map(Some),
            None => Ok(None),
        }
    }

    fn execution_options(&self, settings: &ExecutionSettings) -> Result<ExecutionOptions, Fault> {
        let options = ExecutionOptions {
            model_timeout: Duration::from_millis(settings.model_timeout_ms),
            tool_timeout: Duration::from_millis(settings.tool_timeout_ms),
            model_retry_attempts: self.model_retries + 1,
            model_retry_base_delay: Duration::from_millis(settings.model_retry_base_delay_ms),
            ..ExecutionOptions::default()
        };
        options
            .validate()
            .map_err(|error| resolver::session_invalid(error.to_string()))?;
        Ok(options)
    }
}

pub(crate) fn effective_tool_names<'a>(
    selections: &'a [minicore_host_protocol::ToolBinding],
    intrinsic_find_history: bool,
    resources: &dyn crate::ResourceResolver,
) -> std::collections::BTreeSet<&'a str> {
    selections
        .iter()
        .map(|tool| tool.name.as_str())
        .filter(|name| !resources.dormant_tool(name))
        .chain(intrinsic_find_history.then_some(crate::FIND_HISTORY_TOOL_NAME))
        .collect()
}

fn approval_policy(
    mode: ApprovalMode,
    workspace: Option<&Workspace>,
    tools: &minicore_host_runtime::tools::ToolSet,
    turn: Option<crate::TurnCapability>,
) -> Arc<approval::Policy> {
    Arc::new(approval::Policy::new(
        mode,
        true,
        true,
        tools
            .specs()
            .iter()
            .any(|s| s.name().as_str() == crate::FIND_HISTORY_TOOL_NAME),
        workspace.map(|ws| ws.root().to_path_buf()),
        turn,
    ))
}
