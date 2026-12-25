//! Per-Turn execution policy (`ask` / `auto`), with workspace-boundary checks
//! for built-in local tools and validated five-action agent classification.
//! There is no approval cache or second interaction owner.
use crate::local_tools::{PatchInput, is_in_output_log_dir, parse_patch, resolve_policy_path};
use crate::team::AgentAction;
use minicore_host_protocol::{ApprovalMode, ApprovalRisk};
use minicore_host_runtime::tools::{
    ApprovalRequest, ToolDecision, ToolPolicy, ToolPolicyError, ToolPolicyRequest,
};
use serde::Deserialize;
use std::path::{Path, PathBuf};

const INVALID_CALL_DENIAL: &str = "tool is not allowed by policy";

pub(crate) struct Policy {
    mode: ApprovalMode,
    builtin_read: bool,
    builtin_agent: bool,
    builtin_find_history: bool,
    workspace_root: Option<PathBuf>,
}

enum PolicyDecision {
    Allow,
    RequireApproval { prompt: String, risk: ApprovalRisk },
}

impl Policy {
    pub(crate) fn new(
        mode: ApprovalMode,
        builtin_read: bool,
        builtin_agent: bool,
        builtin_find_history: bool,
        workspace_root: Option<PathBuf>,
    ) -> Self {
        Self {
            mode,
            builtin_read,
            builtin_agent,
            builtin_find_history,
            workspace_root,
        }
    }

    fn classify(&self, request: &ToolPolicyRequest<'_>) -> Result<PolicyDecision, String> {
        let name = request.invocation.tool_name().as_str();
        let arguments = request.invocation.arguments();
        Ok(match name {
            crate::FIND_HISTORY_TOOL_NAME if self.builtin_find_history => PolicyDecision::Allow,
            "read" if self.builtin_read => {
                if let Some(outside) = self.outside_workspace_path(arguments, "path", None)?
                    && !is_in_output_log_dir(&outside)
                {
                    PolicyDecision::RequireApproval {
                        prompt: outside_prompt("read", &outside),
                        risk: ApprovalRisk::Medium,
                    }
                } else {
                    PolicyDecision::Allow
                }
            }
            "write" | "edit" => {
                if let Some(outside) = self.outside_workspace_path(arguments, "path", None)? {
                    PolicyDecision::RequireApproval {
                        prompt: outside_prompt(name, &outside),
                        risk: ApprovalRisk::High,
                    }
                } else {
                    PolicyDecision::RequireApproval {
                        prompt: standard_prompt(name),
                        risk: ApprovalRisk::Medium,
                    }
                }
            }
            "apply_patch" if self.mode == ApprovalMode::Ask => {
                let input = PatchInput::<&str>::deserialize(arguments)
                    .map_err(|_| "expected only a patch string")?;
                let files = parse_patch(input.patch)?;
                let root = self.workspace_root.as_deref().ok_or("missing workspace")?;
                let mut risk = ApprovalRisk::Medium;
                let mut prompt = format!("Allow apply_patch on {} file(s)?", files.len());
                for file in files {
                    let resolved = resolve_policy_path(root, file.path)?;
                    if !resolved.in_workspace || file.is_delete() {
                        risk = ApprovalRisk::High;
                    }
                    prompt.push_str(&format!("\n{} {}", file.operation(), file.path));
                    if !resolved.in_workspace {
                        let absolute = resolved
                            .path
                            .to_str()
                            .filter(|s| !s.chars().any(char::is_control))
                            .ok_or("cannot display resolved patch target")?;
                        prompt.push_str(&format!(" (outside workspace: {absolute})"));
                    }
                }
                PolicyDecision::RequireApproval { prompt, risk }
            }
            "bash" => {
                if let Some(outside) = self.outside_workspace_path(arguments, "cwd", Some("."))? {
                    PolicyDecision::RequireApproval {
                        prompt: outside_prompt("bash", &outside),
                        risk: ApprovalRisk::High,
                    }
                } else {
                    PolicyDecision::RequireApproval {
                        prompt: standard_prompt("bash"),
                        risk: ApprovalRisk::Medium,
                    }
                }
            }
            // Use the same parser and validation as dispatch, not an unchecked
            // action string that might conceal a mutating or invalid branch.
            "agent" if self.builtin_agent => {
                match AgentAction::parse(arguments).map_err(|error| error.message().to_owned())? {
                    AgentAction::Inspect(_) | AgentAction::Wait(_) => PolicyDecision::Allow,
                    AgentAction::Create(_) | AgentAction::Send(_) | AgentAction::Control(_) => {
                        PolicyDecision::RequireApproval {
                            prompt: standard_prompt("agent"),
                            risk: ApprovalRisk::Medium,
                        }
                    }
                }
            }
            // Treat unknown external tools conservatively as mutating.
            _ => PolicyDecision::RequireApproval {
                prompt: standard_prompt(name),
                risk: ApprovalRisk::Medium,
            },
        })
    }

    fn outside_workspace_path(
        &self,
        arguments: &serde_json::Value,
        field: &str,
        default: Option<&str>,
    ) -> Result<Option<PathBuf>, String> {
        let Some(root) = self.workspace_root.as_deref() else {
            return Ok(None);
        };
        let raw = arguments
            .get(field)
            .and_then(serde_json::Value::as_str)
            .or(default)
            .ok_or_else(|| format!("missing or invalid {field}"))?;
        let resolved = resolve_policy_path(root, raw)?;
        Ok((!resolved.in_workspace).then_some(resolved.path))
    }
}

impl ToolPolicy for Policy {
    fn decide(&self, request: ToolPolicyRequest<'_>) -> Result<ToolDecision, ToolPolicyError> {
        if request.invocation.tool_name() != request.spec.name() {
            return deny(INVALID_CALL_DENIAL);
        }
        let outcome = match self.classify(&request) {
            Ok(outcome) => outcome,
            Err(error) => {
                return ToolDecision::invalid_invocation(format!(
                    "invalid {} arguments: {error}",
                    request.invocation.tool_name().as_str()
                ));
            }
        };
        match (self.mode, outcome) {
            (ApprovalMode::Auto, _) | (_, PolicyDecision::Allow) => Ok(ToolDecision::Allow),
            (ApprovalMode::Ask, PolicyDecision::RequireApproval { prompt, risk }) => {
                let approval =
                    ApprovalRequest::new(prompt, risk).map_err(|_| ToolPolicyError::Internal)?;
                ToolDecision::require_approval(approval).map_err(|_| ToolPolicyError::Internal)
            }
        }
    }
}

fn standard_prompt(name: &str) -> String {
    format!("Allow tool `{name}` for this call?")
}

fn outside_prompt(name: &str, path: &Path) -> String {
    format!(
        "Allow tool `{name}` outside workspace ({})?",
        sanitize_display_path(path)
    )
}

fn sanitize_display_path(path: &Path) -> String {
    const MAX_CHARS: usize = 200;
    let raw = path.to_string_lossy();
    let cleaned: String = raw
        .chars()
        .map(|ch| if ch.is_control() { '?' } else { ch })
        .collect();
    let count = cleaned.chars().count();
    if count <= MAX_CHARS {
        cleaned
    } else {
        let keep = MAX_CHARS.saturating_sub(1);
        let tail: String = cleaned.chars().skip(count - keep).collect();
        format!("…{tail}")
    }
}

fn deny(reason: &str) -> Result<ToolDecision, ToolPolicyError> {
    ToolDecision::deny(reason).map_err(|_| ToolPolicyError::Internal)
}

#[cfg(test)]
mod tests;
