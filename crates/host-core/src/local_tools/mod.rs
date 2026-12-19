//! Workspace-bound local filesystem and process tools for MiniCore Host.

mod command;
mod files;
mod records;
mod schema;
mod scope;

pub(crate) use files::{PatchInput, parse_patch};
pub use files::{ResolvedPolicyPath, resolve_policy_path};
pub use records::*;
pub use schema::local_tool_specs;
pub(crate) use schema::{is_local_tool_name, local_tool_spec};
pub use scope::LocalToolCompletion;

/// Snapshot names to remove from a command's inherited environment. Called
/// immediately before launch, outside owner locks. The implementation must be
/// short and synchronous, with no I/O or credential-value reads.
pub trait CommandEnvironment: Send + Sync + 'static {
    fn excluded_names(&self) -> Vec<String>;
}

/// Explicit standalone choice: inherit the environment without exclusions.
/// This does not provide the production Host's configured-credential policy.
pub struct InheritCommandEnvironment;
impl CommandEnvironment for InheritCommandEnvironment {
    fn excluded_names(&self) -> Vec<String> {
        Vec::new()
    }
}

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Instant,
};

use crate::workspace::{EditOutcome, FileSnapshot, Workspace};
use crate::{
    OwnerFuture, PreparedTurnBinding, ToolEnvironmentExclusions, ToolOutputLease, TurnCapability,
    TurnToolCleanup,
};
use minicore_host_protocol::{Fault, FaultKind};
use minicore_host_runtime::{
    ToolCallId,
    tools::{
        Tool, ToolContext, ToolError, ToolExecutionOutcome, ToolFuture, ToolInvocation, ToolOutput,
        ToolSpec,
    },
};
use serde::Deserialize;
use serde_json::{Value, json};

/// One frozen workspace and narrow, already Turn-bound recording capability.
/// Retain this handle until `finish` joins every actual execution.
/// Separate Turns sharing file mutations must receive clones of one Workspace
/// binding, not independently opened bindings for the same path.
pub struct LocalTools {
    binding: Arc<Binding>,
    scope: Arc<scope::Scope>,
}

struct Binding {
    workspace: Workspace,
    sink: Arc<dyn LocalToolSink>,
    environment: Arc<dyn CommandEnvironment>,
}

impl LocalTools {
    pub fn new(
        workspace: Workspace,
        sink: Arc<dyn LocalToolSink>,
        environment: Arc<dyn CommandEnvironment>,
    ) -> Self {
        Self {
            binding: Arc::new(Binding {
                workspace,
                sink,
                environment,
            }),
            scope: Arc::new(scope::Scope::default()),
        }
    }

    /// Returns only a named implementation. The caller selects the actual ToolSet.
    pub fn tool(&self, name: &str) -> Option<Arc<dyn Tool>> {
        let spec = schema::local_tool_spec(name)?;
        Some(Arc::new(LocalTool {
            binding: Arc::clone(&self.binding),
            scope: Arc::clone(&self.scope),
            spec,
        }))
    }

    /// Close this Turn's admission, then join its workers. This is idempotent;
    /// dropping a waiter does not drop the workers or their cleanup collector.
    /// Runtime's own join is not sufficient after cancellation or a deadline.
    pub async fn finish(&self) -> Arc<[LocalToolCompletion]> {
        self.scope.finish().await
    }
}

/// Actual Session-bound recording, distinct from an observer or a standalone
/// no-op sink. `begin` runs before the local worker starts, from the real Runtime
/// invocation. The output lease carries its owner-minted Turn and Load identity.
pub trait LocalToolInvocationSink: LocalToolSink {
    fn begin(
        &self,
        invocation: &ToolInvocation,
        output: ToolOutputLease,
    ) -> Result<(), RecordError>;
}

pub(crate) struct BoundLocalTools {
    tools: Arc<LocalTools>,
    capability: TurnCapability,
    sink: Arc<dyn LocalToolInvocationSink>,
}

impl BoundLocalTools {
    pub(crate) fn bind_turn(
        binding: PreparedTurnBinding,
        workspace: Workspace,
    ) -> Result<Self, Fault> {
        let environment = Arc::new(binding.tool_environment_exclusions()?);
        let sink: Arc<dyn LocalToolInvocationSink> = Arc::new(SessionLocalToolSink::default());
        let tools = Arc::new(LocalTools::new(
            workspace,
            Arc::clone(&sink) as Arc<dyn LocalToolSink>,
            environment,
        ));
        binding.register_tool_cleanup(Arc::new(LocalCleanup(Arc::clone(&tools))))?;
        Ok(Self {
            tools,
            capability: binding.capability(),
            sink,
        })
    }

    pub(crate) fn tool(&self, name: &str) -> Option<Arc<dyn Tool>> {
        Some(Arc::new(BoundLocalTool {
            tool: self.tools.tool(name)?,
            capability: self.capability.clone(),
            sink: Arc::clone(&self.sink),
        }))
    }
}

impl CommandEnvironment for ToolEnvironmentExclusions {
    fn excluded_names(&self) -> Vec<String> {
        self.names()
    }
}

struct BoundLocalTool {
    tool: Arc<dyn Tool>,
    capability: TurnCapability,
    sink: Arc<dyn LocalToolInvocationSink>,
}

impl Tool for BoundLocalTool {
    fn spec(&self) -> &ToolSpec {
        self.tool.spec()
    }

    fn execute<'a>(&'a self, invocation: ToolInvocation, context: ToolContext) -> ToolFuture<'a> {
        Box::pin(async move {
            self.capability
                .check_active()
                .map_err(|_| ToolError::internal("turn capability is no longer active"))?;
            let output = self
                .capability
                .retain_tool_output(&invocation)
                .map_err(|_| ToolError::internal("failed to retain tool output sink"))?;
            self.sink
                .begin(&invocation, output.clone())
                .map_err(|_| ToolError::internal("failed to register tool invocation"))?;
            let context =
                context.with_output_sink(Arc::new(move |channel, text| output.emit(channel, text)));
            self.tool.execute(invocation, context).await
        })
    }
}

struct LocalCleanup(Arc<LocalTools>);
impl TurnToolCleanup for LocalCleanup {
    fn finish(&self) -> OwnerFuture<'_, Vec<Fault>> {
        Box::pin(async move {
            let completions = self.0.finish().await;
            if let Some(completion) = completions.iter().find(|result| !result.cleanup_confirmed) {
                let message = match completion.error.as_ref().and_then(ToolError::detail) {
                    Some(detail) => format!(
                        "tool call {} did not confirm actual worker cleanup: {detail}",
                        completion.tool_call_id
                    ),
                    None => format!(
                        "tool call {} did not confirm actual worker cleanup",
                        completion.tool_call_id
                    ),
                };
                return Err(Fault::new(FaultKind::TurnInternalUnexpected, message));
            }
            Ok(completions
                .iter()
                .filter(|result| result.error.as_ref().is_some_and(ToolError::is_internal))
                .map(|result| {
                    let message = match result.error.as_ref().and_then(ToolError::detail) {
                        Some(detail) => format!(
                            "tool call {} returned an internal fault after actual cleanup: {detail}",
                            result.tool_call_id
                        ),
                        None => format!(
                            "tool call {} returned an internal fault after actual cleanup",
                            result.tool_call_id
                        ),
                    };
                    Fault::new(FaultKind::TurnInternalUnexpected, message)
                })
                .collect())
        })
    }
}

#[derive(Default)]
struct SessionLocalToolSink(Mutex<BTreeMap<String, ToolOutputLease>>);

impl SessionLocalToolSink {
    fn lease(&self, call: &ToolCallId) -> Result<ToolOutputLease, RecordError> {
        self.0
            .lock()
            .map_err(|_| RecordError)?
            .get(call.as_str())
            .cloned()
            .ok_or(RecordError)
    }
}

impl LocalToolInvocationSink for SessionLocalToolSink {
    fn begin(
        &self,
        invocation: &ToolInvocation,
        output: ToolOutputLease,
    ) -> Result<(), RecordError> {
        let mut calls = self.0.lock().map_err(|_| RecordError)?;
        let id = invocation.tool_call_id.as_str();
        if output.source().tool_call_id.as_str() != id || calls.contains_key(id) {
            return Err(RecordError);
        }
        calls.insert(id.into(), output);
        Ok(())
    }
}

impl LocalToolSink for SessionLocalToolSink {
    fn complete(&self, call: &ToolCallId, cleanup_confirmed: bool) -> Result<(), RecordError> {
        let output = self.lease(call)?;
        if cleanup_confirmed {
            output.confirm_cleanup().map_err(|_| RecordError)?;
        }
        Ok(())
    }

    fn edit(
        &self,
        call: &ToolCallId,
        path: String,
        before: FileSnapshot,
        after: FileSnapshot,
        outcome: EditOutcome,
    ) -> Result<(), RecordError> {
        self.lease(call)?
            .record_edit(path, before, after, outcome)
            .map_err(|_| RecordError)
    }

    fn command(&self, call: &ToolCallId, result: &CommandResult) -> Result<(), RecordError> {
        let output = self.lease(call)?;
        output.record_process_exit(
            result.pid,
            result.exit_code,
            result.signal,
            result.process_waited,
            result.cleanup_confirmed,
        );
        for (channel, stream) in [("stdout", &result.stdout), ("stderr", &result.stderr)] {
            if matches!(stream.output, OutputData::Bytes(_)) && !output.mark_non_utf8(channel) {
                return Err(RecordError);
            }
            if stream.output.as_bytes().is_empty() && !output.emit(channel, "") {
                return Err(RecordError);
            }
        }
        Ok(())
    }
}

struct LocalTool {
    binding: Arc<Binding>,
    scope: Arc<scope::Scope>,
    spec: ToolSpec,
}

impl Tool for LocalTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    fn execute<'a>(&'a self, invocation: ToolInvocation, context: ToolContext) -> ToolFuture<'a> {
        Box::pin(async move {
            let prepared = (|| {
                if invocation.tool_name() != self.spec.name() {
                    return Err(Err(ToolError::invalid_invocation(
                        "tool invocation name does not match bound tool",
                    )));
                }
                check(&context).map_err(Err)?;
                let name = self.spec.name().as_str();
                Action::parse(name, invocation.arguments()).map_err(|message| {
                    // The model can only correct arguments it is told about.
                    rejected("invalid_arguments", format!("invalid arguments: {message}"))
                })
            })();
            let id = invocation.tool_call_id;
            let action = match prepared {
                Ok(action) => action,
                Err(result) => {
                    // Rejection happened before an actual worker was started.
                    self.binding
                        .sink
                        .complete(&id, true)
                        .map_err(|_| ToolError::internal("failed to record tool completion"))?;
                    return result;
                }
            };
            let binding = Arc::clone(&self.binding);
            let sink = Arc::clone(&binding.sink);
            let completed_id = id.clone();
            let rejected_id = id.clone();
            let completion = self.scope.start(id.clone(), async move {
                let mut outcome = match action {
                    Action::Read(input) => {
                        scope::OwnedOutcome::settled(files::read(binding, input, context).await)
                    }
                    Action::Edit(input) => {
                        scope::OwnedOutcome::settled(files::edit(binding, id, input, context).await)
                    }
                    Action::Write(input) => scope::OwnedOutcome::settled(
                        files::write(binding, id, input, context).await,
                    ),
                    Action::Patch(input) => scope::OwnedOutcome::settled(
                        files::apply_patch(binding, id, input, context).await,
                    ),
                    Action::Bash(input) => command::run(binding, id, input, context).await,
                };
                // Actual I/O and all its output/observations are settled here,
                // even if Runtime already dropped its waiting ToolFuture.
                if sink
                    .complete(&completed_id, outcome.cleanup_confirmed)
                    .is_err()
                {
                    outcome.result = Err(ToolError::internal("failed to record tool completion"));
                }
                outcome
            });
            let completion = match completion {
                Ok(completion) => completion,
                Err(error) => {
                    self.binding
                        .sink
                        .complete(&rejected_id, true)
                        .map_err(|_| ToolError::internal("failed to record tool completion"))?;
                    return Err(error);
                }
            };
            completion
                .await
                .map_err(|_| ToolError::internal("local tool worker dropped without result"))?
        })
    }
}

enum Action {
    Read(files::ReadInput),
    Edit(files::EditInput),
    Write(files::WriteInput),
    Patch(files::PatchInput),
    Bash(command::BashInput),
}

impl Action {
    fn parse(name: &str, value: &Value) -> Result<Self, String> {
        match name {
            "read" => Deserialize::deserialize(value).map(Self::Read),
            "edit" => Deserialize::deserialize(value).map(Self::Edit),
            "write" => Deserialize::deserialize(value).map(Self::Write),
            "apply_patch" => Deserialize::deserialize(value).map(Self::Patch),
            "bash" => Deserialize::deserialize(value).map(Self::Bash),
            _ => return Err(format!("unknown local tool {name}")),
        }
        .map_err(|error| describe(&error.to_string()))
    }
}

/// Serde's diagnostic, without echoing an unknown name or a supplied value:
/// those are model text. The expected names come from our own input types.
fn describe(message: &str) -> String {
    for prefix in [
        "unknown field",
        "unknown variant",
        "invalid type",
        "invalid value",
    ] {
        if message.starts_with(prefix) {
            return match message.rsplit_once(", expected ") {
                Some((_, expected)) => format!("{prefix}; expected {expected}"),
                None => prefix.to_owned(),
            };
        }
    }
    message.to_owned()
}

fn check(context: &ToolContext) -> Result<(), ToolError> {
    if context.cancellation.is_cancelled() {
        Err(ToolError::Cancelled)
    } else if Instant::now() >= context.deadline {
        Err(ToolError::TimedOut)
    } else {
        Ok(())
    }
}

fn completed(value: impl serde::Serialize) -> Result<ToolExecutionOutcome, ToolError> {
    let text = serde_json::to_string(&value)
        .map_err(|_| ToolError::internal("failed to serialize tool result"))?;
    Ok(ToolExecutionOutcome::Completed(
        ToolOutput::new(text).map_err(|_| ToolError::internal("tool output failed validation"))?,
    ))
}

/// A failed operation keeps its structured body but is reported as failed, so
/// the model and every frontend see the same outcome.
fn business_error(code: &str, message: impl AsRef<str>) -> Result<ToolExecutionOutcome, ToolError> {
    rejected(code, message)
}

fn rejected(code: &str, message: impl AsRef<str>) -> Result<ToolExecutionOutcome, ToolError> {
    failed(json!({"status":"failed","error":{"code":code,"message":message.as_ref()}}))
}

fn failed(value: impl serde::Serialize) -> Result<ToolExecutionOutcome, ToolError> {
    let text = serde_json::to_string(&value)
        .map_err(|_| ToolError::internal("failed to serialize failed tool result"))?;
    Ok(ToolExecutionOutcome::Failed(
        ToolOutput::new(text).map_err(|_| ToolError::internal("tool output failed validation"))?,
    ))
}
