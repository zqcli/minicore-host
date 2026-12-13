use std::sync::Arc;

use minicore_host_runtime::{
    ToolCallId,
    tools::{ToolContext, ToolError, ToolExecutionOutcome},
};
use serde::Deserialize;

use crate::local_tools::Binding;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BashInput {
    command: String,
    #[serde(default = "root")]
    cwd: String,
    timeout_seconds: Option<u64>,
}
fn root() -> String {
    ".".to_owned()
}

pub(crate) async fn run(
    binding: Arc<Binding>,
    id: ToolCallId,
    input: BashInput,
    context: ToolContext,
) -> crate::local_tools::scope::OwnedOutcome {
    if input.command.is_empty() {
        return crate::local_tools::scope::OwnedOutcome::settled(Err(
            ToolError::invalid_invocation("command must not be empty"),
        ));
    }
    if input.command.contains('\0') {
        return crate::local_tools::scope::OwnedOutcome::settled(Err(
            ToolError::invalid_invocation("command must not contain NUL bytes"),
        ));
    }
    if input.timeout_seconds == Some(0) {
        return crate::local_tools::scope::OwnedOutcome::settled(Err(
            ToolError::invalid_invocation("timeout_seconds must be greater than 0"),
        ));
    }
    #[cfg(any(unix, windows))]
    {
        let mut cleanup_confirmed = true;
        let result = native::run(binding, id, input, context, &mut cleanup_confirmed).await;
        crate::local_tools::scope::OwnedOutcome {
            result,
            cleanup_confirmed,
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (binding, id, input, context);
        crate::local_tools::scope::OwnedOutcome::settled(
            crate::local_tools::files::unsupported_command(),
        )
    }
}

#[cfg(any(unix, windows))]
mod platform;
#[cfg(windows)]
mod windows_job;

#[cfg(any(unix, windows))]
mod native {
    use super::platform;
    #[cfg(windows)]
    use super::windows_job;
    use super::*;
    use crate::local_tools::{
        CommandFileChanges, CommandResult, CommandStatus, CommandStream, OutputChannel,
        business_error, check, completed,
    };
    use process_wrap::tokio::{CommandWrap, KillOnDrop};
    use std::{
        io,
        process::Stdio,
        time::{Duration, Instant},
    };
    use tokio::io::AsyncReadExt;

    struct Stream {
        channel: OutputChannel,
        bytes: Vec<u8>,
        pending: Vec<u8>,
        binary: bool,
        closed: bool,
        complete: bool,
    }
    impl Stream {
        fn new(channel: OutputChannel) -> Self {
            Self {
                channel,
                bytes: Vec::new(),
                pending: Vec::new(),
                binary: false,
                closed: false,
                complete: false,
            }
        }
        fn channel_name(&self) -> &'static str {
            match self.channel {
                OutputChannel::Stdout => "stdout",
                OutputChannel::Stderr => "stderr",
            }
        }
        fn emit_utf8(&mut self, chunk: &[u8], context: &ToolContext) {
            if self.binary {
                return;
            }
            self.pending.extend_from_slice(chunk);
            let (valid_len, became_binary) = match std::str::from_utf8(&self.pending) {
                Ok(text) => (text.len(), false),
                Err(error) => (error.valid_up_to(), error.error_len().is_some()),
            };
            if valid_len > 0 {
                if let Ok(text) = std::str::from_utf8(&self.pending[..valid_len]) {
                    let _ = context.emit_output(self.channel_name(), text);
                }
                self.pending.drain(..valid_len);
            }
            if became_binary {
                self.binary = true;
                self.pending.clear();
            }
        }
        fn accept(
            &mut self,
            read: io::Result<usize>,
            buffer: &[u8],
            context: &ToolContext,
            errors: &mut Vec<String>,
        ) -> bool {
            match read {
                Ok(0) => {
                    self.closed = true;
                    self.complete = true;
                    false
                }
                Ok(count) => {
                    let chunk = &buffer[..count];
                    self.bytes.extend_from_slice(chunk);
                    self.emit_utf8(chunk, context);
                    false
                }
                Err(error) => {
                    self.closed = true;
                    errors.push(format!("{:?} read failed: {error}", self.channel));
                    true
                }
            }
        }
        fn result(self) -> CommandStream {
            CommandStream {
                output: self.bytes.into(),
                complete: self.complete,
                omitted_bytes: 0,
                full_output_path: None,
            }
        }
    }

    pub(super) async fn run(
        binding: Arc<Binding>,
        id: ToolCallId,
        input: BashInput,
        context: ToolContext,
        cleanup_confirmed: &mut bool,
    ) -> Result<ToolExecutionOutcome, ToolError> {
        let deadline = match input.timeout_seconds {
            Some(seconds) => Instant::now()
                .checked_add(Duration::from_secs(seconds))
                .ok_or_else(|| {
                    ToolError::invalid_invocation("timeout_seconds exceeds supported duration")
                })?
                .min(context.deadline),
            None => context.deadline,
        };
        check(&context)?;
        let cwd = match crate::local_tools::files::directory(&binding.workspace, &input.cwd) {
            Ok(cwd) => cwd,
            Err(error) => return business_error("working_directory", error.to_string()),
        };
        check(&context)?;
        let excluded_names = binding.environment.excluded_names();
        let mut command = match platform::shell_command() {
            Ok(command) => command,
            Err(error) => return business_error("process_start", error.to_string()),
        };
        let mut capture = match platform::Capture::new().await {
            Ok(capture) => capture,
            Err(error) => return business_error("process_start", error.to_string()),
        };
        check(&context)?;
        for name in excluded_names {
            command.env_remove(name);
        }
        command
            .args(["--noprofile", "--norc", "-c", &input.command])
            .current_dir(cwd)
            .stdin(Stdio::null());
        capture.configure(&mut command);
        // Adapted from minicore-agent's command owner. KillOnDrop is a
        // backstop, never completion evidence. Windows also owns the actual
        // Job completion notification, beyond the wrapper's accounting wait.
        let mut command = CommandWrap::from(command);
        platform::wrap_scope(&mut command);
        command.wrap(KillOnDrop);
        #[cfg(unix)]
        let mut child = {
            let mut native_started = false;
            match command.spawn_with(|command| {
                let child = command.spawn()?;
                native_started = true;
                Ok(child)
            }) {
                Ok(child) => child,
                Err(error) => {
                    // Attachment can fail after the native child starts.
                    // Kill-on-drop alone does not confirm joined cleanup.
                    *cleanup_confirmed = !native_started;
                    return business_error("process_start", error.to_string());
                }
            }
        };
        #[cfg(windows)]
        let (mut child, job_completion) = match windows_job::spawn(&mut command).await {
            Ok(spawned) => spawned,
            Err(error) => {
                *cleanup_confirmed = error.cleanup_confirmed;
                return business_error("process_start", error.error.to_string());
            }
        };
        *cleanup_confirmed = false;
        let pid = child.id().expect("spawned child has a process ID");
        let (mut stdout, mut stderr) = capture.take_readers(&mut child);
        drop(command);
        let mut out = Stream::new(OutputChannel::Stdout);
        let mut err = Stream::new(OutputChannel::Stderr);
        let mut out_buffer = [0; 16 * 1024];
        let mut err_buffer = [0; 16 * 1024];
        let mut errors = Vec::new();
        let mut handling_failed = false;
        let mut status = CommandStatus::Exited;
        let mut waited = None;
        loop {
            tokio::select! {
                biased;
                _ = context.cancellation.cancelled() => {
                    status = if Instant::now() >= deadline { CommandStatus::TimedOut } else { CommandStatus::Cancelled };
                    break;
                }
                _ = tokio::time::sleep_until(deadline.into()) => {
                    status = CommandStatus::TimedOut;
                    break;
                }
                result = child.inner_mut().wait() => { waited = Some(result); break; }
                read = stdout.read(&mut out_buffer), if !out.closed => {
                    if out.accept(read, &out_buffer, &context, &mut errors) {
                        handling_failed = true; status = CommandStatus::Failed; break;
                    }
                }
                read = stderr.read(&mut err_buffer), if !err.closed => {
                    if err.accept(read, &err_buffer, &context, &mut errors) {
                        handling_failed = true; status = CommandStatus::Failed; break;
                    }
                }
            }
        }
        // Stop descendants even after a natural leader exit and pipe EOF.
        // A successful stop request is not evidence that the scope is gone.
        if let Err(error) = platform::stop_scope(&mut child, pid) {
            errors.push(format!("process-scope stop failed: {error}"));
            handling_failed = true;
        }
        if waited.is_none()
            && let Err(error) = child.inner_mut().start_kill()
        {
            errors.push(format!("direct-child stop failed: {error}"));
            handling_failed = true;
        }
        // Perform one full wrapper wait, never drop it partway through. On Unix,
        // first reap the leader, then stop any members forked after the initial
        // group signal. The wrapper can reap adopted descendants while that
        // final scope cleanup and both drains run concurrently.
        // No reader task is detached. An escaped descendant can hold a pipe;
        // that bounded observation ends incomplete, not with a fabricated EOF.
        let cleanup_deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let drains = async {
            while !out.closed || !err.closed {
                tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(cleanup_deadline) => {
                        errors.push("output pipe did not reach EOF after process-scope cleanup".to_owned());
                        handling_failed = true;
                        break;
                    }
                    read = stdout.read(&mut out_buffer), if !out.closed => {
                        handling_failed |= out.accept(read, &out_buffer, &context, &mut errors);
                    }
                    read = stderr.read(&mut err_buffer), if !err.closed => {
                        handling_failed |= err.accept(read, &err_buffer, &context, &mut errors);
                    }
                }
            }
        };
        let wait_scope = async {
            #[cfg(unix)]
            {
                let leader_waited = Some(child.inner_mut().wait().await);
                let (reaped, scope_gone) = tokio::join!(child.wait(), platform::finish_scope(pid));
                (leader_waited, reaped, scope_gone)
            }
            #[cfg(windows)]
            {
                let (reaped, scope_gone) = tokio::join!(
                    child.wait(),
                    job_completion.finish(cleanup_deadline.into_std()),
                );
                (
                    None::<io::Result<std::process::ExitStatus>>,
                    reaped,
                    scope_gone,
                )
            }
        };
        let ((leader_waited, reaped, scope_gone), ()) = tokio::join!(wait_scope, drains);
        let leader_exit = match leader_waited {
            Some(Ok(exit)) => Some(exit),
            Some(Err(error)) => {
                errors.push(format!("direct-child wait failed: {error}"));
                handling_failed = true;
                None
            }
            None => None,
        };
        let wrapper_waited = reaped.is_ok();
        let exit = match reaped {
            Ok(exit) => Some(exit),
            Err(error) => {
                errors.push(format!("process-scope wait failed: {error}"));
                handling_failed = true;
                leader_exit.or_else(|| waited.and_then(Result::ok))
            }
        };
        // Unix also probes the group; Windows joins its actual Job completion monitor.
        // Neither a leader exit nor pipe EOF alone confirms the scope ended.
        let scope_gone = match scope_gone {
            Ok(true) => true,
            Ok(false) => {
                errors.push("process scope still exists after cleanup observation".to_owned());
                handling_failed = true;
                false
            }
            Err(error) => {
                errors.push(format!("process-scope end could not be confirmed: {error}"));
                handling_failed = true;
                false
            }
        };
        if handling_failed && status == CommandStatus::Exited {
            status = CommandStatus::Failed;
        }
        *cleanup_confirmed = wrapper_waited && scope_gone && out.closed && err.closed;
        let result = CommandResult {
            status,
            pid,
            exit_code: exit.as_ref().and_then(|exit| exit.code()),
            signal: exit.as_ref().and_then(platform::exit_signal),
            process_waited: exit.is_some(),
            cleanup_confirmed: *cleanup_confirmed,
            stdout: out.result(),
            stderr: err.result(),
            file_changes: CommandFileChanges::Unknown,
            cleanup_errors: errors,
        };
        let record_failed = binding.sink.command(&id, &result).is_err();
        // Keep the primary stop fact. Internal recording/cleanup failures are
        // independently retained in the owner callback or finalization result.
        if record_failed || handling_failed {
            let mut reasons = result.cleanup_errors.clone();
            if record_failed {
                reasons.push("failed to record command execution output".to_owned());
            }
            return Err(if reasons.is_empty() {
                ToolError::internal("command cleanup or recording failed")
            } else {
                ToolError::internal(reasons.join("; "))
            });
        }
        match status {
            CommandStatus::Cancelled => Err(ToolError::Cancelled),
            CommandStatus::Exited if result.exit_code == Some(0) => {
                completed(result.for_model_spilled(&id))
            }
            CommandStatus::Exited | CommandStatus::TimedOut => {
                crate::local_tools::failed(result.for_model_spilled(&id))
            }
            CommandStatus::Failed => Err(ToolError::internal(
                "command runner failed without a concrete exit status",
            )),
        }
    }
}
