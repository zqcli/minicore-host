use super::{Failure, ProcessTransport, Shared, automation, fault};
use crate::config::ProcessExtensionDeclaration;
use crate::extensions::process::{
    automation::AUTOMATION_WRITE_TIMEOUT, logging::ProcessLogger, protocol::*,
};
use crate::process_tree;
use minicore_host_protocol::{Fault, JsonRpcVersion, RpcNotification, SessionId};
use minicore_host_runtime::framing::{
    FrameReadError, FrameReader, FrameWriteError, FrameWriter, LineReader, LineWriter,
};
use process_wrap::tokio::{ChildWrapper, CommandWrap, KillOnDrop};
use serde::Serialize;
use serde_json::json;
use std::{
    process::Stdio,
    sync::{Arc, Mutex, atomic::AtomicU64},
    time::Duration,
};
use tokio::{
    io::BufReader,
    process::Command,
    sync::{Notify, Semaphore, mpsc, watch},
    time::{Instant, timeout},
};

use tokio_util::sync::CancellationToken;

impl ProcessTransport {
    pub(in crate::extensions::process) fn spawn(
        config: &ProcessExtensionDeclaration,
        excluded_env_names: &[String],
        params: &InitializeParams,
    ) -> Result<Self, Fault> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&config.max_concurrency) {
            return Err(crate::extensions::invalid("invalid extension concurrency"));
        }
        let mut cmd = Command::new(&config.command);
        cmd.args(&config.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if let Some(path) = &config.cwd {
            cmd.current_dir(path);
        }
        for name in excluded_env_names {
            cmd.env_remove(name);
        }
        for (name, value) in &config.env {
            if name.is_empty()
                || name.contains(['=', '\0'])
                || excluded_env_names
                    .iter()
                    .any(|key| key.eq_ignore_ascii_case(name))
            {
                return Err(crate::extensions::invalid(
                    "invalid or excluded extension environment key",
                ));
            }
            cmd.env(name, value);
        }
        let mut command = CommandWrap::from(cmd);
        process_tree::wrap_scope(&mut command);
        command.wrap(KillOnDrop);
        #[cfg(unix)]
        let mut child = command
            .spawn()
            .map_err(|_| fault("extension process spawn failed"))?;
        let (closes, notifications) = mpsc::channel(64);
        let (replies, responses) = mpsc::channel(32);
        let (rejections, stale) = mpsc::channel(4);
        let (automation, outbound) = automation::Automation::new();
        let logger = ProcessLogger::new(params);
        let shared = Arc::new(Shared {
            automation,
            in_flight: Arc::default(),
            rejections,
            replies,
            state: Mutex::default(),
            slots: Arc::new(Semaphore::new(config.max_concurrency)),
            turn_slots: Arc::new(Semaphore::new(config.max_concurrency)),
            inspect_slots: Arc::new(Semaphore::new(config.max_concurrency)),
            cancellation: Notify::new(),
            shutdown: CancellationToken::new(),
            failed: CancellationToken::new(),
        });
        let (requests, rx) = mpsc::channel(config.max_concurrency);
        // All three pools can cancel their outstanding requests at once.
        let (cancel, controls) = mpsc::channel(
            config
                .max_concurrency
                .saturating_mul(3)
                .min(Semaphore::MAX_PERMITS),
        );
        let (finished, reaped) = watch::channel(None);
        let grace = Duration::from_millis(config.shutdown_timeout_ms);
        let owner = shared.clone();
        tokio::spawn(async move {
            // Windows startup includes an asynchronous suspended-root handshake.
            // Keep it owned by the same task as shutdown, even on launch timeout.
            #[cfg(windows)]
            let (mut child, completion) = match process_tree::windows_job::spawn(&mut command).await
            {
                Ok(started) => started,
                Err(error) => {
                    owner.fail(Failure::Io);
                    let result = if error.cleanup_confirmed {
                        Ok(())
                    } else {
                        Err(fault(Failure::ReapFailed))
                    };
                    finished.send_replace(Some(result));
                    return;
                }
            };
            drop(command);
            let stdin = child.stdin().take().expect("piped stdin");
            let stdout = child.stdout().take().expect("piped stdout");
            let stdout = LineReader::bounded(BufReader::new(stdout), MAX_FRAME_BYTES);
            let stdin = LineWriter::bounded(stdin, MAX_FRAME_BYTES);
            let result = supervise(
                &owner,
                child,
                #[cfg(windows)]
                completion,
                stdout,
                writer(
                    &owner,
                    stdin,
                    WriterQueues {
                        requests: rx,
                        controls,
                        replies: responses,
                        closes: notifications,
                        stale,
                        automation: outbound,
                    },
                ),
                logger,
                grace,
            )
            .await;
            finished.send_replace(Some(result));
        });
        Ok(Self {
            shared,
            requests,
            closes,
            cancel,
            next: AtomicU64::new(1),
            call_timeout: Duration::from_millis(config.call_timeout_ms),
            reaped,
        })
    }
}

pub(super) fn encode(value: &impl Serialize) -> Result<Vec<u8>, Failure> {
    encode_limit(value, MAX_FRAME_BYTES)
}

pub(super) fn encode_limit(value: &impl Serialize, limit: usize) -> Result<Vec<u8>, Failure> {
    // Bound the actual envelope, including the allocated RPC ID, JSON escaping
    // and all dynamic prompt material. Never enqueue a partially encoded frame.
    struct Frame(Vec<u8>, usize);
    impl std::io::Write for Frame {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.1 - self.0.len() {
                return Err(std::io::ErrorKind::FileTooLarge.into());
            }
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut frame = Frame(Vec::new(), limit);
    serde_json::to_writer(&mut frame, value).map_err(|error| match error.io_error_kind() {
        Some(std::io::ErrorKind::FileTooLarge) => Failure::Oversized,
        _ => Failure::Protocol,
    })?;
    Ok(frame.0)
}

fn write_failure(error: FrameWriteError) -> Failure {
    match error {
        // Oversized is reserved for local encoding failures before admission.
        FrameWriteError::Oversized => Failure::Protocol,
        FrameWriteError::Io(_) => Failure::Io,
    }
}

struct WriterQueues {
    requests: mpsc::Receiver<(u64, Vec<u8>)>,
    controls: mpsc::Receiver<u64>,
    replies: mpsc::Receiver<Vec<u8>>,
    closes: mpsc::Receiver<(SessionId, u64)>,
    stale: mpsc::Receiver<Vec<u8>>,
    automation: automation::Outbound,
}

async fn writer(
    shared: &Shared,
    mut stdin: impl FrameWriter,
    mut queues: WriterQueues,
) -> Result<(), Failure> {
    let mut deferred = None;
    loop {
        let mut started = None;
        let mut automation_frame = false;
        let mut dropped_after_lock = None;
        let bytes = tokio::select! {
            biased;
            _ = shared.shutdown.cancelled() => break,
            Some(id) = queues.controls.recv() => encode(&RpcNotification {
                jsonrpc: JsonRpcVersion::V2,
                method: "$/cancelRequest",
                params: json!({"id":id}),
            })?,
            Some(frame) = queues.replies.recv() => frame,
            Some((session_id, remote_generation)) = queues.closes.recv() => encode(&RpcNotification {
                jsonrpc: JsonRpcVersion::V2,
                method: "driver.session.close",
                params: json!({"session_id":session_id,"remote_generation":remote_generation}),
            })?,
            Some((id, frame)) = async {
                match deferred.take() {
                    Some(request) => Some(request),
                    None => queues.requests.recv().await,
                }
            } => {
                // A producer can enqueue both frames between the two polls.
                // Recheck after receiving the request before marking it sent.
                if !queues.closes.is_empty() {
                    deferred = Some((id, frame));
                    tokio::task::yield_now().await;
                    continue;
                }
                let mut state = shared.state.lock().unwrap();
                let super::State { pending, callbacks, .. } = &mut *state;
                let Some(entry) = pending.get_mut(&id) else { continue; };
                let route = if let Some((token, tx)) = entry.activate_route.take() {
                    if !callbacks.contains_key(&token) {
                        // A revoked Turn is being cancelled. Leave it unsent
                        // for begin_cancel to remove under this same lock.
                        continue;
                    }
                    Some((token, tx))
                } else {
                    None
                };
                let on_dispatch = entry.on_dispatch.take();
                if let Some(on_dispatch) = on_dispatch {
                    match on_dispatch() {
                        Ok(replaced) => {
                            dropped_after_lock = replaced;
                        }
                        Err(fault) => {
                            let entry = pending.remove(&id).expect("checked pending entry");
                            drop(state);
                            let _ = entry.reply.send(Err(Failure::Conflict(fault)));
                            continue;
                        }
                    }
                }
                if let Some((token, tx)) = route {
                    let window = callbacks.get_mut(&token).expect("checked callback window");
                    window.active = true;
                    started = Some(tx);
                }
                pending.get_mut(&id).expect("checked pending entry").started = true;
                frame
            }
            Some(frame) = queues.stale.recv() => frame,
            frame = queues.automation.recv(&shared.automation) => {
                let Some(frame) = frame else { continue };
                started = frame.on_written;
                automation_frame = true;
                frame.bytes
            }
        };
        drop(dropped_after_lock);
        write_frame(&shared.automation, &mut stdin, bytes, automation_frame).await?;
        if let Some(written) = started {
            written();
        }
    }
    let bytes = encode(&RpcNotification {
        jsonrpc: JsonRpcVersion::V2,
        method: "ext.shutdown",
        params: json!({}),
    })?;
    write_frame(&shared.automation, &mut stdin, bytes, false).await?;
    stdin.close().await.map_err(write_failure)
}

async fn write_frame(
    auto: &automation::Automation,
    stdin: &mut impl FrameWriter,
    bytes: Vec<u8>,
    automation_frame: bool,
) -> Result<(), Failure> {
    // Arm even if publication races an already stalled forward write. A
    // timed-out write can be partial; the supervisor must kill this child.
    let write = stdin.write(bytes);
    tokio::pin!(write);
    if !automation_frame && auto.binding_cancel.is_cancelled() {
        return write.await.map_err(write_failure);
    }
    if !automation_frame && !auto.activated.is_cancelled() {
        tokio::select! {
            result = &mut write => return result.map_err(write_failure),
            _ = auto.activated.cancelled() => (),
        }
    }
    timeout(AUTOMATION_WRITE_TIMEOUT, write)
        .await
        .map_err(|_| Failure::Timeout)?
        .map_err(write_failure)
}

async fn reader(
    shared: &Shared,
    mut stdout: impl FrameReader,
    mut logger: Option<ProcessLogger>,
) -> Result<(), Failure> {
    loop {
        let bytes = match stdout.read().await {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return Err(Failure::Stopped),
            Err(FrameReadError::Oversized) => return Err(Failure::Oversized),
            Err(FrameReadError::Unterminated) => return Err(Failure::Protocol),
            Err(FrameReadError::Io(_)) => return Err(Failure::Io),
        };
        if let Some(frame) =
            shared.dispatch(decode(&bytes).ok_or(Failure::Protocol)?, logger.as_mut())?
        {
            // Only a full rejection queue suspends the reader. Give the writer
            // a chance to drain a burst without spawning unbounded senders.
            tokio::select! {
                _ = shared.shutdown.cancelled() => return Ok(()),
                _ = shared.failed.cancelled() => return Ok(()),
                result = shared.automation.send_rejection(frame) => result?,
            }
        }
    }
}

async fn supervise(
    shared: &Shared,
    mut child: Box<dyn ChildWrapper>,
    #[cfg(windows)] completion: process_tree::windows_job::Completion,
    stdout: impl FrameReader,
    write: impl Future<Output = Result<(), Failure>>,
    logger: Option<ProcessLogger>,
    grace: Duration,
) -> Result<(), Fault> {
    let pid = child.id().expect("spawned process has a PID");
    tokio::pin!(write);
    let mut write_finished = false;
    tokio::select! {
        biased;
        _ = shared.failed.cancelled() => (),
        _ = shared.cancellation_expired() => shared.fail(Failure::CancelTimeout),
        _ = shared.shutdown.cancelled() => (),
        result = reader(shared, stdout, logger) => {
            if let Err(reason) = result { shared.fail(reason); }
        }
        result = &mut write => {
            write_finished = true;
            if !shared.shutdown.is_cancelled() {
                shared.fail(result.err().unwrap_or(Failure::Io));
            }
        }
        // A descendant may keep stdout open after the leader has exited.
        _ = child.inner_mut().wait() => shared.fail(Failure::Stopped),
    }
    if !shared.failed.is_cancelled() {
        let grace = shared.stop(Failure::Stopped).map_or(grace, |cancel| {
            grace.min(cancel.saturating_duration_since(Instant::now()))
        });
        let deadline = tokio::time::sleep(grace);
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                _ = shared.failed.cancelled() => break,
                _ = &mut deadline => break,
                _ = child.inner_mut().wait() => break,
                _ = &mut write, if !write_finished => write_finished = true,
            }
        }
    }
    // One cleanup path for explicit shutdown, failed I/O and early root exit.
    // Only the inner wait is cancellation-safe; fully join the wrapper once.
    let stopped = process_tree::stop_scope(&mut child, pid);
    if child.id().is_some() {
        let _ = child.inner_mut().start_kill();
    }
    #[cfg(unix)]
    let scope = {
        let _ = child.inner_mut().wait().await;
        process_tree::finish_scope(pid)
    };
    #[cfg(windows)]
    let scope = completion.finish(std::time::Instant::now() + Duration::from_secs(1));
    let (reaped, gone) = tokio::join!(child.wait(), scope);
    if stopped.is_err() || reaped.is_err() || !matches!(gone, Ok(true)) {
        tracing::warn!(pid, "extension process tree cleanup unconfirmed");
        return Err(fault(Failure::ReapFailed));
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn activation_bounds_even_an_already_stalled_forward_write() {
    let (auto, _out) = automation::Automation::new();
    let (pipe, _reader) = tokio::io::duplex(1);
    let mut stdin = LineWriter::bounded(pipe, MAX_FRAME_BYTES);
    let write = write_frame(&auto, &mut stdin, vec![0; 16], false);
    tokio::pin!(write);
    assert!(futures_util::poll!(&mut write).is_pending());
    tokio::time::advance(AUTOMATION_WRITE_TIMEOUT).await;
    assert!(futures_util::poll!(&mut write).is_pending());
    auto.activated.cancel();
    assert!(futures_util::poll!(&mut write).is_pending());
    tokio::time::advance(AUTOMATION_WRITE_TIMEOUT).await;
    assert!(matches!(write.await, Err(Failure::Timeout)));
}

#[cfg(all(test, unix))]
#[tokio::test]
async fn early_root_exit_reaps_a_descendant_holding_stdout() {
    use crate::config::ProcessLogMode;
    use nix::{errno::Errno, sys::signal::kill, unistd::Pid};

    // Release the root only after observing the live descendant. Its inherited
    // stdout prevents EOF from triggering the reader's ordinary failure path.
    let script = r#"
        read -r request || exit 1
        sleep 30 &
        printf '{"jsonrpc":"2.0","id":1,"result":%s}\n' "$!"
        read -r release
    "#;
    let config = serde_json::from_value(json!({
        "command":"/bin/bash", "args":["--noprofile", "--norc", "-c", script]
    }))
    .unwrap();
    let params = InitializeParams {
        instance_id: 1,
        logging: ProcessLogMode::None,
        host_capabilities: host_capabilities(),
        extension_id: "tree".into(),
        ext_protocol_version: EXT_PROTOCOL_VERSION,
        settings: json!({}),
        grants: vec![],
    };
    let transport = ProcessTransport::spawn(&config, &[], &params).unwrap();
    let pid = transport
        .short_request::<_, i32>("observe", &(), None)
        .await
        .unwrap();
    let member = Pid::from_raw(pid);
    assert_eq!(kill(member, None), Ok(()));
    transport.send_turn_notification("release", ()).unwrap();
    timeout(Duration::from_secs(5), transport.wait_reaped())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kill(member, None), Err(Errno::ESRCH));
}
