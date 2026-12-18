use super::{Failure, Shared, fault};
use crate::extensions::process::{logging::ProcessLogger, protocol::*};
use minicore_host_protocol::Fault;
use minicore_host_runtime::framing::{LineRead, read_bounded_line};
use serde::Serialize;
use serde_json::json;
use std::time::Duration;
use tokio::{
    io::{AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout},
    sync::mpsc,
    time::{Instant, timeout},
};

pub(super) fn encode(value: &impl Serialize) -> Result<Vec<u8>, Failure> {
    let mut bytes = serde_json::to_vec(value).map_err(|_| Failure::Protocol)?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(Failure::Oversized);
    }
    bytes.push(b'\n');
    Ok(bytes)
}

pub(super) async fn writer(
    shared: &Shared,
    mut stdin: ChildStdin,
    mut requests: mpsc::Receiver<(u64, Vec<u8>)>,
    mut controls: mpsc::Receiver<u64>,
    mut replies: mpsc::Receiver<Vec<u8>>,
    mut stale: mpsc::Receiver<Vec<u8>>,
) -> Result<(), Failure> {
    loop {
        let mut started = None;
        let bytes = tokio::select! {
            biased;
            _ = shared.shutdown.cancelled() => break,
            Some(id) = controls.recv() => encode(&Notification { jsonrpc: "2.0", method: "$/cancelRequest", params: json!({"id":id}) })?,
            Some(frame) = replies.recv() => frame,
            Some((id, frame)) = requests.recv() => {
                let mut state = shared.state.lock().unwrap();
                let super::State { pending, callbacks, .. } = &mut *state;
                let Some(entry) = pending.get_mut(&id) else { continue; };
                if let Some((token, tx)) = entry.activate_route.take() {
                    let Some(window) = callbacks.get_mut(&token) else {
                        // A revoked Turn is being cancelled. Leave it unsent
                        // for begin_cancel to remove under this same lock.
                        continue;
                    };
                    window.active = true;
                    started = Some(tx);
                }
                entry.started = true;
                frame
            }
            Some(frame) = stale.recv() => frame,
        };
        stdin.write_all(&bytes).await.map_err(|_| Failure::Io)?;
        if let Some(tx) = started {
            let _ = tx.send(());
        }
    }
    let bytes = encode(&Notification {
        jsonrpc: "2.0",
        method: "ext.shutdown",
        params: json!({}),
    })?;
    stdin.write_all(&bytes).await.map_err(|_| Failure::Io)
}

async fn reader(
    shared: &Shared,
    stdout: ChildStdout,
    mut logger: Option<ProcessLogger>,
) -> Result<(), Failure> {
    let mut input = BufReader::new(stdout);
    let mut bytes = Vec::new();
    loop {
        bytes.clear();
        match read_bounded_line(&mut input, &mut bytes, MAX_FRAME_BYTES)
            .await
            .map_err(|_| Failure::Io)?
        {
            LineRead::Eof => return Err(Failure::Stopped),
            LineRead::Oversized => return Err(Failure::Oversized),
            LineRead::Line => {}
        }
        if bytes.pop() != Some(b'\n') {
            return Err(Failure::Protocol);
        }
        shared.dispatch(decode(&bytes).ok_or(Failure::Protocol)?, logger.as_mut())?;
    }
}

pub(super) async fn supervise(
    shared: &Shared,
    mut child: Child,
    stdout: ChildStdout,
    write: impl Future<Output = Result<(), Failure>>,
    logger: Option<ProcessLogger>,
    grace: Duration,
) -> Result<(), Fault> {
    tokio::pin!(write);
    let mut write_finished = false;
    tokio::select! {
        biased;
        _ = shared.failed.cancelled() => (),
        _ = shared.cancellation_expired() => shared.fail(Failure::CancelTimeout),
        _ = shared.shutdown.cancelled() => (),
        result = reader(shared, stdout, logger) => shared.fail(result.err().unwrap_or(Failure::Stopped)),
        result = &mut write => {
            write_finished = true;
            if !shared.shutdown.is_cancelled() {
                shared.fail(result.err().unwrap_or(Failure::Io));
            }
        }
        result = child.wait() => {
            shared.fail(Failure::Stopped);
            if result.is_ok() { return Ok(()); }
        }
    }
    if !shared.failed.is_cancelled() {
        let grace = shared.stop(Failure::Stopped).map_or(grace, |cancel| {
            grace.min(cancel.saturating_duration_since(Instant::now()))
        });
        let graceful = async {
            if !write_finished {
                let _ = write.await;
            }
            child.wait().await
        };
        tokio::select! {
            _ = shared.failed.cancelled() => (),
            result = timeout(grace, graceful) => {
                if let Ok(Ok(_)) = result { return Ok(()); }
            }
        }
    }
    child
        .kill()
        .await
        .map_err(|_| fault("extension process kill or reap failed"))
}
