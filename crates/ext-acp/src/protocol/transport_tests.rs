use super::*;
use crate::{compaction, protocol::AcpClient};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn dispatcher_preserves_response_errors_permissions_and_buffered_updates() {
    let client = AcpClient::spawn(
        if cfg!(windows) { "python" } else { "python3" },
        &["-c".into(), "import sys; sys.stdin.read()".into()],
        &std::env::current_dir().unwrap(),
        &std::env::vars().collect(),
        "ACP authentication required",
        None,
    )
    .unwrap();
    let result = json!({"nested": [{"text": "保留内容", "data": [1, 2, 3]}]});
    let (tx, rx) = oneshot::channel();
    client.inner.pending.lock().unwrap().insert(41, tx);
    dispatch_frame(&client.inner, json!({"id": 41, "result": result}));
    assert_eq!(rx.await.unwrap().unwrap(), result);
    let (tx, rx) = oneshot::channel();
    client.inner.pending.lock().unwrap().insert(42, tx);
    dispatch_frame(
        &client.inner,
        json!({
            "id": 42, "result": {"ignored": true}, "error": {"code": -32002, "message": "upstream failure"}
        }),
    );
    let error = rx.await.unwrap().unwrap_err();
    assert_eq!(error.code, -32002);
    assert_eq!(error.message, "upstream failure");

    let usage = json!({"sessionUpdate": "usage_update", "used": 120, "size": 1000});
    dispatch_frame(
        &client.inner,
        json!({"method": "session/update", "params": {"sessionId": "session", "update": usage}}),
    );
    let (updates, mut received) = mpsc::unbounded_channel();
    let (permissions, mut requested) = mpsc::unbounded_channel();
    client.attach_session(
        "session".into(),
        updates,
        Arc::new(move |params| {
            permissions.send(params).unwrap();
            Box::pin(async { json!({"outcome": {"outcome": "cancelled"}}) })
        }),
    );
    assert_eq!(received.try_recv().unwrap(), usage);
    let live = json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "live text"}});
    dispatch_frame(
        &client.inner,
        json!({"method": "session/update", "params": {"sessionId": "session", "update": live}}),
    );
    assert_eq!(received.try_recv().unwrap(), live);
    let params = json!({"sessionId": "session", "toolCall": {"toolCallId": "call", "rawInput": {"path": "file"}}, "options": []});
    dispatch_frame(
        &client.inner,
        json!({"id": "permission", "method": "session/request_permission", "params": params}),
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), requested.recv())
            .await
            .unwrap()
            .unwrap(),
        params
    );
    dispatch_frame(
        &client.inner,
        json!({"id":"stale","method":"session/request_permission","params":params}),
    );
    client.detach_session("session");
    dispatch_frame(
        &client.inner,
        json!({"method":"session/update","params":{"sessionId":"session","update":usage}}),
    );
    let (next, mut next_updates) = mpsc::unbounded_channel();
    let (calls, mut calls_rx) = mpsc::unbounded_channel();
    client.attach_session(
        "session".into(),
        next,
        Arc::new(move |params| {
            calls.send(params).unwrap();
            Box::pin(async { Value::Null })
        }),
    );
    assert!(next_updates.try_recv().is_err());
    let live_request = json!({"sessionId":"session","toolCall":{"toolCallId":"next"}});
    dispatch_frame(
        &client.inner,
        json!({"id":"new","method":"session/request_permission","params":live_request}),
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), calls_rx.recv())
            .await
            .unwrap(),
        Some(live_request)
    );
    assert!(requested.try_recv().is_err());
    let pending = client.start_request("test", Value::Null).await.unwrap();
    assert_eq!(client.inner.pending.lock().unwrap().len(), 1);
    drop(pending);
    assert!(client.inner.pending.lock().unwrap().is_empty());
    client.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn command_catalog_wait_handles_notifications_timeout_cancellation_and_close() {
    // An idle boundary double supplies real child pipes; frames below exercise
    // the same dispatcher as stdout without process scheduling races.
    let client = AcpClient::spawn(
        if cfg!(windows) { "python" } else { "python3" },
        &["-c".into(), "import sys; sys.stdin.read()".into()],
        &std::env::current_dir().unwrap(),
        &std::env::vars().collect(),
        "ACP authentication required",
        None,
    )
    .unwrap();
    let timeout = Duration::from_secs(5);
    let wait = client.wait_for_command("late", "compact", timeout);
    tokio::pin!(wait);
    assert!(futures_util::poll!(&mut wait).is_pending());
    dispatch_frame(
        &client.inner,
        json!({
            "method": "session/update",
            "params": {
                "sessionId": "late",
                "update": {
                    "sessionUpdate": "available_commands_update",
                    "availableCommands": [{"name": "compact"}]
                }
            }
        }),
    );
    assert!(wait.await.unwrap());
    assert!(
        !client
            .wait_for_command("late", "missing", timeout)
            .await
            .unwrap()
    );

    let cancellation = CancellationToken::new();
    let cancelled = compaction::compact(&client, "cancel", "compact", &cancellation, timeout);
    tokio::pin!(cancelled);
    assert!(futures_util::poll!(&mut cancelled).is_pending());
    cancellation.cancel();
    assert!(matches!(
        cancelled.await.outcome,
        Ok(compaction::AcpCompactOutcome::Cancelled)
    ));

    let expired = client.wait_for_command("timeout", "compact", timeout);
    tokio::pin!(expired);
    assert!(futures_util::poll!(&mut expired).is_pending());
    tokio::time::advance(timeout).await;
    assert!(expired.await.unwrap_err().message().contains("timed out"));

    let closed = client.wait_for_command("closed", "compact", timeout);
    tokio::pin!(closed);
    assert!(futures_util::poll!(&mut closed).is_pending());
    let _ = client.shutdown().await;
    assert!(closed.await.unwrap_err().message().contains("closed"));
}

#[tokio::test]
async fn force_close_interrupts_a_blocked_writer_and_reaps_without_stdin() {
    let client = AcpClient::spawn(
        if cfg!(windows) { "python" } else { "python3" },
        &["-c".into(), "import sys; sys.stdin.read()".into()],
        &std::env::current_dir().unwrap(),
        &std::env::vars().collect(),
        "ACP authentication required",
        None,
    )
    .unwrap();
    let _blocked = client.inner.stdin.lock().await;
    let request = client.start_request("blocked", Value::Null);
    tokio::pin!(request);
    assert!(futures_util::poll!(&mut request).is_pending());
    assert_eq!(client.inner.pending.lock().unwrap().len(), 1);
    client.force_close();
    assert!(request.await.is_err());
    assert!(!client.is_alive());
    assert!(client.inner.pending.lock().unwrap().is_empty());
    client.shutdown().await.unwrap();
    assert!(client.inner.child.lock().await.is_none());
}
