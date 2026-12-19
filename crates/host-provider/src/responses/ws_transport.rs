use std::io::ErrorKind;

use bytes::Bytes;
use futures_util::{FutureExt, SinkExt, StreamExt};
use minicore_host_runtime::model::{ModelCallContext, ModelError, ModelErrorKind};
use reqwest::header::{AUTHORIZATION, HeaderValue, USER_AGENT};
use tokio::time::Instant;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Error as WsError, Message, client::IntoClientRequest},
};
use tokio_util::sync::CancellationToken;

use crate::{
    OpenAiConnection, apply_session_headers, diagnostics,
    error::{self, FrameError, TimeoutScope},
    outbound::{BoxStream, WsDialError},
};

pub(super) type Socket = WebSocketStream<BoxStream>;

const MAX_IDLE_CONTROL_FRAMES: usize = 16;

/// Mirror `pi`'s `isWebSocketReusable` (`readyState === OPEN`) for passive
/// `tokio-tungstenite` streams: poll without blocking to detect server
/// Close/EOF queued while idle and reply to any idle server Pings before send.
pub(super) async fn probe_idle_socket(
    socket: &mut Socket,
    cancellation: &CancellationToken,
    deadline: Instant,
) -> bool {
    for _ in 0..MAX_IDLE_CONTROL_FRAMES {
        match socket.next().now_or_never() {
            None => return true,
            Some(Some(Ok(Message::Ping(_)))) => {
                let flushed = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return false,
                    _ = tokio::time::sleep_until(deadline) => return false,
                    res = socket.flush() => res.is_ok(),
                };
                if !flushed {
                    return false;
                }
            }
            Some(Some(Ok(Message::Pong(_)))) => {}
            Some(_) => return false,
        }
    }
    false
}

fn is_stale_reused_send_error(error: &WsError) -> bool {
    match error {
        WsError::ConnectionClosed | WsError::AlreadyClosed => true,
        WsError::Io(io) => matches!(
            io.kind(),
            ErrorKind::BrokenPipe
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::NotConnected
                | ErrorKind::UnexpectedEof
        ),
        _ => false,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn dial(
    connection: &OpenAiConnection,
    endpoint: &reqwest::Url,
    session_key: Option<&str>,
    context: &ModelCallContext,
    deadline: Instant,
    timeout_scope: TimeoutScope,
    diagnostic: &mut diagnostics::Request,
) -> Result<(Socket, error::ResponseContext), ModelError> {
    let mut request = endpoint.as_str().into_client_request().map_err(|_| {
        error::local_with_message(
            ModelErrorKind::InvalidRequest,
            "failed to build WebSocket request",
        )
    })?;
    request.headers_mut().insert(
        USER_AGENT,
        HeaderValue::from_static(concat!(
            "minicore-host-provider/",
            env!("CARGO_PKG_VERSION")
        )),
    );
    request
        .headers_mut()
        .insert(AUTHORIZATION, connection.authorization.clone());
    // Match `pi`'s `buildWebSocketHeaders`: carry session-id and
    // x-client-request-id on the WS handshake (falling back to a per-call ID
    // when no session key is present), then let explicit custom headers win.
    let fallback_request_id = context.loop_id.to_string();
    apply_session_headers(
        request.headers_mut(),
        endpoint,
        session_key,
        Some(fallback_request_id.as_str()),
        false,
    );
    for (name, value) in connection.custom_headers.iter() {
        request.headers_mut().insert(name.clone(), value.clone());
    }
    let connect_timeout = connection.outbound.connect_timeout();
    let connect_instant = Instant::now() + connect_timeout;
    let (connect_deadline, connect_scope) = if connect_instant < deadline {
        (connect_instant, TimeoutScope::Connect(connect_timeout))
    } else {
        (deadline, timeout_scope)
    };
    let opened = tokio::select! {
        biased;
        _ = context.cancellation.cancelled() => {
            return Err(error::local_with_message(
                ModelErrorKind::Cancelled,
                "WebSocket connection cancelled",
            ));
        }
        _ = tokio::time::sleep_until(connect_deadline) => {
            return Err(error::retryable_with_message(
                ModelErrorKind::Timeout,
                None,
                connect_scope.describe("WebSocket connect"),
            ));
        }
        opened = connection.outbound.connect_websocket(endpoint, request) => opened,
    };
    let response_context = |status, headers| {
        error::ResponseContext::from_headers(status, headers, &connection.secrets)
    };
    let (socket, response) = match opened {
        Ok(opened) => opened,
        Err(WsDialError::Http(response)) => {
            let status = response.status().as_u16();
            let ctx = response_context(status, response.headers());
            diagnostic.response(status, ctx.request_id());
            return Err(error::http_rejection(
                ctx,
                response.body().as_deref().unwrap_or_default(),
            ));
        }
        // No response.create was sent. Connection failures can be retried by
        // Runtime; TLS configuration/certificate failures are not transient.
        Err(WsDialError::Transport(reason)) => {
            return Err(error::connect_unavailable_with_message(reason));
        }
        Err(WsDialError::Tls(reason)) => {
            return Err(error::local_with_message(
                ModelErrorKind::TransportUnavailable,
                reason,
            ));
        }
    };
    let status = response.status().as_u16();
    let error_context = response_context(status, response.headers());
    diagnostic.response(status, error_context.request_id());
    Ok((socket, error_context))
}

pub(super) async fn send_payload(
    socket: &mut Socket,
    error_context: &error::ResponseContext,
    body: String,
    reused: bool,
    cancellation: &CancellationToken,
    deadline: Instant,
    timeout_scope: TimeoutScope,
) -> Result<(), ModelError> {
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => {
            Err(error_context.attach(error::unknown_with_message(
                ModelErrorKind::Cancelled,
                "model request cancelled while sending WebSocket payload",
            )))
        }
        _ = tokio::time::sleep_until(deadline) => {
            Err(error_context.attach(error::unknown_with_message(
                ModelErrorKind::Timeout,
                timeout_scope.describe("WebSocket request send"),
            )))
        }
        sent = socket.send(Message::Text(body.into())) => {
            if let Err(err) = sent {
                if reused && is_stale_reused_send_error(&err) {
                    return Err(error_context.attach(error::retryable_with_message(
                        ModelErrorKind::TransportUnavailable,
                        None,
                        "reused WebSocket connection closed before sending request",
                    )));
                }
                return Err(error_context.attach(error::unknown_with_message(
                    ModelErrorKind::RequestOutcomeUnknown,
                    "WebSocket connection closed while sending request",
                )));
            }
            Ok(())
        }
    }
}

pub(super) async fn frame(socket: &mut Socket) -> Result<Bytes, FrameError> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => return Ok(text.into()),
            Some(Ok(Message::Ping(_))) => socket.flush().await.map_err(|_| {
                FrameError::new(
                    ModelErrorKind::StreamInterrupted,
                    "WebSocket stream interrupted while replying to ping",
                )
            })?,
            Some(Ok(Message::Pong(_))) => {}
            Some(Ok(Message::Close(Some(close)))) => {
                let code = u16::from(close.code);
                let reason = close.reason.trim();
                let message = if reason.is_empty() {
                    format!("WebSocket closed before completion (code {code})")
                } else {
                    format!("WebSocket closed before completion (code {code}: {reason})")
                };
                return Err(FrameError::new(ModelErrorKind::IncompleteResponse, message));
            }
            Some(Ok(Message::Close(None))) | None => {
                return Err(FrameError::new(
                    ModelErrorKind::IncompleteResponse,
                    "WebSocket closed before completion",
                ));
            }
            Some(Ok(Message::Binary(_))) => {
                return Err(FrameError::new(
                    ModelErrorKind::InvalidProviderResponse,
                    "unexpected binary WebSocket frame",
                ));
            }
            Some(Ok(_)) => {
                return Err(FrameError::new(
                    ModelErrorKind::InvalidProviderResponse,
                    "unexpected WebSocket frame type",
                ));
            }
            Some(Err(err)) => {
                let message = match err {
                    WsError::Io(io) => match error::describe_io_kind(io.kind()) {
                        Some(cause) => format!("WebSocket stream interrupted ({cause})"),
                        None => "WebSocket stream interrupted".to_owned(),
                    },
                    WsError::Protocol(_) => "WebSocket protocol error during stream".to_owned(),
                    _ => "WebSocket stream interrupted".to_owned(),
                };
                return Err(FrameError::new(ModelErrorKind::StreamInterrupted, message));
            }
        }
    }
}
