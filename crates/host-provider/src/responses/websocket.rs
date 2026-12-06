//! One Responses request per socket. Host history remains the source of truth.

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use minicore_host_runtime::model::{ModelCallContext, ModelError, ModelErrorKind};
use reqwest::header::{AUTHORIZATION, HeaderValue, USER_AGENT};
use tokio::time::Instant;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message, client::IntoClientRequest},
};

use crate::{
    OpenAiChatModel, diagnostics,
    error::{self, FrameError, TimeoutScope},
    outbound::{BoxStream, WsDialError},
};

pub(super) type Socket = WebSocketStream<BoxStream>;

pub(super) async fn start(
    connection: &OpenAiChatModel,
    endpoint: &reqwest::Url,
    body: Vec<u8>,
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
    for (name, value) in connection.custom_headers.iter() {
        request.headers_mut().insert(name.clone(), value.clone());
    }
    let body = String::from_utf8(body).map_err(|_| {
        error::local_with_message(
            ModelErrorKind::InvalidRequest,
            "encoded WebSocket request body is not valid UTF-8",
        )
    })?;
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
    let (mut socket, response) = match opened {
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
    tokio::select! {
        biased;
        _ = context.cancellation.cancelled() => {
            return Err(error_context.attach(error::unknown_with_message(
                ModelErrorKind::Cancelled,
                "model request cancelled while sending WebSocket payload",
            )));
        }
        _ = tokio::time::sleep_until(deadline) => {
            return Err(error_context.attach(error::unknown_with_message(
                ModelErrorKind::Timeout,
                timeout_scope.describe("WebSocket request send"),
            )));
        }
        sent = socket.send(Message::Text(body.into())) => {
            sent.map_err(|_| {
                error_context.attach(error::unknown_with_message(
                    ModelErrorKind::RequestOutcomeUnknown,
                    "WebSocket connection closed while sending request",
                ))
            })?;
        }
    }
    Ok((socket, error_context))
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
                    tokio_tungstenite::tungstenite::Error::Io(io) => {
                        match error::classify_io_kind(io.kind()) {
                            Some(cause) => format!("WebSocket stream interrupted ({cause})"),
                            None => "WebSocket stream interrupted".to_owned(),
                        }
                    }
                    tokio_tungstenite::tungstenite::Error::Protocol(_) => {
                        "WebSocket protocol error during stream".to_owned()
                    }
                    _ => "WebSocket stream interrupted".to_owned(),
                };
                return Err(FrameError::new(ModelErrorKind::StreamInterrupted, message));
            }
        }
    }
}
