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
    OpenAiChatModel, diagnostics, error,
    outbound::{BoxStream, WsDialError},
};

pub(super) type Socket = WebSocketStream<BoxStream>;

pub(super) async fn start(
    connection: &OpenAiChatModel,
    endpoint: &reqwest::Url,
    body: Vec<u8>,
    context: &ModelCallContext,
    deadline: Instant,
    diagnostic: &mut diagnostics::Request,
) -> Result<(Socket, error::ResponseContext), ModelError> {
    let mut request = endpoint
        .as_str()
        .into_client_request()
        .map_err(|_| error::local(ModelErrorKind::InvalidRequest))?;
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
    let body = String::from_utf8(body).map_err(|_| error::local(ModelErrorKind::InvalidRequest))?;
    let connect_deadline = deadline.min(Instant::now() + connection.outbound.connect_timeout());
    let opened = tokio::select! {
        biased;
        _ = context.cancellation.cancelled() => return Err(error::local(ModelErrorKind::Cancelled)),
        _ = tokio::time::sleep_until(connect_deadline) => {
            let timeout = error::local(ModelErrorKind::Timeout);
            return Err(ModelError::not_started(
                ModelErrorKind::Timeout, None, timeout.diagnostic().clone(),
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
        Err(WsDialError::Transport) => return Err(error::connect_unavailable()),
        Err(WsDialError::Tls) => return Err(error::local(ModelErrorKind::TransportUnavailable)),
    };
    let status = response.status().as_u16();
    let error_context = response_context(status, response.headers());
    diagnostic.response(status, error_context.request_id());
    tokio::select! {
        biased;
        _ = context.cancellation.cancelled() => return Err(error::unknown(ModelErrorKind::Cancelled)),
        _ = tokio::time::sleep_until(deadline) => return Err(error::unknown(ModelErrorKind::Timeout)),
        sent = socket.send(Message::Text(body.into())) => {
            sent.map_err(|_| error::unknown(ModelErrorKind::RequestOutcomeUnknown))?;
        }
    }
    Ok((socket, error_context))
}

pub(super) async fn frame(socket: &mut Socket) -> Result<Bytes, ModelErrorKind> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => return Ok(text.into()),
            Some(Ok(Message::Ping(_))) => socket
                .flush()
                .await
                .map_err(|_| ModelErrorKind::StreamInterrupted)?,
            Some(Ok(Message::Pong(_))) => {}
            Some(Ok(Message::Close(_))) | None => return Err(ModelErrorKind::IncompleteResponse),
            Some(Ok(_)) => return Err(ModelErrorKind::InvalidProviderResponse),
            Some(Err(_)) => return Err(ModelErrorKind::StreamInterrupted),
        }
    }
}
