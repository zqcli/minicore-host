//! Real connection lifetime, setup, and the typed in-process dispatch boundary.
use super::{Deadline, HostClient};
use crate::{
    diagnostics::{Call, Correlation},
    operations::Operation,
    rpc::RpcClient,
};
use minicore_host_core::{ConnectionHandle, Host};
use minicore_host_protocol::*;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use tracing::Instrument;

pub(super) struct LocalConnection {
    pub(super) host: Arc<Host>,
    pub(super) handle: ConnectionHandle,
}
#[derive(Clone)]
pub(super) enum Connection {
    Local(Arc<LocalConnection>),
    Rpc {
        client: Arc<RpcClient>,
        initial: ConnectionInfo,
    },
}

impl HostClient {
    /// Trusted embedding entry. Business calls remain typed end to end.
    pub fn in_process(host: Arc<Host>) -> Result<Self, CallError> {
        let handle = host.connect()?;
        Ok(Self {
            connection: Connection::Local(Arc::new(LocalConnection { host, handle })),
        })
    }

    /// Initialize one trusted stdio channel. The caller supplies actual pipe or
    /// stream halves; this function does not spawn a process or authenticate a
    /// network peer. Initialization itself uses the same single wait budget.
    pub async fn stdio<R, W>(reader: R, writer: W, options: CallOptions) -> Result<Self, CallError>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let deadline = Deadline::new(options)?;
        let client = RpcClient::start(reader, writer);
        let mut diagnostic = Call::client(None, "initialize", Correlation::default());
        let span = diagnostic.span();
        let result = deadline.wait(client.initialize()).instrument(span).await;
        if let Ok(initial) = &result {
            diagnostic.connected(initial);
        }
        diagnostic.client_finished(&result);
        let initial = result?;
        Ok(Self {
            connection: Connection::Rpc {
                client: Arc::new(client),
                initial,
            },
        })
    }

    /// Establish TLS, WebSocket framing, and authenticated initialization using
    /// one monotonic wait budget. Certificate/name validation uses the supplied
    /// rustls configuration; credentials are sent only after TLS succeeds.
    /// No retry or reconnect is automatic, and plain `ws://` is rejected.
    pub async fn wss(
        url: &str,
        tls: Arc<crate::tls::ClientConfig>,
        access_key: &str,
        options: CallOptions,
    ) -> Result<Self, CallError> {
        let deadline = Deadline::new(options)?;
        let mut diagnostic = Call::client(None, "initialize", Correlation::default());
        let span = diagnostic.span();
        let result = deadline
            .wait(crate::wss::connect(url, tls, access_key))
            .instrument(span)
            .await;
        if let Ok((_, initial)) = &result {
            diagnostic.connected(initial);
        }
        diagnostic.client_finished(&result);
        let (client, initial) = result?;
        Ok(Self {
            connection: Connection::Rpc {
                client: Arc::new(client),
                initial,
            },
        })
    }

    /// Initialization facts, not a fresh Host state query or renewable identity.
    pub fn initial_info(&self) -> &ConnectionInfo {
        match &self.connection {
            Connection::Local(local) => local.handle.initial_info(),
            Connection::Rpc { initial, .. } => initial,
        }
    }
    /// Return the embedded `Host` when this client is an in-process connection.
    pub fn host(&self) -> Option<Arc<Host>> {
        match &self.connection {
            Connection::Local(local) => Some(Arc::clone(&local.host)),
            Connection::Rpc { .. } => None,
        }
    }
    fn local_connection(&self, action: &str) -> Result<&LocalConnection, CallError> {
        match &self.connection {
            Connection::Local(local) => Ok(local),
            Connection::Rpc { .. } => Err(CallError::Business(Fault::new(
                FaultKind::HostAccessInvalid,
                format!("operator {action} is only available on an in-process connection"),
            ))),
        }
    }
    /// Release operator control for an in-process local connection without
    /// closing the connection or its event subscriptions.
    pub fn release_operator(&self) -> Result<(), CallError> {
        let local = self.local_connection("release")?;
        local
            .host
            .release_operator(&local.handle.caller())
            .map_err(CallError::Business)
    }
    /// Reclaim operator control for an in-process local connection when no
    /// other connection currently holds operator control.
    pub fn reclaim_operator(&self) -> Result<(), CallError> {
        let local = self.local_connection("reclaim")?;
        local
            .host
            .reclaim_operator(&local.handle.caller())
            .map_err(CallError::Business)
    }
    /// End this actual connection, including its clones and pending observations.
    /// Already accepted business work remains with the Host and direct owners.
    pub fn close(&self) {
        match &self.connection {
            Connection::Local(local) => local.handle.close(),
            Connection::Rpc { client: rpc, .. } => rpc.close(),
        }
    }
    pub(crate) async fn call<O: Operation>(
        &self,
        request: O,
        options: CallOptions,
    ) -> Result<O::Output, CallError> {
        let deadline = Deadline::new(options)?;
        let mut diagnostic = Call::client(
            Some(self.initial_info()),
            O::METHOD.as_str(),
            request.correlate(),
        );
        let span = diagnostic.span();
        let result = deadline
            .wait(async {
                match &self.connection {
                    Connection::Local(local) => request
                        .execute(Arc::clone(&local.host), local.handle.caller())
                        .await
                        .map_err(CallError::Business),
                    Connection::Rpc { client: rpc, .. } => rpc.call(request).await,
                }
            })
            .instrument(span)
            .await;
        // Every owner/admission scope ended before this forwarding summary.
        diagnostic.client_finished(&result);
        result
    }
}
