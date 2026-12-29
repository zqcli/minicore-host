//! Typed client contexts, with connection and observation lifetimes kept explicit.
mod session;
mod subscription;

pub use session::SessionClient;
pub use subscription::ClientSubscription;

use crate::{
    diagnostics::{Call, Correlation},
    operations::{GetAgent, ListSessions, ListSessionsRequest, Operation},
    rpc::RpcClient,
};
use minicore_host_core::{
    AgentDetails, ConnectionHandle, Host, SessionListPage, SessionListRequest, StateEvent,
};
use minicore_host_protocol::{
    AgentRef, AgentTargetRequest, CallError, CallOptions, ConnectionInfo, DelegationLookupStatus,
    DelegationSnapshot, Fault, FaultKind, MessageId, SessionDelegationsRequest, SessionTarget,
    SubscriptionScope,
};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    time::{Instant, timeout_at},
};
use tracing::Instrument;

/// A single client-side budget, including serialization, writer queuing and
/// decoding. No Host method or wire parameters receive this deadline.
pub(super) struct Deadline {
    at: Instant,
    milliseconds: u64,
}
impl Deadline {
    pub(super) fn new(options: CallOptions) -> Result<Self, CallError> {
        let started = Instant::now();
        options.validate().map_err(|error| CallError::Protocol {
            message: error.to_string(),
        })?;
        let milliseconds = options.timeout_ms();
        let at = started
            .checked_add(Duration::from_millis(milliseconds))
            .ok_or_else(|| CallError::Protocol {
                message: "wait_timeout_ms exceeds the monotonic clock range".into(),
            })?;
        Ok(Self { at, milliseconds })
    }
    pub(super) async fn wait<T>(
        self,
        operation: impl Future<Output = Result<T, CallError>>,
    ) -> Result<T, CallError> {
        let result = timeout_at(self.at, operation).await;
        // Also count synchronous encoding/decoding and direct-owner work within
        // the future's last poll, rather than resetting the timer at an await.
        if Instant::now() >= self.at {
            return Err(CallError::WaitTimeout {
                wait_timeout_ms: self.milliseconds,
            });
        }
        result.unwrap_or(Err(CallError::WaitTimeout {
            wait_timeout_ms: self.milliseconds,
        }))
    }
}

struct LocalConnection {
    host: Arc<Host>,
    handle: ConnectionHandle,
}
#[derive(Clone)]
enum Connection {
    Local(Arc<LocalConnection>),
    Rpc {
        client: Arc<RpcClient>,
        initial: ConnectionInfo,
    },
}

/// Clones share one actual connection and its operation right. Creating a
/// SessionClient only bundles an address; it neither registers nor retains a
/// SessionController or Runner. Dropping the last client closes the connection.
#[derive(Clone)]
pub struct HostClient {
    connection: Connection,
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

    pub fn session(&self, target: impl Into<SessionTarget>) -> SessionClient {
        SessionClient {
            client: self.clone(),
            session_id: target.into().session_id,
        }
    }

    /// Wait for execution to end, independently of result delivery or cleanup.
    /// A task that is no longer retained has no inferred execution outcome.
    pub async fn wait_delegation(
        &self,
        task_message_id: MessageId,
        target: Option<SessionTarget>,
        options: CallOptions,
    ) -> Result<DelegationLookupStatus, CallError> {
        use DelegationLookupStatus::{Found, NotRetained};
        let host = self.initial_info();
        let scope = match &target {
            Some(target) => SubscriptionScope::Session {
                session_id: target.session_id.clone(),
            },
            None => SubscriptionScope::Host {
                host_id: host.host_id.clone(),
            },
        };
        let matches_task = |snapshot: &DelegationSnapshot| {
            snapshot.host_id == host.host_id
                && snapshot.host_incarnation == host.host_incarnation
                && snapshot.task_message_id == task_message_id
                && target.as_ref().is_none_or(|scope| {
                    snapshot.target.session_id == scope.session_id
                        || snapshot
                            .caller
                            .as_ref()
                            .is_some_and(|caller| caller.session_id == scope.session_id)
                })
        };
        self.wait_for_state(
            scope,
            options.clone(),
            || async {
                let result = self
                    .session_delegations(
                        SessionDelegationsRequest {
                            target: target.clone(),
                            task_message_id: Some(task_message_id.clone()),
                            operation_id: None,
                        },
                        options.clone(),
                    )
                    .await?;
                if result.host_id != host.host_id
                    || result.host_incarnation != host.host_incarnation
                {
                    return Err(CallError::Protocol {
                        message: "delegation lookup belongs to another Host incarnation".into(),
                    });
                }
                match result.lookup {
                    Some(NotRetained {}) => Ok(NotRetained {}),
                    Some(Found { delegation }) if matches_task(&delegation) => {
                        Ok(Found { delegation })
                    }
                    _ => Err(CallError::Protocol {
                        message: "missing or mismatched delegation lookup".into(),
                    }),
                }
            },
            |current| match current {
                Found { delegation } => delegation.execution.is_terminal(),
                NotRetained {} => true,
            },
            |current, event| {
                if let (Found { delegation }, StateEvent::Delegation(next)) = (current, event)
                    && matches_task(&next)
                    && next.operation_id == delegation.operation_id
                    && next.target.session_id == delegation.target.session_id
                    && next.revision > delegation.revision
                {
                    *delegation = next;
                }
            },
        )
        .await
    }

    pub async fn agent(
        &self,
        target: AgentRef,
        options: CallOptions,
    ) -> Result<AgentDetails, CallError> {
        self.call(GetAgent(AgentTargetRequest { target }), options)
            .await
    }
    pub async fn list_sessions(
        &self,
        target: AgentRef,
        query: SessionListRequest,
        options: CallOptions,
    ) -> Result<SessionListPage, CallError> {
        self.call(ListSessions(ListSessionsRequest { target, query }), options)
            .await
    }
}
