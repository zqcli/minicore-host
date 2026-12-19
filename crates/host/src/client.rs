//! Typed client contexts, with connection and observation lifetimes kept explicit.
mod connection;
mod session;
mod subscription;

pub use session::SessionClient;
pub use subscription::ClientSubscription;

use crate::operations::{GetAgent, ListSessions, ListSessionsRequest};
use connection::Connection;
use minicore_host_core::{AgentDetails, SessionListPage, SessionListRequest};
use minicore_host_protocol::{AgentRef, AgentTargetRequest, CallError, CallOptions, SessionTarget};
use std::{future::Future, time::Duration};
use tokio::time::{Instant, timeout_at};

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

/// Clones share one actual connection and its operation right. Creating a
/// SessionClient only bundles an address; it neither registers nor retains a
/// SessionController or Runner. Dropping the last client closes the connection.
#[derive(Clone)]
pub struct HostClient {
    connection: Connection,
}
impl HostClient {
    pub fn session(&self, target: impl Into<SessionTarget>) -> SessionClient {
        SessionClient {
            client: self.clone(),
            session_id: target.into().session_id,
        }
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
