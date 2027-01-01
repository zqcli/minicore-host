use futures_util::future::BoxFuture;
use std::{sync::Arc, time::Duration};

pub const MAX_AUTOMATION_INBOUND_BYTES: usize = 1024 * 1024;
pub const MAX_AUTOMATION_OUTBOUND_BYTES: usize = 1024 * 1024;
pub const MAX_AUTOMATION_IN_FLIGHT_REQUESTS: usize = 8;
pub const MAX_AUTOMATION_SUBSCRIPTIONS: usize = 4;
pub const MAX_AUTOMATION_PRE_ADMISSION_ERRORS: usize = 16;
pub const MAX_AUTOMATION_OUTBOUND_EVENTS: usize = 128;
pub const AUTOMATION_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

pub type AutomationRpcFuture = BoxFuture<'static, AutomationRpcOutcome>;

pub enum AutomationRpcOutcome {
    /// Complete JSON-RPC response, already checked against max_frame_bytes.
    Response(Vec<u8>),
    /// The response must reach the writer before any event or terminal notice.
    Subscribed {
        response: Vec<u8>,
        subscription: crate::EventSubscription,
    },
}

/// Stateless bridge to the embedding server's existing Host RPC implementation.
pub trait AutomationRpcDispatcher: Send + Sync + 'static {
    fn dispatch(
        &self,
        host: Arc<crate::Host>,
        caller: crate::CallerContext,
        id: String,
        method: String,
        params: serde_json::Value,
        max_frame_bytes: usize,
    ) -> AutomationRpcFuture;
}
