use super::{Failure, LONG_CANCEL_GRACE, ProcessTransport, RpcId, Shared};
use std::{
    collections::{HashMap, hash_map::Entry},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;

pub(in crate::extensions::process) struct DriverCancel {
    pub(super) token: CancellationToken,
    pub(super) grace: Duration,
}

impl From<CancellationToken> for DriverCancel {
    fn from(token: CancellationToken) -> Self {
        (token, LONG_CANCEL_GRACE).into()
    }
}

impl From<(CancellationToken, Duration)> for DriverCancel {
    fn from((token, grace): (CancellationToken, Duration)) -> Self {
        Self { token, grace }
    }
}

#[derive(Clone, Eq, Hash, PartialEq)]
enum RequestId {
    Number(u64),
    String(String),
}

impl RequestId {
    fn parse(id: &RpcId) -> Option<Self> {
        match id {
            RpcId::Number(n) => Some(Self::Number(*n)),
            RpcId::String(s) => Some(Self::String(s.clone())),
            RpcId::Invalid(_) => None,
        }
    }
}

#[derive(Default)]
pub(super) struct InFlight {
    requests: Mutex<HashMap<RequestId, HashMap<String, CancellationToken>>>,
}

/// Owned by the admitted callback, including while it waits in the queue.
pub(super) struct Registration {
    registry: Arc<InFlight>,
    token: String,
    id: RequestId,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.registry.unregister_in_flight(&self.token, &self.id);
    }
}

impl InFlight {
    pub(super) fn register_in_flight(
        self: &Arc<Self>,
        token: &str,
        id: &RpcId,
        cancel: CancellationToken,
    ) -> Option<Registration> {
        let id = RequestId::parse(id)?;
        let mut requests = self.requests.lock().unwrap();
        let routes = requests.entry(id.clone()).or_default();
        let Entry::Vacant(slot) = routes.entry(token.to_owned()) else {
            return None;
        };
        slot.insert(cancel);
        Some(Registration {
            registry: self.clone(),
            token: token.to_owned(),
            id,
        })
    }

    fn unregister_in_flight(&self, token: &str, id: &RequestId) {
        let mut requests = self.requests.lock().unwrap();
        let routes = requests.get_mut(id).expect("registered request");
        routes.remove(token);
        if routes.is_empty() {
            requests.remove(id);
        }
    }

    pub(super) fn cancel_in_flight(&self, id: &RpcId, token: Option<&str>) {
        let Some(id) = RequestId::parse(id) else {
            return;
        };
        let cancel = {
            let requests = self.requests.lock().unwrap();
            let Some(routes) = requests.get(&id) else {
                return;
            };
            match token {
                Some(token) => routes.get(token),
                // An unscoped ID is meaningful only if it selects a unique call.
                None if routes.len() == 1 => routes.values().next(),
                None => None,
            }
            .cloned()
        };
        if let Some(cancel) = cancel {
            cancel.cancel();
        }
    }
}

impl Shared {
    // The supervisor checks deadlines independently of stdin backpressure.
    // A response removes the entry; a stale wake-up just rechecks the map.
    pub(super) async fn cancellation_expired(&self) {
        loop {
            let deadline = self
                .state
                .lock()
                .unwrap()
                .pending
                .values()
                .filter_map(|entry| entry.cancel_deadline)
                .min();
            match deadline {
                Some(at) if at <= Instant::now() => return,
                Some(at) => tokio::select! {
                    _ = sleep_until(at) => (),
                    _ = self.cancellation.notified() => (),
                },
                None => self.cancellation.notified().await,
            }
        }
    }
}

impl ProcessTransport {
    pub(super) fn begin_cancel(&self, id: u64, grace: Duration) -> bool {
        let mut state = self.shared.state.lock().unwrap();
        let Some(entry) = state.pending.get_mut(&id) else {
            // Entry was already removed by dispatch or stop; caller must still
            // await rx to receive the terminal reply or wait for process reap.
            return true;
        };
        if !entry.started {
            state.pending.remove(&id);
            return false;
        }
        if entry.cancel_deadline.is_some() {
            return true;
        }
        // A cancelled JSON-RPC request still receives a terminal response. Keep
        // its ID reserved until then, with a hard bound on unresponsive peers.
        let output = entry.output.take();
        entry.model.take();
        entry.delegation.take();
        entry.cancel_deadline = Some(Instant::now() + grace);
        drop(state);
        if self.cancel.try_send(id).is_err() {
            self.shared.fail(Failure::Io);
        } else {
            self.shared.cancellation.notify_one();
        }
        drop(output);
        true
    }
}
