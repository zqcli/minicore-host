use super::{Failure, ProcessTransport, Shared, cancel::Registration, encode, fault};
use crate::extensions::process::protocol::{Callback, RpcId};
use minicore_host_protocol::{
    Fault, JsonRpcVersion, OperationId, RpcFailure, RpcRawError, RpcSuccess,
};
use serde::Deserialize;
use std::{ops::Deref, sync::Arc};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;

const MAX_TURN_CALLBACKS: usize = 64;
const MAX_TURN_CALLBACK_BYTES: usize = 4 * 1024 * 1024;
const MAX_TURN_IN_FLIGHT_REQUESTS: usize = 4;

enum RouteScope {
    Turn,
    Compact,
}

pub(super) struct Window {
    scope: RouteScope,
    settle_only: CancellationToken,
    pub(super) active: bool,
    tx: mpsc::Sender<Admitted>,
    callbacks: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    requests: Arc<Semaphore>,
    overloaded: CancellationToken,
}

// Hold permits through callback execution, including any nested RPC, until
// the consumer replies or abandons the callback.
pub(in crate::extensions::process) struct Admitted {
    callback: Callback,
    cancellation: CancellationToken,
    _registration: Option<Registration>,
    _callback: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
    _request: Option<OwnedSemaphorePermit>,
}

impl Admitted {
    pub(in crate::extensions::process) fn cancellation(&self) -> CancellationToken {
        self.cancellation.clone()
    }
}

impl Deref for Admitted {
    type Target = Callback;
    fn deref(&self) -> &Callback {
        &self.callback
    }
}

impl Window {
    fn admit(
        &self,
        callback: Callback,
        size: usize,
        cancellation: CancellationToken,
        registration: Option<Registration>,
    ) -> Result<Admitted, Callback> {
        let Ok(count) = self.callbacks.clone().try_acquire_owned() else {
            return Err(callback);
        };
        let Ok(bytes) = self.bytes.clone().try_acquire_many_owned(size as u32) else {
            return Err(callback);
        };
        let request = if callback.id.is_some() {
            let Ok(permit) = self.requests.clone().try_acquire_owned() else {
                return Err(callback);
            };
            Some(permit)
        } else {
            None
        };
        Ok(Admitted {
            callback,
            cancellation,
            _registration: registration,
            _callback: count,
            _bytes: bytes,
            _request: request,
        })
    }
}

impl Shared {
    pub(super) fn dispatch_callback(&self, callback: Callback, size: usize) {
        #[derive(Deserialize)]
        struct Route<'a> {
            callback_token: String,
            #[serde(borrow)]
            action: Option<&'a serde_json::value::RawValue>,
        }
        if !callback.params.get().starts_with('{') {
            return self.reject_stale(callback.id.as_ref());
        }
        let Ok(Route {
            callback_token,
            action,
        }) = serde_json::from_str::<Route>(callback.params.get())
        else {
            return self.reject_stale(callback.id.as_ref());
        };
        let settlement = callback.method == "turn.remote_creation"
            && callback.id.is_some()
            && action.is_some_and(|action| {
                serde_json::from_str::<String>(action.get())
                    .is_ok_and(|action| matches!(action.as_str(), "bind" | "abort"))
            });
        let mut state = self.state.lock().unwrap();
        let Some(window) = state
            .callbacks
            .get(&callback_token)
            .filter(|window| window.active)
        else {
            drop(state);
            return self.reject_stale(callback.id.as_ref());
        };
        if (matches!(window.scope, RouteScope::Compact)
            && (callback.method != "driver.env_exclusions" || callback.id.is_none()))
            || (window.settle_only.is_cancelled() && !settlement)
        {
            drop(state);
            return self.reject_stale(callback.id.as_ref());
        }
        let cancellation = if settlement {
            CancellationToken::new()
        } else {
            window.settle_only.child_token()
        };
        let registration = if let Some(id) = &callback.id {
            let Some(guard) =
                self.in_flight
                    .register_in_flight(&callback_token, id, cancellation.clone())
            else {
                drop(state);
                return self.reject_stale(Some(id));
            };
            Some(guard)
        } else {
            None
        };
        match window.admit(callback, size, cancellation, registration) {
            Ok(admitted) => {
                let tx = window.tx.clone();
                drop(state);
                // The count permit guarantees queue space. Revocation can still
                // close the receiver between admission and delivery.
                if let Err(error) = tx.try_send(admitted) {
                    self.reject_stale(error.into_inner().id.as_ref());
                }
            }
            Err(callback) => {
                let window = state.callbacks.remove(&callback_token).unwrap();
                drop(state);
                window.overloaded.cancel();
                self.reject_stale(callback.id.as_ref());
            }
        }
    }

    // Stale or forged callbacks cannot consume slots reserved for live replies.
    fn reject_stale(&self, id: Option<&RpcId>) {
        if let Some(id) = id
            && let Ok(slot) = self.rejections.try_reserve()
            && let Ok(frame) = rejection(id)
        {
            slot.send(frame);
        }
    }
}

fn rejection(id: &RpcId) -> Result<Vec<u8>, Failure> {
    encode(&RpcFailure {
        jsonrpc: JsonRpcVersion::V2,
        id: Some(id),
        error: RpcRawError {
            code: -32602,
            message: "Turn callback rejected".into(),
            data: None,
        },
    })
}

pub(in crate::extensions::process) struct TurnRoute<'a> {
    shared: &'a Shared,
    pub token: String,
    pub rx: mpsc::Receiver<Admitted>,
    pub overloaded: CancellationToken,
    pub settle_only: CancellationToken,
}

impl TurnRoute<'_> {
    pub(in crate::extensions::process) fn enter_settle_only(&self) {
        self.settle_only.cancel();
    }
}

impl Drop for TurnRoute<'_> {
    fn drop(&mut self) {
        self.rx.close();
        self.shared
            .state
            .lock()
            .unwrap()
            .callbacks
            .remove(&self.token);
        // Only the four admitted requests can need a response. Do not enqueue
        // anything for notifications or fail the process on a saturated writer.
        while let Ok(callback) = self.rx.try_recv() {
            self.shared.reject_stale(callback.id.as_ref());
        }
    }
}

impl ProcessTransport {
    pub(in crate::extensions::process) fn turn_token() -> Result<String, Fault> {
        // Two independent OS-random 100-bit identifiers, never logged.
        Ok(format!(
            "{}{}",
            OperationId::new().map_err(fault)?,
            OperationId::new().map_err(fault)?
        ))
    }

    #[cfg(test)]
    pub(in crate::extensions::process) fn turn_route(&self) -> Result<TurnRoute<'_>, Fault> {
        self.register_turn_route(Self::turn_token()?)
    }

    pub(in crate::extensions::process) fn register_turn_route(
        &self,
        token: String,
    ) -> Result<TurnRoute<'_>, Fault> {
        self.register_route(token, RouteScope::Turn)
    }

    pub(in crate::extensions::process) fn register_compact_route(
        &self,
        token: String,
    ) -> Result<TurnRoute<'_>, Fault> {
        self.register_route(token, RouteScope::Compact)
    }

    fn register_route(&self, token: String, scope: RouteScope) -> Result<TurnRoute<'_>, Fault> {
        let (tx, rx) = mpsc::channel(MAX_TURN_CALLBACKS);
        let settle_only = CancellationToken::new();
        let overloaded = CancellationToken::new();
        let mut state = self.shared.state.lock().unwrap();
        if state.failure.is_some() || state.callbacks.contains_key(&token) {
            return Err(fault(Failure::Stopped));
        }
        state.callbacks.insert(
            token.clone(),
            Window {
                scope,
                settle_only: settle_only.clone(),
                active: false,
                tx,
                callbacks: Arc::new(Semaphore::new(MAX_TURN_CALLBACKS)),
                bytes: Arc::new(Semaphore::new(MAX_TURN_CALLBACK_BYTES)),
                requests: Arc::new(Semaphore::new(MAX_TURN_IN_FLIGHT_REQUESTS)),
                overloaded: overloaded.clone(),
            },
        );
        Ok(TurnRoute {
            shared: &self.shared,
            token,
            rx,
            overloaded,
            settle_only,
        })
    }

    pub(in crate::extensions::process) fn reply(
        &self,
        id: &RpcId,
        result: Option<serde_json::Value>,
    ) -> Result<(), Failure> {
        let frame = match result {
            Some(result) => encode(&RpcSuccess {
                jsonrpc: JsonRpcVersion::V2,
                id,
                result,
            })?,
            None => rejection(id)?,
        };
        self.shared.replies.try_send(frame).map_err(|_| Failure::Io)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::ProcessLogMode,
        extensions::process::{protocol::decode, tests::transport},
    };
    use serde_json::{Value, json};

    async fn activate(transport: &ProcessTransport, route: &TurnRoute<'_>) {
        transport
            .driver_request::<_, Value>(
                "driver.turn.start",
                &json!({"callback_token":route.token}),
                CancellationToken::new(),
                Some((route.token.clone(), Box::new(|| {}))),
                None,
            )
            .await
            .unwrap();
    }

    fn inject(transport: &ProcessTransport, mut frame: Value) {
        frame["jsonrpc"] = json!("2.0");
        let incoming = decode(&serde_json::to_vec(&frame).unwrap()).unwrap();
        assert!(transport.shared.dispatch(incoming, None).unwrap().is_none());
    }

    #[tokio::test]
    async fn queued_cancel_is_scoped_and_duplicate_ids_do_not_replace_the_first_call() {
        let t = transport(ProcessLogMode::None).await;
        let mut a = t.turn_route().unwrap();
        let mut b = t.turn_route().unwrap();
        activate(&t, &a).await;
        activate(&t, &b).await;
        let call = |token: &str, id: Value| {
            inject(
                &t,
                json!({
                    "method":"turn.execute_host_tool", "id":id, "params":{"callback_token":token}
                }),
            )
        };
        call(&a.token, json!(7));
        call(&a.token, json!(7));
        call(&a.token, json!("7"));
        call(&b.token, json!(7));
        inject(&t, json!({"method":"$/cancelRequest", "params":{"id":7}}));
        inject(
            &t,
            json!({"method":"$/cancelRequest", "params":{"id":7,"callback_token":a.token}}),
        );
        let first = a.rx.try_recv().unwrap();
        assert!(first.cancellation().is_cancelled());
        assert!(!a.rx.try_recv().unwrap().cancellation().is_cancelled());
        assert!(a.rx.is_empty());
        let other = b.rx.try_recv().unwrap();
        assert!(!other.cancellation().is_cancelled());
        drop(first);
        inject(&t, json!({"method":"$/cancelRequest", "params":{"id":7}}));
        assert!(other.cancellation().is_cancelled());
        call(&a.token, json!(7));
        assert!(!a.rx.try_recv().unwrap().cancellation().is_cancelled());
        t.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn compact_and_settlement_have_disjoint_callback_permissions() {
        let t = transport(ProcessLogMode::None).await;
        let mut turn = t.turn_route().unwrap();
        let mut compact = t
            .register_compact_route(ProcessTransport::turn_token().unwrap())
            .unwrap();
        activate(&t, &turn).await;
        activate(&t, &compact).await;
        let send = |token: &str, id: u64, method: &str, action: &str| {
            inject(
                &t,
                json!({
                    "method":method, "id":id, "params":{"callback_token":token, "action":action}
                }),
            )
        };
        send(&turn.token, 1, "turn.request_approval", "");
        turn.enter_settle_only();
        assert!(turn.rx.try_recv().unwrap().cancellation().is_cancelled());
        send(&turn.token, 2, "turn.remote_creation", "begin");
        send(&turn.token, 3, "turn.dispatched", "");
        send(&turn.token, 4, "turn.execute_host_tool", "");
        assert!(turn.rx.is_empty());
        for (id, action) in [(5, "bind"), (6, "abort")] {
            send(&turn.token, id, "turn.remote_creation", action);
            assert!(!turn.rx.try_recv().unwrap().cancellation().is_cancelled());
        }
        send(&compact.token, 7, "turn.remote_creation", "bind");
        send(&compact.token, 8, "driver.env_exclusions", "");
        assert_eq!(
            compact.rx.try_recv().unwrap().method,
            "driver.env_exclusions"
        );
        assert!(compact.rx.is_empty());
        t.shutdown().await.unwrap();
    }
}
