use super::{Failure, ProcessTransport, Shared, encode, fault};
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

pub(super) struct Window {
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
    _callback: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
    _request: Option<OwnedSemaphorePermit>,
}

impl Deref for Admitted {
    type Target = Callback;
    fn deref(&self) -> &Callback {
        &self.callback
    }
}

impl Window {
    fn admit(&self, callback: Callback, size: usize) -> Result<(), Callback> {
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
        self.tx
            .try_send(Admitted {
                callback,
                _callback: count,
                _bytes: bytes,
                _request: request,
            })
            .map_err(|e| e.into_inner().callback)
    }
}

impl Shared {
    pub(super) fn dispatch_callback(&self, callback: Callback, size: usize) {
        #[derive(Deserialize)]
        struct Route {
            callback_token: String,
        }
        let Ok(route) = serde_json::from_str::<Route>(callback.params.get()) else {
            return self.reject_stale(callback.id.as_ref());
        };
        let mut state = self.state.lock().unwrap();
        let Some(window) = state
            .callbacks
            .get(&route.callback_token)
            .filter(|window| window.active)
        else {
            drop(state);
            return self.reject_stale(callback.id.as_ref());
        };
        if let Err(callback) = window.admit(callback, size) {
            let window = state.callbacks.remove(&route.callback_token).unwrap();
            drop(state);
            window.overloaded.cancel();
            self.reject_stale(callback.id.as_ref());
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
}

impl Drop for TurnRoute<'_> {
    fn drop(&mut self) {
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
        let (tx, rx) = mpsc::channel(MAX_TURN_CALLBACKS);
        let overloaded = CancellationToken::new();
        let mut state = self.shared.state.lock().unwrap();
        if state.failure.is_some() || state.callbacks.contains_key(&token) {
            return Err(fault(Failure::Stopped));
        }
        state.callbacks.insert(
            token.clone(),
            Window {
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
