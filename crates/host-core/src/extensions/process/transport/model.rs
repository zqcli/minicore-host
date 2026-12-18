use super::{
    CancelOnDrop, Failure, LONG_CANCEL_GRACE, MAX_FRAME_BYTES, Pending, ProcessTransport, Request,
    Shared, encode,
};
use crate::extensions::process::model;
use futures_util::stream;
use minicore_host_protocol::ExtensionId;
use minicore_host_runtime::{
    error::DiagnosticSummary,
    model::{DeliveryState, ModelError, ModelErrorKind, ModelEvent, ModelRequest, ModelStream},
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct Facts {
    delivered: AtomicBool,
    invalid: AtomicBool,
}

pub(super) struct Window {
    tx: mpsc::Sender<(ModelEvent, OwnedSemaphorePermit)>,
    bytes: Arc<Semaphore>,
    facts: Arc<Facts>,
    usage: bool,
}

impl Window {
    fn admit(&mut self, event: Option<ModelEvent>, size: usize) -> Result<(), Failure> {
        let event = event.ok_or(Failure::Protocol)?;
        if matches!(event, ModelEvent::Usage { .. }) && std::mem::replace(&mut self.usage, true) {
            return Err(Failure::Protocol);
        }
        let bytes = self
            .bytes
            .clone()
            .try_acquire_many_owned(size as u32)
            .map_err(|_| Failure::Protocol)?;
        let slot = self.tx.try_reserve().map_err(|_| Failure::Protocol)?;
        self.facts.delivered.store(true, Ordering::Release);
        slot.send((event, bytes));
        Ok(())
    }
}

impl Shared {
    // stream_token is the canonical decimal RPC ID, scoped to this connection.
    // Removing Pending at the terminal frame also seals the event queue.
    pub(super) fn dispatch_model(&self, params: &RawValue, size: usize) {
        #[derive(Deserialize)]
        struct Params<'a> {
            stream_token: String,
            #[serde(borrow)]
            event: Option<&'a RawValue>,
        }
        let Ok(params) = serde_json::from_str::<Params>(params.get()) else {
            return;
        };
        let Ok(id) = params.stream_token.parse::<u64>() else {
            return;
        };
        if params.stream_token != id.to_string() {
            return;
        }
        let event = params.event.and_then(|raw| model::event(raw.get()).ok());
        let mut state = self.state.lock().unwrap();
        if let Some(entry) = state.pending.get_mut(&id)
            && entry.started
            && let Some(window) = &mut entry.model
            && window.admit(event, size).is_err()
        {
            window.facts.invalid.store(true, Ordering::Release);
            entry.model.take();
        }
    }
}

impl ProcessTransport {
    pub(in crate::extensions::process) async fn start_model(
        self: &Arc<Self>,
        provider: &str,
        model: &str,
        request: &ModelRequest,
        extension: ExtensionId,
        cancel: CancellationToken,
    ) -> Result<ModelStream, Failure> {
        let permit = self
            .shared
            .slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Failure::Stopped)?;
        #[derive(Serialize)]
        struct Start<'a> {
            stream_token: String,
            provider: &'a str,
            model: &'a str,
            request: &'a ModelRequest,
        }
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let frame = encode(&Request {
            jsonrpc: "2.0",
            method: "model.request.start",
            id,
            params: &Start {
                stream_token: id.to_string(),
                provider,
                model,
                request,
            },
        })?;
        let (reply, terminal) = oneshot::channel();
        let (tx, events) = mpsc::channel(128);
        let facts = Arc::new(Facts::default());
        let pending = Pending {
            activate_route: None,
            reply,
            _permit: permit,
            output: None,
            started: false,
            cancel_deadline: None,
            model: Some(Window {
                tx,
                facts: facts.clone(),
                bytes: Arc::new(Semaphore::new(MAX_FRAME_BYTES)),
                usage: false,
            }),
        };
        {
            let mut state = self.shared.state.lock().unwrap();
            if state.failure.is_some() {
                return Err(Failure::Stopped);
            }
            state.pending.insert(id, pending);
        }
        let guard = CancelOnDrop {
            transport: self.clone(),
            grace: LONG_CANCEL_GRACE,
            id,
        };
        self.requests
            .send((id, frame))
            .await
            .map_err(|_| Failure::Stopped)?;
        // The independent reply cannot overtake any accepted notification.
        // No spawned pump: dropping even a never-polled stream drops the guard.
        let state = (events, terminal, guard, facts, extension, cancel);
        Ok(Box::pin(stream::unfold(Some(state), |state| async move {
            let mut state = state?;
            let (events, terminal, _, facts, extension, cancel) = &mut state;
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    let delivery = if facts.delivered.load(Ordering::Acquire) {
                        DeliveryState::Started
                    } else {
                        DeliveryState::Unknown
                    };
                    let diagnostic = DiagnosticSummary::static_text("model request cancelled", false);
                    return Some((Err(ModelError::permanent(ModelErrorKind::Cancelled, delivery, diagnostic)), None));
                }
                next = events.recv() => if let Some((event, _)) = next {
                    return Some((Ok(event), Some(state)));
                },
            }
            let result = if facts.invalid.load(Ordering::Acquire) {
                Err(Failure::Protocol)
            } else {
                terminal
                    .await
                    .unwrap_or(Err(Failure::Stopped))
                    .and_then(|raw| model::finish(raw.get()))
            };
            let result = result.map_err(|e| {
                model::failure(
                    extension.as_str(),
                    e,
                    facts.delivered.load(Ordering::Acquire),
                )
            });
            Some((result, None))
        })))
    }
}
