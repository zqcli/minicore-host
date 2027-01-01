//! Reverse RPC is independent of driver callback windows and forward call slots.
use super::{Failure, ProcessTransport, Shared, delegate, encode, fault};
use crate::observation::pending::{self, EncodedRunning};
use crate::{
    CallerContext, ConnectionHandle, EventSubscription, Host, ObservationNotification,
    extensions::process::{automation::*, protocol::RpcId},
};
use minicore_host_protocol::{
    Fault, FaultKind, JsonRpcVersion, ResyncRequired, RpcError, RpcFailure, RpcNotification,
    SubscriptionId,
};
use serde::Serialize;
use serde_json::{Value, json, value::RawValue};
use std::{
    collections::{BTreeSet, VecDeque},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
mod tests;

struct Binding {
    host: Weak<Host>,
    caller: CallerContext,
    dispatcher: Arc<dyn AutomationRpcDispatcher>,
    validity: watch::Receiver<bool>,
    gate_open: Arc<AtomicBool>,
}

// One physical process has at most one binding. Retirement is permanent, even
// when it races ahead of publication. Only this slot owns the actual handle.
pub(super) struct Automation {
    binding: Mutex<Option<(Arc<Binding>, ConnectionHandle)>>,
    pub(super) binding_cancel: CancellationToken,
    pub(super) activated: CancellationToken,
    in_flight_ids: Arc<Mutex<BTreeSet<String>>>,
    request_slots: Arc<Semaphore>,
    sub_slots: Arc<Semaphore>,
    control: mpsc::Sender<(Option<SubscriptionId>, Frame)>,
    replies: mpsc::Sender<Frame>,
    errors: mpsc::Sender<Vec<u8>>,
    // Unlike mpsc, this bounded FIFO can purge a single subscription on resync.
    events: Mutex<VecDeque<PendingEvent>>,
    available: Notify,
}

struct PendingEvent {
    id: SubscriptionId,
    bytes: Vec<u8>,
    running: Option<EncodedRunning>,
}

pub(super) struct Frame {
    pub(super) bytes: Vec<u8>,
    pub(super) on_written: Option<Box<dyn FnOnce() + Send>>,
}

pub(super) struct Outbound {
    control: mpsc::Receiver<(Option<SubscriptionId>, Frame)>,
    replies: mpsc::Receiver<Frame>,
    errors: mpsc::Receiver<Vec<u8>>,
}

impl Outbound {
    pub(super) async fn recv(&mut self, auto: &Automation) -> Option<Frame> {
        let frame = tokio::select! {
            biased;
            Some((purge, frame)) = self.control.recv() => {
                if let Some(id) = purge {
                    auto.events.lock().unwrap().retain(|e| e.id != id);
                }
                frame
            }
            Some(frame) = self.replies.recv() => frame,
            Some(bytes) = self.errors.recv() => return Some(Frame { bytes, on_written: None }),
            _ = auto.event_available() => {
                // A terminal notice may have arrived between the select polls.
                if !self.control.is_empty() { return None; }
                let bytes = auto.events.lock().unwrap().pop_front()?.bytes;
                Frame { bytes, on_written: None }
            }
        };
        let slot = auto.binding.lock().unwrap();
        slot.as_ref()
            .filter(|(binding, _)| *binding.validity.borrow())
            .map(|_| frame)
    }
}

impl ProcessTransport {
    pub(in crate::extensions::process) fn activate_automation(
        &self,
        host: Weak<Host>,
        handle: ConnectionHandle,
        dispatcher: Arc<dyn AutomationRpcDispatcher>,
        ready_params: Value,
    ) -> Result<(), Fault> {
        if self.shared.shutdown.is_cancelled() {
            return Err(fault(Failure::Stopped));
        }
        self.shared
            .automation
            .activate(host, handle, dispatcher, ready_params)
    }

    pub(in crate::extensions::process) fn deactivate_automation(&self) {
        self.shared.automation.deactivate();
    }
}

impl Automation {
    fn activate(
        self: &Arc<Self>,
        host: Weak<Host>,
        handle: ConnectionHandle,
        dispatcher: Arc<dyn AutomationRpcDispatcher>,
        ready_params: Value,
    ) -> Result<(), Fault> {
        let bytes = notification("ext.host_ready", ready_params).map_err(fault)?;
        let closed = handle.closed();
        let caller = handle.caller();
        let validity = caller.revocation();
        let mut slot = self.binding.lock().unwrap();
        if slot.is_some()
            || self.binding_cancel.is_cancelled()
            || !*validity.borrow()
            || !caller.is_automation()
        {
            return Err(fault("automation binding unavailable"));
        }
        let ready = self.control.try_reserve().map_err(|_| fault(Failure::Io))?;
        let gate_open = Arc::new(AtomicBool::new(false));
        *slot = Some((
            Arc::new(Binding {
                host,
                caller,
                dispatcher,
                validity,
                gate_open: gate_open.clone(),
            }),
            handle,
        ));
        self.activated.cancel();
        let weak = Arc::downgrade(self);
        let on_written = Box::new(move || {
            if let Some(auto) = weak.upgrade() {
                let slot = auto.binding.lock().unwrap();
                if let Some((binding, _)) = &*slot
                    && !auto.binding_cancel.is_cancelled()
                    && *binding.validity.borrow()
                {
                    gate_open.store(true, Ordering::SeqCst);
                }
            }
        });
        ready.send((
            None,
            Frame {
                bytes,
                on_written: Some(on_written),
            },
        ));
        drop(slot);
        let weak = Arc::downgrade(self);
        let cancel = self.binding_cancel.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = cancel.cancelled() => (),
                _ = closed => if let Some(auto) = weak.upgrade() { auto.deactivate(); },
            }
        });
        Ok(())
    }
}

struct Request {
    in_flight_ids: Arc<Mutex<BTreeSet<String>>>,
    id: String,
    _permit: OwnedSemaphorePermit,
}
impl Drop for Request {
    fn drop(&mut self) {
        self.in_flight_ids.lock().unwrap().remove(&self.id);
    }
}

impl Automation {
    pub(super) fn new() -> (Arc<Self>, Outbound) {
        let (control, control_rx) = mpsc::channel(MAX_AUTOMATION_SUBSCRIPTIONS + 1);
        let (replies, replies_rx) = mpsc::channel(MAX_AUTOMATION_IN_FLIGHT_REQUESTS);
        let (errors, errors_rx) = mpsc::channel(MAX_AUTOMATION_PRE_ADMISSION_ERRORS);
        let auto = Arc::new(Self {
            binding: Mutex::default(),
            binding_cancel: CancellationToken::new(),
            activated: CancellationToken::new(),
            in_flight_ids: Arc::default(),
            request_slots: Arc::new(Semaphore::new(MAX_AUTOMATION_IN_FLIGHT_REQUESTS)),
            sub_slots: Arc::new(Semaphore::new(MAX_AUTOMATION_SUBSCRIPTIONS)),
            control,
            replies,
            errors,
            events: Mutex::default(),
            available: Notify::new(),
        });
        (
            auto,
            Outbound {
                control: control_rx,
                replies: replies_rx,
                errors: errors_rx,
            },
        )
    }

    pub(super) fn deactivate(&self) {
        let mut slot = self.binding.lock().unwrap();
        let old = slot.take();
        if let Some((binding, _)) = &old {
            binding.gate_open.store(false, Ordering::SeqCst);
        }
        self.binding_cancel.cancel();
        drop(slot);
        self.events.lock().unwrap().clear();
        drop(old); // ConnectionHandle::drop enters the connection registry.
    }

    fn reject(&self, id: Option<&RpcId>, error: RpcError) -> Result<Option<Vec<u8>>, Failure> {
        let frame = encode(&RpcFailure {
            jsonrpc: JsonRpcVersion::V2,
            id,
            error,
        })?;
        match self.errors.try_send(frame) {
            Ok(()) => Ok(None),
            Err(mpsc::error::TrySendError::Full(frame)) => Ok(Some(frame)),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(Failure::Io),
        }
    }

    pub(super) async fn send_rejection(&self, frame: Vec<u8>) -> Result<(), Failure> {
        tokio::time::timeout(AUTOMATION_WRITE_TIMEOUT, self.errors.send(frame))
            .await
            .map_err(|_| Failure::Timeout)?
            .map_err(|_| Failure::Io)
    }

    pub(super) fn admit(
        self: &Arc<Self>,
        id: RpcId,
        method: String,
        params: Option<Box<RawValue>>,
        size: usize,
        shared: Option<&Shared>,
    ) -> Result<Option<Vec<u8>>, Failure> {
        let key = match &id {
            RpcId::String(key) if !key.is_empty() && key.len() <= 128 => key,
            _ => {
                // Never reflect an unbounded or structurally invalid ID.
                let echo = matches!(id, RpcId::Number(_)).then_some(&id);
                return self.reject(
                    echo,
                    protocol_error(-32600, "Invalid automation request ID"),
                );
            }
        };
        if size > MAX_AUTOMATION_INBOUND_BYTES {
            return self.reject(
                Some(&id),
                protocol_error(-32600, "Automation request too large"),
            );
        }
        let binding = self
            .binding
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(b, _)| b.gate_open.load(Ordering::SeqCst) && *b.validity.borrow())
            .map(|(b, _)| b.clone());
        let Some(binding) = binding else {
            return self.reject(
                Some(&id),
                RpcError::business(fault("automation unavailable")),
            );
        };
        let mut ids = self.in_flight_ids.lock().unwrap();
        if ids.contains(key) {
            return self.reject(
                Some(&id),
                protocol_error(-32600, "Duplicate automation request ID"),
            );
        }
        let Ok(permit) = self.request_slots.clone().try_acquire_owned() else {
            return self.reject(
                Some(&id),
                RpcError::business(fault("automation request limit reached")),
            );
        };
        let sub_permit = if method == "events.subscribe" {
            let Ok(sub) = self.sub_slots.clone().try_acquire_owned() else {
                return self.reject(
                    Some(&id),
                    RpcError::business(fault("automation subscription limit reached")),
                );
            };
            Some(sub)
        } else {
            None
        };
        ids.insert(key.clone());
        drop(ids);
        let request = Request {
            in_flight_ids: self.in_flight_ids.clone(),
            id: key.clone(),
            _permit: permit,
        };
        let delegation = (method == "turn.delegate")
            .then(|| delegate::Call::capture(shared, &binding.caller, params.as_deref()));
        let auto = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = auto.binding_cancel.cancelled() => (),
                _ = auto.execute(request, binding, method, params, sub_permit, delegation) => (),
            }
        });
        Ok(None)
    }

    async fn execute(
        &self,
        request: Request,
        binding: Arc<Binding>,
        method: String,
        params: Option<Box<RawValue>>,
        sub_permit: Option<OwnedSemaphorePermit>,
        delegation: Option<Result<delegate::Call, Fault>>,
    ) {
        let id = &request.id;
        let error = |error: RpcError| {
            encode(&RpcFailure {
                jsonrpc: JsonRpcVersion::V2,
                id: Some(id),
                error,
            })
            .expect("bounded automation error")
        };
        let outcome = match (binding.host.upgrade(), delegation) {
            (None, _) => AutomationRpcOutcome::Response(error(RpcError::business(fault(
                "automation host unavailable",
            )))),
            (Some(host), Some(delegation)) => {
                let result = match delegation {
                    Ok(call) => call.execute(&host, &binding.caller).await,
                    Err(fault) => Ok(delegate::rejected(fault)),
                };
                let bytes = match result {
                    Ok(result) => encode(&minicore_host_protocol::RpcResponse::success(
                        minicore_host_protocol::RpcId::String(id.clone()),
                        result,
                    ))
                    .unwrap_or_else(|_| {
                        error(protocol_error(-32603, "Invalid automation response"))
                    }),
                    Err(fault) => error(RpcError::business(delegate::diagnostic(fault))),
                };
                AutomationRpcOutcome::Response(bytes)
            }
            (Some(host), None) => {
                match params.map_or_else(|| Ok(json!({})), |raw| serde_json::from_str(raw.get())) {
                    Err(_) => AutomationRpcOutcome::Response(error(protocol_error(
                        -32602,
                        "Invalid method parameters",
                    ))),
                    Ok(params) => {
                        binding
                            .dispatcher
                            .dispatch(
                                host,
                                binding.caller.clone(),
                                id.clone(),
                                method,
                                params,
                                MAX_AUTOMATION_OUTBOUND_BYTES,
                            )
                            .await
                    }
                }
            }
        };
        let (mut bytes, mut stream) = match outcome {
            AutomationRpcOutcome::Response(bytes) => (bytes, None),
            AutomationRpcOutcome::Subscribed {
                response,
                subscription,
            } => (response, Some(subscription)),
        };
        if bytes.len() > MAX_AUTOMATION_OUTBOUND_BYTES || (stream.is_some() && sub_permit.is_none())
        {
            stream = None;
            bytes = error(protocol_error(-32603, "Invalid automation response"));
        }
        let Some(subscription) = stream else {
            drop(sub_permit);
            // A queued reply still owns its ID and slot. Dropping the callback
            // without calling it (shutdown, revocation or failed write) also releases both.
            let _ = self
                .replies
                .send(Frame {
                    bytes,
                    on_written: Some(Box::new(move || drop(request))),
                })
                .await;
            return;
        };
        // Control has higher writer priority than replies. Wait for a physical
        // write acknowledgement before even looking for a baseline resync.
        let (tx, written) = oneshot::channel();
        let on_written = Box::new(move || {
            drop(request);
            let _ = tx.send(());
        });
        if self
            .replies
            .send(Frame {
                bytes,
                on_written: Some(on_written),
            })
            .await
            .is_err()
        {
            return;
        }
        if written.await.is_ok() {
            self.forward(subscription).await;
        }
        drop(sub_permit);
    }

    async fn event_available(&self) {
        while self.events.lock().unwrap().is_empty() {
            self.available.notified().await;
        }
    }

    fn try_event(
        &self,
        id: SubscriptionId,
        bytes: Vec<u8>,
        running: Option<EncodedRunning>,
    ) -> Result<(), Fault> {
        let mut events = self.events.lock().unwrap();
        if self.binding_cancel.is_cancelled() {
            return Err(Fault::new(
                FaultKind::HostObservationResyncRequired,
                "automation binding no longer active",
            ));
        }
        let replaced = pending::superseded(
            running.as_ref().map(EncodedRunning::borrowed),
            events.iter().map(|e| {
                // A different subscription is an ordering fence, not a match.
                e.running
                    .as_ref()
                    .filter(|_| e.id == id)
                    .map(EncodedRunning::borrowed)
            }),
        );
        if let Some(index) = replaced {
            events.remove(index);
        }
        if events.len() >= MAX_AUTOMATION_OUTBOUND_EVENTS {
            return Err(Fault::new(
                FaultKind::HostObservationResyncRequired,
                format!(
                    "automation outbound event count limit exceeded (queued events={})",
                    events.len()
                ),
            ));
        }
        events.push_back(PendingEvent { id, bytes, running });
        drop(events);
        self.available.notify_one();
        Ok(())
    }

    async fn forward(&self, mut subscription: EventSubscription) {
        let note = loop {
            match subscription.recv().await {
                Ok(Some(ObservationNotification::Event(push))) => {
                    let delivered = notification("events.push", &push)
                        .map_err(|_| Fault::new(
                            FaultKind::HostObservationResyncRequired,
                            "automation outbound event cannot be encoded within its frame limit",
                        ))
                        .and_then(|bytes| {
                            let running = pending::running(&push.event).map(|stamp| stamp.owned());
                            self.try_event(push.subscription_id, bytes, running)
                        });
                    if let Err(fault) = delivered {
                        subscription.end_after_delivery_failure(fault);
                    }
                }
                Ok(Some(ObservationNotification::ResyncRequired(note))) => break note,
                Ok(None) | Err(_) => return,
            }
        };
        self.resync(note).await;
    }

    async fn resync(&self, mut note: ResyncRequired) {
        let bytes = notification("events.resync_required", &note).unwrap_or_else(|_| {
            note.fault = Fault::new(
                FaultKind::HostObservationResyncRequired,
                "automation resync required",
            );
            notification("events.resync_required", &note).expect("bounded resync notice")
        });
        let frame = Frame {
            bytes,
            on_written: None,
        };
        let _ = self.control.send((Some(note.subscription_id), frame)).await;
    }
}

fn protocol_error(code: i64, message: &str) -> RpcError {
    RpcError {
        code,
        message: message.into(),
        data: None,
    }
}

fn notification(method: &str, params: impl Serialize) -> Result<Vec<u8>, Failure> {
    super::io::encode_limit(
        &RpcNotification {
            jsonrpc: JsonRpcVersion::V2,
            method,
            params,
        },
        MAX_AUTOMATION_OUTBOUND_BYTES,
    )
}
