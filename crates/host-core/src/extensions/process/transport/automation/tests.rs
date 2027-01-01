use super::*;
use crate::{
    config::AutomationGrant,
    control::{AutomationPolicy, ConnectionRegistry},
    extensions::ExtensionInstanceId,
};
use minicore_host_protocol::{AgentId, HostId, HostIncarnation};
use minicore_host_runtime::framing::{FrameWriter, LineWriter};
use tokio::time::{Duration, advance};

struct SubscriptionProbe {
    registry: Arc<ConnectionRegistry>,
    host: HostId,
    agent: AgentId,
}

impl AutomationRpcDispatcher for SubscriptionProbe {
    fn dispatch(
        &self,
        _: Arc<Host>,
        caller: CallerContext,
        id: String,
        method: String,
        params: Value,
        max_frame_bytes: usize,
    ) -> AutomationRpcFuture {
        assert_eq!(params, json!({}));
        if method == "session.get" {
            let bytes = encode(&json!({"jsonrpc":"2.0","id":id,"result":{}})).unwrap();
            return Box::pin(async move { AutomationRpcOutcome::Response(bytes) });
        }
        if method == "turn.result" {
            return Box::pin(async move {
                AutomationRpcOutcome::Response(vec![0; max_frame_bytes + 1])
            });
        }
        assert_eq!(method, "events.subscribe");
        let request = serde_json::from_value(json!({
            "scope":{"kind":"agent","host_id":self.host,"agent_id":self.agent},
            "categories":["state"]
        }))
        .unwrap();
        let subscription = self
            .registry
            .observation
            .register(&caller, &self.registry, request)
            .unwrap();
        let response =
            encode(&json!({"jsonrpc":"2.0","id":id,"result":subscription.result()})).unwrap();
        subscription.end_after_delivery_failure(Fault::new(
            FaultKind::HostObservationResyncRequired,
            "baseline lost",
        ));
        Box::pin(async move {
            AutomationRpcOutcome::Subscribed {
                response,
                subscription,
            }
        })
    }
}

fn activated() -> (
    Arc<Host>,
    Arc<ConnectionRegistry>,
    Arc<Automation>,
    Outbound,
) {
    let host = Host::memory(Arc::new(crate::UnusedResources("transport probe"))).unwrap();
    let id = HostId::new().unwrap();
    let agent = AgentId::new().unwrap();
    let registry = ConnectionRegistry::new(id.clone(), HostIncarnation::new().unwrap());
    let grant: AutomationGrant = serde_json::from_value(json!({"agents":[agent]})).unwrap();
    let policy = Arc::new(AutomationPolicy::from_grant(
        "probe".parse().unwrap(),
        &grant,
    ));
    let handle = registry
        .connect_automation(policy, 1, ExtensionInstanceId(1))
        .unwrap();
    let probe = Arc::new(SubscriptionProbe {
        registry: registry.clone(),
        host: id,
        agent,
    });
    let (auto, out) = Automation::new();
    auto.activate(Arc::downgrade(&host), handle, probe, json!({}))
        .unwrap();
    (host, registry, auto, out)
}

fn value(frame: &Frame) -> Value {
    serde_json::from_slice(&frame.bytes).unwrap()
}

fn admit(auto: &Arc<Automation>, id: &str, method: &str) {
    assert!(
        auto.admit(RpcId::String(id.into()), method.into(), None, 80, None)
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn ready_and_subscription_require_write_completion_before_delivery() {
    let (_host, _registry, auto, mut out) = activated();
    let ready = out.recv(&auto).await.unwrap();
    assert_eq!(value(&ready)["method"], "ext.host_ready");
    let call = || admit(&auto, "probe", "turn.result");
    call();
    assert_eq!(
        value(&out.recv(&auto).await.unwrap())["error"]["data"]["code"],
        1301
    );
    ready.on_written.unwrap()();
    call();
    call();
    assert_eq!(
        serde_json::from_slice::<Value>(&out.errors.try_recv().unwrap()).unwrap()["error"]["code"],
        -32600
    );
    assert_eq!(
        value(&out.recv(&auto).await.unwrap())["error"]["code"],
        -32603
    );

    admit(&auto, "sub", "events.subscribe");
    let reply = out.recv(&auto).await.unwrap();
    let id: SubscriptionId =
        serde_json::from_value(value(&reply)["result"]["subscription_id"].clone()).unwrap();
    assert!(out.control.is_empty());
    assert!(auto.in_flight_ids.lock().unwrap().contains("sub"));
    reply.on_written.unwrap()();
    assert!(!auto.in_flight_ids.lock().unwrap().contains("sub"));
    // Simulate frames queued before a terminal notice. Purge only this stream.
    let other = SubscriptionId::new().unwrap();
    assert!(auto.try_event(id.clone(), vec![1], None).is_ok());
    assert!(auto.try_event(other, vec![2], None).is_ok());
    let permit = auto
        .sub_slots
        .acquire_many(MAX_AUTOMATION_SUBSCRIPTIONS as u32)
        .await
        .unwrap();
    let terminal = value(&out.recv(&auto).await.unwrap());
    assert_eq!(terminal["method"], "events.resync_required");
    assert_eq!(terminal["params"]["subscription_id"], json!(id));
    assert_eq!(out.recv(&auto).await.unwrap().bytes, [2]);
    drop(permit);
    auto.deactivate();
}

#[tokio::test]
async fn outbound_event_limit_reports_its_own_capacity_reason() {
    let (_host, _registry, auto, _out) = activated();
    let id = SubscriptionId::new().unwrap();
    for _ in 0..MAX_AUTOMATION_OUTBOUND_EVENTS {
        auto.try_event(id.clone(), vec![1], None).unwrap();
    }
    let fault = auto.try_event(id, vec![2], None).unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::HostObservationResyncRequired));
    assert_eq!(
        fault.message(),
        format!(
            "automation outbound event count limit exceeded (queued events={MAX_AUTOMATION_OUTBOUND_EVENTS})"
        )
    );
}

#[tokio::test]
async fn revocation_before_ready_write_keeps_the_gate_closed() {
    let (_host, registry, auto, mut out) = activated();
    let ready = out.recv(&auto).await.unwrap();
    registry.revoke_all_automation();
    ready.on_written.unwrap()();
    admit(&auto, "probe", "turn.result");
    auto.binding_cancel.cancelled().await;
    assert!(auto.binding.lock().unwrap().is_none());
    assert_eq!(
        value(&out.recv(&auto).await.unwrap())["error"]["data"]["code"],
        1301
    );
}

#[tokio::test]
async fn rejection_burst_drains_alongside_a_forward_request() {
    use crate::{config::ProcessLogMode, extensions::process::tests::transport};
    let transport = transport(ProcessLogMode::None).await;
    let params = json!({});
    let (burst, forward) = tokio::join!(biased;
        transport.short_request::<_, Value>("reverse_burst", &params, None),
        transport.short_request::<_, Value>("forward_probe", &params, None),
    );
    assert_eq!(burst.unwrap(), json!({"rejected":24}));
    assert_eq!(forward.unwrap(), json!({"ok":true}));
    let probe: Value = transport
        .short_request("logs", &params, None)
        .await
        .unwrap();
    assert_eq!(probe, json!({"ok":true}));
    transport.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn stalled_stdin_bounds_the_overflow_rejection_wait() {
    let (auto, mut out) = Automation::new();
    admit(&auto, "first", "turn.result");
    let (pipe, _unread) = tokio::io::duplex(1);
    let mut stdin = LineWriter::bounded(pipe, MAX_AUTOMATION_OUTBOUND_BYTES);
    let write = stdin.write(out.recv(&auto).await.unwrap().bytes);
    tokio::pin!(write);
    assert!(futures_util::poll!(&mut write).is_pending());
    for _ in 0..MAX_AUTOMATION_PRE_ADMISSION_ERRORS {
        admit(&auto, "burst", "turn.result");
    }
    let overflow = auto
        .admit(
            RpcId::String("last".into()),
            "turn.result".into(),
            None,
            80,
            None,
        )
        .unwrap()
        .unwrap();
    let wait = auto.send_rejection(overflow);
    tokio::pin!(wait);
    assert!(futures_util::poll!(&mut wait).is_pending());
    let tick = Duration::from_millis(1);
    advance(AUTOMATION_WRITE_TIMEOUT - tick).await;
    assert!(futures_util::poll!(&mut wait).is_pending());
    assert_eq!(out.errors.len(), MAX_AUTOMATION_PRE_ADMISSION_ERRORS);
    advance(tick).await;
    assert!(matches!(wait.await, Err(Failure::Timeout)));
}

#[tokio::test]
async fn queued_replies_reserve_ids_and_slots_until_written_or_discarded() {
    let (_host, _registry, auto, mut out) = activated();
    out.recv(&auto).await.unwrap().on_written.unwrap()();
    for i in 0..MAX_AUTOMATION_IN_FLIGHT_REQUESTS {
        admit(&auto, &i.to_string(), "session.get");
    }
    // Take the first frame but hold its completion callback while stdin stalls.
    let first = out.recv(&auto).await.unwrap();
    let id = value(&first)["id"].as_str().unwrap().to_owned();
    let (pipe, mut peer) = tokio::io::duplex(1);
    let mut stdin = LineWriter::bounded(pipe, MAX_AUTOMATION_OUTBOUND_BYTES);
    let mut received = vec![0; first.bytes.len() + 1];
    let write = stdin.write(first.bytes);
    tokio::pin!(write);
    assert!(futures_util::poll!(&mut write).is_pending());
    admit(&auto, &id, "session.get");
    admit(&auto, "ninth", "session.get");
    let mut error = || serde_json::from_slice::<Value>(&out.errors.try_recv().unwrap()).unwrap();
    assert_eq!(error()["error"]["code"], -32600);
    assert_eq!(error()["error"]["data"]["code"], 1301);
    assert_eq!(auto.request_slots.available_permits(), 0);
    use tokio::io::AsyncReadExt;
    tokio::try_join!(
        async { write.await.map_err(std::io::Error::from) },
        peer.read_exact(&mut received)
    )
    .unwrap();
    first.on_written.unwrap()();
    assert_eq!(auto.request_slots.available_permits(), 1);
    admit(&auto, &id, "session.get");
    for _ in 0..MAX_AUTOMATION_IN_FLIGHT_REQUESTS {
        let frame = out.recv(&auto).await.unwrap();
        assert_eq!(value(&frame)["result"], json!({}));
        drop(frame);
    }
    assert_eq!(
        auto.request_slots.available_permits(),
        MAX_AUTOMATION_IN_FLIGHT_REQUESTS
    );
    assert!(auto.in_flight_ids.lock().unwrap().is_empty());
    auto.deactivate();
}

#[tokio::test]
async fn delegation_cannot_be_requested_by_an_autonomous_automation() {
    let (_host, _registry, auto, mut out) = activated();
    out.recv(&auto).await.unwrap().on_written.unwrap()();
    admit(&auto, "delegate", "turn.delegate");
    let response = out.recv(&auto).await.unwrap();
    let value = value(&response);
    assert_eq!(value["result"]["status"], "rejected");
    assert_eq!(value["result"]["fault"]["code"], 1004);
    assert!(value["result"].get("snapshot").is_none());
    assert!(value["result"]["fault"]["diagnostic_id"].is_string());
}

#[tokio::test]
async fn queued_outbound_replaces_only_matching_ordinary_snapshots_before_write() {
    use minicore_host_protocol::{SessionId, SessionIdentity};
    let (_host, registry, auto, mut out) = activated();
    let ready = out.recv(&auto).await.unwrap();
    ready.on_written.unwrap()();
    let (one, two) = (
        SubscriptionId::new().unwrap(),
        SubscriptionId::new().unwrap(),
    );
    let source = SessionIdentity {
        host_id: HostId::new().unwrap(),
        host_incarnation: HostIncarnation::new().unwrap(),
        agent_id: AgentId::new().unwrap(),
        session_id: SessionId::new().unwrap(),
    };
    let mut a = pending::test_running(source.clone());
    let b = pending::test_running(SessionIdentity {
        session_id: SessionId::new().unwrap(),
        ..source.clone()
    });
    let enqueue = |id: &SubscriptionId, label: u8, e: &crate::ObservationEvent| {
        auto.try_event(
            id.clone(),
            vec![label],
            pending::running(e).map(|s| s.owned()),
        )
        .unwrap()
    };
    enqueue(&one, 1, &a);
    enqueue(&one, 2, &b);
    enqueue(&one, 3, &a);
    auto.try_event(one.clone(), vec![4], None).unwrap(); // irrevocable fact
    enqueue(&one, 5, &a);
    enqueue(&two, 6, &a); // same Session, separate stream
    enqueue(&one, 7, &a);
    let crate::ObservationEvent::State(crate::StateEvent::Session { data, .. }) = &mut a else {
        unreachable!()
    };
    data.binding_revision += 1;
    enqueue(&one, 8, &a);
    for expected in [2, 3, 4, 5, 6, 7, 8] {
        assert_eq!(out.recv(&auto).await.unwrap().bytes, [expected]);
    }
    assert!(auto.events.lock().unwrap().is_empty());
    // Distinct running Sessions cannot free a slot for each other.
    for _ in 0..MAX_AUTOMATION_OUTBOUND_EVENTS {
        let e = pending::test_running(SessionIdentity {
            session_id: SessionId::new().unwrap(),
            ..source.clone()
        });
        enqueue(&one, 9, &e);
    }
    assert_eq!(
        auto.try_event(one, vec![10], pending::running(&b).map(|s| s.owned()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostObservationResyncRequired)
    );
    drop(registry);
}
