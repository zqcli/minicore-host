#![allow(dead_code)]
//! Production Host/resources/Runtime with a scripted loopback HTTP server.
//! No model double or fabricated owner events are used. The test-only emission
//! observer forwards to the real diagnostics subscriber; it does not confirm
//! that the asynchronous writer has persisted a record.
use minicore_host_core::{
    Host, HostConfig, MessageBinding, ModelSettings, ProviderApi, ProviderSettings,
    TurnResultSnapshot,
};
use minicore_host_protocol::*;
use minicore_host_provider::SecretApiKey;
use minicore_host_resources::{HostCredentials, HostResourceBuilder};
use minicore_host_transport::{HostClient, SessionClient, serve_stdio};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinHandle,
};
use tracing::{
    Dispatch, Event, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
    subscriber::Interest,
};

pub const MODEL: &str = "diagnostic/chat";
pub const KEY: &str = "PRIVATE_DIAGNOSTIC_MODEL_KEY";
pub const ROLE: &str = "PRIVATE_DIAGNOSTIC_ROLE";
pub const BODY: &str = "PRIVATE_DIAGNOSTIC_INPUT";
pub const ANSWER: &str = "PRIVATE_DIAGNOSTIC_ANSWER";
pub const FRAMEWORK: &str = "PRIVATE_DIAGNOSTIC_FRAMEWORK";
pub const ERROR_BODY: &str = "PRIVATE_DIAGNOSTIC_UPSTREAM_ERROR";
pub const PROVIDER_MODEL: &str = "PRIVATE_DIAGNOSTIC_PROVIDER_MODEL";
pub const WAIT: Duration = Duration::from_secs(15);

pub struct EmittedDiagnostics {
    records: watch::Receiver<Vec<Value>>,
}

impl EmittedDiagnostics {
    // Callers bound this wait at the exact boundary they are testing. These are
    // actual EventPayloads (including their nested context), not formatted log
    // rows. Final file assertions still require Guard::shutdown == Flushed.
    pub async fn wait_for(&self, ready: impl Fn(&[Value]) -> bool) -> Vec<Value> {
        let mut records = self.records.clone();
        loop {
            {
                let snapshot = records.borrow_and_update();
                if ready(&snapshot) {
                    return snapshot.clone();
                }
            }
            records
                .changed()
                .await
                .expect("diagnostics subscriber is alive");
        }
    }
}

pub fn observe_diagnostics(inner: Dispatch) -> (Dispatch, EmittedDiagnostics) {
    let (records, receiver) = watch::channel(Vec::new());
    (
        Dispatch::new(DiagnosticEmission { inner, records }),
        EmittedDiagnostics { records: receiver },
    )
}

struct DiagnosticEmission {
    inner: Dispatch,
    records: watch::Sender<Vec<Value>>,
}

#[derive(Default)]
struct DiagnosticRecord(Option<Value>);

impl Visit for DiagnosticRecord {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "record" {
            self.0 = Some(serde_json::from_str(value).expect("typed diagnostic payload"));
        }
    }
    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}

impl Subscriber for DiagnosticEmission {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        self.inner.register_callsite(metadata)
    }
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        self.inner.enabled(metadata)
    }
    fn new_span(&self, attributes: &Attributes<'_>) -> Id {
        self.inner.new_span(attributes)
    }
    fn record(&self, span: &Id, values: &Record<'_>) {
        self.inner.record(span, values);
    }
    fn record_follows_from(&self, span: &Id, follows: &Id) {
        self.inner.record_follows_from(span, follows);
    }
    fn event(&self, event: &Event<'_>) {
        self.inner.event(event);
        if event.metadata().target() == "minicore_diagnostics" {
            let mut record = DiagnosticRecord::default();
            event.record(&mut record);
            if let Some(record) = record.0 {
                // Notify only after the real subscriber has handled this event.
                self.records.send_modify(|records| records.push(record));
            }
        }
    }
    fn enter(&self, span: &Id) {
        self.inner.enter(span);
    }
    fn exit(&self, span: &Id) {
        self.inner.exit(span);
    }
    fn clone_span(&self, span: &Id) -> Id {
        self.inner.clone_span(span)
    }
    fn try_close(&self, span: Id) -> bool {
        self.inner.try_close(span)
    }
    fn current_span(&self) -> tracing_core::span::Current {
        self.inner.current_span()
    }
}

pub fn options() -> CallOptions {
    CallOptions {
        wait_timeout_ms: Some(5_000),
    }
}
pub fn input() -> MessageInput {
    MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::FollowUp,
        text: BODY.into(),
        in_reply_to: Some(MessageId::new().unwrap()),
    }
}
pub fn create(initial: Option<MessageInput>) -> AgentCreate {
    let mut config = AgentConfig::default();
    config.role.instructions = ROLE.into();
    config.session_defaults.model = MODEL.parse().unwrap();
    config.session_defaults.execution.compaction.enabled = false;
    AgentCreate {
        operation_id: OperationId::new().unwrap(),
        name: "Diagnostics acceptance".into(),
        mode: StorageMode::Memory,
        config,
        default_session: None,
        initial_message: initial,
    }
}
pub fn target(receipt: &AgentCreateReceipt) -> SessionRef {
    SessionRef {
        agent_id: receipt.agent_id.clone().unwrap(),
        session_id: receipt.session_id.clone().unwrap(),
    }
}
pub fn configuration(endpoint: &str) -> HostConfig {
    let baseurl = endpoint
        .strip_suffix("/chat/completions")
        .unwrap_or(endpoint)
        .to_owned();
    let mut config = HostConfig {
        prompts: minicore_host_core::HostPrompts {
            host: FRAMEWORK.into(),
            ..Default::default()
        },
        ..Default::default()
    };
    config.providers.insert(
        "fixture".into(),
        ProviderSettings {
            baseurl,
            api: ProviderApi::ChatCompletions,
            api_key_env: "TASK053_EXPLICIT_FIXTURE_ONLY".into(),
            stream: None,
            request_timeout_ms: Some(5_000),
            network: None,
            headers: Vec::new(),
        },
    );
    config.models.push(ModelSettings {
        model: MODEL.parse().unwrap(),
        provider: "fixture".into(),
        provider_model: PROVIDER_MODEL.into(),
        context_window: 128_000,
        supported_reasoning: vec![ReasoningPreference::Auto],
        default_reasoning: None,
        supports_tools: true,
        web_search: None,
    });
    config
}
pub async fn prepare(config: HostConfig) -> minicore_host_core::PreparedHostConfiguration {
    HostResourceBuilder::builtins()
        .unwrap()
        .prepare_with_credentials(
            config,
            HostCredentials {
                provider_keys: [("fixture".to_owned(), SecretApiKey::new(KEY).unwrap())].into(),
                remote_access_key: None,
            },
        )
        .await
        .unwrap()
}
pub async fn host(endpoint: &str) -> Arc<Host> {
    Host::memory_configured(prepare(configuration(endpoint)).await).unwrap()
}
pub async fn persistent_host(path: &std::path::Path, endpoint: &str) -> Arc<Host> {
    Host::open_configured(path, configuration(endpoint), |config| async {
        Ok(prepare(config).await)
    })
    .await
    .unwrap()
}
pub async fn pipes(host: Arc<Host>) -> (HostClient, JoinHandle<std::io::Result<()>>) {
    let (send, input) = crate::os_pipe::pipe().await.unwrap();
    let (output, receive) = crate::os_pipe::pipe().await.unwrap();
    let server = tokio::spawn(serve_stdio(host, input, output));
    (
        HostClient::stdio(receive, send, options()).await.unwrap(),
        server,
    )
}
pub async fn bound(session: &SessionClient, message: &MessageId) -> TurnId {
    let bound = tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = session.message(message.clone(), options()).await.unwrap();
            if let MessageBinding::Bound { turn_id } = snapshot.data.binding {
                break turn_id;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    match bound {
        Ok(turn) => turn,
        Err(_) => {
            let state = session.state(options()).await.unwrap();
            panic!(
                "message {message} did not bind; scheduling={:?}, block={:?}, preparing={}, queued={}",
                state.data.scheduling,
                state.data.block_reason.as_ref().map(|_| "present"),
                state.data.preparing,
                state.data.next_turn.len()
            );
        }
    }
}
pub async fn result(session: &SessionClient, message: &MessageId) -> TurnResultSnapshot {
    let turn = bound(session, message).await;
    session.wait_turn(turn, options()).await.unwrap()
}
pub async fn stop(host: &Arc<Host>) {
    let control = host.process_control();
    control
        .shutdown(HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Graceful,
        })
        .unwrap();
    tokio::time::timeout(WAIT, async {
        let mut current = control.snapshot().unwrap();
        while current.lifecycle != HostLifecycle::Stopped {
            current = control.changed(&current).await.unwrap();
        }
    })
    .await
    .unwrap_or_else(|_| panic!("Host did not stop: {:?}", control.snapshot()));
}

pub struct Reply {
    pub status: u16,
    pub body: String,
    pub gate: Option<Arc<Semaphore>>,
}
impl Reply {
    pub fn success() -> Self {
        Self {
            status: 200,
            gate: None,
            body: format!(
                "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                json!({"choices":[{"index":0,"delta":{"content":ANSWER},"finish_reason":null}]}),
                json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]})
            ),
        }
    }
    pub fn auth_failure() -> Self {
        Self {
            status: 401,
            gate: None,
            body: json!({"error":{"code":"invalid_api_key","message":ERROR_BODY}}).to_string(),
        }
    }
    pub fn gated(gate: Arc<Semaphore>) -> Self {
        Self {
            gate: Some(gate),
            ..Self::success()
        }
    }
}
pub struct Http {
    pub endpoint: String,
    pub started: Arc<Semaphore>,
    calls: Arc<Mutex<Vec<Value>>>,
    task: JoinHandle<()>,
}
impl Http {
    pub async fn start(replies: Vec<Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let calls = Arc::new(Mutex::new(Vec::new()));
        let captured = calls.clone();
        let started = Arc::new(Semaphore::new(0));
        let accepted = started.clone();
        let task = tokio::spawn(async move {
            for reply in replies {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let boundary = loop {
                    if let Some(at) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                        break at + 4;
                    }
                    let mut chunk = [0; 4096];
                    let read = socket.read(&mut chunk).await.unwrap();
                    assert_ne!(read, 0);
                    bytes.extend_from_slice(&chunk[..read]);
                };
                let head = std::str::from_utf8(&bytes[..boundary]).unwrap();
                assert!(head.contains(&format!("Bearer {KEY}")));
                let length: usize = head
                    .lines()
                    .find_map(|line| {
                        let (key, value) = line.split_once(':')?;
                        key.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().unwrap())
                    })
                    .unwrap();
                while bytes.len() < boundary + length {
                    let mut chunk = [0; 4096];
                    let read = socket.read(&mut chunk).await.unwrap();
                    assert_ne!(read, 0);
                    bytes.extend_from_slice(&chunk[..read]);
                }
                captured
                    .lock()
                    .unwrap()
                    .push(serde_json::from_slice(&bytes[boundary..boundary + length]).unwrap());
                accepted.add_permits(1);
                if let Some(gate) = reply.gate {
                    gate.acquire().await.unwrap().forget();
                }
                let kind = if reply.status == 200 {
                    "text/event-stream"
                } else {
                    "application/json"
                };
                let head = format!(
                    "HTTP/1.1 {} Fixture\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    reply.status,
                    reply.body.len()
                );
                socket.write_all(head.as_bytes()).await.unwrap();
                socket.write_all(reply.body.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        });
        Self {
            endpoint,
            started,
            calls,
            task,
        }
    }
    pub fn count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
    /// Stop only this scripted upstream fixture after the real client cancels.
    /// No successful response or graceful provider completion is claimed.
    pub async fn abort(self) {
        self.task.abort();
        assert!(self.task.await.is_err_and(|error| error.is_cancelled()));
    }
    pub async fn finish(self) -> Vec<Value> {
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap();
        self.calls.lock().unwrap().clone()
    }
}
