#![allow(dead_code)]
//! Production Host/resources/Runtime with a scripted loopback HTTP server.
//! No model double or fabricated owner events are used. The test-only emission
//! observer forwards to the real diagnostics subscriber; it does not confirm
//! that the asynchronous writer has persisted a record.
use minicore_host::{HostClient, SessionClient, serve_stdio};
use minicore_host_core::runtime_resources::{HostCredentials, HostResourceBuilder};
use minicore_host_core::{
    HistoryItemData, Host, HostConfig, ModelSettings, ProviderApi, ProviderSettings,
    TurnResultSnapshot,
};
use minicore_host_protocol::*;
use minicore_host_provider::SecretApiKey;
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
    instrument::WithSubscriber,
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

static DIAGNOSTIC_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn ensure_scoped_dispatch_tracking() {
    static KEEPALIVE: std::sync::OnceLock<Dispatch> = std::sync::OnceLock::new();
    KEEPALIVE.get_or_init(|| Dispatch::new(tracing::subscriber::NoSubscriber::default()));
}

pub async fn lock() -> tokio::sync::MutexGuard<'static, ()> {
    let guard = DIAGNOSTIC_TEST_LOCK.lock().await;
    ensure_scoped_dispatch_tracking();
    guard
}

pub fn blocking_lock() -> tokio::sync::MutexGuard<'static, ()> {
    let guard = DIAGNOSTIC_TEST_LOCK.blocking_lock();
    ensure_scoped_dispatch_tracking();
    guard
}

/// Runs a multi-threaded Tokio runtime with the test subscriber installed as
/// the thread-local default on every worker thread and the main thread.
pub fn run_with_multi_thread_subscriber<F, Fut>(dispatch: Dispatch, f: F)
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    thread_local! {
        static WORKER_GUARD: std::cell::RefCell<Option<tracing::dispatcher::DefaultGuard>> =
            const { std::cell::RefCell::new(None) };
    }
    let worker_dispatch = dispatch.clone();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(3)
        .enable_all()
        .on_thread_start(move || {
            let guard = tracing::dispatcher::set_default(&worker_dispatch);
            WORKER_GUARD.with(|slot| *slot.borrow_mut() = Some(guard));
        })
        .on_thread_stop(|| {
            WORKER_GUARD.with(|slot| {
                slot.borrow_mut().take();
            });
        })
        .build()
        .unwrap();
    let _main_guard = tracing::dispatcher::set_default(&dispatch);
    rt.block_on(f().with_subscriber(dispatch));
    drop(_main_guard);
    rt.shutdown_timeout(Duration::from_secs(5));
}

pub struct EmittedDiagnostics {
    records: watch::Receiver<Vec<Value>>,
}

impl EmittedDiagnostics {
    // Callers bound this wait at the exact boundary they are testing, observing
    // serialized JSON records forwarded to the real diagnostics subscriber
    // without competing with the exclusive output file lock on Windows. Final
    // file assertions still require Guard::shutdown == Flushed.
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

pub fn observe_diagnostics(
    inner: Dispatch,
    _log: std::path::PathBuf,
) -> (Dispatch, EmittedDiagnostics) {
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
        if event.metadata().target() == "minicore_diagnostics" {
            let (_, captured) = minicore_host_runtime::diagnostics::capture_emitted_record(|| {
                self.inner.event(event);
            });
            if let Some(bytes) = captured
                && let Ok(record) = serde_json::from_slice::<Value>(&bytes)
            {
                self.records.send_modify(|records| records.push(record));
            }
        } else {
            self.inner.event(event);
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
        stream: None,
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
pub async fn active_turn(session: &SessionClient) -> TurnId {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(turn) = session.state(options()).await.unwrap().data.active_turn_id {
                return turn;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("turn did not become active")
}
pub async fn wait_turn(session: &SessionClient, turn: &TurnId) -> TurnResultSnapshot {
    tokio::time::timeout(WAIT, async {
        loop {
            let state = session.state(options()).await.unwrap();
            if state.data.active_turn_id.as_ref() != Some(turn)
                && let Ok(snapshot) = session.turn_result(turn.clone(), options()).await
            {
                return snapshot;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("turn did not settle")
}
pub async fn finished_count(session: &SessionClient) -> usize {
    session
        .history(
            HistoryReadRequest {
                direction: HistoryDirection::Forward,
                cursor: None,
                limit: 200,
            },
            options(),
        )
        .await
        .unwrap()
        .data
        .items
        .iter()
        .filter(|row| matches!(row.item, HistoryItemData::TurnFinished { .. }))
        .count()
}
pub async fn latest_result(session: &SessionClient, prior_finished: usize) -> TurnResultSnapshot {
    tokio::time::timeout(WAIT, async {
        loop {
            let state = session.state(options()).await.unwrap();
            let page = session
                .history(
                    HistoryReadRequest {
                        direction: HistoryDirection::Forward,
                        cursor: None,
                        limit: 200,
                    },
                    options(),
                )
                .await
                .unwrap();
            let finished: Vec<TurnId> = page
                .data
                .items
                .iter()
                .filter_map(|row| match &row.item {
                    HistoryItemData::TurnFinished { .. } => row.turn_id.clone(),
                    _ => None,
                })
                .collect();
            if finished.len() > prior_finished
                && state.data.active_turn_id.is_none()
                && let Some(turn) = finished.last()
                && let Ok(snapshot) = session.turn_result(turn.clone(), options()).await
            {
                return snapshot;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("turn result did not settle")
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
