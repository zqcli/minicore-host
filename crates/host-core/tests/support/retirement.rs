//! Shared gated Runtime fixture for retirement and shutdown tests.
use futures_util::{StreamExt, stream};
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{
        Model, ModelCallContext, ModelDescriptor, ModelEvent, ModelFinishReason, ModelRequest,
        ModelStartFuture, ModelStream, ReasoningPreference,
    },
    prompt::DefaultPromptProvider,
    tools::ToolSet,
};
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

struct ModelFixture {
    descriptor: ModelDescriptor,
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
    calls: Arc<AtomicUsize>,
    partial: bool,
}
impl Model for ModelFixture {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }
    fn start<'a>(&'a self, _: ModelRequest, _: ModelCallContext) -> ModelStartFuture<'a> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let partial = self.partial;
        let entered = self.entered.clone();
        if !partial {
            entered.add_permits(1);
        }
        let release = self.release.clone();
        Box::pin(async move {
            let tail = stream::once(async move {
                if partial {
                    entered.add_permits(1);
                }
                release.acquire_owned().await.unwrap().forget();
                stream::iter([
                    Ok(ModelEvent::text_delta("actual audited result")),
                    Ok(ModelEvent::Finish {
                        reason: ModelFinishReason::Stop,
                    }),
                ])
            })
            .flatten();
            let initial = if partial {
                vec![Ok(ModelEvent::text_delta("real partial before force"))]
            } else {
                Vec::new()
            };
            Ok(Box::pin(stream::iter(initial).chain(tail)) as ModelStream)
        })
    }
}
struct Resources {
    model: Arc<ModelFixture>,
}
impl ResourceResolver for Resources {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        config
            .validate()
            .map_err(|e| Fault::new(FaultKind::SessionConfigInvalid, e.to_string()))
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            Ok(BoundResources {
                replay_origin: None,
                execution: ExecutionConfig::new(
                    self.model.clone(),
                    ReasoningPreference::Auto,
                    ToolSet::default(),
                    None,
                    Arc::new(DefaultPromptProvider::new(None)),
                )
                .unwrap(),
                options: ExecutionOptions::default(),
            })
        })
    }
}
pub fn resources() -> (
    Arc<dyn ResourceResolver>,
    Arc<Semaphore>,
    Arc<Semaphore>,
    Arc<AtomicUsize>,
) {
    resources_with_partial(false)
}
pub fn resources_with_partial(
    partial: bool,
) -> (
    Arc<dyn ResourceResolver>,
    Arc<Semaphore>,
    Arc<Semaphore>,
    Arc<AtomicUsize>,
) {
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let model = Arc::new(ModelFixture {
        descriptor: ModelDescriptor::new(
            "audit/model".parse().unwrap(),
            128_000,
            BTreeSet::from([ReasoningPreference::Auto]),
            true,
        )
        .unwrap(),
        entered: entered.clone(),
        release: release.clone(),
        calls: calls.clone(),
        partial,
    });
    (Arc::new(Resources { model }), entered, release, calls)
}
pub fn settings() -> HostSettings {
    HostSettings {
        name: "independent shutdown audit".into(),
    }
}
pub fn request(mode: StorageMode) -> AgentCreate {
    let mut config = AgentConfig::default();
    config.session_defaults.model = "audit/model".parse().unwrap();
    AgentCreate {
        operation_id: OperationId::new().unwrap(),
        name: "audit Agent".into(),
        mode,
        config,
        initial_message: None,
    }
}
pub fn input(text: &str) -> MessageInput {
    MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::FollowUp,
        text: text.into(),
        in_reply_to: None,
    }
}
pub async fn until<T>(mut f: impl FnMut() -> Option<T>) -> T {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(value) = f() {
                return value;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("deterministic acceptance condition did not settle")
}
pub async fn create(host: &Arc<Host>, caller: &CallerContext, mode: StorageMode) -> SessionRef {
    let result = host
        .create_agent_async(caller, request(mode))
        .await
        .unwrap();
    assert!(result.result.steps.agent.succeeded());
    assert!(result.result.steps.session.succeeded());
    SessionRef {
        agent_id: result.agent_id.unwrap(),
        session_id: result.session_id.unwrap(),
    }
}
