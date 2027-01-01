//! Real production Turns, with a held actual mutation guard as the test gate.
#[path = "../../tests/resources_support/http_server.rs"]
mod http_server;
use super::*;
use crate::workspace::{ChangeScope, ChangesListRequest, EditOutcome, FileSnapshot};
use crate::*;
use minicore_host_protocol::*;
use minicore_host_provider::SecretApiKey;
use serde_json::{Value, json};
use tokio::sync::{Semaphore, mpsc};

mod support {
    use super::*;

    pub(super) struct Server {
        pub(super) endpoint: String,
        requests: mpsc::UnboundedReceiver<Value>,
        task: tokio::task::JoinHandle<()>,
    }
    impl Server {
        pub(super) async fn start(replies: Vec<(String, Option<Arc<Semaphore>>)>) -> Self {
            let (endpoint, requests, task) = http_server::start(replies).await;
            Self {
                endpoint,
                requests,
                task,
            }
        }
        pub(super) async fn request(&mut self) -> Value {
            tokio::time::timeout(Duration::from_secs(10), self.requests.recv())
                .await
                .expect("HTTP fixture request")
                .expect("HTTP fixture still running")
        }
    }
    impl Drop for Server {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    pub(super) fn answer(text: &str) -> String {
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":null}]}),
            json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]})
        )
    }
    pub(super) fn tool_answer(id: &str, name: &str, arguments: Value) -> String {
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":id,"type":"function","function":{"name":name,"arguments":arguments.to_string()}}]},"finish_reason":null}]}),
            json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]})
        )
    }
    pub(super) fn selection(names: &[&str]) -> Vec<ToolBinding> {
        names
            .iter()
            .map(|name| ToolBinding {
                name: (*name).into(),
            })
            .collect()
    }
    pub(super) fn config(endpoint: &str) -> HostConfig {
        HostConfig {
            workspace_roots: Vec::new(),
            inline_secrets: Default::default(),
            name: "Production local tools fixture".into(),
            prompts: crate::HostPrompts {
                host: "FRAMEWORK A".into(),
                ..Default::default()
            },
            default_model: None,
            providers: [(
                "fixture".into(),
                ProviderSettings {
                    baseurl: endpoint
                        .strip_suffix("/chat/completions")
                        .or_else(|| endpoint.strip_suffix("/responses"))
                        .unwrap_or(endpoint)
                        .to_owned(),
                    api: crate::ProviderApi::ChatCompletions,
                    api_key_env: "TASK042_MODEL_KEY".into(),
                    stream: None,
                    request_timeout_ms: None,
                    network: None,
                    headers: Vec::new(),
                },
            )]
            .into(),
            models: vec![ModelSettings {
                model: "custom/provider/chat".parse().unwrap(),
                provider: "fixture".into(),
                provider_model: "provider-A".into(),
                stream: None,
                context_window: 128_000,
                supported_reasoning: vec![ReasoningPreference::Auto],
                default_reasoning: None,
                supports_tools: true,
                web_search: None,
            }],
            tools: selection(&["read", "write", "edit", "bash"]),
            logging: LogSettings::default(),
            ..HostConfig::default()
        }
    }
    pub(super) async fn prepare(
        builder: &HostResourceBuilder,
        config: HostConfig,
    ) -> PreparedHostConfiguration {
        let credentials = HostCredentials {
            provider_keys: config
                .providers
                .keys()
                .map(|name| {
                    (
                        name.clone(),
                        SecretApiKey::new("explicit-fixture-secret").unwrap(),
                    )
                })
                .collect(),
            remote_access_key: None,
        };
        builder
            .prepare_with_credentials(config, credentials)
            .await
            .unwrap()
    }
    pub(super) async fn create(
        host: &Arc<Host>,
        caller: &CallerContext,
        tools: Vec<ToolBinding>,
        workspace: Option<WorkspaceRef>,
    ) -> SessionRef {
        create_mode(
            host,
            caller,
            tools,
            workspace,
            StorageMode::Memory,
            AgentSource::Native,
        )
        .await
    }
    pub(super) async fn create_mode(
        host: &Arc<Host>,
        caller: &CallerContext,
        tools: Vec<ToolBinding>,
        workspace: Option<WorkspaceRef>,
        mode: StorageMode,
        source: AgentSource,
    ) -> SessionRef {
        let mut config = AgentConfig {
            source,
            ..Default::default()
        };
        config.session_defaults.model = "custom/provider/chat".parse().unwrap();
        config.session_defaults.tools = tools;
        config.session_defaults.workspace = workspace;
        config.session_defaults.execution.compaction.enabled = false;
        config.session_defaults.execution.approval = ApprovalMode::Auto;
        config.role.instructions = "ROLE A".into();
        let receipt = host
            .create_agent_async(
                caller,
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: "Production tools".into(),
                    mode,
                    config,
                    initial_message: None,
                },
            )
            .await
            .unwrap();
        SessionRef {
            agent_id: receipt.agent_id.unwrap(),
            session_id: receipt.session_id.unwrap(),
        }
    }
    pub(super) fn workspace(path: &std::path::Path) -> Option<WorkspaceRef> {
        Some(WorkspaceRef {
            path: path.to_str().unwrap().into(),
        })
    }
    pub(super) fn send(host: &Host, caller: &CallerContext, target: &SessionRef, text: &str) {
        host.send(
            caller,
            SendMessage::new(
                MessageInput {
                    message_id: MessageId::new().unwrap(),
                    mode: MessageMode::FollowUp,
                    text: text.into(),
                    in_reply_to: None,
                },
                target.clone(),
            ),
        )
        .unwrap();
    }
    pub(super) async fn completed(
        host: &Host,
        caller: &CallerContext,
        target: &SessionRef,
        after: Option<&TurnId>,
    ) -> TurnId {
        let mut states = host.session_states(caller, &target.into()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let snapshot = states.snapshot().unwrap();
                if snapshot.data.status == SessionStatus::Idle
                    && snapshot.data.active_turn_id.is_none()
                    && let Some(last) = snapshot.data.last_result
                    && after != Some(&last.turn_id)
                {
                    assert_eq!(snapshot.data.last_outcome, Some(TurnOutcome::Completed));
                    return last.turn_id;
                }
                states.changed().await.unwrap();
            }
        })
        .await
        .expect("actual Turn completion")
    }
}
use support::*;

fn delegate(host: &Host, caller: &CallerContext, target: &SessionRef) -> MessageId {
    host.session_delegate(
        caller,
        SessionDelegateRequest {
            target: target.into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            text: "delegated request".into(),
            message_id: None,
            model: None,
            reasoning: None,
            allow_delegation: None,
        },
    )
    .unwrap()
    .result
    .task_message_id
}

fn assert_static_context(prompt: &str, target: &SessionRef) {
    assert!(prompt.contains("<subagent_protocol>"), "{prompt}");
    assert!(!prompt.contains("<delegations>"), "{prompt}");
    let context = prompt
        .split_once("<session_context>\n")
        .unwrap()
        .1
        .split_once("\n</session_context>")
        .unwrap()
        .0;
    let payload: Value = serde_json::from_str(context).unwrap();
    assert_eq!(payload.as_object().unwrap().len(), 5, "{payload}");
    assert!(payload["host_id"].is_string());
    assert_eq!(payload["agent_id"], json!(target.agent_id));
    assert_eq!(payload["session_id"], json!(target.session_id));
    assert_eq!(payload["available_models"], json!(["custom/provider/chat"]));
    assert!(payload["available_agents"].is_array());
}

#[tokio::test]
async fn delegated_and_independent_turns_share_the_pinned_native_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Semaphore::new(0));
    let mut server = Server::start(vec![
        (answer("delegated"), Some(gate.clone())),
        (answer("independent"), None),
    ])
    .await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut cfg = config(&server.endpoint);
    cfg.tools = selection(&["agent"]);
    let host = Host::open_configured(dir.path(), cfg, |cfg| async {
        Ok(prepare(&builder, cfg).await)
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create_mode(
        &host,
        &caller,
        selection(&["agent"]),
        None,
        StorageMode::Persistent,
        AgentSource::Native,
    )
    .await;
    let task_id = delegate(&host, &caller, &target);
    let prefix = |body: Value| {
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .take_while(|message| message["role"] == "system")
            .map(|message| message["content"].as_str().unwrap())
            .collect::<Vec<_>>()
            .join("\n\n")
    };
    let first = prefix(server.request().await);
    assert_static_context(&first, &target);
    assert!(!first.contains(task_id.as_str()));
    let sub = observe(&host, &caller, &target);
    assert!(
        sub.result()
            .initial_states
            .iter()
            .any(|event| matches!(event,
                StateEvent::Delegation(snapshot) if snapshot.task_message_id == task_id
                    && matches!(snapshot.execution, DelegationExecutionStatus::Running { .. })
            ))
    );
    gate.add_permits(1);
    let delegated = completed(&host, &caller, &target, None).await;

    // A catalog change would be visible if the prefix were rebuilt between Turns.
    let new_agent = create(&host, &caller, selection(&["agent"]), None).await;
    send(&host, &caller, &target, "independent request");
    let second = prefix(server.request().await);
    assert!(!second.contains(new_agent.agent_id.as_str()));
    assert_eq!(second, first);
    completed(&host, &caller, &target, Some(&delegated)).await;
}

#[tokio::test]
async fn delegated_and_independent_turns_share_the_pinned_external_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("prompt");
    let script = r#"
import json, sys
def write(**frame):
    print(json.dumps(dict(jsonrpc='2.0', **frame)), flush=True)
def call(token, method, **fields):
    write(id=method, method=method, params=dict(callback_token=token, **fields))
    reply = json.loads(sys.stdin.readline())
    assert reply['id'] == method and 'result' in reply, reply
    return reply['result']
for line in sys.stdin:
    frame = json.loads(line)
    method = frame['method']
    if method == 'ext.shutdown': break
    if method == 'driver.session.close': continue
    if method == 'ext.initialize':
        result = dict(
            ext_protocol_version=4,
            driver=dict(
                resume_capability='durable',
                strict_recovery=True,
                resume_domain='fixture',
                system_prompt_append=True,
            ),
        )
    elif method == 'driver.config.inspect':
        p = frame['params']
        result = (
            dict(normalized_config=p.get('external_agent'))
            if p['mode'] == 'validate'
            else dict(recovery_scope='fixture')
        )
    else:
        assert method == 'driver.turn.start'
        p = frame['params']
        token = p['callback_token']
        remote = 'remote-' + p['session_id']
        if p['resume_remote_session_id'] is None:
            call(token, 'turn.remote_creation', action='begin')
            call(token, 'turn.remote_creation', action='bind', remote_session_id=remote)
        else:
            assert p['resume_remote_session_id'] == remote
        call(token, 'turn.dispatched')
        with open(sys.argv[1], 'a') as f: print(json.dumps(p['system_prompt_append']), file=f)
        call(token, 'turn.delta', channel='text', delta='ok')
        call(token, 'turn.wave_finish')
        assert call(token, 'turn.try_complete')['completed']
        result = dict(delivery='delivered', continuity_confirmed=True, remote_session_id=remote)
    write(id=frame['id'], result=result)
"#;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut cfg = config("");
    let driver: ExternalAgentId = "mock".parse().unwrap();
    let provider = cfg.providers.get_mut("fixture").unwrap();
    provider.api = ProviderApi::External(driver.clone());
    provider.api_key_env.clear();
    cfg.tools = selection(&["agent"]);
    cfg.extensions = serde_json::from_value(json!({"mock":{"backend":{
        "kind":"process", "grants":{"driver":true}, "required":{"driver":true},
        "process":{"command":"python3", "args":["-u","-c",script,output]}
    }}}))
    .unwrap();
    let host = Host::open_configured(dir.path(), cfg, |cfg| async { builder.prepare(cfg).await })
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let source = AgentSource::External(driver);
    let target = create_mode(
        &host,
        &caller,
        selection(&["agent"]),
        None,
        StorageMode::Persistent,
        source.clone(),
    )
    .await;
    let task_id = delegate(&host, &caller, &target);
    let delegated = completed(&host, &caller, &target, None).await;
    let new_agent = create_mode(
        &host,
        &caller,
        selection(&["agent"]),
        None,
        StorageMode::Memory,
        source,
    )
    .await;
    send(&host, &caller, &target, "independent request");
    completed(&host, &caller, &target, Some(&delegated)).await;
    let prompts: Vec<String> = std::fs::read_to_string(&output)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(prompts.len(), 2);
    assert_static_context(&prompts[0], &target);
    assert!(!prompts[0].contains(task_id.as_str()));
    assert!(!prompts[1].contains(new_agent.agent_id.as_str()));
    assert_eq!(prompts[0], prompts[1]);
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Graceful,
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while host.info(&caller).unwrap().lifecycle != HostLifecycle::Stopped {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

async fn running(subscription: &mut EventSubscription, call: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(ObservationNotification::Event(push)) = subscription.recv().await.unwrap()
                && let ObservationEvent::State(StateEvent::Toolcall { source, data }) = push.event
                && source.tool_call_id.as_str() == call
                && data.state == ToolCallState::Running
            {
                return;
            }
        }
    })
    .await
    .expect("actual Runtime tool start");
}
fn observe(host: &Host, caller: &CallerContext, target: &SessionRef) -> EventSubscription {
    host.events_subscribe(
        caller,
        SubscribeRequest {
            push_kinds: None,
            scope: SubscriptionScope::Session {
                session_id: target.session_id.clone(),
            },
            categories: [EventCategory::State].into_iter().collect(),
        },
    )
    .unwrap()
}

#[tokio::test]
async fn old_and_new_publications_share_workspace_mutations_across_real_sessions() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("shared.txt"), b"alpha\nbeta\n").unwrap();
    let gate_a = Arc::new(Semaphore::new(0));
    let gate_b = Arc::new(Semaphore::new(0));
    let mut a = Server::start(vec![
        (
            tool_answer(
                "same-id",
                "edit",
                json!({"path":"shared.txt", "old_text":"alpha", "new_text":"ALPHA"}),
            ),
            Some(gate_a.clone()),
        ),
        (answer("old publication finished"), None),
    ])
    .await;
    let mut b = Server::start(vec![
        (
            tool_answer(
                "same-id",
                "edit",
                json!({"path":"shared.txt", "old_text":"beta", "new_text":"BETA"}),
            ),
            Some(gate_b.clone()),
        ),
        (answer("new publication finished"), None),
    ])
    .await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let root = workspace(directory.path()).unwrap();
    let shared = builder.workspaces.bind(&root).await.unwrap();
    let mutation = shared.begin_mutation().await;
    let host = Host::memory_configured(prepare(&builder, config(&a.endpoint)).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let first = create(&host, &caller, selection(&["edit"]), Some(root)).await;
    let mut first_events = observe(&host, &caller, &first);
    send(&host, &caller, &first, "first edit");
    assert_eq!(a.request().await["model"], "provider-A");
    // An active Turn really holds the cached object, rather than a freshly
    // bound Workspace with an unrelated mutation mutex.
    assert_eq!(Arc::strong_count(&shared), 2);

    let clone = builder.clone();
    let mut next = config(&b.endpoint);
    next.models[0].provider_model = "provider-B".into();
    assert_eq!(
        host.reload_configuration(&caller, 0, prepare(&clone, next).await)
            .await
            .unwrap(),
        HostReloadResult::Applied {
            config_revision: 1,
            agents: Vec::new()
        }
    );
    let second = create(
        &host,
        &caller,
        selection(&["edit"]),
        Some(WorkspaceRef {
            path: format!("{}/.", directory.path().display()),
        }),
    )
    .await;
    let mut second_events = observe(&host, &caller, &second);
    send(&host, &caller, &second, "second edit");
    assert_eq!(b.request().await["model"], "provider-B");
    assert_eq!(
        Arc::strong_count(&shared),
        3,
        "both real production Turns retain one binding across reload"
    );
    gate_a.add_permits(1);
    gate_b.add_permits(1);
    tokio::join!(
        running(&mut first_events, "same-id"),
        running(&mut second_events, "same-id")
    );
    assert_eq!(
        std::fs::read(directory.path().join("shared.txt")).unwrap(),
        b"alpha\nbeta\n"
    );
    drop(mutation);
    let (old_request, new_request) = tokio::join!(a.request(), b.request());
    assert_eq!(old_request["model"], "provider-A");
    assert_eq!(new_request["model"], "provider-B");
    tokio::join!(
        completed(&host, &caller, &first, None),
        completed(&host, &caller, &second, None)
    );
    assert_eq!(
        std::fs::read(directory.path().join("shared.txt")).unwrap(),
        b"ALPHA\nBETA\n"
    );
    let records: Vec<_> = [&first, &second]
        .iter()
        .map(|target| {
            let session_target = SessionTarget::from(*target);
            let changes = host
                .session_changes(
                    &caller,
                    &session_target,
                    ChangesListRequest {
                        scope: ChangeScope::Session,
                        cursor: None,
                        limit: 10,
                    },
                )
                .unwrap();
            assert_eq!(changes.records.len(), 1);
            host.session_change_record(&caller, &session_target, &changes.records[0].change_ref)
                .unwrap()
        })
        .collect();
    assert!(
        records
            .iter()
            .all(|record| record.outcome == EditOutcome::Applied)
    );
    let original = FileSnapshot::Content(b"alpha\nbeta\n".to_vec());
    let (before, after) = if records[0].before == original {
        (&records[0], &records[1])
    } else {
        (&records[1], &records[0])
    };
    assert_eq!(before.before, original);
    assert_eq!(
        before.after, after.before,
        "both changes must preserve the actual serialized observation chain"
    );
    assert_eq!(
        after.after,
        FileSnapshot::Content(b"ALPHA\nBETA\n".to_vec())
    );
    assert_ne!(before.tool_call.turn_id, after.tool_call.turn_id);
    assert_eq!(before.tool_call.tool_call_id, after.tool_call.tool_call_id);
}
