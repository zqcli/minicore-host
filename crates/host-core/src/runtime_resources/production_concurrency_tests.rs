//! Real production Turns, with a held actual mutation guard as the test gate.
#[path = "../../tests/resources_support/http_server.rs"]
mod http_server;
use super::*;
use crate::workspace::{ChangeScope, ChangesListRequest, EditOutcome, FileSnapshot};
use crate::*;
use minicore_host_protocol::*;
use minicore_host_provider::SecretApiKey;
use serde_json::{Value, json};
use std::collections::HashSet;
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
    pub(super) async fn settled(
        host: &Host,
        caller: &CallerContext,
        target: &SessionRef,
        count: usize,
    ) -> Vec<TurnOutcome> {
        let mut states = host.session_states(caller, &target.into()).unwrap();
        let mut seen = HashSet::new();
        let mut outcomes = Vec::new();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let snapshot = states.snapshot().unwrap();
                if snapshot.data.status == SessionStatus::Idle
                    && snapshot.data.active_turn_id.is_none()
                    && let Some(last) = &snapshot.data.last_result
                    && seen.insert(last.turn_id.clone())
                    && let Some(outcome) = snapshot.data.last_outcome
                {
                    outcomes.push(outcome);
                    if outcomes.len() == count {
                        return outcomes;
                    }
                }
                states.changed().await.unwrap();
            }
        })
        .await
        .expect("actual Turn completion")
    }
}
use support::*;

#[tokio::test]
async fn peer_work_preserves_scope_and_detach_clears_delegation_prompts() {
    use crate::runtime_resources::prompt::PrefixConfigKey;
    use minicore_host_runtime::model::ModelMessage;
    let dir = tempfile::tempdir().unwrap();
    let mut server = Server::start(vec![(answer("independent"), None)]).await;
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
    let root = create(&host, &caller, selection(&["agent"]), None).await;
    let child = create_mode(
        &host,
        &caller,
        selection(&["agent"]),
        None,
        StorageMode::Persistent,
        AgentSource::Native,
    )
    .await;
    builder
        .scopes
        .install_idle_member(root.clone(), child.clone(), false);
    let target = SessionTarget::from(&child);
    let control = || SessionControlRequest {
        target: target.clone(),
        binding: BindingExpectation::Current {},
        operation_id: OperationId::new().unwrap(),
    };
    let retire = || TeamRetireScopeRequest {
        target: (&root).into(),
        binding: BindingExpectation::Current {},
        operation_id: OperationId::new().unwrap(),
        drain_handoffs: false,
    };
    host.session_pause(&caller, control()).unwrap();
    send(&host, &caller, &child, "queued peer work");
    let err = host.team_retire_scope(&caller, retire()).await.unwrap_err();
    assert_eq!(err.kind(), Some(FaultKind::SessionTeamScopeActive));
    assert_eq!(
        builder.scopes.live_parent(&child.session_id),
        Some(root.clone())
    );
    assert_eq!(
        builder.scopes.caller_member_handle(&child).as_deref(),
        Some("worker")
    );
    host.session_cancel(
        &caller,
        SessionCancelRequest {
            target: target.clone(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            keep_inbox: false,
        },
    )
    .unwrap();

    let member = host.lookup_session(&child.session_id).unwrap();
    host.session_load(&caller, control()).unwrap();
    member.wait_quiescent_owned().await;
    // On the current-thread executor the manual worker cannot run until we
    // yield. Retirement must fail during its synchronous preflight.
    host.session_compact(
        &caller,
        CompactRequest {
            target: target.clone(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    let err = host.team_retire_scope(&caller, retire()).await.unwrap_err();
    assert_eq!(err.kind(), Some(FaultKind::SessionTeamScopeActive));
    assert_eq!(
        builder.scopes.live_parent(&child.session_id),
        Some(root.clone())
    );
    assert_eq!(
        builder.scopes.caller_member_handle(&child).as_deref(),
        Some("worker")
    );
    member.wait_quiescent_owned().await;

    let key = PrefixConfigKey::from_config(&host.session_info(&caller, &target).unwrap().config);
    let cache = &builder.session_prefixes;
    let stale = "<subagent_protocol>old delegation</subagent_protocol>";
    cache.set_native_prefix(child.session_id.clone(), key.clone(), vec![]);
    cache.set_native_agent_context(
        &child.session_id,
        &key,
        vec![ModelMessage::System(Arc::from(stale))],
    );
    cache.set_external(root.session_id.clone(), key.clone(), stale.into());
    assert!(
        cache
            .get_native_agent_context(&child.session_id, &key)
            .is_some()
    );
    assert!(cache.get_external(&root.session_id, &key).is_some());
    let result = host
        .team_retire_scope(&caller, retire())
        .await
        .unwrap()
        .result;
    assert_eq!(result.detached_persistent_members, 1);
    assert!(builder.scopes.live_parent(&child.session_id).is_none());
    assert!(
        cache
            .get_native_agent_context(&child.session_id, &key)
            .is_none()
    );
    assert!(cache.get_external(&root.session_id, &key).is_none());

    host.session_resume(&caller, control()).unwrap();
    send(&host, &caller, &child, "independent request");
    let messages = server.request().await["messages"].to_string();
    assert!(messages.contains("<session_context>"), "{messages}");
    assert!(!messages.contains("<subagent_protocol>"), "{messages}");
    assert!(!messages.contains("\\\"delegation\\\""), "{messages}");
    assert_eq!(
        settled(&host, &caller, &child, 1).await,
        [TurnOutcome::Completed]
    );
}

#[tokio::test]
async fn detached_persistent_external_member_rebuilds_system_prompt() {
    use crate::runtime_resources::prompt::PrefixConfigKey;
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("prompt");
    let script = r#"
import json, sys
def write(**frame):
    print(json.dumps(dict(jsonrpc='2.0', **frame)))
for line in sys.stdin:
    frame = json.loads(line)
    method = frame['method']
    if method == 'ext.shutdown': break
    if method == 'driver.session.close': continue
    if method == 'ext.initialize':
        result = dict(ext_protocol_version=4, driver=dict(system_prompt_append=True))
    else:
        assert method == 'driver.turn.start'
        p = frame['params']
        with open(sys.argv[1], 'w') as f: f.write(p['system_prompt_append'])
        write(method='turn.delta', params=dict(callback_token=p['callback_token'],channel='text',delta='ok'))
        write(id='wave', method='turn.wave_finish', params=dict(callback_token=p['callback_token']))
        assert 'result' in json.loads(sys.stdin.readline())
        write(id='done', method='turn.try_complete', params=dict(callback_token=p['callback_token']))
        assert json.loads(sys.stdin.readline())['result']['completed']
        result = dict(delivery='delivered', continuity_confirmed=False)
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
    let root = create_mode(
        &host,
        &caller,
        selection(&["agent"]),
        None,
        StorageMode::Memory,
        source.clone(),
    )
    .await;
    let child = create_mode(
        &host,
        &caller,
        selection(&["agent"]),
        None,
        StorageMode::Persistent,
        source,
    )
    .await;
    builder
        .scopes
        .install_idle_member(root.clone(), child.clone(), false);
    let key =
        PrefixConfigKey::from_config(&host.session_info(&caller, &(&child).into()).unwrap().config);
    builder.session_prefixes.set_external(
        child.session_id.clone(),
        key.clone(),
        "<subagent_protocol>old delegation</subagent_protocol>".into(),
    );
    assert!(
        builder
            .session_prefixes
            .get_external(&child.session_id, &key)
            .is_some()
    );
    host.team_retire_scope(
        &caller,
        TeamRetireScopeRequest {
            target: (&root).into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            drain_handoffs: false,
        },
    )
    .await
    .unwrap();
    assert!(
        builder
            .session_prefixes
            .get_external(&child.session_id, &key)
            .is_none()
    );
    send(&host, &caller, &child, "independent request");
    assert_eq!(
        settled(&host, &caller, &child, 1).await,
        [TurnOutcome::Completed]
    );
    let prompt = std::fs::read_to_string(output).unwrap();
    assert!(prompt.contains("<session_context>"), "{prompt}");
    assert!(!prompt.contains("<subagent_protocol>"), "{prompt}");
    assert!(!prompt.contains("\"delegation\""), "{prompt}");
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
    let (first_outcomes, second_outcomes) = tokio::join!(
        settled(&host, &caller, &first, 1),
        settled(&host, &caller, &second, 1)
    );
    assert_eq!(first_outcomes[0], TurnOutcome::Completed);
    assert_eq!(second_outcomes[0], TurnOutcome::Completed);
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
