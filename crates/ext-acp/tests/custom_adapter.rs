//! A standalone ACP peer registered on a core-only Host.
use minicore_ext_acp::{AcpAdapter, AcpDriver, AcpLaunchSpec};
use minicore_host_core::{extensions::*, runtime_resources::HostResourceBuilder, *};
use minicore_host_protocol::*;
use minicore_host_runtime::model::AssistantPart;
use std::{sync::Arc, time::Duration};

const PEER: &str = r#"
import sys, json
for line in sys.stdin:
    req = json.loads(line)
    method = req['method']
    if method == 'initialize':
        result = {'protocolVersion': 1, 'agentCapabilities': {}}
    elif method == 'session/new':
        assert '_meta' not in req['params']
        result = {'sessionId': 'custom-session', 'configOptions': [
            {'id':'model', 'currentValue':'echo', 'options':[{'value':'echo'}]}]}
    elif method == 'session/prompt':
        text = req['params']['prompt'][0]['text']
        print(json.dumps({'jsonrpc':'2.0','method':'session/update','params':{
            'sessionId':'custom-session','update':{'sessionUpdate':'agent_message_chunk',
            'content':{'type':'text','text':'echo: '+text}}}}), flush=True)
        result = {'stopReason':'end_turn'}
    elif method == 'session/close':
        result = {}
    else:
        raise ValueError(method)
    print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':result}), flush=True)
"#;

struct Echo(ExternalAgentId);
impl AcpAdapter for Echo {
    fn id(&self) -> &ExternalAgentId {
        &self.0
    }
    fn capabilities(&self) -> ExternalAgentCapabilities {
        ExternalAgentCapabilities::default()
    }
    fn normalize_config(
        &self,
        raw: Option<&ExternalAgentConfig>,
    ) -> Result<Option<ExternalAgentConfig>, Fault> {
        Ok(raw.cloned())
    }
    fn classify_config_change(
        &self,
        _: Option<&ExternalAgentConfig>,
        _: Option<&ExternalAgentConfig>,
    ) -> ExternalConfigChangeEffect {
        ExternalConfigChangeEffect::InvalidateRemote
    }
    fn resolve_launch(&self, _: Option<&ExternalAgentConfig>) -> Result<AcpLaunchSpec, Fault> {
        Ok(AcpLaunchSpec {
            command: if cfg!(windows) { "python" } else { "python3" }.into(),
            args: vec!["-c".into(), PEER.into()],
            env: std::env::vars()
                .filter(|(k, _)| {
                    matches!(k.as_str(), "PATH" | "Path" | "SYSTEMROOT" | "SystemRoot")
                })
                .collect(),
            profile_name: "fixture".into(),
            allow_builtin_tools: false,
        })
    }
}
impl ExtensionPackage for Echo {
    fn id(&self) -> ExtensionId {
        self.0.clone().try_into().unwrap()
    }
    fn register(&self, registrar: &mut ExtensionRegistrar) -> Result<(), Fault> {
        registrar.register_driver(Arc::new(AcpDriver::new(Arc::new(Self(self.0.clone())))))
    }
}

#[tokio::test]
async fn custom_acp_turn_on_core_only_host() {
    let root = tempfile::tempdir().unwrap();
    let id: ExternalAgentId = "custom-acp".parse().unwrap();
    let builder = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(Echo(id.clone()))
        .unwrap();
    let config = HostConfig {
        providers: [(
            "custom".into(),
            ProviderSettings {
                api: ProviderApi::External(id.clone()),
                baseurl: String::new(),
                api_key_env: String::new(),
                request_timeout_ms: Some(10000),
                network: None,
                headers: vec![],
                stream: None,
            },
        )]
        .into(),
        models: vec![ModelSettings {
            model: "custom/echo".parse().unwrap(),
            provider: "custom".into(),
            provider_model: "echo".into(),
            context_window: 128000,
            supported_reasoning: vec![ReasoningPreference::Auto],
            default_reasoning: None,
            supports_tools: true,
            web_search: None,
        }],
        ..HostConfig::default()
    };
    let host = Host::open_configured(root.path(), config, |cfg| async move {
        builder.prepare(cfg).await
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let snapshot = host.extensions(&caller).unwrap();
    assert_eq!(snapshot.packages.len(), 1);
    assert_eq!(snapshot.packages[0].id.as_str(), id.as_str());
    assert_eq!(
        snapshot.packages[0].external_agent.as_ref(),
        snapshot.external_agents.first()
    );
    assert_eq!(
        snapshot.external_agents,
        vec![ExternalAgentCapabilityDescription {
            id: id.clone(),
            supports_compaction: false,
            supports_quota: false
        }]
    );
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "echo".into(),
                mode: StorageMode::Memory,
                config: AgentConfig {
                    source: AgentSource::External(id),
                    session_defaults: SessionDefaults {
                        model: "custom/echo".parse().unwrap(),
                        tools: vec![],
                        ..Default::default()
                    },
                    ..Default::default()
                },
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    let mut states = host.session_states(&caller, &target).unwrap();
    host.send(
        &caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: "hello".into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
    let rows = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let state = states.snapshot().unwrap().data;
            let rows = host
                .history_read(
                    &caller,
                    &target,
                    &HistoryReadRequest {
                        cursor: None,
                        limit: 100,
                        direction: HistoryDirection::Forward,
                    },
                )
                .await
                .unwrap()
                .data
                .items;
            if state.active_turn_id.is_none()
                && rows
                    .iter()
                    .any(|row| matches!(row.item, HistoryItemData::TurnFinished { .. }))
            {
                break rows;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let terminal = rows
        .iter()
        .find_map(|row| match &row.item {
            HistoryItemData::TurnFinished { terminal } => Some(terminal),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        terminal.outcome,
        TurnOutcome::Completed,
        "{:?}",
        terminal.reason
    );
    let text = rows.iter().find_map(|row| match &row.item {
        HistoryItemData::Assistant { response } => {
            response.content.iter().find_map(|part| match part {
                AssistantPart::Text(text) => Some(text.as_ref()),
                _ => None,
            })
        }
        _ => None,
    });
    assert_eq!(text, Some("echo: hello"));
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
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
