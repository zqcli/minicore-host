//! Wire and storage contracts for extension-backed Sessions.
use crate::support::persistent;
use minicore_host_core::{
    Host,
    storage::{DataRoot, HistoryEntry, configuration_fingerprint},
};
use minicore_host_protocol::*;
use serde_json::json;
use std::{fs, time::Duration};

#[test]
fn configuration_fingerprints() {
    let name = "Writer";
    let config = persistent::config();
    assert_eq!(
        configuration_fingerprint(&config).unwrap(),
        "a2a127c6ec42231c50c458bf5aed19967a3e048940c2a6f9b74cd5364d686188",
    );
    assert_eq!(
        configuration_fingerprint(&(&name, &config)).unwrap(),
        "fc67efa89b63ce5523f96bda34fac6a15771a99d7fe65c638ff74335960857ed",
    );
}

#[test]
fn source_and_provider_wire_names() {
    for (source, wire) in [
        (AgentSource::Native, r#""native""#),
        (AgentSource::External("agy".parse().unwrap()), r#""agy""#),
    ] {
        assert_eq!(serde_json::to_string(&source).unwrap(), wire);
        assert_eq!(serde_json::from_str::<AgentSource>(wire).unwrap(), source);
    }
    for (api, wire) in [
        (ProviderApi::External("agy".parse().unwrap()), r#""agy""#),
        (ProviderApi::ChatCompletions, r#""chat_completions""#),
        (ProviderApi::Responses, r#""responses""#),
    ] {
        assert_eq!(serde_json::to_string(&api).unwrap(), wire);
        assert_eq!(serde_json::from_str::<ProviderApi>(wire).unwrap(), api);
    }
}

#[tokio::test]
async fn cold_read_v3_external_history_without_driver() {
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path();
    let created = {
        let host = Host::open_persistent(
            data,
            persistent::settings("history"),
            persistent::resources().0,
        )
        .await
        .unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let created = host
            .create_agent_async(
                &caller,
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: "writer".into(),
                    mode: StorageMode::Persistent,
                    config: persistent::config(),
                    initial_message: None,
                },
            )
            .await
            .unwrap();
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
        created
    };
    let id = created.session_id.unwrap();
    let dir = data.join("sessions").join(id.as_str());
    let path = dir.join("session.json");
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(metadata["schema_version"], 4);
    assert_eq!(metadata["data"]["origin"], json!({"kind":"user"}));
    metadata["data"]["effective_config"]["source"] = json!("agy");
    metadata["external_recovery"] = json!({
        "scope":"profile-a", "reference":{"external_agent":"agy","session_id":"remote-1"}
    });
    fs::write(path, metadata.to_string()).unwrap();
    let execution = HistoryExecutionOrigin {
        agent_id: created.agent_id.unwrap(),
        source: AgentSource::External("agy".parse().unwrap()),
        usage_scope: UsageScope::TurnAggregate,
    };
    let record = json!({"schema_version":3,"session_id":id,"position":0,"recorded_at":Timestamp::now(),
        "execution":execution,
        "entry":{"kind":"external_compaction","data":{"compaction":{"compaction_id":"compact-1","summary":"kept"}}}});
    fs::write(dir.join("history.jsonl"), format!("{record}\n")).unwrap();

    let root = DataRoot::acquire(data).unwrap();
    let session = root
        .host(created.host_id)
        .session(id, StorageMode::Persistent);
    let saved = session.load().unwrap();
    assert_eq!(saved.agent_id, execution.agent_id);
    assert_eq!(saved.data.effective_config.source, execution.source);
    assert_eq!(saved.data.external_continuity, ExternalContinuity::None {});
    let history = session.read_history().unwrap();
    assert_eq!(history.records.len(), 1);
    assert_eq!(history.records[0].execution.as_ref(), Some(&execution));
    assert_eq!(
        history.records[0].entry,
        HistoryEntry::ExternalCompaction {
            compaction: ExternalCompaction {
                compaction_id: "compact-1".into(),
                summary: Some("kept".into()),
                context_tokens: None
            }
        }
    );
}
