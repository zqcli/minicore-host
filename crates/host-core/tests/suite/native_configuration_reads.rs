//! Supported native records retain explicit empty instruction fields. These
//! reads use the real strict storage decoder and never rewrite the source files.
use minicore_host_core::HostConfig;
use minicore_host_core::storage::testing::JournalTestExt as _;
use minicore_host_core::storage::{
    AgentData, AgentRecord, DataRoot, HistoryEntry, HostRecord, SessionData, SessionRecord,
};
use minicore_host_protocol::{
    AgentConfig, AgentId, ExternalCompaction, HostId, SessionConfig, SessionId, SessionOrigin,
    StorageMode, Timestamp,
};
use serde_json::Value;
use std::path::Path;

fn rewrite(path: &Path, edit: impl FnOnce(&mut Value)) {
    let mut value: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    edit(&mut value);
    std::fs::write(path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
}

#[test]
fn explicit_empty_and_omitted_native_instructions_remain_readable() {
    let directory = tempfile::tempdir().unwrap();
    let root = DataRoot::acquire(directory.path().join("data")).unwrap();
    let host = root.host(HostId::new().unwrap());
    host.save_host(&HostRecord::new(
        host.id().clone(),
        HostConfig::default(),
        0,
    ))
    .unwrap();
    let agent = host.agent(AgentId::new().unwrap(), StorageMode::Persistent);
    agent
        .save(&AgentRecord::new(
            agent.id().clone(),
            host.id().clone(),
            AgentData {
                configuration: minicore_host_core::storage::AgentConfiguration::Inline {
                    name: "Native record fixture".into(),
                    config: AgentConfig::default(),
                },
                mode: StorageMode::Persistent,
                config_revision: 0,
            },
        ))
        .unwrap();
    let session = host.session(SessionId::new().unwrap(), StorageMode::Persistent);
    let created = Timestamp::now();
    session
        .create(&SessionRecord::new(
            session.id().clone(),
            agent.id().clone(),
            SessionData {
                origin: SessionOrigin::User {},
                tree_parent: None,
                forked_from: None,
                inherited_history_len: 0,
                created_at: created,
                last_activity_at: created,
                title: None,
                first_user_preview: None,
                last_outcome: None,
                mode: StorageMode::Persistent,
                agent_config_revision: 0,
                config_revision: 0,
                effective_config: SessionConfig::default(),
                prompt_inheritance: Default::default(),
                parent: None,
                created_by_session_id: None,
                closed: None,
                binding_revision: 0,
                external_continuity: minicore_host_protocol::ExternalContinuity::None {},
                external_context: None,
            },
        ))
        .unwrap();
    let entry = HistoryEntry::ExternalCompaction {
        compaction: ExternalCompaction {
            compaction_id: "saved-fixture".into(),
            summary: Some("saved native history".into()),
            context_tokens: None,
        },
    };
    let mut journal = session.open_journal().unwrap();
    journal.append_entries(vec![entry.clone()]).unwrap();
    drop(journal);

    let host_path = host.canonical_path().join("host.json");
    let agent_path = host
        .canonical_path()
        .join("agents")
        .join(format!("{}.json", agent.id().as_str()));
    let session_path = session.canonical_path().join("session.json");
    let history_path = session.canonical_path().join("history.jsonl");
    // Explicit empty Host prompts and Role instructions still load when standalone
    // Agent/Session instructions are omitted.
    rewrite(&host_path, |value| {
        value["data"]["configuration"]["config"]["prompts"] = serde_json::json!({"host": ""});
    });
    rewrite(&agent_path, |value| {
        value["data"]["configuration"]["config"]["role"]["instructions"] =
            Value::String(String::new());
        value["data"]["configuration"]["config"]
            .as_object_mut()
            .unwrap()
            .remove("instructions");
    });
    rewrite(&session_path, |value| {
        value["data"]["effective_config"]["role"]["instructions"] = Value::String(String::new());
        value["data"]["effective_config"]
            .as_object_mut()
            .unwrap()
            .remove("instructions");
    });
    let paths = [host_path, agent_path, session_path, history_path];
    let before: Vec<_> = paths
        .iter()
        .map(|path| std::fs::read(path).unwrap())
        .collect();

    let saved = host.load_host::<HostConfig>().unwrap();
    let minicore_host_core::storage::HostConfiguration::Inline { config } =
        saved.data.configuration
    else {
        panic!("inline Host expected")
    };
    assert!(config.prompts.is_default());
    let loaded_agent = agent.load().unwrap();
    let minicore_host_core::storage::AgentConfiguration::Inline { config, .. } =
        loaded_agent.data.configuration
    else {
        panic!("dynamic Agent expected")
    };
    assert!(config.role.instructions.is_empty());
    assert!(config.instructions.is_empty());
    let loaded_session = session.load().unwrap();
    assert!(
        loaded_session
            .data
            .effective_config
            .role
            .instructions
            .is_empty()
    );
    assert!(loaded_session.data.effective_config.instructions.is_empty());
    let mut journal = session.open_journal().unwrap();
    let loaded = journal.take_loaded_history();
    assert_eq!(loaded.records.len(), 1);
    assert_eq!(loaded.records[0].entry, entry);
    drop(journal);
    assert_eq!(session.read_history().unwrap().records.len(), 1);
    for (path, original) in paths.iter().zip(before) {
        assert_eq!(
            std::fs::read(path).unwrap(),
            original,
            "read rewrote {}",
            path.display()
        );
    }
}
